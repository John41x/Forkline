// Package ingest checks records against a contract and writes the good ones to a branch.
package ingest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
	"golang.org/x/sync/errgroup"
)

// Source supplies records one at a time and is used by a single goroutine.
type Source interface {
	// Next returns the next record, which the caller may keep, or io.EOF after the last one.
	Next(ctx context.Context) ([]byte, error)
}

// Config sizes the pool. A zero field takes its default. Memory in use is bounded by about
// (2*Workers + 1) batches.
type Config struct {
	Workers      int // goroutines that check and write batches; default GOMAXPROCS
	BatchRecords int // most records in a batch; default 20,000
	BatchBytes   int // most record bytes in a batch, unless one record is larger; default 16 MiB
}

// Counts says how many records a load has finished with. Read is always Valid + Rejected.
type Counts struct {
	Read     int64 `json:"read"`
	Valid    int64 `json:"valid"`
	Rejected int64 `json:"rejected"`
}

// Result is a finished run. The files are stored but belong to no branch yet.
type Result struct {
	Counts
	Files []table.File // in batch order; a batch with no valid record has none
}

// Run reads src to its end and writes the valid records to files, one file per batch.
// Batches are cut by the source alone, so the same records give the same files
// whatever the number of workers. progress, if not nil, gets the totals after each
// batch, one call at a time. On error or cancellation every goroutine and temp file is
// gone before Run returns.
func Run(ctx context.Context, src Source, ct contract.Contract, st *store.Store, cfg Config, progress func(Counts)) (Result, error) {
	cfg = cfg.withDefaults()
	validator, err := ct.Validator()
	if err != nil {
		return Result{}, fmt.Errorf("ingest: %w", err)
	}
	columns := ct.TableColumns()

	// numbered is a file and the place of its batch in the source.
	type numbered struct {
		batch int
		file  table.File
	}
	var (
		mu    sync.Mutex
		total Counts
		files []numbered
	)
	group, groupCtx := errgroup.WithContext(ctx)
	// The capacity is what makes the reader wait for slow workers.
	batches := make(chan batch, cfg.Workers)
	group.Go(func() error {
		return cut(groupCtx, src, cfg, batches)
	})
	for range cfg.Workers {
		group.Go(func() error {
			for {
				select {
				case <-groupCtx.Done():
					return groupCtx.Err()
				case b, ok := <-batches:
					if !ok {
						return nil
					}
					file, counts, err := write(groupCtx, b.records, validator, st, columns)
					if err != nil {
						return err
					}
					mu.Lock()
					if counts.Valid > 0 {
						files = append(files, numbered{b.number, file})
					}
					total.Read += counts.Read
					total.Valid += counts.Valid
					total.Rejected += counts.Rejected
					if progress != nil {
						progress(total)
					}
					mu.Unlock()
				}
			}
		})
	}
	err = group.Wait()
	// Checked even after success, as a cancelled run must never look like a finished one.
	if ctx.Err() != nil {
		return Result{}, fmt.Errorf("ingest: %w: %w", ctx.Err(), context.Cause(ctx))
	}
	if err != nil {
		return Result{}, fmt.Errorf("ingest: %w", err)
	}

	slices.SortFunc(files, func(a, b numbered) int { return cmp.Compare(a.batch, b.batch) })
	result := Result{Counts: total}
	for _, f := range files {
		result.Files = append(result.Files, f.file)
	}
	return result, nil
}

func (c Config) withDefaults() Config {
	if c.Workers <= 0 {
		c.Workers = runtime.GOMAXPROCS(0)
	}
	if c.BatchRecords <= 0 {
		c.BatchRecords = 20_000
	}
	if c.BatchBytes <= 0 {
		c.BatchBytes = 16 << 20
	}
	return c
}

// batch is a run of records from the source, numbered from zero.
type batch struct {
	number  int
	records [][]byte
}

// cut reads src into batches and sends them. It closes out only when it has sent
// everything, so that workers never mistake a failure for the end.
func cut(ctx context.Context, src Source, cfg Config, out chan<- batch) error {
	var next batch
	size := 0
	send := func() error {
		select {
		case out <- next:
		case <-ctx.Done():
			return ctx.Err()
		}
		next, size = batch{number: next.number + 1}, 0
		return nil
	}
	for {
		// A source need not watch the context itself.
		if err := ctx.Err(); err != nil {
			return err
		}
		record, err := src.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read source: %w", err)
		}
		if len(next.records) > 0 && size+len(record) > cfg.BatchBytes {
			if err := send(); err != nil {
				return err
			}
		}
		next.records = append(next.records, record)
		size += len(record)
		if len(next.records) == cfg.BatchRecords {
			if err := send(); err != nil {
				return err
			}
		}
	}
	if len(next.records) > 0 {
		if err := send(); err != nil {
			return err
		}
	}
	close(out)
	return nil
}

// write stores the valid records as one file. With no valid record there is no file.
func write(ctx context.Context, records [][]byte, v *contract.Validator, st *store.Store, columns []table.Column) (table.File, Counts, error) {
	var (
		w      *table.Writer
		counts Counts
	)
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return table.File{}, Counts{}, err
		}
		counts.Read++
		row, violations := v.Validate(record)
		if violations != nil {
			counts.Rejected++
			continue
		}
		if w == nil {
			var err error
			if w, err = table.Create(st, columns); err != nil {
				return table.File{}, Counts{}, err
			}
			// Does nothing after a commit.
			defer w.Abort()
		}
		if err := w.Write(row); err != nil {
			return table.File{}, Counts{}, err
		}
		counts.Valid++
	}
	if w == nil {
		return table.File{}, counts, nil
	}
	file, err := w.Commit()
	if err != nil {
		return table.File{}, Counts{}, err
	}
	return file, counts, nil
}
