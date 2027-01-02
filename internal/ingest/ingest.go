// Package ingest checks records against a contract, writes the good ones to a branch and
// quarantines the rest.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/quarantine"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
	"golang.org/x/sync/errgroup"
)

// Source supplies records one at a time and is used by a single goroutine.
type Source interface {
	// Next returns the next record, which the caller may keep, or io.EOF after the last one.
	Next(ctx context.Context) ([]byte, error)
}

// Config sizes the pool and limits uploads. A zero field takes its default. Memory in use is
// bounded by about (2*Workers + 1) batches.
type Config struct {
	// Workers is the number of goroutines that check and write batches. The default is
	// GOMAXPROCS, but at most 8, as each worker can add two batches to the memory in use.
	Workers      int
	BatchRecords int // most records in a batch; default 20,000
	BatchBytes   int // most record bytes in a batch, unless one record is larger; default 16 MiB

	SpoolDir       string // where uploads wait to be loaded; the system's temp directory if empty
	MaxUploadBytes int64  // most bytes in one upload; default 1 GiB
	MaxRecordBytes int    // most bytes in one uploaded record; default 1 MiB
}

// Result is a finished run. The files are stored but belong to no branch or load yet.
type Result struct {
	catalog.Counts
	Files       []table.File     // valid rows, in batch order; a batch with none has no file
	Quarantined []table.File     // the other records, in the same way
	Reasons     []catalog.Reason // most records first; never nil
	// Contracts are the ones the batches were checked against, in order; never nil on success.
	Contracts []catalog.ContractUse
}

// Run reads src to its end. For each batch it writes the valid records to one file and
// quarantines the others in another. Batches are cut by the source alone, so the same
// records give the same files whatever the number of workers.
//
// current gives the contract to check against, and must never return nil. The reader calls
// it once for each batch, when the batch is complete, so a change applies from a batch on
// and the number of workers has no say in which one.
//
// progress, if not nil, gets the totals and the contracts used after each batch, one call
// at a time and in batch order. On error or cancellation every goroutine and temp file is
// gone before Run returns.
func Run(ctx context.Context, src Source, current func() *Contract, st *store.Store, cfg Config, progress func(catalog.Counts, []catalog.ContractUse)) (Result, error) {
	cfg = cfg.withDefaults()
	checker := checker{store: st}

	// A batch's turn gives its worker these to itself.
	result := Result{Contracts: []catalog.ContractUse{}}
	reasons := reasonCounts{}

	group, groupCtx := errgroup.WithContext(ctx)
	// The capacity is what makes the reader wait for slow workers.
	batches := make(chan batch, cfg.Workers)
	group.Go(func() error {
		return cut(groupCtx, src, current, cfg, batches)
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
					checked, err := checker.check(groupCtx, b)
					if err != nil {
						return err
					}
					// Totals are added in batch order, so that they, and which reasons
					// are kept, do not depend on which worker is quickest.
					select {
					case <-b.turn:
					case <-groupCtx.Done():
						return groupCtx.Err()
					}
					result.Read += checked.counts.Read
					result.Valid += checked.counts.Valid
					result.Quarantined = appendFile(result.Quarantined, checked.quarantined)
					result.Files = appendFile(result.Files, checked.valid)
					result.Counts.Quarantined += checked.counts.Quarantined
					reasons.add(checked.reasons)
					result.Contracts = addBatch(result.Contracts, b, checked)
					if progress != nil {
						progress(result.Counts, slices.Clone(result.Contracts))
					}
					close(b.done)
				}
			}
		})
	}
	err := group.Wait()
	// Checked even after success, as a cancelled run must never look like a finished one.
	if ctx.Err() != nil {
		return Result{}, fmt.Errorf("ingest: %w: %w", ctx.Err(), context.Cause(ctx))
	}
	if err != nil {
		return Result{}, fmt.Errorf("ingest: %w", err)
	}
	result.Reasons = reasons.sorted()
	return result, nil
}

// addBatch counts a batch under its contract, which is the last use or a new one.
func addBatch(uses []catalog.ContractUse, b batch, c checked) []catalog.ContractUse {
	if len(uses) == 0 || uses[len(uses)-1].ContractID != b.contract.id {
		uses = append(uses, catalog.ContractUse{ContractID: b.contract.id, FirstBatch: b.index, FirstRecord: b.first})
	}
	use := &uses[len(uses)-1]
	use.Read += c.counts.Read
	use.Valid += c.counts.Valid
	use.Quarantined += c.counts.Quarantined
	if use.Breach == nil && tooMany(c.counts, b.contract.limit) {
		// A batch with quarantined records has at least one reason.
		most := slices.MinFunc(c.reasons, compareReasons)
		use.Breach = &catalog.Breach{
			Batch: b.index, FirstRecord: b.first, Read: c.counts.Read, Quarantined: c.counts.Quarantined,
			Violation: most.Violation,
		}
	}
	return uses
}

// appendFile adds the file, unless it is the zero value of a batch that needed none.
func appendFile(files []table.File, file table.File) []table.File {
	if file.Rows == 0 {
		return files
	}
	return append(files, file)
}

func (c Config) withDefaults() Config {
	if c.Workers <= 0 {
		c.Workers = min(runtime.GOMAXPROCS(0), 8)
	}
	if c.BatchRecords <= 0 {
		c.BatchRecords = 20_000
	}
	if c.BatchBytes <= 0 {
		c.BatchBytes = 16 << 20
	}
	if c.MaxUploadBytes <= 0 {
		c.MaxUploadBytes = 1 << 30
	}
	if c.MaxRecordBytes <= 0 {
		c.MaxRecordBytes = 1 << 20
	}
	return c
}

// batch is a run of records from the source.
type batch struct {
	index    int   // from 0
	first    int64 // place of its first record in the source, from 0
	records  [][]byte
	contract *Contract       // what every record of it is checked against
	turn     <-chan struct{} // closed once the batch before has been added to the totals
	done     chan struct{}   // for the worker to close once this one has
}

// cut reads src into batches and sends them. It closes out only when it has sent
// everything, so that workers never mistake a failure for the end.
func cut(ctx context.Context, src Source, current func() *Contract, cfg Config, out chan<- batch) error {
	start := make(chan struct{})
	close(start)
	next := batch{turn: start, done: make(chan struct{})}
	size := 0
	send := func() error {
		next.contract = current()
		select {
		case out <- next:
		case <-ctx.Done():
			return ctx.Err()
		}
		next, size = batch{index: next.index + 1, first: next.first + int64(len(next.records)), turn: next.done, done: make(chan struct{})}, 0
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

// checker holds what every batch is checked with, whatever its contract.
type checker struct {
	store *store.Store
}

// checked is what became of one batch. A file with no rows was not made.
type checked struct {
	counts             catalog.Counts
	valid, quarantined table.File
	reasons            []catalog.Reason // in the order they first appeared
}

// check writes the two files of a batch, each started at its first record. Neither is
// published before every record has been checked.
func (c checker) check(ctx context.Context, b batch) (checked, error) {
	var (
		out   checked
		valid *table.Writer
		bad   *quarantine.Writer
		tally tally
	)
	for i, record := range b.records {
		if err := ctx.Err(); err != nil {
			return checked{}, err
		}
		out.counts.Read++
		row, violations := b.contract.validator.Validate(record)
		if violations != nil {
			if bad == nil {
				var err error
				if bad, err = quarantine.Create(c.store); err != nil {
					return checked{}, err
				}
				// Does nothing after a commit.
				defer bad.Abort()
			}
			r := quarantine.Record{Position: b.first + int64(i), Data: record, Violations: violations}
			if err := bad.Write(r); err != nil {
				return checked{}, err
			}
			tally.add(violations)
			out.counts.Quarantined++
			continue
		}
		if valid == nil {
			var err error
			if valid, err = table.Create(c.store, b.contract.columns); err != nil {
				return checked{}, err
			}
			defer valid.Abort()
		}
		if err := valid.Write(row); err != nil {
			return checked{}, err
		}
		out.counts.Valid++
	}

	var err error
	if valid != nil {
		if out.valid, err = valid.Commit(); err != nil {
			return checked{}, err
		}
	}
	if bad != nil {
		if out.quarantined, err = bad.Commit(); err != nil {
			return checked{}, err
		}
	}
	out.reasons = tally.reasons
	return out, nil
}
