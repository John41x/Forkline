// Package quarantine keeps records that broke their contract, with the reasons, as Parquet files in the store.
package quarantine

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
	"github.com/parquet-go/parquet-go"
)

// Record is one rejected record.
type Record struct {
	Position   int64                // place in the source, from 0
	Data       []byte               // exactly the bytes that were read, which need not be valid UTF-8
	Violations []contract.Violation // never empty
}

// The columns of a file. Violations are a JSON array, as a column name can hold any character.
const (
	positionColumn   = "position"
	dataColumn       = "record"
	violationsColumn = "violations"
)

// Writer builds one file and is meant for a single goroutine.
type Writer struct {
	table *table.Writer
}

// Create starts a new file.
func Create(s *store.Store) (*Writer, error) {
	w, err := table.Create(s, []table.Column{
		{Name: positionColumn, Type: table.Int64},
		{Name: dataColumn, Type: table.Bytes},
		{Name: violationsColumn, Type: table.String},
	})
	if err != nil {
		return nil, fmt.Errorf("create quarantine file: %w", err)
	}
	return &Writer{table: w}, nil
}

// Write appends one record.
func (w *Writer) Write(r Record) error {
	if len(r.Violations) == 0 {
		return fmt.Errorf("quarantine record %d: no violations", r.Position)
	}
	violations, err := json.Marshal(r.Violations)
	if err != nil {
		return fmt.Errorf("quarantine record %d: %w", r.Position, err)
	}
	if err := w.table.Write([]any{r.Position, r.Data, string(violations)}); err != nil {
		return fmt.Errorf("quarantine record %d: %w", r.Position, err)
	}
	return nil
}

// Commit publishes the file. If it fails, nothing is published.
func (w *Writer) Commit() (table.File, error) { return w.table.Commit() }

// Abort discards the file. It does nothing once the writer is finished, so it is safe to defer.
func (w *Writer) Abort() error { return w.table.Abort() }

// Read yields the records of a file in the order they were written, without loading the
// whole file. After an error it stops.
func Read(s *store.Store, hash string) iter.Seq2[Record, error] {
	return func(yield func(Record, error) bool) {
		stopped := false
		err := read(s, hash, func(r Record) bool {
			stopped = !yield(r, nil)
			return !stopped
		})
		if err != nil && !stopped {
			yield(Record{}, fmt.Errorf("read quarantine file: %w", err))
		}
	}
}

// read passes each record to next until next returns false.
func read(s *store.Store, hash string, next func(Record) bool) error {
	path, err := s.Path(hash)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	file, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		return err
	}

	// The store also holds data files, which must not be read as records.
	var columns [3]int
	for i, name := range []string{positionColumn, dataColumn, violationsColumn} {
		leaf, ok := file.Schema().Lookup(name)
		kind := parquet.ByteArray
		if name == positionColumn {
			kind = parquet.Int64
		}
		if !ok || leaf.Node.Type().Kind() != kind {
			return fmt.Errorf("object %s is not a quarantine file", hash)
		}
		columns[i] = leaf.ColumnIndex
	}

	// A few rows at a time, as one record can be large.
	buffer := make([]parquet.Row, 16)
	for _, group := range file.RowGroups() {
		more, err := readGroup(group, columns, buffer, next)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// readGroup reads one row group, and reports false once next wants no more.
func readGroup(group parquet.RowGroup, columns [3]int, buffer []parquet.Row, next func(Record) bool) (bool, error) {
	rows := group.Rows()
	defer rows.Close()
	for {
		n, readErr := rows.ReadRows(buffer)
		for _, row := range buffer[:n] {
			r := Record{
				Position: row[columns[0]].Int64(),
				// Cloned, as the value points into a buffer that the next read reuses.
				Data: bytes.Clone(row[columns[1]].ByteArray()),
			}
			if err := json.Unmarshal(row[columns[2]].ByteArray(), &r.Violations); err != nil {
				return false, fmt.Errorf("record %d: %w", r.Position, err)
			}
			if !next(r) {
				return false, nil
			}
		}
		if errors.Is(readErr, io.EOF) {
			return true, nil
		}
		if readErr != nil {
			return false, readErr
		}
	}
}

// Reader reads files of one store.
type Reader struct{ Store *store.Store }

// Read is the function Read on the reader's store.
func (r Reader) Read(hash string) iter.Seq2[Record, error] { return Read(r.Store, hash) }
