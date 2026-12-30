// Package table writes rows to immutable Parquet files in the store, and reads their columns back.
package table

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"time"
	"unicode/utf8"

	"github.com/John41x/Forkline/internal/store"
	"github.com/parquet-go/parquet-go"
)

// Type is the type of a column's values.
type Type string

// The column types, each with the Go type its values must have.
const (
	String    Type = "string"    // Go string, must be valid UTF-8
	Int64     Type = "int64"     // Go int64
	Float64   Type = "float64"   // Go float64
	Bool      Type = "bool"      // Go bool
	Timestamp Type = "timestamp" // Go time.Time, stored as UTC microseconds
	Bytes     Type = "bytes"     // Go []byte, any bytes; not a type that contracts offer
)

// leaves says how each type is stored.
var leaves = map[Type]parquet.Node{
	String:    parquet.String(),
	Int64:     parquet.Int(64),
	Float64:   parquet.Leaf(parquet.DoubleType),
	Bool:      parquet.Leaf(parquet.BooleanType),
	Timestamp: parquet.Timestamp(parquet.Microsecond),
	Bytes:     parquet.Leaf(parquet.ByteArrayType),
}

// Column describes one column of a file.
type Column struct {
	Name     string
	Type     Type
	Nullable bool
}

// ErrInvalidRow reports a row that does not fit the columns. The writer stays usable.
var ErrInvalidRow = errors.New("invalid row")

var errFinished = errors.New("writer already committed or aborted")

const (
	// rowGroupLimit bounds memory, as the library holds a row group until it is flushed.
	rowGroupLimit = 16 << 20
	// A batch is small so that the row group size is checked often.
	batchRows  = 64
	batchBytes = 1 << 20
)

// File is one committed Parquet file.
type File struct {
	store.Object
	Rows int64
}

// Writer builds one file and is meant for a single goroutine.
type Writer struct {
	columns []Column
	// leaf maps a caller position to its column in the file, which is ordered by name.
	leaf    []int
	file    *store.Writer
	parquet *parquet.Writer

	batch []parquet.Row
	// batchSize counts the bytes of strings and byte slices in the batch.
	batchSize int
	// flushed is the parquet writer's size after the last row group, so anything above it is buffered.
	flushed int64
	rows    int64

	failed error
	done   bool
}

// Create starts a new file with these columns.
func Create(s *store.Store, columns []Column) (*Writer, error) {
	// The columns are checked first, so that a bad request leaves no temp file.
	group, err := groupOf(columns)
	if err != nil {
		return nil, fmt.Errorf("create table: %w", err)
	}
	schema := parquet.NewSchema("table", group)

	options := []parquet.WriterOption{
		schema,
		parquet.Compression(&parquet.Snappy),
		// A fixed writer name keeps the bytes, and so the hash, the same across builds.
		parquet.CreatedBy("forkline", "1", "0"),
	}
	w := &Writer{columns: append([]Column(nil), columns...), leaf: make([]int, len(columns))}
	for i, column := range w.columns {
		leaf, ok := schema.Lookup(column.Name)
		if !ok {
			return nil, fmt.Errorf("create table: column %q is missing from the schema", column.Name)
		}
		w.leaf[i] = leaf.ColumnIndex
		if column.Type == String || column.Type == Bytes {
			// The footer keeps the smallest and largest value of every row group in full,
			// so bounds on long values would grow memory with the size of the file.
			options = append(options, parquet.SkipPageBounds(column.Name), parquet.SkipPageStatistics(column.Name))
		}
	}

	if w.file, err = s.Create(); err != nil {
		return nil, fmt.Errorf("create table: %w", err)
	}
	w.parquet = parquet.NewWriter(w.file, options...)
	return w, nil
}

// Write appends one row, with values in the order of the columns and nil for null.
// The row is checked as a whole first, so a rejected row changes nothing.
func (w *Writer) Write(row []any) error {
	if err := w.usable(); err != nil {
		return err
	}
	values, size, err := w.convert(row)
	if err != nil {
		return err
	}
	w.batch = append(w.batch, values)
	w.batchSize += size
	w.rows++
	if len(w.batch) < batchRows && w.batchSize < batchBytes {
		return nil
	}
	if err := w.flushBatch(); err != nil {
		w.failed = fmt.Errorf("write table: %w", err)
		return w.failed
	}
	return nil
}

// Commit publishes the file. If it fails, nothing is published.
func (w *Writer) Commit() (File, error) {
	if w.done {
		return File{}, errFinished
	}
	// After a successful commit this does nothing, and otherwise it removes the temp file.
	defer w.Abort()

	if err := w.finish(); err != nil {
		return File{}, fmt.Errorf("commit table: %w", err)
	}
	object, err := w.file.Commit()
	if err != nil {
		return File{}, fmt.Errorf("commit table: %w", err)
	}
	return File{Object: object, Rows: w.rows}, nil
}

// Abort discards the file. It does nothing once the writer is finished, so it is safe to defer.
func (w *Writer) Abort() error {
	if w.done {
		return nil
	}
	w.done = true
	w.batch = nil
	if err := w.file.Abort(); err != nil {
		return fmt.Errorf("abort table: %w", err)
	}
	return nil
}

func (w *Writer) usable() error {
	if w.done {
		return errFinished
	}
	return w.failed
}

// finish writes everything still buffered, then the footer.
func (w *Writer) finish() error {
	if w.failed != nil {
		return w.failed
	}
	if err := w.flushBatch(); err != nil {
		return err
	}
	return w.parquet.Close()
}

// flushBatch hands the batch to the parquet writer and ends the row group once it is large enough.
func (w *Writer) flushBatch() error {
	if _, err := w.parquet.WriteRows(w.batch); err != nil {
		return err
	}
	// Cleared so that the values can be freed.
	clear(w.batch)
	w.batch = w.batch[:0]
	w.batchSize = 0

	// Size also counts what is already written, which takes no memory.
	if w.parquet.Size()-w.flushed < rowGroupLimit {
		return nil
	}
	if err := w.parquet.Flush(); err != nil {
		return err
	}
	w.flushed = w.parquet.Size()
	return nil
}

// convert checks a row and copies it into parquet values, also returning the bytes it holds.
func (w *Writer) convert(row []any) (parquet.Row, int, error) {
	if len(row) != len(w.columns) {
		return nil, 0, fmt.Errorf("%w: %d values for %d columns", ErrInvalidRow, len(row), len(w.columns))
	}
	values := make(parquet.Row, len(row))
	size := 0
	for i, column := range w.columns {
		var value parquet.Value // the zero value is null
		definition := 0
		if row[i] != nil {
			var err error
			if value, err = valueOf(column.Type, row[i]); err != nil {
				return nil, 0, fmt.Errorf("%w: column %q: %w", ErrInvalidRow, column.Name, err)
			}
			if column.Type == String || column.Type == Bytes {
				size += len(value.ByteArray())
			}
			// Only an optional column has a definition level to say the value is there.
			if column.Nullable {
				definition = 1
			}
		} else if !column.Nullable {
			return nil, 0, fmt.Errorf("%w: column %q: null in a non-nullable column", ErrInvalidRow, column.Name)
		}
		// A row lists its values in the order of the columns in the file.
		values[w.leaf[i]] = value.Level(0, definition, w.leaf[i])
	}
	return values, size, nil
}

// valueOf converts a value that is not null.
func valueOf(columnType Type, value any) (parquet.Value, error) {
	switch v := value.(type) {
	case string:
		if columnType == String {
			if !utf8.ValidString(v) {
				return parquet.Value{}, errors.New("string is not valid UTF-8")
			}
			return parquet.ByteArrayValue([]byte(v)), nil
		}
	case []byte:
		if columnType == Bytes {
			// Copied, as the caller may reuse the slice before the batch is written.
			return parquet.ByteArrayValue(bytes.Clone(v)), nil
		}
	case int64:
		if columnType == Int64 {
			return parquet.Int64Value(v), nil
		}
	case float64:
		if columnType == Float64 {
			return parquet.DoubleValue(v), nil
		}
	case bool:
		if columnType == Bool {
			return parquet.BooleanValue(v), nil
		}
	case time.Time:
		if columnType == Timestamp {
			// Outside these years many readers cannot show the value.
			if year := v.UTC().Year(); year < 1 || year > 9999 {
				return parquet.Value{}, fmt.Errorf("year %d is outside 1 to 9999", year)
			}
			return parquet.Int64Value(v.UnixMicro()), nil
		}
	}
	return parquet.Value{}, fmt.Errorf("got %T, want %s", value, columnType)
}

// groupOf checks the columns and describes them as a parquet schema.
func groupOf(columns []Column) (parquet.Group, error) {
	if len(columns) == 0 {
		return nil, errors.New("no columns")
	}
	group := parquet.Group{}
	for _, column := range columns {
		if column.Name == "" || !utf8.ValidString(column.Name) {
			return nil, fmt.Errorf("column name %q is empty or not valid UTF-8", column.Name)
		}
		if _, ok := group[column.Name]; ok {
			return nil, fmt.Errorf("column %q appears twice", column.Name)
		}
		node, ok := leaves[column.Type]
		if !ok {
			return nil, fmt.Errorf("column %q has unknown type %q", column.Name, column.Type)
		}
		if column.Nullable {
			node = parquet.Optional(node)
		}
		group[column.Name] = node
	}
	return group, nil
}

// Columns reads the columns of a stored file from its footer, in their order in the file.
func Columns(s *store.Store, hash string) ([]Column, error) {
	path, err := s.Path(hash)
	if err != nil {
		return nil, fmt.Errorf("read columns: %w", err)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read columns: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("read columns: %w", err)
	}
	footer, err := parquet.OpenFile(file, info.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		return nil, fmt.Errorf("read columns of %s: %w", hash, err)
	}
	fields := footer.Schema().Fields()
	columns := make([]Column, len(fields))
	for i, field := range fields {
		kind, ok := typeOf(field)
		if !ok {
			return nil, fmt.Errorf("read columns of %s: column %q has an unsupported type", hash, field.Name())
		}
		columns[i] = Column{Name: field.Name(), Type: kind, Nullable: field.Optional()}
	}
	return columns, nil
}

func typeOf(node parquet.Node) (Type, bool) {
	if !node.Leaf() || node.Repeated() {
		return "", false
	}
	for kind, leaf := range leaves {
		if parquet.EqualTypes(node.Type(), leaf.Type()) {
			return kind, true
		}
	}
	return "", false
}
