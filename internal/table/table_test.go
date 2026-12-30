package table

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/store"
	"github.com/parquet-go/parquet-go"
	"pgregory.net/rapid"
)

func open(t testing.TB, dir string) *store.Store {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func checkCounts(t testing.TB, dir string, objects, tmp int) {
	t.Helper()
	for name, want := range map[string]int{"objects": objects, "tmp": tmp} {
		entries, err := os.ReadDir(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != want {
			t.Errorf("%s holds %d files, want %d", name, len(entries), want)
		}
	}
}

// write commits the rows, reusing one slice as a caller may.
func write(s *store.Store, columns []Column, rows [][]any) (File, error) {
	w, err := Create(s, columns)
	if err != nil {
		return File{}, err
	}
	defer w.Abort()
	reused := make([]any, len(columns))
	for _, row := range rows {
		copy(reused, row)
		if err := w.Write(reused); err != nil {
			return File{}, err
		}
		clear(reused)
	}
	return w.Commit()
}

// openFile opens a stored file with the parquet library alone.
func openFile(s *store.Store, hash string) (*parquet.File, []byte, error) {
	path, err := s.Path(hash)
	if err != nil {
		return nil, nil, err
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	file, err := parquet.OpenFile(strings.NewReader(string(content)), int64(len(content)))
	return file, content, err
}

// readRows returns the rows with values in the order of columns.
func readRows(file *parquet.File, columns []Column) ([][]any, error) {
	var rows [][]any
	leaves := make([]parquet.LeafColumn, len(columns))
	for i, column := range columns {
		leaf, ok := file.Schema().Lookup(column.Name)
		if !ok {
			return nil, fmt.Errorf("no column %q in the file", column.Name)
		}
		if leaf.Node.Optional() != column.Nullable {
			return nil, fmt.Errorf("column %q optional = %t", column.Name, leaf.Node.Optional())
		}
		leaves[i] = leaf
	}
	buffer := make([]parquet.Row, 10)
	for _, group := range file.RowGroups() {
		reader := group.Rows()
		defer reader.Close()
		for {
			n, err := reader.ReadRows(buffer)
			for _, values := range buffer[:n] {
				row := make([]any, len(columns))
				for i, column := range columns {
					value := values[leaves[i].ColumnIndex]
					if value.IsNull() {
						continue
					}
					switch column.Type {
					case String:
						row[i] = string(value.ByteArray())
					case Int64:
						row[i] = value.Int64()
					case Float64:
						row[i] = value.Double()
					case Bool:
						row[i] = value.Boolean()
					case Timestamp:
						row[i] = time.UnixMicro(value.Int64()).UTC()
					}
				}
				rows = append(rows, row)
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
		}
	}
	return rows, nil
}

// canonical turns a value into what the file is expected to give back.
func canonical(value any) any {
	switch v := value.(type) {
	case float64:
		// Bits, so that NaN equals itself and -0 differs from 0.
		return math.Float64bits(v)
	case time.Time:
		return time.UnixMicro(v.UnixMicro()).UTC()
	}
	return value
}

func checkRows(got, want [][]any) error {
	if len(got) != len(want) {
		return fmt.Errorf("read %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		for j := range want[i] {
			if g, w := canonical(got[i][j]), canonical(want[i][j]); g != w {
				return fmt.Errorf("row %d value %d = %#v, want %#v", i, j, g, w)
			}
		}
	}
	return nil
}

func valueGenerator(column Column) *rapid.Generator[any] {
	var values *rapid.Generator[any]
	switch column.Type {
	case String:
		values = rapid.String().AsAny()
	case Int64:
		values = rapid.Int64().AsAny()
	case Float64:
		values = rapid.Float64().AsAny()
	case Bool:
		values = rapid.Bool().AsAny()
	case Timestamp:
		first := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
		last := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).Unix()
		values = rapid.Custom(func(t *rapid.T) any {
			zone := time.FixedZone("", 5400)
			return time.Unix(rapid.Int64Range(first, last).Draw(t, "seconds"),
				rapid.Int64Range(0, 999_999_999).Draw(t, "nanos")).In(zone)
		})
	}
	if column.Nullable {
		return rapid.OneOf(rapid.Just[any](nil), values)
	}
	return values
}

func drawColumns(t *rapid.T) []Column {
	names := rapid.SliceOfNDistinct(rapid.StringMatching(`[a-zA-Z_. ]{1,6}`), 1, 7, rapid.ID).Draw(t, "names")
	columns := make([]Column, len(names))
	for i, name := range names {
		columns[i] = Column{
			Name:     name,
			Type:     rapid.SampledFrom([]Type{String, Int64, Float64, Bool, Timestamp}).Draw(t, "type"),
			Nullable: rapid.Bool().Draw(t, "nullable"),
		}
	}
	return columns
}

func drawRows(t *rapid.T, columns []Column) [][]any {
	// Enough rows to span several batches.
	rows := make([][]any, rapid.IntRange(0, 200).Draw(t, "rows"))
	generators := make([]*rapid.Generator[any], len(columns))
	for i, column := range columns {
		generators[i] = valueGenerator(column)
	}
	for i := range rows {
		rows[i] = make([]any, len(columns))
		for j, generator := range generators {
			rows[i][j] = generator.Draw(t, "value")
		}
	}
	return rows
}

func TestRowsRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	rapid.Check(t, func(t *rapid.T) {
		columns := drawColumns(t)
		rows := drawRows(t, columns)
		file, err := write(s, columns, rows)
		if err != nil {
			t.Fatal(err)
		}
		stored, content, err := openFile(s, file.Hash)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(content)
		if file.Hash != hex.EncodeToString(sum[:]) || file.SizeBytes != int64(len(content)) {
			t.Fatalf("File = %+v, but the file has %d bytes with hash %x", file, len(content), sum)
		}
		if file.Rows != int64(len(rows)) || stored.NumRows() != file.Rows {
			t.Fatalf("File.Rows = %d, footer %d, wrote %d", file.Rows, stored.NumRows(), len(rows))
		}
		got, err := readRows(stored, columns)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkRows(got, rows); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSameRowsGiveSameHash(t *testing.T) {
	s := open(t, t.TempDir())
	rapid.Check(t, func(t *rapid.T) {
		columns := drawColumns(t)
		rows := drawRows(t, columns)
		order := rapid.Permutation(indexes(len(columns))).Draw(t, "order")
		reordered := make([]Column, len(columns))
		for i, from := range order {
			reordered[i] = columns[from]
		}
		reorderedRows := make([][]any, len(rows))
		for r, row := range rows {
			reorderedRows[r] = make([]any, len(columns))
			for i, from := range order {
				reorderedRows[r][i] = row[from]
			}
		}

		var hashes []string
		for _, input := range []struct {
			columns []Column
			rows    [][]any
		}{{columns, rows}, {columns, rows}, {reordered, reorderedRows}} {
			file, err := write(s, input.columns, input.rows)
			if err != nil {
				t.Fatal(err)
			}
			hashes = append(hashes, file.Hash)
		}
		if hashes[0] != hashes[1] || hashes[0] != hashes[2] {
			t.Fatalf("hashes differ: %v", hashes)
		}
	})
}

func indexes(n int) []int {
	s := make([]int, n)
	for i := range s {
		s[i] = i
	}
	return s
}

func heapAlloc() uint64 {
	var stats runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

func TestMemoryStaysBounded(t *testing.T) {
	const (
		rows      = 3200
		rowBytes  = 64 << 10
		heapBound = 80 << 20
	)
	s := open(t, t.TempDir())
	columns := []Column{{Name: "text", Type: String}, {Name: "id", Type: Int64}}
	random := rand.NewChaCha8([32]byte{})
	bytes := make([]byte, rowBytes)
	next := func() string {
		random.Read(bytes)
		// Printable ASCII with about six random bits each, which Snappy cannot shrink.
		for i := 0; i+8 <= len(bytes); i += 8 {
			v := binary.LittleEndian.Uint64(bytes[i:])
			binary.LittleEndian.PutUint64(bytes[i:], v&0x3f3f3f3f3f3f3f3f+0x2020202020202020)
		}
		return string(bytes)
	}

	baseline := heapAlloc()
	w, err := Create(s, columns)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	var peak uint64
	for i := range rows {
		if err := w.Write([]any{next(), int64(i)}); err != nil {
			t.Fatal(err)
		}
		if i%100 == 99 {
			if now := heapAlloc(); now > baseline {
				peak = max(peak, now-baseline)
			}
		}
	}
	file, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}

	const data = rows * rowBytes
	t.Logf("data %d MiB, file %d MiB, peak heap %d MiB", data>>20, file.SizeBytes>>20, peak>>20)
	if file.SizeBytes < data/2 {
		t.Fatalf("file of %d bytes: the data compressed too well to test anything", file.SizeBytes)
	}
	if peak > heapBound {
		t.Errorf("peak heap %d bytes, want at most %d", peak, heapBound)
	}

	stored, content, err := openFile(s, file.Hash)
	if err != nil {
		t.Fatal(err)
	}
	groups := stored.Metadata().RowGroups
	if len(groups) < data/rowGroupLimit/2 {
		t.Errorf("%d row groups for %d bytes", len(groups), data)
	}
	var total int64
	for i, group := range groups {
		total += group.NumRows
		if size := group.TotalCompressedSize; size > rowGroupLimit+4*batchBytes ||
			(i < len(groups)-1 && size < rowGroupLimit/2) {
			t.Errorf("row group %d has %d bytes", i, size)
		}
	}
	if total != rows || file.Rows != rows {
		t.Errorf("row groups hold %d rows and File.Rows = %d, want %d", total, file.Rows, rows)
	}
	// The footer is held in memory until the end, so long strings must not be repeated in it.
	footer := binary.LittleEndian.Uint32(content[len(content)-8:])
	if footer > rowBytes {
		t.Errorf("footer of %d bytes", footer)
	}
}

func TestRejectedRows(t *testing.T) {
	columns := []Column{
		{Name: "s", Type: String},
		{Name: "i", Type: Int64, Nullable: true},
		{Name: "f", Type: Float64},
		{Name: "b", Type: Bool},
		{Name: "at", Type: Timestamp},
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	good := func(i int) []any { return []any{fmt.Sprint("row ", i), int64(i), 1.5, true, at} }
	with := func(column int, value any) []any {
		row := good(-1)
		row[column] = value
		return row
	}

	// The bad value is often in a late column, so earlier values must not be kept.
	cases := []struct {
		name   string
		row    []any
		column string
	}{
		{"nil row", nil, ""},
		{"short", good(0)[:4], ""},
		{"long", append(good(0), 1), ""},
		{"null string", with(0, nil), "s"},
		{"null time", with(4, nil), "at"},
		{"int for int64", with(1, 1), "i"},
		{"string for bool", with(3, "true"), "b"},
		{"float32", with(2, float32(1)), "f"},
		{"bytes for string", with(0, []byte("x")), "s"},
		{"int64 for time", with(4, int64(1)), "at"},
		{"invalid UTF-8", with(0, "a\xffb"), "s"},
		{"year 0", with(4, time.Date(0, 12, 31, 23, 59, 59, 0, time.UTC)), "at"},
		{"year 10000", with(4, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)), "at"},
		{"year 10000 in UTC", with(4, time.Date(9999, 12, 31, 23, 0, 0, 0, time.FixedZone("", -7200))), "at"},
	}

	dir := t.TempDir()
	s := open(t, dir)
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			w, err := Create(s, columns)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Abort()
			var want [][]any
			// Rejected both inside a batch and at the point where one is handed over.
			for i := range 2 * batchRows {
				if i == 10 || i == batchRows-1 {
					err := w.Write(test.row)
					if !errors.Is(err, ErrInvalidRow) {
						t.Fatalf("Write = %v, want ErrInvalidRow", err)
					}
					if test.column != "" && !strings.Contains(err.Error(), `"`+test.column+`"`) {
						t.Errorf("error %q does not name column %q", err, test.column)
					}
				}
				want = append(want, good(i))
				if err := w.Write(good(i)); err != nil {
					t.Fatal(err)
				}
			}
			file, err := w.Commit()
			if err != nil {
				t.Fatal(err)
			}
			stored, _, err := openFile(s, file.Hash)
			if err != nil {
				t.Fatal(err)
			}
			got, err := readRows(stored, columns)
			if err != nil {
				t.Fatal(err)
			}
			if err := checkRows(got, want); err != nil {
				t.Error(err)
			}
			if file.Rows != int64(len(want)) {
				t.Errorf("File.Rows = %d, want %d", file.Rows, len(want))
			}
		})
	}
}

func TestRejectedColumns(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	for name, columns := range map[string][]Column{
		"none":           nil,
		"empty name":     {{Name: "", Type: Int64}},
		"duplicate":      {{Name: "a", Type: Int64}, {Name: "b", Type: Bool}, {Name: "a", Type: Int64}},
		"unknown type":   {{Name: "a", Type: Int64}, {Name: "b", Type: "int32"}},
		"no type":        {{Name: "a"}},
		"name not UTF-8": {{Name: "a\xff", Type: Int64}},
	} {
		if w, err := Create(s, columns); err == nil {
			t.Errorf("%s: Create succeeded", name)
			w.Abort()
		}
		checkCounts(t, dir, 0, 0)
	}
}

func TestFinishedWriter(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	columns := []Column{{Name: "n", Type: Int64}}
	row := []any{int64(1)}

	for _, finish := range []string{"Commit", "Abort"} {
		w, err := Create(s, columns)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
		if finish == "Commit" {
			_, err = w.Commit()
		} else {
			err = w.Abort()
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Write(row); err == nil {
			t.Errorf("Write after %s succeeded", finish)
		}
		if _, err := w.Commit(); err == nil {
			t.Errorf("Commit after %s succeeded", finish)
		}
		if err := w.Abort(); err != nil {
			t.Errorf("Abort after %s = %v", finish, err)
		}
		// Only the committed file exists, whichever came last.
		checkCounts(t, dir, 1, 0)
	}
}

// brokenWriter fails once, then works, so only the table writer's memory of the failure protects the file.
type brokenWriter struct {
	next   io.Writer
	broken bool
}

func (b *brokenWriter) Write(p []byte) (int, error) {
	if !b.broken {
		b.broken = true
		return 0, errors.New("disk full")
	}
	return b.next.Write(p)
}

func TestFailedWriteIsNotPublished(t *testing.T) {
	columns := []Column{{Name: "text", Type: String}}
	// Two batches of this pass the row group limit, so the failure happens inside Write.
	row := []any{strings.Repeat("0123456789abcdef", batchBytes/16)}

	for _, rows := range []int{1, 2 * rowGroupLimit / batchBytes} {
		t.Run(fmt.Sprint(rows, " rows"), func(t *testing.T) {
			dir := t.TempDir()
			w, err := Create(open(t, dir), columns)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Abort()
			// Random text, so that compression does not keep the row group small.
			random := rand.NewChaCha8([32]byte{})
			content := make([]byte, batchBytes)
			// Nothing is written yet, so this only swaps the output.
			w.parquet.Reset(&brokenWriter{next: w.file})

			var writeErr error
			for range rows {
				random.Read(content)
				value := row[0]
				if rows > 1 {
					value = strings.ToValidUTF8(string(content), "?")
				}
				if writeErr = w.Write([]any{value}); writeErr != nil {
					break
				}
			}
			// One row stays in the batch, so its failure comes from Commit.
			if rows > 1 {
				if writeErr == nil {
					t.Fatal("Write to a broken file succeeded")
				}
				if err := w.Write(row); err == nil {
					t.Error("Write after a failed Write succeeded")
				}
			}
			if _, err := w.Commit(); err == nil {
				t.Error("Commit succeeded")
			}
			checkCounts(t, dir, 0, 0)
		})
	}
}

func TestFailedPublishLeavesNothing(t *testing.T) {
	dir := t.TempDir()
	w, err := Create(open(t, dir), []Column{{Name: "n", Type: Int64}})
	if err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(dir, "objects")
	if err := os.Chmod(objects, 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(objects, 0o755)

	if _, err := w.Commit(); err == nil {
		t.Skip("the objects directory is writable despite its mode")
	}
	checkCounts(t, dir, 0, 0)
}

func TestEmptyFile(t *testing.T) {
	s := open(t, t.TempDir())
	columns := []Column{{Name: "z", Type: Timestamp, Nullable: true}, {Name: "a", Type: String}}
	file, err := write(s, columns, nil)
	if err != nil {
		t.Fatal(err)
	}
	stored, _, err := openFile(s, file.Hash)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := readRows(stored, columns)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, field := range stored.Schema().Fields() {
		names = append(names, field.Name())
	}
	if len(rows) != 0 || file.Rows != 0 || stored.NumRows() != 0 || !slices.Equal(names, []string{"a", "z"}) {
		t.Errorf("rows %d, File.Rows %d, footer %d, columns %v", len(rows), file.Rows, stored.NumRows(), names)
	}
}

func TestColumnsRoundTrip(t *testing.T) {
	s := open(t, t.TempDir())
	var columns []Column
	for i, kind := range []Type{String, Int64, Float64, Bool, Timestamp, Bytes} {
		columns = append(columns, Column{fmt.Sprintf("c%d", i), kind, false}, Column{fmt.Sprintf("d%d", i), kind, true})
	}
	columns = append(columns, Column{"a", Int64, true}, Column{"A", String, true}, Column{"a\x00b", Bool, true})
	file, err := write(s, columns, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Columns(s, file.Hash)
	if err != nil {
		t.Fatal(err)
	}
	// Files keep their columns in name order.
	slices.SortFunc(columns, func(a, b Column) int { return strings.Compare(a.Name, b.Name) })
	if !slices.Equal(got, columns) {
		t.Fatalf("got %v, want %v", got, columns)
	}
}

func TestColumnsOfOtherFiles(t *testing.T) {
	s := open(t, t.TempDir())
	if _, err := Columns(s, strings.Repeat("0", 64)); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown file: got %v, want ErrNotFound", err)
	}
	w, err := s.Create()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	foreign := parquet.NewWriter(w, parquet.NewSchema("x", parquet.Group{"n": parquet.Int(32)}))
	if err := foreign.Close(); err != nil {
		t.Fatal(err)
	}
	object, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Columns(s, object.Hash); err == nil {
		t.Error("a type this package never writes was accepted")
	}
}
