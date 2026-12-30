package diff

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
	"pgregory.net/rapid"
)

func openStore(t testing.TB, dir string) *store.Store {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type fataler interface{ Fatal(...any) }

func put(t fataler, s *store.Store, columns []table.Column, rows ...[]any) catalog.Object {
	w, err := table.Create(s, columns)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	for _, row := range rows {
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
	}
	file, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}
	return catalog.Object{Hash: file.Hash, SizeBytes: file.SizeBytes, RowCount: file.Rows}
}

func compare(t fataler, e *Engine, before, after []catalog.Object) Result {
	result, err := e.Compare(context.Background(), before, after)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func ints(name string) []table.Column {
	return []table.Column{{Name: name, Type: table.Int64, Nullable: true}}
}

func series(from, to int) [][]any {
	var rows [][]any
	for i := from; i < to; i++ {
		rows = append(rows, []any{int64(i)})
	}
	return rows
}

// checkCounts compares row counts only.
func checkCounts(t testing.TB, got Result, removed, added int64) {
	t.Helper()
	if got.RowsRemoved != removed || got.RowsAdded != added {
		t.Errorf("removed %d and added %d rows, want %d and %d", got.RowsRemoved, got.RowsAdded, removed, added)
	}
}

// Every layout shares "a", in two types, so that files of one version can disagree.
var layouts = [][]table.Column{
	{{Name: "a", Type: table.Int64, Nullable: true}, {Name: "b", Type: table.String, Nullable: true}},
	{{Name: "b", Type: table.String, Nullable: true}, {Name: "a", Type: table.Float64, Nullable: true}},
	{{Name: "a", Type: table.Int64, Nullable: true}},
	{{Name: "a", Type: table.Int64}, {Name: "A", Type: table.Bool, Nullable: true}},
}

type drawnFile struct {
	columns []table.Column
	rows    [][]any
}

func drawVersion(t *rapid.T, label string) []drawnFile {
	files := make([]drawnFile, rapid.IntRange(0, 4).Draw(t, label))
	for i := range files {
		files[i].columns = rapid.SampledFrom(layouts).Draw(t, "layout")
		for range rapid.IntRange(0, 6).Draw(t, "rows") {
			row := make([]any, len(files[i].columns))
			for j, c := range files[i].columns {
				// Few distinct values, so that rows repeat within and across files.
				n := rapid.IntRange(0, 2).Draw(t, "value")
				if n == 0 && c.Nullable {
					continue
				}
				row[j] = map[table.Type]any{
					table.Int64: int64(n), table.Float64: float64(n), table.String: fmt.Sprint(n), table.Bool: n == 1,
				}[c.Type]
			}
			files[i].rows = append(files[i].rows, row)
		}
	}
	return files
}

// bag counts rows by their non-null values and those values' types.
func bag(files map[string]drawnFile) map[string]int64 {
	counts := map[string]int64{}
	for _, file := range files {
		for _, row := range file.rows {
			var parts []string
			for i, value := range row {
				if value != nil {
					parts = append(parts, fmt.Sprintf("%s=%T:%v", file.columns[i].Name, value, value))
				}
			}
			slices.Sort(parts)
			counts[strings.Join(parts, ",")]++
		}
	}
	return counts
}

func TestCompareMatchesModel(t *testing.T) {
	s := openStore(t, t.TempDir())
	e := New(s, Config{SpillDir: t.TempDir()})
	rapid.Check(t, func(t *rapid.T) {
		// A version is a set of files, so equal files count once.
		stored := func(files []drawnFile) (map[string]drawnFile, []catalog.Object) {
			byHash, objects := map[string]drawnFile{}, []catalog.Object{}
			for _, file := range files {
				object := put(t, s, file.columns, file.rows...)
				if _, ok := byHash[object.Hash]; !ok {
					objects = append(objects, object)
				}
				byHash[object.Hash] = file
			}
			return byHash, objects
		}
		common := drawVersion(t, "common")
		beforeFiles, before := stored(append(drawVersion(t, "before"), common...))
		afterFiles, after := stored(append(drawVersion(t, "after"), common...))

		var removed, added int64
		old, current := bag(beforeFiles), bag(afterFiles)
		for row, n := range old {
			removed += max(0, n-current[row])
		}
		for row, n := range current {
			added += max(0, n-old[row])
		}
		got := compare(t, e, before, after)
		if got.RowsRemoved != removed || got.RowsAdded != added {
			t.Fatalf("removed %d and added %d rows, want %d and %d", got.RowsRemoved, got.RowsAdded, removed, added)
		}

		// The other way round, everything swaps sides.
		back := compare(t, e, after, before)
		want := Result{
			Files:       FileCounts{got.Files.Shared, got.Files.Added, got.Files.Removed},
			Columns:     []ColumnChange{},
			RowsRemoved: got.RowsAdded, RowsAdded: got.RowsRemoved, Removed: got.Added, Added: got.Removed,
		}
		for _, c := range got.Columns {
			want.Columns = append(want.Columns, ColumnChange{c.Name, c.After, c.Before})
		}
		if !reflect.DeepEqual(back, want) {
			t.Fatalf("reversed: got %+v, want %+v", back, want)
		}
	})
}

func TestRowsMovedBetweenFiles(t *testing.T) {
	s := openStore(t, t.TempDir())
	e := New(s, Config{SpillDir: t.TempDir()})
	before := []catalog.Object{put(t, s, ints("a"), series(0, 10)...), put(t, s, ints("a"), series(10, 30)...)}
	after := []catalog.Object{put(t, s, ints("a"), series(0, 25)...), put(t, s, ints("a"), series(25, 30)...)}
	got := compare(t, e, before, after)
	checkCounts(t, got, 0, 0)
	if got.Files != (FileCounts{0, 2, 2}) {
		t.Errorf("files %+v, want all of them changed", got.Files)
	}
}

// breakPages overwrites a file's rows and leaves its footer.
func breakPages(t *testing.T, s *store.Store, hash string) {
	t.Helper()
	path, err := s.Path(hash)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	copy(data[4:], bytes.Repeat([]byte{0xff}, 32))
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestSharedRowsAreNotRead(t *testing.T) {
	s := openStore(t, t.TempDir())
	e := New(s, Config{SpillDir: t.TempDir()})
	shared := put(t, s, ints("a"), series(0, 100)...)
	x, y := put(t, s, ints("a"), series(100, 110)...), put(t, s, ints("a"), series(105, 110)...)
	breakPages(t, s, shared.Hash)
	// The damage must be of a kind that a reader notices.
	if _, err := e.Compare(context.Background(), []catalog.Object{shared}, []catalog.Object{x}); err == nil {
		t.Fatal("reading the damaged file did not fail")
	}
	got := compare(t, e, []catalog.Object{shared, x}, []catalog.Object{y, shared})
	checkCounts(t, got, 5, 0)
	checkCounts(t, compare(t, e, []catalog.Object{shared}, []catalog.Object{shared, x}), 0, 10)
}

func TestTypesAndPrecision(t *testing.T) {
	s := openStore(t, t.TempDir())
	e := New(s, Config{SpillDir: t.TempDir()})
	whole := put(t, s, ints("a"), []any{int64(5)}, []any{int64(1 << 53)})
	float := put(t, s, []table.Column{{Name: "a", Type: table.Float64}}, []any{5.0}, []any{float64(1 << 53)})
	next := put(t, s, ints("a"), []any{int64(5)}, []any{int64(1<<53 + 1)})

	got := compare(t, e, []catalog.Object{whole}, []catalog.Object{float})
	checkCounts(t, got, 2, 2)
	want := []ColumnChange{{"a", []table.Type{table.Int64}, []table.Type{table.Float64}}}
	if !reflect.DeepEqual(got.Columns, want) {
		t.Errorf("columns %v, want %v", got.Columns, want)
	}
	// Mixing both types in one version must not turn the integers into floats.
	checkCounts(t, compare(t, e, []catalog.Object{whole, float}, []catalog.Object{next, float}), 1, 1)
	got = compare(t, e, []catalog.Object{whole, float}, []catalog.Object{next})
	checkCounts(t, got, 3, 1)
	if text := got.Added[0][0].Text; text != "9007199254740993" {
		t.Errorf("shown as %s, which is rounded", text)
	}
}

func TestNewColumnInAddedFile(t *testing.T) {
	s := openStore(t, t.TempDir())
	e := New(s, Config{SpillDir: t.TempDir()})
	old := put(t, s, ints("a"), []any{int64(1)})
	wide := put(t, s, append(ints("a"), table.Column{Name: "b", Type: table.Bool}), []any{int64(2), true})
	got := compare(t, e, []catalog.Object{old}, []catalog.Object{old, wide})
	// "a" is in the shared file, so only "b" is new.
	want := []ColumnChange{{"b", []table.Type{}, []table.Type{table.Bool}}}
	if !reflect.DeepEqual(got.Columns, want) {
		t.Errorf("columns %v, want %v", got.Columns, want)
	}
	if want := []Row{{{"a", "2", false}, {"b", "true", false}}}; !reflect.DeepEqual(got.Added, want) {
		t.Errorf("added %v, want %v", got.Added, want)
	}
}

func TestAwkwardNames(t *testing.T) {
	dir := filepath.Join(t.TempDir(), `we[ird]*x=1'q`)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	s := openStore(t, dir)
	e := New(s, Config{SpillDir: filepath.Join(dir, "tmp")})
	columns := []table.Column{
		{Name: "a", Type: table.Int64}, {Name: "A", Type: table.Int64}, {Name: "z\x00\"'", Type: table.String},
		{Name: "filename", Type: table.String}, {Name: "at", Type: table.Timestamp},
	}
	at := time.Date(2026, 3, 4, 5, 6, 7, 891000, time.FixedZone("", 3600))
	row := func(a, A int64) []any { return []any{a, A, "x\x00y", "f", at} }
	// Two files in each version, so that columns are also matched across files.
	before := []catalog.Object{put(t, s, columns, row(1, 2)), put(t, s, columns, row(3, 4), row(3, 4))}
	after := []catalog.Object{put(t, s, columns, row(2, 1)), put(t, s, columns, row(3, 4))}
	got := compare(t, e, before, after)
	checkCounts(t, got, 2, 1)
	want := []Row{{
		{"A", "1", false}, {"a", "2", false}, {"at", "2026-03-04T04:06:07.000891Z", false},
		{"filename", "f", false}, {"z\x00\"'", "x\x00y", false},
	}}
	if !reflect.DeepEqual(got.Added, want) {
		t.Errorf("added %v, want %v", got.Added, want)
	}
}

func TestSamples(t *testing.T) {
	s := openStore(t, t.TempDir())
	e := New(s, Config{SpillDir: t.TempDir()})
	before := []catalog.Object{put(t, s, ints("a"), series(0, 100)...)}
	after := []catalog.Object{put(t, s, ints("a"), series(50, 60)...)}
	got := compare(t, e, before, after)
	checkCounts(t, got, 90, 0)
	if len(got.Removed) != shownRows || got.Removed[19][0].Text != "19" || got.Added == nil {
		t.Errorf("removed sample %v, added %v; want 0 to 19 and an empty list", got.Removed, got.Added)
	}

	// Without a second side, the rows come from the first files that have enough.
	small := []catalog.Object{put(t, s, ints("a"), series(0, 15)...), put(t, s, ints("a"), series(15, 30)...)}
	if got := compare(t, e, nil, small); len(got.Added) != shownRows || got.RowsAdded != 30 {
		t.Errorf("%d rows shown of %d, want %d of 30", len(got.Added), got.RowsAdded, shownRows)
	}

	same := compare(t, e, before, before)
	if same.Columns == nil || same.Removed == nil || same.Added == nil || same.Files.Shared != 1 {
		t.Errorf("without changes: %+v, want empty lists", same)
	}
}

func TestLongValuesAreCut(t *testing.T) {
	long := strings.Repeat("é", 150) // 300 bytes; "x" puts the limit inside a character
	if got, cut := shorten("x" + long); !cut || got != "x"+strings.Repeat("é", 99) {
		t.Errorf("cut %v to %d bytes", cut, len(got))
	}
	if got, cut := shorten(long[:shownBytes]); cut || len(got) != shownBytes {
		t.Error("a value at the limit was cut")
	}
}

func checkEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("%d entries left in the spill directory", len(entries))
	}
}

func TestLargerThanMemory(t *testing.T) {
	s := openStore(t, t.TempDir())
	spill := t.TempDir()
	e := New(s, Config{SpillDir: spill, MemoryLimit: "60MB"})
	columns := append(ints("a"), table.Column{Name: "s", Type: table.String})
	version := func(from, to int) []catalog.Object {
		rows := series(from, to)
		for i := range rows {
			rows[i] = append(rows[i], fmt.Sprintf("%0100d", i))
		}
		return []catalog.Object{put(t, s, columns, rows...)}
	}
	// Rows differ in "s" where "a" is the same, so nothing cancels out: 400,000 distinct rows.
	got := compare(t, e, version(0, 200_000), version(1, 200_001))
	checkCounts(t, got, 200_000, 200_000)
	checkEmpty(t, spill)
}

func TestCancel(t *testing.T) {
	s := openStore(t, t.TempDir())
	spill := t.TempDir()
	e := New(s, Config{SpillDir: spill})
	before, after := []catalog.Object{put(t, s, ints("a"), series(0, 10)...)}, []catalog.Object{put(t, s, ints("a"), series(5, 15)...)}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	e.slot <- struct{}{} // Another comparison is running.
	if _, err := e.Compare(cancelled, before, after); !errors.Is(err, context.Canceled) {
		t.Errorf("while waiting: got %v, want Canceled", err)
	}
	<-e.slot
	if _, err := e.Compare(cancelled, before, after); !errors.Is(err, context.Canceled) {
		t.Errorf("while comparing: got %v, want Canceled", err)
	}
	// None may keep the slot, not even a comparison that succeeds.
	limited, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	for range 2 {
		got, err := e.Compare(limited, before, after)
		if err != nil {
			t.Fatal(err)
		}
		checkCounts(t, got, 5, 5)
	}
	checkEmpty(t, spill)
}

func TestCancelStopsQuery(t *testing.T) {
	e := New(openStore(t, t.TempDir()), Config{SpillDir: t.TempDir()})
	session, err := e.newSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	// It would run for hours, so returning at all shows that it was stopped.
	if err := session.exec(ctx, "SELECT sum(a.range * b.range) FROM range(10000000) a, range(10000000) b"); err == nil {
		t.Error("the query finished")
	}
}

func TestMissingFile(t *testing.T) {
	e := New(openStore(t, t.TempDir()), Config{SpillDir: t.TempDir()})
	missing := []catalog.Object{{Hash: strings.Repeat("0", 64), RowCount: 1}}
	if _, err := e.Compare(context.Background(), nil, missing); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}
