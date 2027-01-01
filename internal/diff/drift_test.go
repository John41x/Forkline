package diff

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/table"
	"pgregory.net/rapid"
)

func drift(t fataler, e *Engine, before, after []catalog.Object) DriftResult {
	result, err := e.Drift(context.Background(), before, after)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func newEngine(t *testing.T) *Engine {
	return New(openStore(t, t.TempDir()), Config{SpillDir: t.TempDir()})
}

// reported lists what moved, as "column:kind".
func reported(result DriftResult) []string {
	found := []string{}
	for _, c := range result.Columns {
		for _, kind := range c.Drift {
			found = append(found, c.Name+":"+string(kind))
		}
	}
	return found
}

// source draws a value for one row; row numbers continue across files.
type source func(r *rand.Rand, row int) any

func typeOf(value any) table.Type {
	switch value.(type) {
	case string:
		return table.String
	case float64:
		return table.Float64
	case bool:
		return table.Bool
	case time.Time:
		return table.Timestamp
	}
	return table.Int64
}

// sample writes rows drawn from the sources as one file.
func sample(t fataler, e *Engine, seed uint64, from, rows int, sources ...source) catalog.Object {
	r := rand.New(rand.NewPCG(seed, uint64(from)))
	columns := make([]table.Column, len(sources))
	for i, next := range sources {
		value := next(rand.New(rand.NewPCG(0, 0)), 0)
		for value == nil { // a source of nulls still has a type
			value = next(r, 0)
		}
		columns[i] = table.Column{Name: string(rune('a' + i)), Type: typeOf(value), Nullable: true}
	}
	data := make([][]any, rows)
	for i := range data {
		for _, next := range sources {
			data[i] = append(data[i], next(r, from+i))
		}
	}
	return put(t, e.store, columns, data...)
}

func normal(mean, sd float64) source {
	return func(r *rand.Rand, _ int) any { return mean + sd*r.NormFloat64() }
}

func upTo(n int) source { return func(r *rand.Rand, _ int) any { return int64(r.IntN(n)) } }

func words(n int) source { return func(r *rand.Rand, _ int) any { return fmt.Sprint(r.IntN(n)) } }

func flags(share float64) source {
	return func(r *rand.Rand, _ int) any { return r.Float64() < share }
}

func nulls(share float64, of source) source {
	return func(r *rand.Rand, row int) any {
		value := of(r, row)
		if r.Float64() < share {
			return nil
		}
		return value
	}
}

func rowID(_ *rand.Rand, row int) any { return int64(row) }

func TestSameDistributionIsQuiet(t *testing.T) {
	e := newEngine(t)
	sources := []source{
		nulls(0.3, upTo(5)), normal(10, 3), words(1_000_000), words(40), flags(0.2), rowID,
	}
	sizes := [][2]int{{1, 1}, {3, 400}, {400, 3}, {20, 25}, {300, 300}, {20_000, 100}, {100, 20_000}}
	for _, size := range sizes {
		for seed := range uint64(4) {
			before := sample(t, e, seed, 0, size[0], sources...)
			added := sample(t, e, seed+100, size[0], size[1], sources...)
			got := drift(t, e, []catalog.Object{before}, []catalog.Object{before, added})
			if found := reported(got); len(found) != 0 {
				t.Errorf("sizes %v, seed %d: reported %v", size, seed, found)
			}
		}
	}
}

func TestEachKindAlone(t *testing.T) {
	e := newEngine(t)
	for name, c := range map[string]struct {
		before, after source
		want          DriftKind
	}{
		"more nulls":      {nulls(0.05, normal(0, 1)), nulls(0.25, normal(0, 1)), DriftNulls},
		"fewer nulls":     {nulls(0.4, words(3)), words(3), DriftNulls},
		"nulls in times":  {now, nulls(0.3, now), DriftNulls},
		"fewer words":     {words(2000), words(30), DriftDistinct},
		"more words":      {words(10), words(1_000_000), DriftDistinct},
		"one carrier":     {words(8), words(1), DriftDistinct},
		"floats shifted":  {normal(0, 1), normal(1, 1), DriftDistribution},
		"wider spread":    {normal(0, 1), normal(0, 3), DriftDistribution},
		"integers moved":  {upTo(20), func(r *rand.Rand, _ int) any { return int64(r.IntN(20) + 8) }, DriftDistribution},
		"mostly true now": {flags(0.3), flags(0.7), DriftDistribution},
	} {
		before := sample(t, e, 1, 0, 3000, c.before)
		added := sample(t, e, 2, 3000, 600, c.after)
		got := drift(t, e, []catalog.Object{before}, []catalog.Object{before, added})
		if found, want := reported(got), []string{"a:" + string(c.want)}; !slices.Equal(found, want) {
			t.Errorf("%s: reported %v, want %v; %+v", name, found, want, got.Columns)
		}
	}
}

func TestOneRareNullInSmallLoad(t *testing.T) {
	before := ColumnStats{Rows: 10_000, Nulls: 100}
	if nullsMoved(before, ColumnStats{Rows: 3, Nulls: 1}) {
		t.Error("one null in three rows was reported, which 3% of such loads have")
	}
	if !nullsMoved(before, ColumnStats{Rows: 3, Nulls: 3}) {
		t.Error("nothing but nulls was not reported")
	}
}

func now(r *rand.Rand, _ int) any {
	return time.Unix(1_700_000_000+r.Int64N(1_000_000), 0).UTC()
}

func TestLargeBaselineDoesNotHideNewLoad(t *testing.T) {
	e := newEngine(t)
	before := []catalog.Object{sample(t, e, 1, 0, 30_000, normal(0, 1)), sample(t, e, 2, 30_000, 30_000, normal(0, 1))}
	after := append(slices.Clone(before), sample(t, e, 3, 60_000, 300, normal(2, 1)))
	got := drift(t, e, before, after)
	if got.RowsBefore != 60_000 || got.RowsNew != 300 || got.Columns[0].New.Rows != 300 {
		t.Errorf("%d rows before, %d new", got.RowsBefore, got.RowsNew)
	}
	if found := reported(got); !slices.Equal(found, []string{"a:distribution"}) {
		t.Errorf("reported %v", found)
	}
}

func TestIDsAreNotDrift(t *testing.T) {
	e := newEngine(t)
	name := func(_ *rand.Rand, row int) any { return fmt.Sprint("S", row) }
	// The noise keeps files with the same IDs apart.
	load := func(seed uint64, from, rows int) catalog.Object {
		return sample(t, e, seed, from, rows, rowID, name, normal(0, 1))
	}
	t.Run("new IDs", func(t *testing.T) {
		before := load(1, 0, 5000)
		got := drift(t, e, []catalog.Object{before}, []catalog.Object{before, load(2, 5000, 500)})
		id := got.Columns[0]
		if len(reported(got)) != 0 || id.Gap != nil || len(id.New.Quantiles) != 3 {
			t.Errorf("reported %v, ID column %+v", reported(got), id)
		}
	})
	t.Run("same IDs in every load", func(t *testing.T) {
		for _, rows := range []int{20, 100, 2000} {
			var before []catalog.Object
			for seed := range uint64(5) {
				before = append(before, load(seed, 0, rows))
			}
			got := drift(t, e, before, append(slices.Clone(before), load(9, 0, rows)))
			if found := reported(got); len(found) != 0 {
				t.Errorf("%d rows a load: reported %v", rows, found)
			}
		}
	})
}

// exactPresent is the probability that a value in f of n rows is among k of them.
func exactPresent(n, f, k int64) float64 {
	if n-f < k {
		return 1
	}
	miss := new(big.Rat).SetFrac(new(big.Int).Binomial(n-f, k), new(big.Int).Binomial(n, k))
	share, _ := miss.Sub(big.NewRat(1, 1), miss).Float64()
	return share
}

func TestPresent(t *testing.T) {
	near := func(got, want float64, n, f, k int64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9+1e-4*want {
			t.Errorf("n %d, f %d, k %d: %v, want %v", n, f, k, got, want)
		}
	}
	for _, c := range [][3]int64{{1, 1, 1}, {10, 3, 4}, {10, 8, 3}, {60, 25, 30}, {2000, 300, 400}, {3000, 1000, 900}} {
		near(present(c[0], c[1], c[2]), exactPresent(c[0], c[1], c[2]), c[0], c[1], c[2])
	}
	const n = 10_000_000
	for _, k := range []int64{1, 20, 1000, n / 10} {
		near(present(n, 1, k), float64(k)/n, n, 1, k)
		near(present(n, k, 1), float64(k)/n, n, k, 1)
	}
	// Both large, so that no short cut applies: multiply the factors one by one.
	for _, c := range [][2]int64{{257, 257}, {300, 100_000}, {5000, 5000}} {
		sum := 0.0
		for j := range c[0] {
			sum += math.Log1p(-float64(c[1]) / float64(n-j))
		}
		near(present(n, c[0], c[1]), -math.Expm1(sum), n, c[0], c[1])
	}
}

// modelStats works out one side of a column from its values, nil for null.
func modelStats(values []any, sampleRows int64) (stats ColumnStats, sorted []any) {
	stats = ColumnStats{Rows: int64(len(values)), Quantiles: []string{}}
	counts := map[any]int64{}
	for _, v := range values {
		if v == nil {
			stats.Nulls++
			continue
		}
		counts[v]++
		sorted = append(sorted, v)
	}
	slices.SortFunc(sorted, func(a, b any) int { return int(number(a) - number(b)) })
	n := int64(len(sorted))
	if sampleRows > 0 {
		for _, f := range counts {
			stats.Distinct += exactPresent(n, f, sampleRows)
		}
	}
	if n == 0 {
		return stats, sorted
	}
	switch sorted[0].(type) {
	case bool:
		share := float64(counts[true]) / float64(n)
		stats.TrueShare = &share
	case int64, float64:
		for _, percent := range []int64{5, 50, 95} {
			stats.Quantiles = append(stats.Quantiles, textOf(sorted[(n*percent+99)/100-1]))
		}
	}
	return stats, sorted
}

// number orders the drawn values, which are the digits 0 to 2 in any type.
func number(v any) float64 {
	switch v := v.(type) {
	case int64:
		return float64(v)
	case float64:
		return v
	case bool:
		if v {
			return 1
		}
		return 0
	}
	return float64(v.(string)[0])
}

func shareUpTo(sorted []any, limit float64) float64 {
	n := 0
	for _, v := range sorted {
		if number(v) <= limit {
			n++
		}
	}
	return float64(n) / float64(len(sorted))
}

func TestDriftMatchesModel(t *testing.T) {
	e := newEngine(t)
	rapid.Check(t, func(t *rapid.T) {
		stored := func(files []drawnFile) (map[string]drawnFile, []catalog.Object) {
			byHash, objects := map[string]drawnFile{}, []catalog.Object{}
			for _, file := range files {
				object := put(t, e.store, file.columns, file.rows...)
				byHash[object.Hash] = file
				objects = append(objects, object) // equal files must count once
			}
			return byHash, objects
		}
		common := drawVersion(t, "common")
		oldFiles, before := stored(append(drawVersion(t, "before"), common...))
		afterFiles, after := stored(append(drawVersion(t, "after"), common...))
		got := drift(t, e, before, after)

		values := [2]map[column][]any{{}, {}}
		var rows [2]int64
		for side, files := range []map[string]drawnFile{oldFiles, afterFiles} {
			for hash, file := range files {
				if _, shared := oldFiles[hash]; side == 1 && shared {
					continue
				}
				rows[side] += int64(len(file.rows))
				for i, c := range file.columns {
					key := column{c.Name, c.Type}
					list := values[side][key]
					if list == nil {
						list = []any{}
					}
					for _, row := range file.rows {
						list = append(list, row[i])
					}
					values[side][key] = list
				}
			}
		}
		if got.RowsBefore != rows[0] || got.RowsNew != rows[1] {
			t.Fatalf("%d and %d rows, want %v", got.RowsBefore, got.RowsNew, rows)
		}
		if rows[0] == 0 || rows[1] == 0 {
			if len(got.Columns)+len(got.Unmatched) != 0 {
				t.Fatalf("empty side: %+v", got)
			}
			return
		}
		all := map[column]bool{}
		for _, side := range values {
			for c := range side {
				all[c] = true
			}
		}
		columns, unmatched := []ColumnDrift{}, []UnmatchedType{}
		keys := make([]column, 0, len(all))
		for c := range all {
			keys = append(keys, c)
		}
		slices.SortFunc(keys, compareColumns)
		for _, c := range keys {
			old, current := values[0][c], values[1][c]
			if old == nil || current == nil {
				unmatched = append(unmatched, UnmatchedType{c.name, c.kind, old == nil})
				continue
			}
			want := ColumnDrift{Name: c.name, Type: c.kind}
			_, a := modelStats(old, 0)
			_, b := modelStats(current, 0)
			if m := int64(min(len(a), len(b))); m > 0 {
				want.SampleRows = min(m, max(20, m/10))
			}
			want.Before, _ = modelStats(old, want.SampleRows)
			want.New, _ = modelStats(current, want.SampleRows)
			unique := func(s []any) bool { return len(slices.Compact(slices.Clone(s)))*100 >= len(s)*99 }
			if c.kind != table.String && len(a) > 0 && len(b) > 0 && !(c.kind == table.Int64 && unique(a) && unique(b)) {
				gap := 0.0
				for limit := range 3 {
					gap = max(gap, math.Abs(shareUpTo(a, float64(limit))-shareUpTo(b, float64(limit))))
				}
				want.Gap = &gap
			}
			columns = append(columns, want)
		}
		if !reflect.DeepEqual(got.Unmatched, unmatched) || len(got.Columns) != len(columns) {
			t.Fatalf("unmatched %v and %d columns, want %v and %d", got.Unmatched, len(got.Columns), unmatched, len(columns))
		}
		for i, want := range columns {
			c := got.Columns[i]
			// Fractions are compared with a tolerance, everything else exactly.
			for _, pair := range [][2]*float64{{&c.Before.Distinct, &want.Before.Distinct}, {&c.New.Distinct, &want.New.Distinct}, {c.Gap, want.Gap}} {
				if pair[0] != nil && pair[1] != nil && math.Abs(*pair[0]-*pair[1]) < 1e-9 {
					*pair[0] = *pair[1]
				}
			}
			want.Drift = c.Drift
			if !reflect.DeepEqual(c, want) {
				text, _ := json.Marshal([]ColumnDrift{c, want})
				t.Fatalf("got and want: %s", text)
			}
		}
	})
}

func TestColumnsInSomeFiles(t *testing.T) {
	e := newEngine(t)
	odd := "z\x00\"'; DROP"
	narrow := ints("a")
	wide := append(ints("a"), table.Column{Name: odd, Type: table.String, Nullable: true})
	var with, without [][]any
	for i := range 100 {
		with = append(with, []any{int64(i % 4), "x"})
		without = append(without, []any{int64(i % 4)})
	}
	before := []catalog.Object{put(t, e.store, narrow, without...), put(t, e.store, wide, with...)}
	added := put(t, e.store, append(wide, table.Column{Name: "new", Type: table.Bool}),
		[]any{int64(1), "x", true}, []any{int64(2), "x", true})
	floats := put(t, e.store, []table.Column{{Name: "a", Type: table.Float64}}, []any{1.0})
	got := drift(t, e, before, append(slices.Clone(before), added, floats))
	want := []UnmatchedType{{"a", table.Float64, true}, {"new", table.Bool, true}}
	if !reflect.DeepEqual(got.Unmatched, want) {
		t.Errorf("unmatched %v, want %v", got.Unmatched, want)
	}
	// The files without the column add neither rows nor nulls.
	if c := got.Columns[1]; c.Name != odd || c.Before.Rows != 100 || c.Before.Nulls != 0 || c.New.Rows != 2 {
		t.Errorf("column %+v", c)
	}
	if c := got.Columns[0]; c.Before.Rows != 200 || c.New.Rows != 2 {
		t.Errorf("column %+v", c)
	}
}

func TestQuantilesKeepPrecision(t *testing.T) {
	e := newEngine(t)
	const big = int64(1<<53 + 1)
	before := put(t, e.store, ints("a"), []any{big}, []any{big}, []any{big + 2})
	added := put(t, e.store, ints("a"), []any{big + 4})
	c := drift(t, e, []catalog.Object{before}, []catalog.Object{before, added}).Columns[0]
	if want := []string{"9007199254740993", "9007199254740993", "9007199254740995"}; !slices.Equal(c.Before.Quantiles, want) {
		t.Errorf("quantiles %v, want %v", c.Before.Quantiles, want)
	}
}

func TestNothingToCompare(t *testing.T) {
	e := newEngine(t)
	// The files do not exist, so any attempt to read them would fail.
	gone := []catalog.Object{{Hash: strings.Repeat("0", 64), RowCount: 7}}
	for _, c := range []struct {
		before, after   []catalog.Object
		rows, rowsAdded int64
	}{{nil, nil, 0, 0}, {nil, gone, 0, 7}, {gone, nil, 7, 0}, {gone, gone, 7, 0}} {
		got := drift(t, e, c.before, c.after)
		want := DriftResult{c.rows, c.rowsAdded, []ColumnDrift{}, []UnmatchedType{}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}
	file := put(t, e.store, ints("a"), series(0, 10)...)
	got := drift(t, e, []catalog.Object{file, file}, []catalog.Object{file, put(t, e.store, ints("a"), []any{nil})})
	if got.RowsBefore != 10 || got.RowsNew != 1 {
		t.Errorf("%d and %d rows, want 10 and 1", got.RowsBefore, got.RowsNew)
	}
	// A browser must get lists, also for a column without values.
	text, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(text), `"drift":null`) || strings.Contains(string(text), `"quantiles":null`) {
		t.Errorf("null list in %s", text)
	}
}

func TestDriftLargerThanMemory(t *testing.T) {
	s := openStore(t, t.TempDir())
	spill := t.TempDir()
	e := New(s, Config{SpillDir: spill, MemoryLimit: "60MB"})
	long := func(_ *rand.Rand, row int) any { return fmt.Sprintf("%0200d", row) }
	before := sample(t, e, 1, 0, 200_000, long, rowID)
	added := sample(t, e, 2, 200_000, 200_000, long, rowID)
	got := drift(t, e, []catalog.Object{before}, []catalog.Object{before, added})
	if found := reported(got); len(found) != 0 {
		t.Errorf("reported %v", found)
	}
	checkEmpty(t, spill)
}

func TestDriftCancel(t *testing.T) {
	s := openStore(t, t.TempDir())
	spill := t.TempDir()
	e := New(s, Config{SpillDir: spill})
	before := []catalog.Object{put(t, s, ints("a"), series(0, 10)...)}
	after := append(slices.Clone(before), put(t, s, ints("a"), series(5, 15)...))
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	e.slot <- struct{}{} // A comparison is running.
	if _, err := e.Drift(cancelled, before, after); !errors.Is(err, context.Canceled) {
		t.Errorf("while waiting: got %v, want Canceled", err)
	}
	<-e.slot
	if _, err := e.Drift(cancelled, before, after); !errors.Is(err, context.Canceled) {
		t.Errorf("while checking: got %v, want Canceled", err)
	}
	limited, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	for range 2 {
		if _, err := e.Drift(limited, before, after); err != nil {
			t.Fatal(err)
		}
	}
	checkEmpty(t, spill)

	// Cancelled once DuckDB is at work, which its spill directory shows.
	long := put(t, s, ints("a"), series(0, 300_000)...)
	working, interrupt := context.WithCancel(context.Background())
	defer interrupt()
	go func() {
		for working.Err() == nil {
			if entries, _ := os.ReadDir(spill); len(entries) > 0 {
				interrupt()
			}
			time.Sleep(time.Millisecond)
		}
	}()
	if _, err := e.Drift(working, before, []catalog.Object{long}); !errors.Is(err, context.Canceled) {
		t.Errorf("while querying: got %v, want Canceled", err)
	}
	checkEmpty(t, spill)
}
