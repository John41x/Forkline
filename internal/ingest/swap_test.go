package ingest

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/quarantine"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/synth"
	"github.com/parquet-go/parquet-go"
	"pgregory.net/rapid"
)

func compiled(t testing.TB, id int64, ct contract.Contract) *Contract {
	t.Helper()
	c, err := NewContract(catalog.ContractVersion{ID: id, Contract: ct})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// fixed is a contract that never changes.
func fixed(t testing.TB, ct contract.Contract) func() *Contract {
	t.Helper()
	c := compiled(t, 1, ct)
	return func() *Contract { return c }
}

func parsed(t testing.TB, data string) contract.Contract {
	t.Helper()
	ct, err := contract.Parse([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return ct
}

// inBatchOrder gives the picked contract for each batch, and counts the calls.
func inBatchOrder(picks []*Contract, calls *int) func() *Contract {
	return func() *Contract {
		c := picks[min(*calls, len(picks)-1)]
		*calls++
		return c
	}
}

// columnsAndValues reads the column names of a file and its values of column "a".
func columnsAndValues(t interface{ Fatalf(string, ...any) }, st *store.Store, hash string) ([]string, []int64) {
	path, err := st.Path(hash)
	if err != nil {
		t.Fatalf("%v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("%v", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("%v", err)
	}
	file, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		t.Fatalf("%v", err)
	}
	var names []string
	for _, field := range file.Schema().Fields() {
		names = append(names, field.Name())
	}
	rows, err := parquet.Read[struct {
		A int64 `parquet:"a"`
	}](f, info.Size())
	if err != nil {
		t.Fatalf("%v", err)
	}
	var values []int64
	for _, row := range rows {
		values = append(values, row.A)
	}
	return names, values
}

// However the contract changes while a run goes, each record is in exactly one file, was
// checked against the contract of its batch, and the uses say which that was.
func TestRunSwapsContracts(t *testing.T) {
	t.Parallel()
	contracts := []contract.Contract{
		parsed(t, `{"columns":[{"name":"a","type":"int64"}]}`),
		// The same rows, but any bad one is a breach.
		parsed(t, `{"columns":[{"name":"a","type":"int64"}],"quarantine_limit":0}`),
		// Adds a column.
		parsed(t, `{"columns":[{"name":"a","type":"int64"},{"name":"b","type":"string","nullable":true}]}`),
		parsed(t, `{"columns":[{"name":"a","type":"int64","max":20},{"name":"b","type":"string"}]}`),
		// The same rows, but never a breach.
		parsed(t, `{"columns":[{"name":"a","type":"int64","max":20},{"name":"b","type":"string"}],"quarantine_limit":1}`),
	}
	st, dir := openStore(t)
	rapid.Check(t, func(rt *rapid.T) {
		size := rapid.IntRange(4, 12).Draw(rt, "batch records")
		n := rapid.IntRange(0, 50).Draw(rt, "records")
		var data [][]byte
		for i := range n {
			if i%3 == 0 {
				data = append(data, fmt.Appendf(nil, `{"a":%d,"b":"x"}`, i))
			} else {
				data = append(data, fmt.Appendf(nil, `{"a":%d}`, i))
			}
		}
		batches := (n + size - 1) / size
		var picks []*Contract
		var picked []int
		for range batches {
			k := rapid.IntRange(0, len(contracts)-1).Draw(rt, "contract")
			picked = append(picked, k)
			picks = append(picks, compiled(t, int64(k+1), contracts[k]))
		}
		if batches == 0 {
			picks = []*Contract{compiled(t, 1, contracts[0])}
		}

		// What checking each batch on its own says should happen.
		uses := []catalog.ContractUse{}
		var valid [][]int64
		var columns [][]string
		var bad []int64
		for batch, k := range picked {
			validator, err := contracts[k].Validator()
			if err != nil {
				rt.Fatal(err)
			}
			first := batch * size
			var values []int64
			var counts catalog.Counts
			for i := first; i < min(first+size, n); i++ {
				counts.Read++
				if _, violations := validator.Validate(data[i]); violations != nil {
					counts.Quarantined++
					bad = append(bad, int64(i))
					continue
				}
				counts.Valid++
				values = append(values, int64(i))
			}
			if values != nil {
				valid = append(valid, values)
				var names []string
				for _, c := range contracts[k].Columns {
					names = append(names, c.Name)
				}
				columns = append(columns, names)
			}
			if len(uses) == 0 || uses[len(uses)-1].ContractID != int64(k+1) {
				uses = append(uses, catalog.ContractUse{ContractID: int64(k + 1), FirstBatch: batch, FirstRecord: int64(first)})
			}
			use := &uses[len(uses)-1]
			use.Read += counts.Read
			use.Valid += counts.Valid
			use.Quarantined += counts.Quarantined
			// Which violation is named has a test of its own.
			if use.Breach == nil && tooMany(counts, contracts[k].BreachLimit()) {
				use.Breach = &catalog.Breach{Batch: batch, FirstRecord: int64(first), Read: counts.Read, Quarantined: counts.Quarantined}
			}
		}

		var first Result
		for _, workers := range []int{1, 8} {
			calls := 0
			var last []catalog.ContractUse
			result, err := Run(context.Background(), &sliceSource{records: data}, inBatchOrder(picks, &calls), st,
				Config{Workers: workers, BatchRecords: size}, func(_ catalog.Counts, got []catalog.ContractUse) { last = got })
			if err != nil {
				rt.Fatal(err)
			}
			if calls != batches {
				rt.Fatalf("contract asked for %d times for %d batches", calls, batches)
			}
			if n > 0 && !reflect.DeepEqual(last, result.Contracts) {
				rt.Fatalf("last progress %+v, result %+v", last, result.Contracts)
			}
			if workers == 1 {
				first = result
				continue
			}
			if !reflect.DeepEqual(result, first) {
				rt.Fatalf("8 workers gave %+v, 1 gave %+v", result, first)
			}
		}

		got := slices.Clone(first.Contracts)
		for i := range got {
			if b := got[i].Breach; b != nil {
				got[i].Breach = &catalog.Breach{Batch: b.Batch, FirstRecord: b.FirstRecord, Read: b.Read, Quarantined: b.Quarantined}
			}
		}
		if !reflect.DeepEqual(got, uses) {
			rt.Fatalf("uses %+v, want %+v", got, uses)
		}
		if len(first.Files) != len(valid) {
			rt.Fatalf("%d files, want %d", len(first.Files), len(valid))
		}
		for i, file := range first.Files {
			names, values := columnsAndValues(rt, st, file.Hash)
			if !slices.Equal(names, columns[i]) || !slices.Equal(values, valid[i]) {
				rt.Fatalf("file %d holds %v of %v, want %v of %v", i, values, names, valid[i], columns[i])
			}
		}
		var positions []int64
		for _, file := range first.Quarantined {
			for r, err := range quarantine.Read(st, file.Hash) {
				if err != nil {
					rt.Fatal(err)
				}
				if string(r.Data) != string(data[r.Position]) {
					rt.Fatalf("record %d quarantined as %q", r.Position, r.Data)
				}
				positions = append(positions, r.Position)
			}
		}
		if !slices.Equal(positions, bad) {
			rt.Fatalf("quarantined %v, want %v", positions, bad)
		}
	})
	checkNoTemp(t, dir)
}

func TestRunReportsBreaches(t *testing.T) {
	t.Parallel()
	ct := parsed(t, `{"columns":[{"name":"a","type":"int64","min":0},{"name":"b","type":"int64","min":0}]}`)
	const good, badA, badB, textA = `{"a":1,"b":1}`, `{"a":-1,"b":1}`, `{"a":1,"b":-1}`, `{"a":"x","b":1}`
	var data [][]byte
	// batch adds 20 records, the first of them the bad ones.
	batch := func(bad ...string) {
		for i := range 20 {
			record := good
			if i < len(bad) {
				record = bad[i]
			}
			data = append(data, []byte(record))
		}
	}
	times := func(n int, record string) []string { return slices.Repeat([]string{record}, n) }
	batch()
	batch(badB)
	// As many of each column: the smaller one is named, although the other came first.
	batch(append(times(4, badB), times(4, badA)...)...)
	batch(times(20, badB)...) // the first breach is the one kept
	batch()                   // the second contract from here
	batch(append(times(10, badB), times(3, badA)...)...)
	batch() // the third
	// As many of each rule in one column.
	batch(append(times(5, textA), times(5, badA)...)...)

	one, two, three := compiled(t, 1, ct), compiled(t, 2, ct), compiled(t, 3, ct)
	picks := []*Contract{one, one, one, one, two, two, three, three}
	for _, workers := range []int{1, 8} {
		st, _ := openStore(t)
		calls := 0
		var seen []*catalog.Breach
		result, err := Run(context.Background(), &sliceSource{records: data}, inBatchOrder(picks, &calls), st,
			Config{Workers: workers, BatchRecords: 20}, func(_ catalog.Counts, uses []catalog.ContractUse) {
				seen = append(seen, uses[0].Breach)
			})
		if err != nil {
			t.Fatal(err)
		}
		breach := func(batch int, quarantined int64, column string, rule contract.Rule) *catalog.Breach {
			return &catalog.Breach{
				Batch: batch, FirstRecord: int64(20 * batch), Read: 20, Quarantined: quarantined,
				Violation: contract.Violation{Column: column, Rule: rule},
			}
		}
		want := []*catalog.Breach{
			breach(2, 8, "a", contract.OutOfRange),
			breach(5, 13, "b", contract.OutOfRange),
			breach(7, 10, "a", contract.OutOfRange),
		}
		if len(result.Contracts) != len(want) {
			t.Fatalf("uses %+v", result.Contracts)
		}
		for i, use := range result.Contracts {
			if !reflect.DeepEqual(use.Breach, want[i]) {
				t.Errorf("%d workers: use %d breached as %+v, want %+v", workers, i, use.Breach, want[i])
			}
		}
		// Not there before its batch, and the same from then on.
		if seen[1] != nil || !reflect.DeepEqual(seen[2], want[0]) || !reflect.DeepEqual(seen[len(seen)-1], want[0]) {
			t.Errorf("progress showed %+v", seen)
		}
	}
}

// The limit swaps with the contract: the same batch is fine before and a breach after.
func TestRunSwapsQuarantineLimit(t *testing.T) {
	t.Parallel()
	limited := func(id int64, limit string) *Contract {
		return compiled(t, id, parsed(t, `{"columns":[{"name":"a","type":"int64","min":0}],"quarantine_limit":`+limit+`}`))
	}
	loose, strict, none := limited(1, "0.5"), limited(2, "0.05"), limited(3, "0")
	batch := slices.Concat(slices.Repeat([][]byte{[]byte(`{"a":-1}`)}, 5), slices.Repeat([][]byte{[]byte(`{"a":1}`)}, 15))
	good := slices.Repeat([][]byte{[]byte(`{"a":1}`)}, 20)
	// The last batch has nothing bad, which no limit makes a breach.
	data := slices.Concat(batch, batch, batch, batch, good)

	st, _ := openStore(t)
	calls := 0
	result, err := Run(context.Background(), &sliceSource{records: data},
		inBatchOrder([]*Contract{loose, loose, strict, strict, none}, &calls), st, Config{BatchRecords: 20}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Contracts) != 3 {
		t.Fatalf("uses %+v", result.Contracts)
	}
	want := &catalog.Breach{
		Batch: 2, FirstRecord: 40, Read: 20, Quarantined: 5,
		Violation: contract.Violation{Column: "a", Rule: contract.OutOfRange},
	}
	for i, breach := range []*catalog.Breach{nil, want, nil} {
		if got := result.Contracts[i].Breach; !reflect.DeepEqual(got, breach) {
			t.Errorf("use %d breached as %+v, want %+v", i, got, breach)
		}
	}
}

func TestRunNoBreachAtFivePercent(t *testing.T) {
	t.Parallel()
	st, _ := openStore(t)
	all, _ := generate(t, 11, 0.05, 2000)
	result, err := Run(context.Background(), &sliceSource{records: all}, fixed(t, synth.Contract()), st, Config{BatchRecords: 200}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Quarantined == nil || len(result.Contracts) != 1 || result.Contracts[0].Breach != nil {
		t.Errorf("counts %+v, uses %+v", result.Counts, result.Contracts)
	}
}

func TestRunWithoutRecordsUsesNoContract(t *testing.T) {
	t.Parallel()
	st, _ := openStore(t)
	result, err := Run(context.Background(), &sliceSource{}, fixed(t, synth.Contract()), st, Config{}, nil)
	if err != nil || result.Contracts == nil || len(result.Contracts) != 0 {
		t.Errorf("uses %#v, err = %v", result.Contracts, err)
	}
}

func TestTooMany(t *testing.T) {
	t.Parallel()
	const usual = contract.DefaultQuarantineLimit
	for _, test := range []struct {
		quarantined, read int64
		limit             float64
		want              bool
	}{
		{0, 0, usual, false},
		{1, 1, usual, false},
		{1, 5, usual, false},
		{5, 5, usual, true},
		{2000, 20_000, usual, false},
		{2200, 20_000, usual, true},
		{1000, 20_000, usual, false},
		{1000, 20_000, 0.01, true},
		{2200, 20_000, 0.5, false},
		{12_000, 20_000, 0.5, true},
		{0, 0, 0, false},
		{1, 1, 0, true},
		{1, 20_000, 0, true},
		{1, 1, 1, false},
		{20_000, 20_000, 1, false},
	} {
		got := tooMany(catalog.Counts{Read: test.read, Quarantined: test.quarantined, Valid: test.read - test.quarantined}, test.limit)
		if got != test.want {
			t.Errorf("%d of %d at %g: %v, want %v", test.quarantined, test.read, test.limit, got, test.want)
		}
	}
	// Rounding must not make a breach of a batch without a bad record, whatever its size.
	for read := range int64(100_000) {
		for _, limit := range []float64{0, 1e-300} {
			if tooMany(catalog.Counts{Read: read, Valid: read}, limit) {
				t.Fatalf("0 of %d at %g is a breach", read, limit)
			}
		}
	}
}
