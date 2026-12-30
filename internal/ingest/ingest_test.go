package ingest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/quarantine"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/synth"
	"github.com/parquet-go/parquet-go"
	"pgregory.net/rapid"
)

// sliceSource hands out records, calling before ahead of each one.
type sliceSource struct {
	records [][]byte
	before  func(i int) error
	read    atomic.Int64
}

func (s *sliceSource) Next(context.Context) ([]byte, error) {
	i := int(s.read.Load())
	if s.before != nil {
		if err := s.before(i); err != nil {
			return nil, err
		}
	}
	if i >= len(s.records) {
		return nil, io.EOF
	}
	s.read.Add(1)
	return s.records[i], nil
}

// generate returns n records and those among them that are valid.
func generate(t testing.TB, seed uint64, faultRate float64, n int) (all, valid [][]byte) {
	t.Helper()
	g, err := synth.New(synth.Config{Seed: seed, FaultRate: faultRate})
	if err != nil {
		t.Fatal(err)
	}
	for range n {
		r := g.Next()
		all = append(all, r.JSON)
		if r.Fault == nil {
			valid = append(valid, r.JSON)
		}
	}
	return all, valid
}

func openStore(t testing.TB) (*store.Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func checkNoTemp(t testing.TB, dir string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("tmp holds %d files, want none", len(entries))
	}
}

// eventually waits for ok, failing the test if it takes too long.
func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

// The row and record shapes of the synth contract.
type sourceRow struct {
	ShipmentID  string     `json:"shipment_id"`
	OrderID     int64      `json:"order_id"`
	Carrier     string     `json:"carrier"`
	Status      string     `json:"status"`
	Origin      string     `json:"origin"`
	Destination string     `json:"destination"`
	WeightKG    float64    `json:"weight_kg"`
	Pieces      int64      `json:"pieces"`
	Hazardous   bool       `json:"hazardous"`
	ShippedAt   time.Time  `json:"shipped_at"`
	DeliveredAt *time.Time `json:"delivered_at"`
}

type storedRow struct {
	ShipmentID  string  `parquet:"shipment_id"`
	OrderID     int64   `parquet:"order_id"`
	Carrier     string  `parquet:"carrier"`
	Status      string  `parquet:"status"`
	Origin      string  `parquet:"origin"`
	Destination string  `parquet:"destination"`
	WeightKG    float64 `parquet:"weight_kg"`
	Pieces      int64   `parquet:"pieces"`
	Hazardous   bool    `parquet:"hazardous"`
	ShippedAt   int64   `parquet:"shipped_at"`
	DeliveredAt *int64  `parquet:"delivered_at,optional"`
}

// input is a record and the violations it must be quarantined for, none if it is valid.
type input struct {
	data  []byte
	fault []contract.Violation
}

// mixed returns synth records with some that only raw bytes can express among them.
func mixed(t testing.TB, seed uint64, faultRate float64, n int) []input {
	t.Helper()
	g, err := synth.New(synth.Config{Seed: seed, FaultRate: faultRate})
	if err != nil {
		t.Fatal(err)
	}
	valid, err := synth.New(synth.Config{Seed: seed})
	if err != nil {
		t.Fatal(err)
	}
	malformed := []contract.Violation{{Rule: contract.Malformed}}
	var inputs []input
	for i := range n {
		r, whole := g.Next(), valid.Next().JSON
		in := input{data: r.JSON}
		if r.Fault != nil {
			in.fault = []contract.Violation{*r.Fault}
		}
		switch (uint64(i) + seed%11) % 11 {
		case 3:
			in = input{[]byte{0xff, 0xfe, 0x00}, malformed}
		case 5:
			in = input{[]byte("{\"shipment_id\":\"\xff\"}"), malformed}
		case 7:
			in = input{[]byte{}, malformed}
		case 9:
			data := append(slices.Clone(whole[:len(whole)-1]), `,"a\u0000b":1}`...)
			in = input{data, []contract.Violation{{Column: "a\x00b", Rule: contract.Unexpected}}}
		}
		inputs = append(inputs, in)
	}
	return inputs
}

func records(inputs []input) [][]byte {
	data := make([][]byte, len(inputs))
	for i, in := range inputs {
		data[i] = in.data
	}
	return data
}

// checkRun asserts that the files of a result hold every input exactly once, in order,
// as a row or as a quarantined record, and that the counts and reasons agree.
func checkRun(t interface {
	Helper()
	Fatalf(string, ...any)
}, st *store.Store, inputs []input, result Result, batchRecords int) {
	t.Helper()
	var rows []storedRow
	for _, file := range result.Files {
		path, err := st.Path(file.Hash)
		if err != nil {
			t.Fatalf("%v", err)
		}
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%v", err)
		}
		got, err := parquet.Read[storedRow](bytes.NewReader(content), int64(len(content)))
		if err != nil {
			t.Fatalf("%v", err)
		}
		if int64(len(got)) != file.Rows || file.Rows < 1 || file.Rows > int64(batchRecords) {
			t.Fatalf("a file has %d rows, said to be %d, with batches of %d", len(got), file.Rows, batchRecords)
		}
		rows = append(rows, got...)
	}
	var bad []quarantine.Record
	for _, file := range result.Quarantined {
		before := len(bad)
		for r, err := range quarantine.Read(st, file.Hash) {
			if err != nil {
				t.Fatalf("%v", err)
			}
			bad = append(bad, r)
		}
		if n := int64(len(bad) - before); n != file.Rows || n < 1 || n > int64(batchRecords) {
			t.Fatalf("a quarantine file has %d records, said to be %d", n, file.Rows)
		}
	}

	want := catalog.Counts{Read: int64(len(inputs)), Valid: int64(len(rows)), Quarantined: int64(len(bad))}
	if result.Counts != want || want.Read != want.Valid+want.Quarantined {
		t.Fatalf("counts %+v, files and source give %+v", result.Counts, want)
	}
	reasons := map[contract.Violation]int64{}
	for i, in := range inputs {
		if in.fault == nil {
			if len(rows) == 0 || !sameRow(in.data, rows[0]) {
				t.Fatalf("record %d is valid and is not the next row", i)
			}
			rows = rows[1:]
			continue
		}
		if len(bad) == 0 || bad[0].Position != int64(i) || !bytes.Equal(bad[0].Data, in.data) ||
			!slices.Equal(bad[0].Violations, in.fault) {
			t.Fatalf("record %d, %q with %v, is not the next quarantined one", i, in.data, in.fault)
		}
		bad = bad[1:]
		for _, v := range in.fault {
			reasons[v]++
		}
	}
	if result.Reasons == nil || len(result.Reasons) != len(reasons) {
		t.Fatalf("reasons %v, want %v", result.Reasons, reasons)
	}
	for i, r := range result.Reasons {
		if reasons[r.Violation] != r.Records {
			t.Fatalf("reason %+v, want %d records", r, reasons[r.Violation])
		}
		if i == 0 {
			continue
		}
		p := result.Reasons[i-1]
		if cmp.Or(cmp.Compare(r.Records, p.Records), cmp.Compare(p.Column, r.Column), cmp.Compare(p.Rule, r.Rule)) >= 0 {
			t.Fatalf("reasons out of order: %+v before %+v", p, r)
		}
	}
}

// sameRow reports whether the row holds the values of the record.
func sameRow(data []byte, got storedRow) bool {
	var r sourceRow
	if err := json.Unmarshal(data, &r); err != nil {
		return false
	}
	var delivered int64
	if got.DeliveredAt != nil {
		delivered = *got.DeliveredAt
	}
	if (r.DeliveredAt == nil) != (got.DeliveredAt == nil) || r.DeliveredAt != nil && r.DeliveredAt.UnixMicro() != delivered {
		return false
	}
	got.DeliveredAt = nil
	return got == storedRow{
		r.ShipmentID, r.OrderID, r.Carrier, r.Status, r.Origin, r.Destination,
		r.WeightKG, r.Pieces, r.Hazardous, r.ShippedAt.UnixMicro(), nil,
	}
}

// Every record ends up in exactly one place: valid + quarantined == ingested.
func TestRunKeepsEveryRecord(t *testing.T) {
	t.Parallel()
	st, dir := openStore(t)
	rapid.Check(t, func(rt *rapid.T) {
		// Batches are not tiny, as every file costs two disk syncs.
		cfg := Config{
			Workers:      rapid.IntRange(1, 6).Draw(rt, "workers"),
			BatchRecords: rapid.IntRange(8, 40).Draw(rt, "batch records"),
			BatchBytes:   rapid.IntRange(2_000, 10_000).Draw(rt, "batch bytes"),
		}
		rate := rapid.SampledFrom([]float64{0, 0.1, 0.9, 1}).Draw(rt, "fault rate")
		inputs := mixed(t, rapid.Uint64().Draw(rt, "seed"), rate, rapid.IntRange(0, 60).Draw(rt, "records"))

		var last catalog.Counts
		result, err := Run(context.Background(), &sliceSource{records: records(inputs)}, fixed(t, synth.Contract()), st, cfg, func(c catalog.Counts, _ []catalog.ContractUse) {
			if c.Read <= last.Read || c.Read != c.Valid+c.Quarantined {
				rt.Errorf("progress went from %+v to %+v", last, c)
			}
			last = c
		})
		if err != nil {
			rt.Fatal(err)
		}
		if result.Counts != last {
			rt.Fatalf("counts %+v, last progress %+v", result.Counts, last)
		}
		checkRun(rt, st, inputs, result, cfg.BatchRecords)
	})
	checkNoTemp(t, dir)
}

// The same, with batches large and many enough for workers to overtake each other.
func TestRunKeepsOrder(t *testing.T) {
	t.Parallel()
	st, _ := openStore(t)
	inputs := mixed(t, 3, 0.3, 1000)
	result, err := Run(context.Background(), &sliceSource{records: records(inputs)}, fixed(t, synth.Contract()), st, Config{Workers: 4, BatchRecords: 70}, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkRun(t, st, inputs, result, 70)
}

func TestRunReasonLimits(t *testing.T) {
	t.Parallel()
	_, valid := generate(t, 1, 0, 1)
	with := func(name string) []byte {
		quoted, err := json.Marshal(name)
		if err != nil {
			t.Fatal(err)
		}
		data := slices.Clone(valid[0][:len(valid[0])-1])
		return append(append(append(data, ','), quoted...), ":1}"...)
	}
	reasons := func(data [][]byte) []catalog.Reason {
		st, _ := openStore(t)
		result, err := Run(context.Background(), &sliceSource{records: data}, fixed(t, synth.Contract()), st, Config{Workers: 4, BatchRecords: 100}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return result.Reasons
	}
	unexpected := func(name string, records int64) catalog.Reason {
		return catalog.Reason{Violation: contract.Violation{Column: name, Rule: contract.Unexpected}, Records: records}
	}

	t.Run("long names", func(t *testing.T) {
		exact := strings.Repeat("a", 200)
		got := reasons([][]byte{
			with(exact), with(exact + "b"), with(exact + "c"),
			// The character that starts at byte 199 does not fit.
			with("x" + strings.Repeat("é", 150)),
		})
		want := []catalog.Reason{unexpected(exact, 3), unexpected("x"+strings.Repeat("é", 99), 1)}
		if !slices.Equal(got, want) {
			t.Errorf("reasons %v, want %v", got, want)
		}
	})

	t.Run("many pairs", func(t *testing.T) {
		var data [][]byte
		for i := range 1200 {
			data = append(data, with(fmt.Sprintf("extra-%04d", i)))
		}
		// A pair that is already kept still counts under its own name.
		data = append(data, with("extra-0000"))
		got := reasons(data)
		want := []catalog.Reason{unexpected("", 200), unexpected("extra-0000", 2)}
		for i := 1; i < 1000; i++ {
			want = append(want, unexpected(fmt.Sprintf("extra-%04d", i), 1))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%d reasons starting %v", len(got), got[:min(3, len(got))])
		}
	})
}

func TestRunBatchBytes(t *testing.T) {
	t.Parallel()
	st, _ := openStore(t)
	all, _ := generate(t, 1, 0, 10)
	rows := func(limit int) []int64 {
		result, err := Run(context.Background(), &sliceSource{records: all}, fixed(t, synth.Contract()), st, Config{BatchBytes: limit}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var rows []int64
		for _, file := range result.Files {
			rows = append(rows, file.Rows)
		}
		return rows
	}
	// Every record is over the limit, so each is a batch of its own.
	if got := rows(1); !slices.Equal(got, slices.Repeat([]int64{1}, 10)) {
		t.Errorf("rows per file %v, want ten of 1", got)
	}
	// A batch that exactly reaches the limit is not over it.
	two := len(all[0]) + len(all[1])
	if got := rows(two); got[0] != 2 {
		t.Errorf("first file has %d rows, want 2", got[0])
	}
	if got := rows(two - 1); got[0] != 1 {
		t.Errorf("first file has %d rows, want 1", got[0])
	}
}

func TestRunSameFilesWithAnyWorkers(t *testing.T) {
	t.Parallel()
	data := records(mixed(t, 2, 0.2, 1000))
	run := func(workers int) Result {
		st, _ := openStore(t)
		result, err := Run(context.Background(), &sliceSource{records: data}, fixed(t, synth.Contract()), st, Config{Workers: workers, BatchRecords: 40}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	one, eight := run(1), run(8)
	if len(one.Files) != 25 || len(one.Quarantined) != 25 {
		t.Fatalf("%d files and %d quarantine files, want 25 of each", len(one.Files), len(one.Quarantined))
	}
	if !slices.Equal(one.Files, eight.Files) || !slices.Equal(one.Quarantined, eight.Quarantined) {
		t.Error("the files of 1 and 8 workers differ")
	}
	if one.Counts != eight.Counts || !slices.Equal(one.Reasons, eight.Reasons) {
		t.Error("the counts or reasons of 1 and 8 workers differ")
	}
}

func TestRunBackpressure(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{1, 4} {
		st, _ := openStore(t)
		const perBatch = 10
		limit := int64((2*workers + 1) * perBatch)
		all, _ := generate(t, 4, 0, int(limit)*3)
		src := &sliceSource{records: all}
		release := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := Run(context.Background(), src, fixed(t, synth.Contract()), st,
				Config{Workers: workers, BatchRecords: perBatch}, func(catalog.Counts, []catalog.ContractUse) { <-release })
			done <- err
		}()
		eventually(t, "the reader to fill up", func() bool { return src.read.Load() >= limit })
		// Time for a reader that does not wait to run further.
		time.Sleep(100 * time.Millisecond)
		if got := src.read.Load(); got != limit {
			t.Errorf("%d workers: %d records read while held up, want %d", workers, got, limit)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := src.read.Load(); got != int64(len(all)) {
			t.Errorf("%d records read, want %d", got, len(all))
		}
	}
}

func TestRunStops(t *testing.T) {
	const perBatch = 5000
	// Half are faulty, so that both files of a batch are open when the run stops.
	all, _ := generate(t, 5, 0.5, 4*perBatch)
	broken := errors.New("broken source")
	reason := errors.New("operator said stop")

	for _, test := range []struct {
		name    string
		workers int
		stop    func(cancel context.CancelCauseFunc) error // returned by the source
		want    []error
	}{
		{"cancel", 1, func(cancel context.CancelCauseFunc) error { cancel(nil); return nil }, []error{context.Canceled}},
		{"cancel with cause", 3, func(cancel context.CancelCauseFunc) error { cancel(reason); return nil }, []error{context.Canceled, reason}},
		{"source error", 1, func(context.CancelCauseFunc) error { return broken }, []error{broken}},
		{"source error, many workers", 3, func(context.CancelCauseFunc) error { return broken }, []error{broken}},
	} {
		t.Run(test.name, func(t *testing.T) {
			st, dir := openStore(t)
			before := runtime.NumGoroutine()
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			src := &sliceSource{records: all, before: func(i int) error {
				if i != perBatch+1 {
					return nil
				}
				// Stop while a worker is part way through a file.
				eventually(t, "a temp file", func() bool {
					entries, err := os.ReadDir(filepath.Join(dir, "tmp"))
					return err == nil && len(entries) >= 2
				})
				return test.stop(cancel)
			}}
			result, err := Run(ctx, src, fixed(t, synth.Contract()), st, Config{Workers: test.workers, BatchRecords: perBatch}, nil)
			for _, want := range test.want {
				if !errors.Is(err, want) {
					t.Errorf("error %v, want %v", err, want)
				}
			}
			if result.Read != 0 || result.Files != nil || result.Quarantined != nil {
				t.Errorf("a failed run returned %+v", result)
			}
			checkNoTemp(t, dir)
			// The only worker was in its first batch, which it must drop, not finish.
			if test.workers == 1 {
				objects, err := os.ReadDir(filepath.Join(dir, "objects"))
				if err != nil || len(objects) != 0 {
					t.Errorf("%d files stored (%v), want none", len(objects), err)
				}
			}
			eventually(t, "the goroutines to end", func() bool { return runtime.NumGoroutine() <= before })
		})
	}
}

func TestRunCancelWhileReaderWaits(t *testing.T) {
	st, dir := openStore(t)
	before := runtime.NumGoroutine()
	all, _ := generate(t, 6, 0, 1000)
	src := &sliceSource{records: all}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := Run(ctx, src, fixed(t, synth.Contract()), st, Config{Workers: 1, BatchRecords: 10}, func(catalog.Counts, []catalog.ContractUse) {
		eventually(t, "the reader to fill up", func() bool { return src.read.Load() >= 30 })
		cancel()
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error %v, want context.Canceled", err)
	}
	checkNoTemp(t, dir)
	eventually(t, "the goroutines to end", func() bool { return runtime.NumGoroutine() <= before })
}

// A source that ignores the context is not read any further after a cancellation.
func TestRunCancelStopsReading(t *testing.T) {
	t.Parallel()
	st, _ := openStore(t)
	all, _ := generate(t, 9, 0, 100)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &sliceSource{records: all, before: func(i int) error {
		if i == 10 {
			cancel()
		}
		return nil
	}}
	if _, err := Run(ctx, src, fixed(t, synth.Contract()), st, Config{}, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("error %v, want context.Canceled", err)
	}
	if got := src.read.Load(); got != 11 {
		t.Errorf("%d records read, want 11", got)
	}
}

// A cancellation that arrives after the last batch must not give a success.
func TestRunCancelAtTheEnd(t *testing.T) {
	t.Parallel()
	st, _ := openStore(t)
	all, _ := generate(t, 7, 0, 10)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := Run(ctx, &sliceSource{records: all}, fixed(t, synth.Contract()), st, Config{Workers: 1}, func(catalog.Counts, []catalog.ContractUse) { cancel() })
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error %v, want context.Canceled", err)
	}
}

func BenchmarkRun(b *testing.B) {
	const n = 200_000
	all, _ := generate(b, 8, 0.01, n)
	st, _ := openStore(b)
	var size int64
	for _, record := range all {
		size += int64(len(record))
	}
	b.SetBytes(size)
	for b.Loop() {
		result, err := Run(context.Background(), &sliceSource{records: all}, fixed(b, synth.Contract()), st, Config{}, nil)
		if err != nil {
			b.Fatal(err)
		}
		if result.Read != n || len(result.Files) == 0 {
			b.Fatalf("unexpected result %+v", result.Counts)
		}
	}
	b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}
