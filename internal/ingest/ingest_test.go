package ingest

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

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

func TestRunCounts(t *testing.T) {
	st, dir := openStore(t)
	rapid.Check(t, func(rt *rapid.T) {
		n := rapid.IntRange(0, 100).Draw(rt, "records")
		cfg := Config{
			Workers:      rapid.IntRange(1, 6).Draw(rt, "workers"),
			BatchRecords: rapid.IntRange(1, 40).Draw(rt, "batch records"),
			BatchBytes:   rapid.IntRange(1, 8_000).Draw(rt, "batch bytes"),
		}
		rate := rapid.SampledFrom([]float64{0, 0.1, 0.9, 1}).Draw(rt, "fault rate")
		all, valid := generate(t, rapid.Uint64().Draw(rt, "seed"), rate, n)

		var last Counts
		result, err := Run(context.Background(), &sliceSource{records: all}, synth.Contract(), st, cfg, func(c Counts) {
			if c.Read <= last.Read || c.Read != c.Valid+c.Rejected {
				rt.Errorf("progress went from %+v to %+v", last, c)
			}
			last = c
		})
		if err != nil {
			rt.Fatal(err)
		}
		want := Counts{Read: int64(n), Valid: int64(len(valid)), Rejected: int64(n - len(valid))}
		if result.Counts != want || last != want {
			rt.Fatalf("counts %+v, last progress %+v, want %+v", result.Counts, last, want)
		}
		var rows int64
		for _, file := range result.Files {
			if file.Rows < 1 || file.Rows > int64(cfg.BatchRecords) {
				rt.Fatalf("a file has %d rows with batches of %d", file.Rows, cfg.BatchRecords)
			}
			rows += file.Rows
		}
		if rows != want.Valid {
			rt.Fatalf("files hold %d rows, want %d", rows, want.Valid)
		}
	})
	checkNoTemp(t, dir)
}

func TestRunBatchBytes(t *testing.T) {
	st, _ := openStore(t)
	all, _ := generate(t, 1, 0, 10)
	rows := func(limit int) []int64 {
		result, err := Run(context.Background(), &sliceSource{records: all}, synth.Contract(), st, Config{BatchBytes: limit}, nil)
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
	all, _ := generate(t, 2, 0.2, 5000)
	hashes := func(workers int) []string {
		st, _ := openStore(t)
		cfg := Config{Workers: workers, BatchRecords: 50}
		result, err := Run(context.Background(), &sliceSource{records: all}, synth.Contract(), st, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		var hashes []string
		for _, file := range result.Files {
			hashes = append(hashes, file.Hash)
		}
		return hashes
	}
	one := hashes(1)
	if len(one) != 100 {
		t.Fatalf("%d files, want 100", len(one))
	}
	if eight := hashes(8); !slices.Equal(one, eight) {
		t.Error("the files of 1 and 8 workers differ")
	}
}

func TestRunContents(t *testing.T) {
	type record struct {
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
	type row struct {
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

	st, _ := openStore(t)
	all, valid := generate(t, 3, 0.3, 2000)
	result, err := Run(context.Background(), &sliceSource{records: all}, synth.Contract(), st, Config{Workers: 4, BatchRecords: 70}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var got []row
	for _, file := range result.Files {
		path, err := st.Path(file.Hash)
		if err != nil {
			t.Fatal(err)
		}
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := parquet.Read[row](bytes.NewReader(content), int64(len(content)))
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, rows...)
	}
	if len(got) != len(valid) {
		t.Fatalf("%d rows, want %d", len(got), len(valid))
	}
	for i, data := range valid {
		var r record
		if err := json.Unmarshal(data, &r); err != nil {
			t.Fatal(err)
		}
		want := row{
			r.ShipmentID, r.OrderID, r.Carrier, r.Status, r.Origin, r.Destination,
			r.WeightKG, r.Pieces, r.Hazardous, r.ShippedAt.UnixMicro(), nil,
		}
		g := got[i]
		if r.DeliveredAt != nil {
			if g.DeliveredAt == nil || *g.DeliveredAt != r.DeliveredAt.UnixMicro() {
				t.Fatalf("row %d: wrong delivered_at", i)
			}
		} else if g.DeliveredAt != nil {
			t.Fatalf("row %d: delivered_at should be null", i)
		}
		g.DeliveredAt = nil
		if g != want {
			t.Fatalf("row %d is %+v, want %+v", i, g, want)
		}
	}
}

func TestRunBackpressure(t *testing.T) {
	for _, workers := range []int{1, 4} {
		st, _ := openStore(t)
		const perBatch = 10
		limit := int64((2*workers + 1) * perBatch)
		all, _ := generate(t, 4, 0, int(limit)*10)
		src := &sliceSource{records: all}
		release := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := Run(context.Background(), src, synth.Contract(), st,
				Config{Workers: workers, BatchRecords: perBatch}, func(Counts) { <-release })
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
	all, _ := generate(t, 5, 0, 4*perBatch)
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
					return err == nil && len(entries) > 0
				})
				return test.stop(cancel)
			}}
			result, err := Run(ctx, src, synth.Contract(), st, Config{Workers: test.workers, BatchRecords: perBatch}, nil)
			for _, want := range test.want {
				if !errors.Is(err, want) {
					t.Errorf("error %v, want %v", err, want)
				}
			}
			if result.Read != 0 || result.Files != nil {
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
	_, err := Run(ctx, src, synth.Contract(), st, Config{Workers: 1, BatchRecords: 10}, func(Counts) {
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
	if _, err := Run(ctx, src, synth.Contract(), st, Config{}, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("error %v, want context.Canceled", err)
	}
	if got := src.read.Load(); got != 11 {
		t.Errorf("%d records read, want 11", got)
	}
}

// A cancellation that arrives after the last batch must not give a success.
func TestRunCancelAtTheEnd(t *testing.T) {
	st, _ := openStore(t)
	all, _ := generate(t, 7, 0, 10)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := Run(ctx, &sliceSource{records: all}, synth.Contract(), st, Config{Workers: 1}, func(Counts) { cancel() })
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
		result, err := Run(context.Background(), &sliceSource{records: all}, synth.Contract(), st, Config{}, nil)
		if err != nil {
			b.Fatal(err)
		}
		if result.Read != n || len(result.Files) == 0 {
			b.Fatalf("unexpected result %+v", result.Counts)
		}
	}
	b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}
