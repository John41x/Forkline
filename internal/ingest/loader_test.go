package ingest

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/synth"
)

// fakeCatalog holds one product, "parcels", with one branch, "main", and the stored loads.
type fakeCatalog struct {
	// finish, if set, answers FinishLoad. It may call store.
	finish func(ctx context.Context, load catalog.Load, files catalog.LoadFiles) error
	// list, if set, is called by ListLoads around its read.
	list   func(read func())
	idErr  error
	getErr error
	// reserving, if set, is called by NextLoadID, after the contract has been read.
	reserving func()

	mu       sync.Mutex
	lastID   int64
	stored   map[int64]catalog.Load
	finishes []finishCall
}

type finishCall struct {
	load  catalog.Load
	files catalog.LoadFiles
}

func (f *fakeCatalog) CurrentContract(_ context.Context, product string) (catalog.ContractVersion, error) {
	switch product {
	case "parcels":
		return catalog.ContractVersion{ID: 3, ProductID: 7, Contract: synth.Contract()}, nil
	case "crates":
		return catalog.ContractVersion{ID: 2, ProductID: 8, Contract: synth.Contract()}, nil
	case "bare":
		return catalog.ContractVersion{}, catalog.ErrNoContract
	}
	return catalog.ContractVersion{}, catalog.ErrNotFound
}

func (f *fakeCatalog) GetBranch(_ context.Context, _ int64, name string) (catalog.Branch, error) {
	if name != "main" {
		return catalog.Branch{}, catalog.ErrNotFound
	}
	return catalog.Branch{}, nil
}

func (f *fakeCatalog) NextLoadID(context.Context) (int64, error) {
	if f.reserving != nil {
		f.reserving()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastID++
	return f.lastID, f.idErr
}

func (f *fakeCatalog) FinishLoad(ctx context.Context, load catalog.Load, files catalog.LoadFiles) (catalog.Load, error) {
	// A load must be stored even while stopping, but not wait for ever.
	if _, limited := ctx.Deadline(); !limited || ctx.Err() != nil {
		return catalog.Load{}, errors.New("unusable context")
	}
	// The real catalog refuses a load whose contracts do not account for its records.
	if load.Contracts == nil || used(load.Contracts) != load.Counts {
		return catalog.Load{}, fmt.Errorf("contracts %+v for counts %+v", load.Contracts, load.Counts)
	}
	f.mu.Lock()
	f.finishes = append(f.finishes, finishCall{load, files})
	f.mu.Unlock()
	if f.finish != nil {
		if err := f.finish(ctx, load, files); err != nil {
			return catalog.Load{}, err
		}
	}
	return f.store(load), nil
}

// store keeps the load as the database would.
func (f *fakeCatalog) store(load catalog.Load) catalog.Load {
	f.mu.Lock()
	defer f.mu.Unlock()
	if load.State == catalog.Succeeded && load.Valid > 0 {
		load.Added, load.CommitID = load.Valid, new(int64(42))
	}
	load.FinishedAt = new(time.Now().UTC())
	if f.stored == nil {
		f.stored = map[int64]catalog.Load{}
	}
	f.stored[load.ID] = load
	return load
}

func (f *fakeCatalog) ListLoads(_ context.Context, limit int) ([]catalog.Load, error) {
	var loads []catalog.Load
	read := func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		loads = slices.SortedFunc(maps.Values(f.stored), func(a, b catalog.Load) int { return cmp.Compare(b.ID, a.ID) })
		loads = loads[:min(limit, len(loads))]
	}
	if f.list != nil {
		f.list(read)
	} else {
		read()
	}
	return loads, nil
}

func (f *fakeCatalog) GetLoad(ctx context.Context, id int64) (catalog.Load, []catalog.Object, error) {
	if _, limited := ctx.Deadline(); !limited || ctx.Err() != nil {
		return catalog.Load{}, nil, errors.New("unusable context")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	load, ok := f.stored[id]
	if f.getErr != nil {
		return catalog.Load{}, nil, f.getErr
	}
	if !ok {
		return catalog.Load{}, nil, catalog.ErrNotFound
	}
	return load, nil, nil
}

func (f *fakeCatalog) calls() []finishCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.finishes)
}

func used(uses []catalog.ContractUse) (counts catalog.Counts) {
	for _, use := range uses {
		counts.Read += use.Read
		counts.Valid += use.Valid
		counts.Quarantined += use.Quarantined
	}
	return counts
}

// gatedSource gives its records, then waits for the gate before ending with err.
type gatedSource struct {
	records [][]byte
	gate    chan struct{} // nil means no wait
	err     error         // nil means io.EOF
}

func (s *gatedSource) Next(ctx context.Context) ([]byte, error) {
	if len(s.records) > 0 {
		record := s.records[0]
		s.records = s.records[1:]
		return record, nil
	}
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return nil, io.EOF
}

func newLoader(t *testing.T, c Catalog) (*Loader, string) {
	t.Helper()
	st, dir := openStore(t)
	l := NewLoader(context.Background(), c, st, Config{Workers: 2, BatchRecords: 10})
	t.Cleanup(l.Close)
	return l, dir
}

func start(t *testing.T, l *Loader, src Source) catalog.Load {
	t.Helper()
	load, err := l.Start(context.Background(), "parcels", "main", "nightly", src)
	if err != nil {
		t.Fatal(err)
	}
	return load
}

func list(t *testing.T, l *Loader) []catalog.Load {
	t.Helper()
	loads, err := l.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return loads
}

func find(t *testing.T, l *Loader, id int64) catalog.Load {
	t.Helper()
	for _, load := range list(t, l) {
		if load.ID == id {
			return load
		}
	}
	t.Fatalf("load %d is not listed", id)
	return catalog.Load{}
}

// running reports whether the loader still counts the load as running.
func running(l *Loader, id int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.loads, func(load *catalog.Load) bool {
		return load.ID == id && load.State == catalog.Running
	})
}

func wait(t *testing.T, l *Loader, id int64) catalog.Load {
	t.Helper()
	eventually(t, "the load to finish", func() bool { return !running(l, id) })
	load := find(t, l, id)
	if load.State == catalog.Running || load.FinishedAt == nil || load.FinishedAt.Before(load.StartedAt) {
		t.Errorf("state %s, finished at %v, started at %v", load.State, load.FinishedAt, load.StartedAt)
	}
	if load.Read != load.Valid+load.Quarantined || load.Reasons == nil {
		t.Errorf("counts %+v, reasons %v", load.Counts, load.Reasons)
	}
	if load.Contracts == nil || used(load.Contracts) != load.Counts {
		t.Errorf("contracts %+v for counts %+v", load.Contracts, load.Counts)
	}
	return load
}

func rows(files []catalog.NewObject) (rows int64) {
	for _, file := range files {
		if file.Hash == "" || file.SizeBytes <= 0 {
			return -1
		}
		rows += file.RowCount
	}
	return rows
}

func TestLoaderSucceeds(t *testing.T) {
	t.Parallel()
	c := &fakeCatalog{}
	l, dir := newLoader(t, c)
	if loads := list(t, l); loads == nil || len(loads) != 0 {
		t.Fatalf("empty list is %#v", loads)
	}
	all, valid := generate(t, 1, 0.2, 100)
	gate := make(chan struct{})
	load := start(t, l, &gatedSource{records: all, gate: gate})
	if load.ID != 1 || load.State != catalog.Running || load.FinishedAt != nil || load.CommitID != nil || load.Reasons == nil || load.Contracts == nil ||
		load.Product != "parcels" || load.ProductID != 7 || load.ContractID != 3 || load.Branch != "main" || load.Message != "nightly" {
		t.Errorf("started as %+v", load)
	}
	// Full batches are cut before the source ends, so counts show while running.
	eventually(t, "progress", func() bool { return find(t, l, 1).Read >= 90 })
	if got := find(t, l, 1).State; got != catalog.Running {
		t.Errorf("state %s before the source ended", got)
	}
	close(gate)

	done := wait(t, l, 1)
	want := catalog.Counts{Read: 100, Valid: int64(len(valid)), Quarantined: int64(100 - len(valid))}
	if done.State != catalog.Succeeded || done.Counts != want || done.Error != "" || done.ContractID != 3 {
		t.Errorf("ended as %+v", done)
	}
	var reasons int64
	for _, r := range done.Reasons {
		reasons += r.Records
	}
	if reasons != want.Quarantined {
		t.Errorf("reasons %v add up to %d, want %d", done.Reasons, reasons, want.Quarantined)
	}
	calls := c.calls()
	if len(calls) != 1 || rows(calls[0].files.Valid) != want.Valid || rows(calls[0].files.Quarantined) != want.Quarantined {
		t.Errorf("stored with %+v", calls)
	}
	if len(l.loads) != 0 {
		t.Error("a stored load is still in memory")
	}
	checkNoTemp(t, dir)
}

func TestLoaderStartChecks(t *testing.T) {
	t.Parallel()
	broken := errors.New("no IDs")
	c := &fakeCatalog{}
	l, _ := newLoader(t, c)
	for _, test := range []struct {
		product, branch string
		want            error
	}{
		{"nothing", "main", catalog.ErrNotFound},
		{"bare", "main", catalog.ErrNoContract},
		{"parcels", "nothing", catalog.ErrNotFound},
		{"parcels", "main", broken},
	} {
		if test.want == broken {
			c.idErr = broken
		}
		_, err := l.Start(context.Background(), test.product, test.branch, "m", &gatedSource{})
		if !errors.Is(err, test.want) {
			t.Errorf("%s/%s: %v, want %v", test.product, test.branch, err, test.want)
		}
	}
	if len(list(t, l)) != 0 {
		t.Error("a refused load is listed")
	}
}

func TestLoaderBusy(t *testing.T) {
	t.Parallel()
	l, _ := newLoader(t, &fakeCatalog{})
	gate := make(chan struct{})
	for range maxRunning {
		start(t, l, &gatedSource{gate: gate})
	}
	if _, err := l.Start(context.Background(), "parcels", "main", "m", &gatedSource{}); !errors.Is(err, ErrBusy) {
		t.Fatalf("error %v, want ErrBusy", err)
	}
	close(gate)
	wait(t, l, 1)
	wait(t, l, 2)
	start(t, l, &gatedSource{})
}

func TestLoaderCloseDuringLoad(t *testing.T) {
	t.Parallel()
	c := &fakeCatalog{}
	l, dir := newLoader(t, c)
	// Nine full batches are cut, and five records wait for the source to end.
	all, _ := generate(t, 1, 0.2, 95)
	load := start(t, l, &gatedSource{records: all, gate: make(chan struct{})})
	eventually(t, "progress", func() bool { return find(t, l, load.ID).Read >= 90 })
	l.Close()

	got := find(t, l, load.ID)
	if got.State != catalog.Cancelled || got.CommitID != nil || got.Error != "" || got.Read != 90 {
		t.Errorf("ended as %+v", got)
	}
	calls := c.calls()
	if len(calls) != 1 || calls[0].load.State != catalog.Cancelled || calls[0].files.Valid != nil || calls[0].files.Quarantined != nil {
		t.Errorf("stored with %+v", calls)
	}
	if uses := calls[0].load.Contracts; len(uses) != 1 || uses[0].ContractID != 3 || uses[0].Read != 90 {
		t.Errorf("a cancelled load stored contracts %+v", uses)
	}
	checkNoTemp(t, dir)
	if _, err := l.Start(context.Background(), "parcels", "main", "m", &gatedSource{}); !errors.Is(err, ErrClosed) {
		t.Errorf("error %v, want ErrClosed", err)
	}
}

func TestLoaderParentCancelled(t *testing.T) {
	t.Parallel()
	st, _ := openStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	l := NewLoader(ctx, &fakeCatalog{}, st, Config{})
	defer l.Close()
	load := start(t, l, &gatedSource{gate: make(chan struct{})})
	cancel()
	if got := wait(t, l, load.ID); got.State != catalog.Cancelled {
		t.Errorf("state %s, want cancelled", got.State)
	}
	if _, err := l.Start(context.Background(), "parcels", "main", "m", &gatedSource{}); !errors.Is(err, ErrClosed) {
		t.Errorf("error %v, want ErrClosed", err)
	}
}

func TestLoaderCloseDuringCommit(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	c := &fakeCatalog{finish: func(ctx context.Context, load catalog.Load, _ catalog.LoadFiles) error {
		// The loads started below, to see whether Close has begun, have no rows.
		if load.Valid == 0 {
			return nil
		}
		close(entered)
		<-release
		return ctx.Err()
	}}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 0, 5)
	load := start(t, l, &gatedSource{records: all})
	<-entered

	closed := make(chan struct{})
	go func() {
		l.Close()
		close(closed)
	}()
	// Once Start is refused, Close has begun.
	eventually(t, "the loader to close", func() bool {
		_, err := l.Start(context.Background(), "parcels", "main", "m", &gatedSource{})
		return errors.Is(err, ErrClosed)
	})
	select {
	case <-closed:
		t.Fatal("Close did not wait for the commit")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-closed
	got := find(t, l, load.ID)
	if got.State != catalog.Succeeded || got.CommitID == nil {
		t.Errorf("ended as %+v", got)
	}
}

// captureLog collects what is logged until the test ends. Tests that use it cannot be parallel.
func captureLog(t *testing.T) *bytes.Buffer {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &log
}

const hidden = "the load failed; the server log has the cause"

var secret = errors.New("password rejected for host db.invalid")

func TestLoaderStoresFailures(t *testing.T) {
	log := captureLog(t)
	c := &fakeCatalog{}
	l, dir := newLoader(t, c)
	all, _ := generate(t, 1, 0.2, 25)
	load := wait(t, l, start(t, l, &gatedSource{records: all, err: secret}).ID)
	// Close first, so that nothing is still writing to the log.
	l.Close()
	if load.State != catalog.Failed || load.Error != hidden || load.CommitID != nil {
		t.Errorf("ended as %+v", load)
	}
	calls := c.calls()
	if len(calls) != 1 || calls[0].load.State != catalog.Failed || calls[0].files.Valid != nil || calls[0].files.Quarantined != nil {
		t.Errorf("stored with %+v", calls)
	}
	if !strings.Contains(log.String(), secret.Error()) {
		t.Error("the cause is not logged")
	}
	checkNoTemp(t, dir)
}

// The database committed, but the loader was told otherwise.
func TestLoaderCommittedDespiteError(t *testing.T) {
	log := captureLog(t)
	c := &fakeCatalog{}
	c.finish = func(_ context.Context, load catalog.Load, _ catalog.LoadFiles) error {
		c.store(load)
		return context.DeadlineExceeded
	}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 0.2, 25)
	load := wait(t, l, start(t, l, &gatedSource{records: all}).ID)
	l.Close()
	if load.State != catalog.Succeeded || load.Error != "" || load.CommitID == nil {
		t.Errorf("ended as %+v", load)
	}
	if len(c.calls()) != 1 || len(l.loads) != 0 || log.Len() != 0 {
		t.Errorf("%d calls, %d in memory, log %q", len(c.calls()), len(l.loads), log)
	}
}

// The commit did not happen, also while shutting down, when it must not read as cancelled.
func TestLoaderCommitFails(t *testing.T) {
	log := captureLog(t)
	entered, release := make(chan struct{}), make(chan struct{})
	c := &fakeCatalog{finish: func(_ context.Context, load catalog.Load, _ catalog.LoadFiles) error {
		if load.State != catalog.Succeeded {
			return nil
		}
		close(entered)
		<-release
		return secret
	}}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 0.2, 25)
	id := start(t, l, &gatedSource{records: all}).ID
	<-entered
	l.cancel()
	close(release)
	load := wait(t, l, id)
	l.Close()

	if load.State != catalog.Failed || load.Error != hidden || load.CommitID != nil || load.Added != 0 ||
		load.Read != 25 || len(load.Reasons) == 0 {
		t.Errorf("ended as %+v", load)
	}
	calls := c.calls()
	if len(calls) != 2 || calls[1].load.State != catalog.Failed || calls[1].files.Valid != nil || calls[1].files.Quarantined != nil {
		t.Errorf("stored with %+v", calls)
	}
	if len(l.loads) != 0 || !strings.Contains(log.String(), secret.Error()) {
		t.Errorf("%d in memory, log %q", len(l.loads), log)
	}
}

// With the database gone, the latest loads are still listed from memory.
func TestLoaderCannotStore(t *testing.T) {
	log := captureLog(t)
	c := &fakeCatalog{
		finish: func(context.Context, catalog.Load, catalog.LoadFiles) error { return secret },
		getErr: secret,
	}
	l, _ := newLoader(t, c)
	gate := make(chan struct{})
	stuck := start(t, l, &gatedSource{gate: gate})
	all, _ := generate(t, 1, 0, 3)
	for range keptLoads + 3 {
		load := wait(t, l, start(t, l, &gatedSource{records: all}).ID)
		if load.State != catalog.Failed || load.Error != hidden || load.CommitID != nil || load.Valid != 3 {
			t.Fatalf("ended as %+v", load)
		}
	}
	loads := list(t, l)
	if len(loads) != keptLoads+1 || loads[0].ID != int64(keptLoads+4) || loads[keptLoads].ID != stuck.ID || len(l.loads) != keptLoads+1 {
		t.Errorf("%d listed, %d in memory", len(loads), len(l.loads))
	}
	close(gate)
	l.Close()
	if !strings.Contains(log.String(), "load not stored") {
		t.Error("the loss is not logged")
	}
}

func TestLoaderHistory(t *testing.T) {
	t.Parallel()
	l, _ := newLoader(t, &fakeCatalog{})
	gate := make(chan struct{})
	defer close(gate)
	stuck := start(t, l, &gatedSource{gate: gate})
	for range keptLoads + 5 {
		wait(t, l, start(t, l, &gatedSource{}).ID)
	}
	var ids []int64
	for _, load := range list(t, l) {
		ids = append(ids, load.ID)
	}
	var want []int64
	// The newest, then the running one, which is older than any that were left out.
	for id := int64(keptLoads + 6); id > 6; id-- {
		want = append(want, id)
	}
	want = append(want, stuck.ID)
	if !slices.Equal(ids, want) {
		t.Errorf("listed %v, want %v", ids, want)
	}
}

// A load that finishes in the middle of List is listed once, wherever the catalog read falls.
func TestLoaderListWhileFinishing(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		readBefore bool
		want       catalog.LoadState
	}{
		{"catalog read before the end", true, catalog.Running},
		{"catalog read after the end", false, catalog.Succeeded},
	} {
		c := &fakeCatalog{}
		l, _ := newLoader(t, c)
		gate := make(chan struct{})
		id := start(t, l, &gatedSource{gate: gate}).ID
		c.list = func(read func()) {
			if test.readBefore {
				read()
			}
			close(gate)
			eventually(t, "the load to leave memory", func() bool { return !running(l, id) })
			if !test.readBefore {
				read()
			}
		}
		loads := list(t, l)
		if len(loads) != 1 || loads[0].ID != id || loads[0].State != test.want {
			t.Errorf("%s: listed %+v", test.name, loads)
		}
	}
}

// narrower is a version of the sample contract under which every sample record is unexpected
// in one column.
func narrower(id, productID int64) catalog.ContractVersion {
	ct := synth.Contract()
	ct.Columns = slices.DeleteFunc(ct.Columns, func(c contract.Column) bool { return c.Name == "hazardous" })
	return catalog.ContractVersion{ID: id, ProductID: productID, Contract: ct}
}

func swap(t *testing.T, l *Loader, v catalog.ContractVersion, want int) {
	t.Helper()
	if got, err := l.SwapContract(v); err != nil || got != want {
		t.Errorf("swap to contract %d of product %d changed %d loads (%v), want %d", v.ID, v.ProductID, got, err, want)
	}
}

// heldAt gives the records, but waits for the gate before the record at i. By then every
// batch before it has been cut.
func heldAt(t *testing.T, records [][]byte, i int, gate <-chan struct{}) *sliceSource {
	return &sliceSource{records: records, before: func(next int) error {
		if next == i {
			select {
			case <-gate:
			case <-time.After(10 * time.Second):
				t.Error("the gate was never opened")
			}
		}
		return nil
	}}
}

func TestLoaderSwapsContract(t *testing.T) {
	log := captureLog(t)
	c := &fakeCatalog{}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 0, 50)
	gate := make(chan struct{})
	parcels := start(t, l, heldAt(t, all, 20, gate))
	crates, err := l.Start(context.Background(), "crates", "main", "nightly", heldAt(t, all, 20, gate))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "progress", func() bool { return find(t, l, parcels.ID).Read == 20 && find(t, l, crates.ID).Read == 20 })
	early := find(t, l, parcels.ID)

	swap(t, l, narrower(5, 7), 1)
	swap(t, l, narrower(5, 7), 0)
	// Saved before 5, but arriving after it.
	swap(t, l, catalog.ContractVersion{ID: 4, ProductID: 7, Contract: synth.Contract()}, 0)
	close(gate)
	got, other := wait(t, l, parcels.ID), wait(t, l, crates.ID)
	l.Close()

	if got.State != catalog.Succeeded || got.ContractID != 3 || len(got.Contracts) != 2 {
		t.Fatalf("ended as %+v", got)
	}
	first, second := got.Contracts[0], got.Contracts[1]
	if first.ContractID != 3 || first.Counts != (catalog.Counts{Read: 20, Valid: 20}) || first.Breach != nil {
		t.Errorf("first use %+v", first)
	}
	if second.ContractID != 5 || second.FirstBatch != 2 || second.FirstRecord != 20 ||
		second.Counts != (catalog.Counts{Read: 30, Quarantined: 30}) || second.Breach == nil || second.Breach.Column != "hazardous" {
		t.Errorf("second use %+v", second)
	}
	if len(other.Contracts) != 1 || other.Contracts[0].ContractID != 2 || other.Valid != 50 {
		t.Errorf("the other product's load used %+v", other.Contracts)
	}
	// A list taken earlier does not change afterwards.
	if len(early.Contracts) != 1 || early.Contracts[0].Read != 20 {
		t.Errorf("an earlier answer changed to %+v", early.Contracts)
	}
	// Three batches breached, and the load says so once.
	if n := strings.Count(log.String(), "too many records quarantined"); n != 1 {
		t.Errorf("%d warnings: %s", n, log)
	}
	for _, part := range []string{"load=1", "product=parcels", "branch=main", "contract=5", "batch=2", "rate=1", "column=hazardous", "rule=unexpected"} {
		if !strings.Contains(log.String(), part) {
			t.Errorf("warning lacks %s: %s", part, log)
		}
	}
}

// A contract saved after Start read the old one, but before the load was there to be
// swapped, is still the one the load uses.
func TestLoaderSwapWhileStarting(t *testing.T) {
	t.Parallel()
	c := &fakeCatalog{}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 0, 5)
	for _, test := range []struct {
		saved, want int64
	}{
		{5, 5},
		{4, 5}, // older than the one remembered
	} {
		c.reserving = func() { swap(t, l, narrower(test.saved, 7), 0) }
		load := start(t, l, &gatedSource{records: all})
		done := wait(t, l, load.ID)
		if load.ContractID != test.want || len(done.Contracts) != 1 || done.Contracts[0].ContractID != test.want || done.Quarantined != 5 {
			t.Errorf("after saving %d: started with %d, used %+v", test.saved, load.ContractID, done.Contracts)
		}
	}
}

// What the catalog returns wins over an older remembered swap.
func TestLoaderStartsWithNewerCatalogContract(t *testing.T) {
	t.Parallel()
	l, _ := newLoader(t, &fakeCatalog{})
	swap(t, l, narrower(1, 7), 0)
	if load := start(t, l, &gatedSource{}); load.ContractID != 3 {
		t.Errorf("started with contract %d, want 3", load.ContractID)
	}
}

func TestLoaderSwapAfterLoadEnded(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	c := &fakeCatalog{finish: func(context.Context, catalog.Load, catalog.LoadFiles) error {
		close(entered)
		<-release
		return nil
	}}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 0, 5)
	load := start(t, l, &gatedSource{records: all})
	<-entered
	// Still listed as running, but with nothing left to check.
	swap(t, l, narrower(5, 7), 0)
	close(release)
	wait(t, l, load.ID)
	swap(t, l, narrower(6, 7), 0)
}
