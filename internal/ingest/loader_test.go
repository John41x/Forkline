package ingest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/synth"
)

// fakeCatalog holds one product, "parcels", with one branch, "main".
type fakeCatalog struct {
	// append, if set, answers AppendToBranch.
	append func(ctx context.Context, files []catalog.NewObject) (catalog.Appended, error)

	mu      sync.Mutex
	appends [][]catalog.NewObject
}

func (f *fakeCatalog) CurrentContract(_ context.Context, product string) (catalog.ContractVersion, error) {
	switch product {
	case "parcels":
		return catalog.ContractVersion{ID: 1, ProductID: 7, Contract: synth.Contract()}, nil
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

func (f *fakeCatalog) AppendToBranch(ctx context.Context, productID int64, branch, _ string, files []catalog.NewObject) (catalog.Appended, error) {
	if productID != 7 || branch != "main" {
		return catalog.Appended{}, catalog.ErrNotFound
	}
	f.mu.Lock()
	f.appends = append(f.appends, files)
	f.mu.Unlock()
	if f.append != nil {
		return f.append(ctx, files)
	}
	var rows int64
	for _, file := range files {
		rows += file.RowCount
	}
	return catalog.Appended{Commit: &catalog.Commit{ID: 42}, Rows: rows}, nil
}

func (f *fakeCatalog) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.appends)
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

func start(t *testing.T, l *Loader, src Source) Load {
	t.Helper()
	load, err := l.Start(context.Background(), "parcels", "main", "nightly", src)
	if err != nil {
		t.Fatal(err)
	}
	return load
}

func find(t *testing.T, l *Loader, id int64) Load {
	t.Helper()
	for _, load := range l.List() {
		if load.ID == id {
			return load
		}
	}
	t.Fatalf("load %d is not listed", id)
	return Load{}
}

func wait(t *testing.T, l *Loader, id int64) Load {
	t.Helper()
	eventually(t, "the load to finish", func() bool { return find(t, l, id).State != Running })
	load := find(t, l, id)
	if load.FinishedAt == nil || load.FinishedAt.Before(load.StartedAt) {
		t.Errorf("finished at %v, started at %v", load.FinishedAt, load.StartedAt)
	}
	return load
}

func TestLoaderSucceeds(t *testing.T) {
	c := &fakeCatalog{}
	l, dir := newLoader(t, c)
	if list := l.List(); list == nil || len(list) != 0 {
		t.Fatalf("empty list is %#v", list)
	}
	all, valid := generate(t, 1, 0.2, 100)
	gate := make(chan struct{})
	load := start(t, l, &gatedSource{records: all, gate: gate})
	if load.ID != 1 || load.State != Running || load.FinishedAt != nil || load.CommitID != nil ||
		load.Product != "parcels" || load.Branch != "main" || load.Message != "nightly" {
		t.Errorf("started as %+v", load)
	}
	// Nine full batches are cut before the source ends, so counts show while running.
	eventually(t, "progress", func() bool { return find(t, l, 1).Read >= 90 })
	if got := find(t, l, 1).State; got != Running {
		t.Errorf("state %s before the source ended", got)
	}
	close(gate)

	done := wait(t, l, 1)
	want := Counts{Read: 100, Valid: int64(len(valid)), Rejected: int64(100 - len(valid))}
	if done.State != Succeeded || done.Counts != want || done.Added != want.Valid || done.Error != "" {
		t.Errorf("ended as %+v", done)
	}
	if done.CommitID == nil || *done.CommitID != 42 {
		t.Fatalf("commit %v, want 42", done.CommitID)
	}
	var rows int64
	for _, file := range c.appends[0] {
		if file.Hash == "" || file.SizeBytes <= 0 {
			t.Errorf("bad object %+v", file)
		}
		rows += file.RowCount
	}
	if c.calls() != 1 || rows != want.Valid {
		t.Errorf("%d appends with %d rows", c.calls(), rows)
	}
	// A caller cannot change what the loader holds.
	*done.CommitID, *done.FinishedAt = 0, time.Time{}
	if again := find(t, l, 1); *again.CommitID != 42 || again.FinishedAt.IsZero() {
		t.Error("a snapshot shares memory with the loader")
	}
	checkNoTemp(t, dir)
}

func TestLoaderNothingValid(t *testing.T) {
	c := &fakeCatalog{}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 1, 30)
	load := wait(t, l, start(t, l, &gatedSource{records: all}).ID)
	if load.State != Succeeded || load.Rejected != 30 || load.CommitID != nil || c.calls() != 0 {
		t.Errorf("ended as %+v after %d appends", load, c.calls())
	}
}

func TestLoaderPassesDuplicatesThrough(t *testing.T) {
	c := &fakeCatalog{append: func(context.Context, []catalog.NewObject) (catalog.Appended, error) {
		return catalog.Appended{}, nil
	}}
	l, _ := newLoader(t, c)
	all, _ := generate(t, 1, 0, 30)
	load := wait(t, l, start(t, l, &gatedSource{records: all}).ID)
	if load.State != Succeeded || load.Valid != 30 || load.Added != 0 || load.CommitID != nil {
		t.Errorf("ended as %+v", load)
	}
}

func TestLoaderStartChecks(t *testing.T) {
	l, _ := newLoader(t, &fakeCatalog{})
	for _, test := range []struct {
		product, branch string
		want            error
	}{
		{"nothing", "main", catalog.ErrNotFound},
		{"bare", "main", catalog.ErrNoContract},
		{"parcels", "nothing", catalog.ErrNotFound},
	} {
		_, err := l.Start(context.Background(), test.product, test.branch, "m", &gatedSource{})
		if !errors.Is(err, test.want) {
			t.Errorf("%s/%s: %v, want %v", test.product, test.branch, err, test.want)
		}
	}
	if len(l.List()) != 0 {
		t.Error("a refused load is listed")
	}
}

func TestLoaderBusy(t *testing.T) {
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
	c := &fakeCatalog{}
	l, dir := newLoader(t, c)
	all, _ := generate(t, 1, 0, 100)
	load := start(t, l, &gatedSource{records: all, gate: make(chan struct{})})
	eventually(t, "progress", func() bool { return find(t, l, load.ID).Read > 0 })
	l.Close()

	got := find(t, l, load.ID)
	if got.State != Cancelled || got.FinishedAt == nil || got.CommitID != nil || got.Error != "" {
		t.Errorf("ended as %+v", got)
	}
	if c.calls() != 0 {
		t.Error("a cancelled load was committed")
	}
	checkNoTemp(t, dir)
	if _, err := l.Start(context.Background(), "parcels", "main", "m", &gatedSource{}); !errors.Is(err, ErrClosed) {
		t.Errorf("error %v, want ErrClosed", err)
	}
}

func TestLoaderParentCancelled(t *testing.T) {
	st, _ := openStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	l := NewLoader(ctx, &fakeCatalog{}, st, Config{})
	defer l.Close()
	load := start(t, l, &gatedSource{gate: make(chan struct{})})
	cancel()
	if got := wait(t, l, load.ID); got.State != Cancelled {
		t.Errorf("state %s, want cancelled", got.State)
	}
	if _, err := l.Start(context.Background(), "parcels", "main", "m", &gatedSource{}); !errors.Is(err, ErrClosed) {
		t.Errorf("error %v, want ErrClosed", err)
	}
}

func TestLoaderCloseDuringCommit(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	c := &fakeCatalog{append: func(ctx context.Context, _ []catalog.NewObject) (catalog.Appended, error) {
		close(entered)
		<-release
		if _, limited := ctx.Deadline(); !limited {
			return catalog.Appended{}, errors.New("commit has no time limit")
		}
		return catalog.Appended{Commit: &catalog.Commit{ID: 9}, Rows: 5}, ctx.Err()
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
	if got.State != Succeeded || got.CommitID == nil || *got.CommitID != 9 {
		t.Errorf("ended as %+v", got)
	}
}

func TestLoaderFailureHidesCause(t *testing.T) {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(old)

	secret := errors.New("password rejected for host db.invalid")
	all, _ := generate(t, 1, 0, 25)
	for name, test := range map[string]struct {
		catalog *fakeCatalog
		src     Source
	}{
		"source": {&fakeCatalog{}, &gatedSource{records: all, err: secret}},
		"commit": {&fakeCatalog{append: func(context.Context, []catalog.NewObject) (catalog.Appended, error) {
			return catalog.Appended{}, secret
		}}, &gatedSource{records: all}},
	} {
		log.Reset()
		l, dir := newLoader(t, test.catalog)
		load := wait(t, l, start(t, l, test.src).ID)
		// Close first, so that nothing is still writing to the log.
		l.Close()
		if load.State != Failed || load.Error != "the load failed; the server log has the cause" || load.CommitID != nil {
			t.Errorf("%s: ended as %+v", name, load)
		}
		if !strings.Contains(log.String(), secret.Error()) {
			t.Errorf("%s: the cause is not logged", name)
		}
		checkNoTemp(t, dir)
	}
}

func TestLoaderHistory(t *testing.T) {
	l, _ := newLoader(t, &fakeCatalog{})
	gate := make(chan struct{})
	defer close(gate)
	stuck := start(t, l, &gatedSource{gate: gate})
	for range keptLoads + 5 {
		wait(t, l, start(t, l, &gatedSource{}).ID)
	}
	var ids []int64
	for _, load := range l.List() {
		ids = append(ids, load.ID)
	}
	var want []int64
	// The newest, then the running one, which is older than any that were dropped.
	for id := int64(keptLoads + 6); id > 7; id-- {
		want = append(want, id)
	}
	want = append(want, stuck.ID)
	if !slices.Equal(ids, want) {
		t.Errorf("listed %v, want %v", ids, want)
	}
}
