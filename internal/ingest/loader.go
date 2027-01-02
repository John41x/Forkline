package ingest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
)

var (
	// ErrBusy reports that as many loads are running as the server allows.
	ErrBusy = errors.New("too many loads running")
	// ErrClosed reports that the loader is shutting down.
	ErrClosed = errors.New("loader is closed")
)

const (
	maxRunning  = 2  // loads at a time, as each one holds its own batches in memory
	keptLoads   = 20 // finished loads that List returns
	commitLimit = 10 * time.Second
)

// Catalog is the metadata storage a loader needs.
type Catalog interface {
	CurrentContract(ctx context.Context, product string) (catalog.ContractVersion, error)
	GetBranch(ctx context.Context, productID int64, name string) (catalog.Branch, error)
	NextLoadID(ctx context.Context) (int64, error)
	FinishLoad(ctx context.Context, load catalog.Load, files catalog.LoadFiles) (catalog.Load, error)
	ListLoads(ctx context.Context, limit int) ([]catalog.Load, error)
	GetLoad(ctx context.Context, id int64) (catalog.Load, []catalog.Object, error)
}

// Loader runs loads in the background. Its methods are safe for many goroutines.
type Loader struct {
	catalog Catalog
	store   *store.Store
	cfg     Config

	// ctx is cancelled to stop the loads.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex // guards the fields below and what loads point to
	closed bool
	// loads holds the running loads, and the finished ones that could not be stored.
	// Stored loads are listed from the catalog.
	loads []*catalog.Load
	// reading holds, by load ID, the loads whose Run has not returned.
	reading map[int64]readingLoad
	// swapped is the newest contract each product was swapped to, by product ID, for a
	// load that read its contract before the swap and registers after it.
	swapped map[int64]*Contract
}

// readingLoad is what a swap needs of a load. The reader of the load loads the pointer
// without mu; only holders of mu store to it.
type readingLoad struct {
	productID int64
	contract  *atomic.Pointer[Contract]
}

// NewLoader returns a loader whose loads stop when ctx is cancelled or Close is called.
func NewLoader(ctx context.Context, c Catalog, s *store.Store, cfg Config) *Loader {
	l := &Loader{
		catalog: c, store: s, cfg: cfg,
		reading: map[int64]readingLoad{}, swapped: map[int64]*Contract{},
	}
	l.ctx, l.cancel = context.WithCancel(ctx)
	return l
}

// Start checks that the product, contract and branch exist, then starts a load and returns
// at once. ctx covers only those checks. Errors include catalog.ErrNotFound,
// catalog.ErrNoContract, ErrBusy and ErrClosed. A source that is an io.Closer is closed when
// the load ends; if Start returns an error it is still the caller's.
func (l *Loader) Start(ctx context.Context, product, branch, message string, src Source) (catalog.Load, error) {
	productID, ct, err := l.target(ctx, product, branch)
	if err != nil {
		return catalog.Load{}, err
	}
	// Reserved outside the lock, which must not wait for the database. A refused
	// load leaves a gap in the IDs, which does no harm.
	id, err := l.catalog.NextLoadID(ctx)
	if err != nil {
		return catalog.Load{}, fmt.Errorf("start load: %w", err)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.ctx.Err() != nil {
		return catalog.Load{}, ErrClosed
	}
	running := 0
	for _, load := range l.loads {
		if load.State == catalog.Running {
			running++
		}
	}
	if running >= maxRunning {
		return catalog.Load{}, ErrBusy
	}
	// The one read above is out of date if a newer one was saved since.
	if newer := l.swapped[productID]; newer != nil && newer.id > ct.id {
		ct = newer
	}
	load := &catalog.Load{
		ID: id, Product: product, ProductID: productID, Branch: branch,
		ContractID: ct.id, Message: message, State: catalog.Running,
		Reasons: []catalog.Reason{}, Contracts: []catalog.ContractUse{}, StartedAt: time.Now().UTC(),
	}
	l.loads = append(l.loads, load)
	current := new(atomic.Pointer[Contract])
	current.Store(ct)
	l.reading[id] = readingLoad{productID: productID, contract: current}
	// Added under the lock, so that Close cannot start waiting in between.
	l.wg.Add(1)
	go l.run(load, current.Load, src)
	return snapshot(load), nil
}

// target checks that a load can go to this branch, and returns the product's ID and contract.
func (l *Loader) target(ctx context.Context, product, branch string) (int64, *Contract, error) {
	version, err := l.catalog.CurrentContract(ctx, product)
	if err != nil {
		return 0, nil, fmt.Errorf("start load: %w", err)
	}
	ct, err := NewContract(version)
	if err != nil {
		return 0, nil, fmt.Errorf("start load: %w", err)
	}
	if _, err := l.catalog.GetBranch(ctx, version.ProductID, branch); err != nil {
		return 0, nil, fmt.Errorf("start load: %w", err)
	}
	return version.ProductID, ct, nil
}

// SwapContract makes v the contract of the running loads of its product, each from the next
// batch it cuts, and returns how many loads that changed. A version that is not newer than
// what a load has does not apply to it, as two saves can arrive out of order: IDs only grow.
func (l *Loader) SwapContract(v catalog.ContractVersion) (int, error) {
	ct, err := NewContract(v)
	if err != nil {
		return 0, fmt.Errorf("swap contract: %w", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if newest := l.swapped[v.ProductID]; newest == nil || newest.id < ct.id {
		l.swapped[v.ProductID] = ct
	}
	changed := 0
	for _, load := range l.reading {
		if load.productID == v.ProductID && load.contract.Load().id < ct.id {
			load.contract.Store(ct)
			changed++
		}
	}
	return changed, nil
}

// run does one load from start to finish.
func (l *Loader) run(load *catalog.Load, current func() *Contract, src Source) {
	defer l.wg.Done()

	result, err := Run(l.ctx, src, current, l.store, l.cfg, func(counts catalog.Counts, uses []catalog.ContractUse) {
		l.mu.Lock()
		before := load.Contracts
		load.Counts, load.Contracts = counts, uses
		l.mu.Unlock()
		warnBreaches(load, before, uses)
	})
	// Nothing reads the source from here on.
	closeSource(src)
	// No batch is left to cut, so a swap has nothing to change.
	l.mu.Lock()
	delete(l.reading, load.ID)
	l.mu.Unlock()
	// A load that is stopping must not start to commit.
	if err == nil {
		err = l.ctx.Err()
	}

	// The load stays listed as running until its end is stored.
	l.mu.Lock()
	final := snapshot(load)
	l.mu.Unlock()
	if result.Reasons != nil {
		final.Reasons = result.Reasons
	}

	var files catalog.LoadFiles
	switch {
	case err == nil:
		final.State = catalog.Succeeded
		files = catalog.LoadFiles{Valid: objects(result.Files), Quarantined: objects(result.Quarantined)}
	case l.ctx.Err() != nil:
		final.State = catalog.Cancelled
		// Anything but the cancellation itself would otherwise be lost.
		if !errors.Is(err, context.Canceled) {
			slog.Error("load cancelled", "load", load.ID, "err", err)
		}
	default:
		fail(&final, err)
	}
	stored := l.save(final, files)

	l.mu.Lock()
	defer l.mu.Unlock()
	if stored == nil {
		l.loads = slices.DeleteFunc(l.loads, func(other *catalog.Load) bool { return other == load })
		return
	}
	*load = *stored
	l.forget()
}

// warnBreaches logs the breaches that after has and before did not. It reads only the
// fields of the load that never change while it runs.
func warnBreaches(load *catalog.Load, before, after []catalog.ContractUse) {
	for i, use := range after {
		b := use.Breach
		if b == nil || i < len(before) && before[i].Breach != nil {
			continue
		}
		slog.Warn("too many records quarantined", "load", load.ID, "product", load.Product, "branch", load.Branch,
			"contract", use.ContractID, "batch", b.Batch, "rate", float64(b.Quarantined)/float64(b.Read),
			"column", b.Column, "rule", b.Rule)
	}
}

// save stores a finished load. It returns nil once the catalog has it, and otherwise
// the load as it must be kept in memory.
func (l *Loader) save(load catalog.Load, files catalog.LoadFiles) *catalog.Load {
	err := l.finish(load, files)
	if err == nil {
		return nil
	}
	if load.State == catalog.Succeeded {
		// The error may have come after the database committed, so ask it.
		ctx, cancel := l.limited()
		defer cancel()
		_, _, getErr := l.catalog.GetLoad(ctx, load.ID)
		if getErr == nil {
			return nil
		}
		fail(&load, errors.Join(err, getErr))
		err = l.finish(load, catalog.LoadFiles{})
		if err == nil {
			return nil
		}
	}
	slog.Error("load not stored", "load", load.ID, "state", load.State, "err", err)
	load.FinishedAt = new(time.Now().UTC())
	return &load
}

// fail marks the load as failed, showing nothing of the cause.
func fail(load *catalog.Load, cause error) {
	load.State, load.Error = catalog.Failed, "the load failed; the server log has the cause"
	load.Added, load.CommitID = 0, nil
	slog.Error("load failed", "load", load.ID, "product", load.Product, "branch", load.Branch, "err", cause)
}

func (l *Loader) finish(load catalog.Load, files catalog.LoadFiles) error {
	ctx, cancel := l.limited()
	defer cancel()
	_, err := l.catalog.FinishLoad(ctx, load, files)
	return err
}

// limited returns a context that outlives the loader's, as a commit that is cut off may
// or may not have happened. So shutdown waits, but not for ever.
func (l *Loader) limited() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(l.ctx), commitLimit)
}

func objects(files []table.File) []catalog.NewObject {
	objects := make([]catalog.NewObject, len(files))
	for i, file := range files {
		objects[i] = catalog.NewObject{Hash: file.Hash, SizeBytes: file.SizeBytes, RowCount: file.Rows}
	}
	return objects
}

// forget drops the oldest unstored loads while there are more than keptLoads.
func (l *Loader) forget() {
	excess := -keptLoads
	for _, load := range l.loads {
		if load.State != catalog.Running {
			excess++
		}
	}
	l.loads = slices.DeleteFunc(l.loads, func(load *catalog.Load) bool {
		if excess <= 0 || load.State == catalog.Running {
			return false
		}
		excess--
		return true
	})
}

// snapshot copies the load, including what it points to.
func snapshot(load *catalog.Load) catalog.Load {
	c := *load
	c.Reasons = append([]catalog.Reason{}, load.Reasons...)
	c.Contracts = append([]catalog.ContractUse{}, load.Contracts...)
	for i, use := range c.Contracts {
		if use.Breach != nil {
			c.Contracts[i].Breach = new(*use.Breach)
		}
	}
	if load.CommitID != nil {
		c.CommitID = new(*load.CommitID)
	}
	if load.FinishedAt != nil {
		c.FinishedAt = new(*load.FinishedAt)
	}
	return c
}

// List returns the running loads and the latest finished ones, newest first.
func (l *Loader) List(ctx context.Context) ([]catalog.Load, error) {
	// Memory is read first: a load leaves it only once the catalog has it, so one
	// that finishes in between is found by the second read.
	l.mu.Lock()
	byID := make(map[int64]catalog.Load, len(l.loads)+keptLoads)
	for _, load := range l.loads {
		byID[load.ID] = snapshot(load)
	}
	l.mu.Unlock()

	stored, err := l.catalog.ListLoads(ctx, keptLoads)
	if err != nil {
		return nil, fmt.Errorf("list loads: %w", err)
	}
	for _, load := range stored {
		byID[load.ID] = snapshot(&load)
	}

	all := make([]catalog.Load, 0, len(byID))
	for _, load := range byID {
		all = append(all, load)
	}
	slices.SortFunc(all, func(a, b catalog.Load) int { return cmp.Compare(b.ID, a.ID) })
	finished := 0
	return slices.DeleteFunc(all, func(load catalog.Load) bool {
		if load.State == catalog.Running {
			return false
		}
		finished++
		return finished > keptLoads
	}), nil
}

// Close stops every load and waits until they are gone. A load that is already
// committing finishes, so its outcome is never in doubt.
func (l *Loader) Close() {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	l.cancel()
	l.wg.Wait()
}
