package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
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
	keptLoads   = 20 // loads that List remembers
	commitLimit = 10 * time.Second
)

// State is where a load has got to.
type State string

// The states. Every load ends in one of the last three.
const (
	Running   State = "running"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Cancelled State = "cancelled" // the server shut down first; the branch is unchanged
)

// Load is a snapshot of one load.
type Load struct {
	ID      int64  `json:"id"`
	Product string `json:"product"`
	Branch  string `json:"branch"`
	Message string `json:"message"`
	State   State  `json:"state"`
	Counts
	// Added is how many valid rows are new to the branch. Fewer than Valid means that
	// some files were there already, for example from the same load run earlier.
	Added      int64      `json:"added"`
	CommitID   *int64     `json:"commit_id"` // nil until committed, or when nothing was new
	Error      string     `json:"error"`     // safe to show; the cause is only logged
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
}

// Catalog is the metadata storage a loader needs.
type Catalog interface {
	CurrentContract(ctx context.Context, product string) (catalog.ContractVersion, error)
	GetBranch(ctx context.Context, productID int64, name string) (catalog.Branch, error)
	AppendToBranch(ctx context.Context, productID int64, branch, message string, files []catalog.NewObject) (catalog.Appended, error)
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
	lastID int64
	loads  []*Load // oldest first
}

// NewLoader returns a loader whose loads stop when ctx is cancelled or Close is called.
func NewLoader(ctx context.Context, c Catalog, s *store.Store, cfg Config) *Loader {
	l := &Loader{catalog: c, store: s, cfg: cfg}
	l.ctx, l.cancel = context.WithCancel(ctx)
	return l
}

// Start checks that the product, contract and branch exist, then starts a load and returns
// at once. ctx covers only those checks. Errors include catalog.ErrNotFound,
// catalog.ErrNoContract, ErrBusy and ErrClosed.
func (l *Loader) Start(ctx context.Context, product, branch, message string, src Source) (Load, error) {
	version, err := l.catalog.CurrentContract(ctx, product)
	if err != nil {
		return Load{}, fmt.Errorf("start load: %w", err)
	}
	if _, err := l.catalog.GetBranch(ctx, version.ProductID, branch); err != nil {
		return Load{}, fmt.Errorf("start load: %w", err)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.ctx.Err() != nil {
		return Load{}, ErrClosed
	}
	running := 0
	for _, load := range l.loads {
		if load.State == Running {
			running++
		}
	}
	if running >= maxRunning {
		return Load{}, ErrBusy
	}
	l.lastID++
	load := &Load{
		ID: l.lastID, Product: product, Branch: branch, Message: message,
		State: Running, StartedAt: time.Now().UTC(),
	}
	l.loads = append(l.loads, load)
	l.forget()
	// Added under the lock, so that Close cannot start waiting in between.
	l.wg.Add(1)
	go l.run(load, version, src)
	return load.snapshot(), nil
}

// forget drops the oldest finished loads while there are more than keptLoads.
func (l *Loader) forget() {
	excess := len(l.loads) - keptLoads
	l.loads = slices.DeleteFunc(l.loads, func(load *Load) bool {
		if excess <= 0 || load.State == Running {
			return false
		}
		excess--
		return true
	})
}

// run does one load from start to finish. It reads only the fields of load that never change.
func (l *Loader) run(load *Load, version catalog.ContractVersion, src Source) {
	defer l.wg.Done()

	result, err := Run(l.ctx, src, version.Contract, l.store, l.cfg, func(counts Counts) {
		l.mu.Lock()
		defer l.mu.Unlock()
		load.Counts = counts
	})
	var appended catalog.Appended
	if err == nil && len(result.Files) > 0 {
		appended, err = l.commit(version.ProductID, load.Branch, load.Message, result.Files)
	}

	state, message := Succeeded, ""
	switch {
	case err == nil:
	case l.ctx.Err() != nil:
		state = Cancelled
		// Anything but the cancellation itself would otherwise be lost.
		if !errors.Is(err, context.Canceled) {
			slog.Error("load cancelled", "load", load.ID, "err", err)
		}
	default:
		state, message = Failed, "the load failed; the server log has the cause"
		slog.Error("load failed", "load", load.ID, "product", load.Product, "branch", load.Branch, "err", err)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	load.State, load.Error = state, message
	load.Added = appended.Rows
	if appended.Commit != nil {
		load.CommitID = new(appended.Commit.ID)
	}
	load.FinishedAt = new(time.Now().UTC())
}

// commit adds the files to the branch, unless the loader is already stopping.
func (l *Loader) commit(productID int64, branch, message string, files []table.File) (catalog.Appended, error) {
	if err := l.ctx.Err(); err != nil {
		return catalog.Appended{}, err
	}
	objects := make([]catalog.NewObject, len(files))
	for i, file := range files {
		objects[i] = catalog.NewObject{Hash: file.Hash, SizeBytes: file.SizeBytes, RowCount: file.Rows}
	}
	// A commit that is cut off may or may not have happened, so shutdown waits for it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), commitLimit)
	defer cancel()
	return l.catalog.AppendToBranch(ctx, productID, branch, message, objects)
}

// snapshot copies the load, including what its pointers point to.
func (l *Load) snapshot() Load {
	c := *l
	if l.CommitID != nil {
		c.CommitID = new(*l.CommitID)
	}
	if l.FinishedAt != nil {
		c.FinishedAt = new(*l.FinishedAt)
	}
	return c
}

// List returns the running loads and the latest finished ones, newest first.
func (l *Loader) List() []Load {
	l.mu.Lock()
	defer l.mu.Unlock()
	list := make([]Load, 0, len(l.loads))
	for _, load := range slices.Backward(l.loads) {
		list = append(list, load.snapshot())
	}
	return list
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
