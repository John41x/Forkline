package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/jackc/pgx/v5"
)

// LoadState is where a load has got to. Only finished loads are stored.
type LoadState string

// The states. Every load ends in one of the last three.
const (
	Running   LoadState = "running"
	Succeeded LoadState = "succeeded"
	Failed    LoadState = "failed"
	Cancelled LoadState = "cancelled" // the server shut down first; the branch is unchanged
)

// Counts says what became of the records of a load. Read is always Valid + Quarantined.
type Counts struct {
	Read        int64 `json:"read"`
	Valid       int64 `json:"valid"`
	Quarantined int64 `json:"quarantined"`
}

// Reason counts the records that broke one rule in one column. A record that broke
// several is counted under each, so reasons can add up to more than Counts.Quarantined.
type Reason struct {
	contract.Violation
	Records int64 `json:"records"`
}

// Load is one run of ingestion into a branch.
type Load struct {
	ID         int64     `json:"id"`
	Product    string    `json:"product"`
	ProductID  int64     `json:"-"`
	Branch     string    `json:"branch"`
	ContractID int64     `json:"contract_id"`
	Message    string    `json:"message"`
	State      LoadState `json:"state"`
	Counts
	// Added is how many valid rows are new to the branch. Fewer than Valid means that
	// some files were there already, for example from the same load run earlier.
	Added      int64      `json:"added"`
	CommitID   *int64     `json:"commit_id"` // nil until committed, or when nothing was new
	Reasons    []Reason   `json:"reasons"`
	Error      string     `json:"error"` // safe to show; the cause is only logged
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
}

// LoadFiles are the files a load wrote, in the order of the source.
type LoadFiles struct {
	Valid       []NewObject
	Quarantined []NewObject
}

// NextLoadID reserves an ID, so that a load has the same one while it runs and once stored.
func (c *Catalog) NextLoadID(ctx context.Context) (int64, error) {
	var id int64
	if err := c.pool.QueryRow(ctx, `SELECT nextval(pg_get_serial_sequence('loads', 'id'))`).Scan(&id); err != nil {
		return 0, fmt.Errorf("reserve load ID: %w", err)
	}
	return id, nil
}

// FinishLoad stores a finished load and returns it with Added, CommitID and FinishedAt set.
// If it succeeded, its valid files are added to whatever the branch holds, in the same
// transaction, so the branch never has data whose load and quarantine are unknown.
// If the branch moves meanwhile it starts again from the new head.
func (c *Catalog) FinishLoad(ctx context.Context, load Load, files LoadFiles) (Load, error) {
	if load.State != Succeeded {
		files, load.Added, load.CommitID = LoadFiles{}, 0, nil
	} else if rowsIn(files.Valid) != load.Valid || rowsIn(files.Quarantined) != load.Quarantined {
		return Load{}, fmt.Errorf("finish load %d: files hold %d valid and %d quarantined rows, not %d and %d",
			load.ID, rowsIn(files.Valid), rowsIn(files.Quarantined), load.Valid, load.Quarantined)
	}
	if err := c.putObjects(ctx, append(append([]NewObject(nil), files.Valid...), files.Quarantined...)); err != nil {
		return Load{}, err
	}
	for {
		stored, err := c.finishLoad(ctx, load, files)
		// A conflict means another writer finished, so the writers as a whole always progress.
		if !errors.Is(err, ErrConflict) {
			return stored, err
		}
	}
}

func (c *Catalog) finishLoad(ctx context.Context, load Load, files LoadFiles) (Load, error) {
	if load.Reasons == nil {
		load.Reasons = []Reason{}
	}
	reasons, err := json.Marshal(load.Reasons)
	if err != nil {
		return Load{}, fmt.Errorf("encode reasons: %w", err)
	}
	err = pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		if load.State == Succeeded {
			head, err := getBranch(ctx, tx, load.ProductID, load.Branch)
			if err != nil {
				return err
			}
			result, err := appendFiles(ctx, tx, load.ProductID, load.Branch, head.HeadCommitID, load.Message, hashesOf(files.Valid))
			if err != nil {
				return err
			}
			load.Added = result.rows
			if result.commit != nil {
				load.CommitID = &result.commit.ID
			}
		}
		// The branch row is locked from here to the end, so what is left is kept short.
		err := tx.QueryRow(ctx, `
			WITH new_load AS (
				INSERT INTO loads (id, product_id, branch, contract_id, message, state, read, valid,
					quarantined, added, commit_id, reasons, error, started_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
				RETURNING finished_at
			), files AS (
				INSERT INTO quarantine_files (load_id, position, object_hash)
				SELECT $1, f.position, f.hash FROM unnest($15::text[]) WITH ORDINALITY AS f (hash, position)
			)
			SELECT finished_at FROM new_load`,
			load.ID, load.ProductID, load.Branch, load.ContractID, load.Message, load.State, load.Read, load.Valid,
			load.Quarantined, load.Added, load.CommitID, string(reasons), load.Error, load.StartedAt,
			hashesOf(files.Quarantined),
		).Scan(&load.FinishedAt)
		if err != nil {
			return fmt.Errorf("insert load: %w", err)
		}
		return nil
	})
	if err != nil {
		return Load{}, err
	}
	return load, nil
}

const loadColumns = `
	l.id, p.name, l.product_id, l.branch, l.contract_id, l.message, l.state, l.read, l.valid,
	l.quarantined, l.added, l.commit_id, l.reasons::text, l.error, l.started_at, l.finished_at
	FROM loads l JOIN products p ON p.id = l.product_id`

func scanLoad(row pgx.CollectableRow) (Load, error) {
	var l Load
	var reasons string
	err := row.Scan(&l.ID, &l.Product, &l.ProductID, &l.Branch, &l.ContractID, &l.Message, &l.State, &l.Read, &l.Valid,
		&l.Quarantined, &l.Added, &l.CommitID, &reasons, &l.Error, &l.StartedAt, &l.FinishedAt)
	if err != nil {
		return Load{}, err
	}
	return l, json.Unmarshal([]byte(reasons), &l.Reasons)
}

// ListLoads returns the latest finished loads of every product, newest first.
func (c *Catalog) ListLoads(ctx context.Context, limit int) ([]Load, error) {
	rows, err := c.pool.Query(ctx, `SELECT `+loadColumns+` ORDER BY l.id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("query loads: %w", err)
	}
	loads, err := pgx.CollectRows(rows, scanLoad)
	if err != nil {
		return nil, fmt.Errorf("read loads: %w", err)
	}
	return loads, nil
}

// GetLoad returns a finished load and the files of its quarantined records, in the order
// of the source.
func (c *Catalog) GetLoad(ctx context.Context, id int64) (Load, []Object, error) {
	rows, err := c.pool.Query(ctx, `SELECT `+loadColumns+` WHERE l.id = $1`, id)
	if err != nil {
		return Load{}, nil, fmt.Errorf("query load: %w", err)
	}
	load, err := pgx.CollectExactlyOneRow(rows, scanLoad)
	if errors.Is(err, pgx.ErrNoRows) {
		return Load{}, nil, fmt.Errorf("load %d: %w", id, ErrNotFound)
	}
	if err != nil {
		return Load{}, nil, fmt.Errorf("read load: %w", err)
	}
	rows, err = c.pool.Query(ctx, `
		SELECT o.hash, o.size_bytes, o.row_count, o.created_at
		FROM quarantine_files q JOIN objects o ON o.hash = q.object_hash
		WHERE q.load_id = $1 ORDER BY q.position`, id)
	if err != nil {
		return Load{}, nil, fmt.Errorf("query quarantine files: %w", err)
	}
	files, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Object])
	if err != nil {
		return Load{}, nil, fmt.Errorf("read quarantine files: %w", err)
	}
	return load, files, nil
}

func rowsIn(files []NewObject) (rows int64) {
	for _, file := range files {
		rows += file.RowCount
	}
	return rows
}

func hashesOf(files []NewObject) []string {
	hashes := make([]string, len(files))
	for i, file := range files {
		hashes[i] = file.Hash
	}
	return hashes
}
