package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrNotFound reports that a product, branch, commit or object does not exist.
	ErrNotFound = errors.New("not found")
	// ErrMismatch reports that a hash is already recorded with a different size or row count.
	ErrMismatch = errors.New("recorded with different metadata")
)

// Postgres names the unnamed CHECK (parent_id < id) on commits this way.
const parentOrderConstraint = "commits_check"

// Object is one immutable data file.
type Object struct {
	Hash      string    `json:"hash"`
	SizeBytes int64     `json:"size_bytes"`
	RowCount  int64     `json:"row_count"`
	CreatedAt time.Time `json:"created_at"`
}

// Commit is one version of a product.
type Commit struct {
	ID        int64     `json:"id"`
	ParentID  *int64    `json:"parent_id"`
	Message   string    `json:"message"`
	CreatedAt time.Time `json:"created_at"`
}

// PutObject records a file. Recording the same file again does nothing.
func (c *Catalog) PutObject(ctx context.Context, hash string, sizeBytes, rowCount int64) error {
	// A conflicting insert waits for the other writer, so the read below sees its row.
	tag, err := c.pool.Exec(ctx, `
		INSERT INTO objects (hash, size_bytes, row_count) VALUES ($1, $2, $3)
		ON CONFLICT (hash) DO NOTHING`, hash, sizeBytes, rowCount)
	if err != nil {
		return fmt.Errorf("insert object: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}

	var size, count int64
	err = c.pool.QueryRow(ctx,
		`SELECT size_bytes, row_count FROM objects WHERE hash = $1`, hash,
	).Scan(&size, &count)
	if err != nil {
		return fmt.Errorf("read object: %w", err)
	}
	if size != sizeBytes || count != rowCount {
		return fmt.Errorf("object %s: %w", hash, ErrMismatch)
	}
	return nil
}

// CreateCommit adds a commit and its file list. It does not move any branch.
func (c *Catalog) CreateCommit(ctx context.Context, productID int64, parentID *int64, message string, objectHashes []string) (Commit, error) {
	return createCommit(ctx, c.pool, productID, parentID, message, objectHashes)
}

func createCommit(ctx context.Context, q querier, productID int64, parentID *int64, message string, objectHashes []string) (Commit, error) {
	commit := Commit{ParentID: parentID, Message: message}
	// One statement, so the commit and its file list are stored together or not at all.
	err := q.QueryRow(ctx, `
		WITH new_commit AS (
			INSERT INTO commits (product_id, parent_id, message) VALUES ($1, $2, $3)
			RETURNING id, created_at
		), files AS (
			INSERT INTO commit_objects (commit_id, object_hash)
			SELECT DISTINCT new_commit.id, hash FROM new_commit, unnest($4::text[]) AS hash
		)
		SELECT id, created_at FROM new_commit`,
		productID, parentID, message, objectHashes,
	).Scan(&commit.ID, &commit.CreatedAt)

	// A parent ID that has not been issued yet fails the ordering check before the foreign key.
	if pgErr := asPgError(err); pgErr != nil && (pgErr.Code == foreignKeyViolation ||
		pgErr.Code == checkViolation && pgErr.ConstraintName == parentOrderConstraint) {
		return Commit{}, fmt.Errorf("product, parent commit or object: %w", ErrNotFound)
	}
	if err != nil {
		return Commit{}, fmt.Errorf("insert commit: %w", err)
	}
	return commit, nil
}

// CommitObjects returns the files of a commit, ordered by hash.
func (c *Catalog) CommitObjects(ctx context.Context, commitID int64) ([]Object, error) {
	// The left joins return one empty row for a commit without files, and none for an unknown commit.
	rows, err := c.pool.Query(ctx, `
		SELECT o.hash, o.size_bytes, o.row_count, o.created_at
		FROM commits c
		LEFT JOIN commit_objects co ON co.commit_id = c.id
		LEFT JOIN objects o ON o.hash = co.object_hash
		WHERE c.id = $1
		ORDER BY o.hash`, commitID)
	if err != nil {
		return nil, fmt.Errorf("query commit objects: %w", err)
	}

	objects := []Object{}
	var (
		hash        *string
		size, count *int64
		createdAt   *time.Time
	)
	tag, err := pgx.ForEachRow(rows, []any{&hash, &size, &count, &createdAt}, func() error {
		if hash != nil {
			objects = append(objects, Object{Hash: *hash, SizeBytes: *size, RowCount: *count, CreatedAt: *createdAt})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read commit objects: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil, fmt.Errorf("commit %d: %w", commitID, ErrNotFound)
	}
	return objects, nil
}

// CommitFile returns a file of a commit of the product. Every other file gives ErrNotFound,
// as the store also holds other products' files and quarantined records.
func (c *Catalog) CommitFile(ctx context.Context, product string, commitID int64, hash string) (Object, error) {
	var o Object
	err := c.pool.QueryRow(ctx, `
		SELECT o.hash, o.size_bytes, o.row_count, o.created_at
		FROM products p
		JOIN commits c ON c.product_id = p.id
		JOIN commit_objects co ON co.commit_id = c.id
		JOIN objects o ON o.hash = co.object_hash
		WHERE p.name = $1 AND c.id = $2 AND o.hash = $3`, product, commitID, hash,
	).Scan(&o.Hash, &o.SizeBytes, &o.RowCount, &o.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Object{}, fmt.Errorf("file %s of commit %d: %w", hash, commitID, ErrNotFound)
	}
	if err != nil {
		return Object{}, fmt.Errorf("query commit file: %w", err)
	}
	return o, nil
}

// CreateBranch points a new branch at an existing commit of the same product.
func (c *Catalog) CreateBranch(ctx context.Context, productID int64, name string, commitID int64) (Branch, error) {
	b := Branch{Name: name, HeadCommitID: commitID}
	err := c.pool.QueryRow(ctx, `
		INSERT INTO branches (product_id, name, head_commit_id) VALUES ($1, $2, $3)
		RETURNING updated_at`, productID, name, commitID,
	).Scan(&b.UpdatedAt)

	switch {
	case hasCode(err, uniqueViolation):
		return Branch{}, fmt.Errorf("branch %q: %w", name, ErrExists)
	case hasCode(err, foreignKeyViolation):
		return Branch{}, fmt.Errorf("product or commit %d: %w", commitID, ErrNotFound)
	case err != nil:
		return Branch{}, fmt.Errorf("insert branch: %w", err)
	}
	return b, nil
}

// GetBranch returns one branch of a product.
func (c *Catalog) GetBranch(ctx context.Context, productID int64, name string) (Branch, error) {
	return getBranch(ctx, c.pool, productID, name)
}

func getBranch(ctx context.Context, q querier, productID int64, name string) (Branch, error) {
	b := Branch{Name: name}
	err := q.QueryRow(ctx,
		`SELECT head_commit_id, updated_at FROM branches WHERE product_id = $1 AND name = $2`,
		productID, name,
	).Scan(&b.HeadCommitID, &b.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Branch{}, fmt.Errorf("branch %q: %w", name, ErrNotFound)
	}
	if err != nil {
		return Branch{}, fmt.Errorf("query branch: %w", err)
	}
	return b, nil
}

// BranchHistory returns up to limit commits from the branch head, newest first.
func (c *Catalog) BranchHistory(ctx context.Context, product, branch string, limit int) ([]Commit, error) {
	// The head is always returned, so a smaller limit cannot be honoured.
	if limit < 1 {
		return nil, fmt.Errorf("history limit %d is not positive", limit)
	}
	// The depth condition stops the walk itself, however long the history is.
	rows, err := c.pool.Query(ctx, `
		WITH RECURSIVE history AS (
			SELECT c.id, c.parent_id, c.message, c.created_at, 1 AS depth
			FROM products p
			JOIN branches b ON b.product_id = p.id
			JOIN commits c ON c.id = b.head_commit_id
			WHERE p.name = $1 AND b.name = $2
			UNION ALL
			SELECT c.id, c.parent_id, c.message, c.created_at, h.depth + 1
			FROM history h
			JOIN commits c ON c.id = h.parent_id
			WHERE h.depth < $3
		)
		SELECT id, parent_id, message, created_at FROM history ORDER BY depth`,
		product, branch, limit)
	if err != nil {
		return nil, fmt.Errorf("query history: %w", err)
	}
	commits, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Commit])
	if err != nil {
		return nil, fmt.Errorf("read history: %w", err)
	}
	// A branch always has a head, so no rows means there is no such branch.
	if len(commits) == 0 {
		return nil, fmt.Errorf("branch %q of product %q: %w", branch, product, ErrNotFound)
	}
	return commits, nil
}
