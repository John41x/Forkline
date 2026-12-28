package catalog

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrConflict reports that a branch no longer points at the commit the caller expected.
var ErrConflict = errors.New("branch head has moved")

// CommitToBranch adds a commit on top of head and moves the branch to it. If
// the branch no longer points at head it returns ErrConflict and stores nothing.
func (c *Catalog) CommitToBranch(ctx context.Context, productID int64, branch string, head int64, message string, objectHashes []string) (Commit, error) {
	var commit Commit
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		var err error
		if commit, err = createCommit(ctx, tx, productID, &head, message, objectHashes); err != nil {
			return err
		}
		// Last, so the branch stays locked only for the move, not while files are listed.
		_, err = moveBranch(ctx, tx, productID, branch, head, commit.ID)
		return err
	})
	if err != nil {
		return Commit{}, err
	}
	return commit, nil
}

// MoveBranch points a branch at an existing commit of the same product, or
// returns ErrConflict if the branch no longer points at from. The target may be
// any commit, including an older one.
func (c *Catalog) MoveBranch(ctx context.Context, productID int64, name string, from, to int64) (Branch, error) {
	return moveBranch(ctx, c.pool, productID, name, from, to)
}

func moveBranch(ctx context.Context, q querier, productID int64, name string, from, to int64) (Branch, error) {
	b := Branch{Name: name, HeadCommitID: to}
	// The comparison is part of the update. A second writer waits for the row
	// lock, then Postgres compares again using the new head.
	err := q.QueryRow(ctx, `
		UPDATE branches SET head_commit_id = $4, updated_at = now()
		WHERE product_id = $1 AND name = $2 AND head_commit_id = $3
		RETURNING updated_at`, productID, name, from, to,
	).Scan(&b.UpdatedAt)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		current, err := getBranch(ctx, q, productID, name)
		if err != nil {
			return Branch{}, err
		}
		return Branch{}, fmt.Errorf("branch %q is at commit %d, not %d: %w", name, current.HeadCommitID, from, ErrConflict)
	case hasCode(err, foreignKeyViolation):
		return Branch{}, fmt.Errorf("commit %d: %w", to, ErrNotFound)
	case err != nil:
		return Branch{}, fmt.Errorf("move branch: %w", err)
	}
	return b, nil
}

// ForkBranch creates a branch at the current head of another branch.
func (c *Catalog) ForkBranch(ctx context.Context, product, name, from string) (Branch, error) {
	return c.insertBranch(ctx, name, fmt.Sprintf("branch %q of product %q", from, product), `
		INSERT INTO branches (product_id, name, head_commit_id)
		SELECT b.product_id, $2, b.head_commit_id
		FROM products p JOIN branches b ON b.product_id = p.id
		WHERE p.name = $1 AND b.name = $3
		RETURNING head_commit_id, updated_at`, product, name, from)
}

// CreateEmptyBranch creates a branch at a new first commit that has no files.
func (c *Catalog) CreateEmptyBranch(ctx context.Context, product, name string) (Branch, error) {
	// One statement, so a taken name does not leave the commit behind.
	return c.insertBranch(ctx, name, fmt.Sprintf("product %q", product), `
		WITH root AS (
			INSERT INTO commits (product_id, message)
			SELECT id, 'empty start' FROM products WHERE name = $1
			RETURNING product_id, id
		)
		INSERT INTO branches (product_id, name, head_commit_id)
		SELECT product_id, $2, id FROM root
		RETURNING head_commit_id, updated_at`, product, name)
}

// insertBranch runs a query that inserts one branch, or none if its source does not exist.
func (c *Catalog) insertBranch(ctx context.Context, name, source, query string, args ...any) (Branch, error) {
	b := Branch{Name: name}
	err := c.pool.QueryRow(ctx, query, args...).Scan(&b.HeadCommitID, &b.UpdatedAt)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return Branch{}, fmt.Errorf("%s: %w", source, ErrNotFound)
	case hasCode(err, uniqueViolation):
		return Branch{}, fmt.Errorf("branch %q: %w", name, ErrExists)
	case err != nil:
		return Branch{}, fmt.Errorf("insert branch: %w", err)
	}
	return b, nil
}
