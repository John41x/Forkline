package catalog

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// NewObject is a stored file that is about to be recorded.
type NewObject struct {
	Hash      string
	SizeBytes int64
	RowCount  int64
}

// Appended says what AppendToBranch changed.
type Appended struct {
	Commit *Commit // nil when the branch already had every file
	Rows   int64   // rows in the files the branch did not have before
}

// AppendToBranch records files and adds them to whatever the branch holds, in one commit.
// If the branch moves meanwhile it starts again from the new head. A branch is a set of
// files, so one it already has is not added twice, which makes repeating an append safe.
func (c *Catalog) AppendToBranch(ctx context.Context, productID int64, branch, message string, files []NewObject) (Appended, error) {
	if err := c.putObjects(ctx, files); err != nil {
		return Appended{}, err
	}
	hashes := make([]string, len(files))
	for i, file := range files {
		hashes[i] = file.Hash
	}
	for {
		head, err := c.GetBranch(ctx, productID, branch)
		if err != nil {
			return Appended{}, err
		}
		appended, err := c.appendAt(ctx, productID, branch, head.HeadCommitID, message, hashes)
		// A conflict means another writer finished, so the writers as a whole always progress.
		if !errors.Is(err, ErrConflict) {
			return appended, err
		}
	}
}

// appendAt commits the files on top of head, or returns ErrConflict if the branch is not there.
func (c *Catalog) appendAt(ctx context.Context, productID int64, branch string, head int64, message string, hashes []string) (Appended, error) {
	var result Appended
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		var files int
		err := tx.QueryRow(ctx, `
			SELECT count(*), coalesce(sum(row_count), 0)::bigint FROM objects
			WHERE hash = ANY($2) AND hash NOT IN (SELECT object_hash FROM commit_objects WHERE commit_id = $1)`,
			head, hashes,
		).Scan(&files, &result.Rows)
		if err != nil {
			return fmt.Errorf("compare files: %w", err)
		}
		if files == 0 {
			return nil
		}

		commit := Commit{ParentID: &head, Message: message}
		// The old file list is copied inside the database, not sent back and forth.
		err = tx.QueryRow(ctx, `
			WITH new_commit AS (
				INSERT INTO commits (product_id, parent_id, message) VALUES ($1, $2, $3)
				RETURNING id, created_at
			), files AS (
				INSERT INTO commit_objects (commit_id, object_hash)
				SELECT new_commit.id, hash FROM new_commit, (
					SELECT object_hash AS hash FROM commit_objects WHERE commit_id = $2
					UNION
					SELECT unnest($4::text[])
				) AS combined
			)
			SELECT id, created_at FROM new_commit`,
			productID, head, message, hashes,
		).Scan(&commit.ID, &commit.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert commit: %w", err)
		}
		// Last, so the branch stays locked only for the move, not while files are listed.
		if _, err := moveBranch(ctx, tx, productID, branch, head, commit.ID); err != nil {
			return err
		}
		result.Commit = &commit
		return nil
	})
	if err != nil {
		return Appended{}, err
	}
	return result, nil
}

// putObjects is PutObject for many files in one round trip.
func (c *Catalog) putObjects(ctx context.Context, files []NewObject) error {
	hashes := make([]string, len(files))
	sizes := make([]int64, len(files))
	counts := make([]int64, len(files))
	for i, file := range files {
		hashes[i], sizes[i], counts[i] = file.Hash, file.SizeBytes, file.RowCount
	}
	// Every writer inserts in hash order, so two that share files cannot deadlock.
	_, err := c.pool.Exec(ctx, `
		INSERT INTO objects (hash, size_bytes, row_count)
		SELECT * FROM unnest($1::text[], $2::bigint[], $3::bigint[]) AS f (hash, size, count) ORDER BY hash
		ON CONFLICT (hash) DO NOTHING`, hashes, sizes, counts)
	if err != nil {
		return fmt.Errorf("insert objects: %w", err)
	}
	var mismatch *string
	err = c.pool.QueryRow(ctx, `
		SELECT min(o.hash) FROM objects o
		JOIN unnest($1::text[], $2::bigint[], $3::bigint[]) AS f (hash, size, count) ON f.hash = o.hash
		WHERE o.size_bytes <> f.size OR o.row_count <> f.count`, hashes, sizes, counts,
	).Scan(&mismatch)
	if err != nil {
		return fmt.Errorf("check objects: %w", err)
	}
	if mismatch != nil {
		return fmt.Errorf("object %s: %w", *mismatch, ErrMismatch)
	}
	return nil
}
