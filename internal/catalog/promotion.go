package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// CheckStatus is the outcome of one check before a promotion.
type CheckStatus string

const (
	CheckPassed  CheckStatus = "passed"
	CheckFailed  CheckStatus = "failed"
	CheckSkipped CheckStatus = "skipped" // there was nothing to check against
)

// Check is one question asked before a promotion.
type Check struct {
	Name    string      `json:"name"`
	Status  CheckStatus `json:"status"`
	Details []string    `json:"details"`
	// Required checks cannot be overruled, as going ahead would lose data.
	Required bool `json:"required"`
}

// Promotion is a branch that was moved to another branch's commit.
type Promotion struct {
	ID         int64     `json:"id"`
	Source     string    `json:"source"`
	Target     string    `json:"target"`
	FromCommit int64     `json:"from_commit"` // where the target was
	ToCommit   int64     `json:"to_commit"`
	Checks     []Check   `json:"checks"`
	Reason     string    `json:"reason"` // why it went ahead although a check failed
	CreatedAt  time.Time `json:"created_at"`
}

// CommitsSince returns the commits that head has and base does not, newest first. ahead says
// whether base is one of head's ancestors or head itself, so that moving from base to head
// loses nothing.
func (c *Catalog) CommitsSince(ctx context.Context, base, head int64) (commits []Commit, ahead bool, err error) {
	rows, err := c.pool.Query(ctx, `
		WITH RECURSIVE known AS (
			SELECT id, parent_id FROM commits WHERE id = $1
			UNION ALL
			SELECT c.id, c.parent_id FROM known k JOIN commits c ON c.id = k.parent_id
		), path AS (
			SELECT id, parent_id, message, created_at FROM commits
			WHERE id = $2 AND id NOT IN (SELECT id FROM known)
			UNION ALL
			SELECT c.id, c.parent_id, c.message, c.created_at
			FROM path p JOIN commits c ON c.id = p.parent_id
			WHERE c.id NOT IN (SELECT id FROM known)
		)
		SELECT id, parent_id, message, created_at FROM path ORDER BY id DESC`, base, head)
	if err != nil {
		return nil, false, fmt.Errorf("query commits: %w", err)
	}
	commits, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Commit])
	if err != nil {
		return nil, false, fmt.Errorf("read commits: %w", err)
	}
	if len(commits) == 0 {
		return commits, head == base, nil
	}
	oldest := commits[len(commits)-1]
	return commits, oldest.ParentID != nil && *oldest.ParentID == base, nil
}

// LoadsOfCommits returns the loads that made these commits, oldest first.
func (c *Catalog) LoadsOfCommits(ctx context.Context, commitIDs []int64) ([]Load, error) {
	rows, err := c.pool.Query(ctx, `SELECT `+loadColumns+` WHERE l.commit_id = ANY($1) ORDER BY l.id`, commitIDs)
	if err != nil {
		return nil, fmt.Errorf("query loads of commits: %w", err)
	}
	loads, err := pgx.CollectRows(rows, scanLoad)
	if err != nil {
		return nil, fmt.Errorf("read loads of commits: %w", err)
	}
	return loads, nil
}

// Promote moves the target branch from p.FromCommit to p.ToCommit and records it, both or
// neither. If the target is no longer at p.FromCommit it returns ErrConflict.
func (c *Catalog) Promote(ctx context.Context, product string, p Promotion) (Promotion, error) {
	checks, err := json.Marshal(p.Checks)
	if err != nil {
		return Promotion{}, fmt.Errorf("encode checks: %w", err)
	}
	err = pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		var productID int64
		err := tx.QueryRow(ctx, `SELECT id FROM products WHERE name = $1`, product).Scan(&productID)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("product %q: %w", product, ErrNotFound)
		}
		if err != nil {
			return fmt.Errorf("read product: %w", err)
		}
		if _, err := moveBranch(ctx, tx, productID, p.Target, p.FromCommit, p.ToCommit); err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `
			INSERT INTO promotions (product_id, source, target, from_commit_id, to_commit_id, checks, reason)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			RETURNING id, created_at`,
			productID, p.Source, p.Target, p.FromCommit, p.ToCommit, string(checks), p.Reason,
		).Scan(&p.ID, &p.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert promotion: %w", err)
		}
		return nil
	})
	if err != nil {
		return Promotion{}, err
	}
	return p, nil
}

// ListPromotions returns a product's latest promotions, newest first.
func (c *Catalog) ListPromotions(ctx context.Context, product string, limit int) ([]Promotion, error) {
	var exists bool
	if err := c.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM products WHERE name = $1)`, product).Scan(&exists); err != nil {
		return nil, fmt.Errorf("read product: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("product %q: %w", product, ErrNotFound)
	}
	rows, err := c.pool.Query(ctx, `
		SELECT pr.id, pr.source, pr.target, pr.from_commit_id, pr.to_commit_id, pr.checks::text, pr.reason, pr.created_at
		FROM promotions pr JOIN products p ON p.id = pr.product_id
		WHERE p.name = $1 ORDER BY pr.id DESC LIMIT $2`, product, limit)
	if err != nil {
		return nil, fmt.Errorf("query promotions: %w", err)
	}
	promotions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Promotion, error) {
		var p Promotion
		var checks string
		if err := row.Scan(&p.ID, &p.Source, &p.Target, &p.FromCommit, &p.ToCommit, &checks, &p.Reason, &p.CreatedAt); err != nil {
			return Promotion{}, err
		}
		return p, json.Unmarshal([]byte(checks), &p.Checks)
	})
	if err != nil {
		return nil, fmt.Errorf("read promotions: %w", err)
	}
	return promotions, nil
}
