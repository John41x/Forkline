package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// Subtests share one database, so each one works in its own product.
func TestMovingBranches(t *testing.T) {
	t.Parallel()
	url := startPostgres(t)
	if err := Migrate(t.Context(), url); err != nil {
		t.Fatal(err)
	}
	c, err := Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if err := c.PutObject(t.Context(), hashA, 10, 1); err != nil {
		t.Fatal(err)
	}

	// setup creates a product with an empty dev branch.
	setup := func(t *testing.T, name string) (productID, head int64) {
		t.Helper()
		p, err := c.CreateProduct(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		b, err := c.CreateEmptyBranch(t.Context(), name, "dev")
		if err != nil {
			t.Fatal(err)
		}
		return p.ID, b.HeadCommitID
	}
	requireHead := func(t *testing.T, productID int64, branch string, want int64) {
		t.Helper()
		b, err := c.GetBranch(t.Context(), productID, branch)
		if err != nil {
			t.Fatal(err)
		}
		if b.HeadCommitID != want {
			t.Fatalf("%s is at commit %d, want %d", branch, b.HeadCommitID, want)
		}
	}
	requireCommits := func(t *testing.T, productID int64, want int) {
		t.Helper()
		var n int
		if err := c.pool.QueryRow(t.Context(), `SELECT count(*) FROM commits WHERE product_id = $1`, productID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Fatalf("%d commits stored, want %d", n, want)
		}
	}

	t.Run("commit moves only its branch", func(t *testing.T) {
		t.Parallel()
		p, root := setup(t, "commit")
		if _, err := c.ForkBranch(t.Context(), "commit", "uat", "dev"); err != nil {
			t.Fatal(err)
		}
		got, err := c.CommitToBranch(t.Context(), p, "dev", root, "load", []string{hashA})
		if err != nil {
			t.Fatal(err)
		}
		if got.ParentID == nil || *got.ParentID != root {
			t.Fatalf("parent = %v, want %d", got.ParentID, root)
		}
		requireHead(t, p, "dev", got.ID)
		requireHead(t, p, "uat", root)
		objects, err := c.CommitObjects(t.Context(), got.ID)
		if err != nil || len(objects) != 1 || objects[0].Hash != hashA {
			t.Fatalf("objects = %+v, err = %v", objects, err)
		}
	})

	t.Run("one winner per head", func(t *testing.T) {
		t.Parallel()
		p, root := setup(t, "winner")
		const writers = 16
		results := make(chan error, writers)
		for i := range writers {
			go func() {
				_, err := c.CommitToBranch(t.Context(), p, "dev", root, fmt.Sprint(i), []string{hashA})
				results <- err
			}()
		}
		won := 0
		for range writers {
			switch err := <-results; {
			case err == nil:
				won++
			case !errors.Is(err, ErrConflict):
				t.Errorf("err = %v, want ErrConflict", err)
			}
		}
		if won != 1 {
			t.Fatalf("%d writers moved the branch from the same head, want 1", won)
		}
		requireCommits(t, p, 2) // The losers left nothing behind.
	})

	// Reads the head, commits, and starts over on a conflict: the loop ingestion will use.
	t.Run("retrying writers lose nothing", func(t *testing.T) {
		t.Parallel()
		p, _ := setup(t, "retry")
		const writers, each = 8, 5
		var g errgroup.Group
		for w := range writers {
			g.Go(func() error {
				for i := 0; i < each; {
					b, err := c.GetBranch(t.Context(), p, "dev")
					if err != nil {
						return err
					}
					_, err = c.CommitToBranch(t.Context(), p, "dev", b.HeadCommitID, fmt.Sprintf("%d-%d", w, i), nil)
					if errors.Is(err, ErrConflict) {
						continue
					}
					if err != nil {
						return err
					}
					i++
				}
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			t.Fatal(err)
		}
		history, err := c.BranchHistory(t.Context(), "retry", "dev", 1000)
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for _, commit := range history {
			seen[commit.Message] = true
		}
		if want := writers*each + 1; len(history) != want || len(seen) != want {
			t.Fatalf("history has %d commits, %d distinct; want %d", len(history), len(seen), want)
		}
	})

	// Chance rarely puts a move between another writer's check and its write, so
	// hold the row here until the writer is waiting for it.
	t.Run("head moves while a writer waits", func(t *testing.T) {
		t.Parallel()
		p, root := setup(t, "waiting")
		next, err := c.CreateCommit(t.Context(), p, &root, "next", nil)
		if err != nil {
			t.Fatal(err)
		}

		result := make(chan error, 1)
		err = pgx.BeginFunc(t.Context(), c.pool, func(tx pgx.Tx) error {
			if _, err := moveBranch(t.Context(), tx, p, "dev", root, next.ID); err != nil {
				return err
			}
			go func() {
				_, err := c.CommitToBranch(t.Context(), p, "dev", root, "late", nil)
				result <- err
			}()
			return waitForBlocked(t.Context(), tx, 1)
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := <-result; !errors.Is(err, ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
		requireHead(t, p, "dev", next.ID)
		requireCommits(t, p, 2)
	})

	t.Run("move", func(t *testing.T) {
		t.Parallel()
		p, root := setup(t, "move")
		_, foreign := setup(t, "move-other")
		head, err := c.CommitToBranch(t.Context(), p, "dev", root, "load", nil)
		if err != nil {
			t.Fatal(err)
		}

		tests := []struct {
			name, branch string
			from, to     int64
			want         error
		}{
			{"stale head", "dev", root, root, ErrConflict},
			{"unknown branch", "nope", head.ID, root, ErrNotFound},
			{"unknown commit", "dev", head.ID, 1 << 40, ErrNotFound},
			{"commit of another product", "dev", head.ID, foreign, ErrNotFound},
		}
		for _, tt := range tests {
			if _, err := c.MoveBranch(t.Context(), p, tt.branch, tt.from, tt.to); !errors.Is(err, tt.want) {
				t.Errorf("%s: err = %v, want %v", tt.name, err, tt.want)
			}
		}
		requireHead(t, p, "dev", head.ID)

		moved, err := c.MoveBranch(t.Context(), p, "dev", head.ID, root)
		if err != nil {
			t.Fatal(err)
		}
		if moved.HeadCommitID != root {
			t.Fatalf("moved to %d, want %d", moved.HeadCommitID, root)
		}
		requireHead(t, p, "dev", root)
	})

	t.Run("rejected commit leaves nothing", func(t *testing.T) {
		t.Parallel()
		p, root := setup(t, "rejected")
		if _, err := c.CommitToBranch(t.Context(), p, "nope", root, "x", nil); !errors.Is(err, ErrNotFound) {
			t.Errorf("unknown branch: err = %v, want ErrNotFound", err)
		}
		if _, err := c.CommitToBranch(t.Context(), p, "dev", root, "x", []string{strings.Repeat("e", 64)}); !errors.Is(err, ErrNotFound) {
			t.Errorf("unknown object: err = %v, want ErrNotFound", err)
		}
		requireHead(t, p, "dev", root)
		requireCommits(t, p, 1)
	})

	t.Run("new branches", func(t *testing.T) {
		t.Parallel()
		p, root := setup(t, "fork")
		head, err := c.CommitToBranch(t.Context(), p, "dev", root, "load", []string{hashA})
		if err != nil {
			t.Fatal(err)
		}
		uat, err := c.ForkBranch(t.Context(), "fork", "uat", "dev")
		if err != nil {
			t.Fatal(err)
		}
		if uat.Name != "uat" || uat.HeadCommitID != head.ID {
			t.Fatalf("fork = %+v, want uat at commit %d", uat, head.ID)
		}

		for name, tt := range map[string]struct {
			product, branch, from string
			want                  error
		}{
			"taken name":      {"fork", "uat", "dev", ErrExists},
			"unknown source":  {"fork", "prod", "nope", ErrNotFound},
			"unknown product": {"nope", "prod", "dev", ErrNotFound},
		} {
			if _, err := c.ForkBranch(t.Context(), tt.product, tt.branch, tt.from); !errors.Is(err, tt.want) {
				t.Errorf("fork, %s: err = %v, want %v", name, err, tt.want)
			}
		}
		if _, err := c.CreateEmptyBranch(t.Context(), "fork", "dev"); !errors.Is(err, ErrExists) {
			t.Errorf("empty branch with a taken name: err = %v, want ErrExists", err)
		}
		if _, err := c.CreateEmptyBranch(t.Context(), "nope", "dev"); !errors.Is(err, ErrNotFound) {
			t.Errorf("empty branch of an unknown product: err = %v, want ErrNotFound", err)
		}
		requireCommits(t, p, 2) // Neither forking nor a rejected branch adds a commit.
	})
}

// waitForBlocked returns once n sessions are waiting for a lock.
func waitForBlocked(ctx context.Context, tx pgx.Tx, n int) error {
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		// Postgres shows a transaction the same list of sessions every time, which would
		// hide a writer that connected after the first look.
		if _, err := tx.Exec(ctx, `SELECT pg_stat_clear_snapshot()`); err != nil {
			return err
		}
		var blocked int
		err := tx.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0`,
		).Scan(&blocked)
		if err != nil || blocked >= n {
			return err
		}
	}
	return fmt.Errorf("fewer than %d sessions ever waited", n)
}
