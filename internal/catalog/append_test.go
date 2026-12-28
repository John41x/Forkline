package catalog

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"golang.org/x/sync/errgroup"
)

// Subtests share one database, so each one works in its own product and hashes.
func TestAppendToBranch(t *testing.T) {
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

	setup := func(t *testing.T, name string) (productID int64) {
		t.Helper()
		p, err := c.CreateProduct(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.CreateEmptyBranch(t.Context(), name, "dev"); err != nil {
			t.Fatal(err)
		}
		return p.ID
	}
	file := func(n int, rows int64) NewObject {
		return NewObject{Hash: fmt.Sprintf("%064x", n), SizeBytes: 100, RowCount: rows}
	}
	// held returns what is on the dev branch: its hashes, in order, and their rows.
	held := func(t *testing.T, productID int64) (hashes []string, rows int64) {
		t.Helper()
		b, err := c.GetBranch(t.Context(), productID, "dev")
		if err != nil {
			t.Fatal(err)
		}
		objects, err := c.CommitObjects(t.Context(), b.HeadCommitID)
		if err != nil {
			t.Fatal(err)
		}
		for _, object := range objects {
			hashes = append(hashes, object.Hash)
			rows += object.RowCount
		}
		return hashes, rows
	}

	t.Run("keeps old files and counts only new rows", func(t *testing.T) {
		t.Parallel()
		p := setup(t, "union")
		one, two, three := file(0x11, 5), file(0x12, 7), file(0x13, 9)
		first, err := c.AppendToBranch(t.Context(), p, "dev", "first", []NewObject{two, one, two})
		if err != nil || first.Rows != 12 || first.Commit == nil {
			t.Fatalf("first = %+v, err = %v; want 12 rows", first, err)
		}
		second, err := c.AppendToBranch(t.Context(), p, "dev", "second", []NewObject{three, one})
		if err != nil || second.Rows != 9 || second.Commit == nil || *second.Commit.ParentID != first.Commit.ID {
			t.Fatalf("second = %+v, err = %v; want 9 rows on top of %d", second, err, first.Commit.ID)
		}
		hashes, rows := held(t, p)
		if !slices.Equal(hashes, []string{one.Hash, two.Hash, three.Hash}) || rows != 21 {
			t.Fatalf("branch holds %v with %d rows", hashes, rows)
		}

		again, err := c.AppendToBranch(t.Context(), p, "dev", "again", []NewObject{one, three})
		if err != nil || again.Rows != 0 || again.Commit != nil {
			t.Fatalf("repeat = %+v, err = %v; want no commit", again, err)
		}
		if b, err := c.GetBranch(t.Context(), p, "dev"); err != nil || b.HeadCommitID != second.Commit.ID {
			t.Fatalf("branch = %+v, err = %v; want it still at %d", b, err, second.Commit.ID)
		}
	})

	// Every writer shares files with the others, given in a different order each time.
	t.Run("concurrent writers lose nothing", func(t *testing.T) {
		t.Parallel()
		p := setup(t, "race")
		const writers, shared = 16, 50
		added := make([]int64, writers)
		var group errgroup.Group
		for i := range writers {
			group.Go(func() error {
				files := []NewObject{file(0x2000+i, 3)}
				for n := range shared {
					files = append(files, file(0x3000+(n*7+i)%shared, 1))
				}
				got, err := c.AppendToBranch(t.Context(), p, "dev", "load", files)
				added[i] = got.Rows
				return err
			})
		}
		if err := group.Wait(); err != nil {
			t.Fatal(err)
		}
		var sum int64
		for _, rows := range added {
			sum += rows
		}
		hashes, rows := held(t, p)
		if len(hashes) != writers+shared || rows != writers*3+shared || sum != rows {
			t.Fatalf("%d files and %d rows held, %d rows reported added", len(hashes), rows, sum)
		}
	})

	t.Run("errors change nothing", func(t *testing.T) {
		t.Parallel()
		p := setup(t, "errors")
		if _, err := c.AppendToBranch(t.Context(), p, "nope", "x", []NewObject{file(0x41, 1)}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("unknown branch: err = %v, want ErrNotFound", err)
		}
		if _, err := c.AppendToBranch(t.Context(), p, "dev", "x", []NewObject{file(0x42, 1), file(0x41, 2)}); !errors.Is(err, ErrMismatch) {
			t.Fatalf("changed row count: err = %v, want ErrMismatch", err)
		}
		if hashes, _ := held(t, p); len(hashes) != 0 {
			t.Fatalf("branch holds %v after failed appends", hashes)
		}
	})
}
