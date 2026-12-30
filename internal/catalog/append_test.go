package catalog

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/contract"
	"golang.org/x/sync/errgroup"
)

// Subtests share one database, so each one works in its own product and hashes.
func TestLoadsAppendToBranch(t *testing.T) {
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

	ct, err := contract.Parse([]byte(`{"columns":[{"name":"a","type":"bool"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	setup := func(t *testing.T, name string) (productID int64) {
		t.Helper()
		p, err := c.CreateProduct(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.CreateEmptyBranch(t.Context(), name, "dev"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.PutContract(t.Context(), name, ct); err != nil {
			t.Fatal(err)
		}
		return p.ID
	}
	file := func(n int, rows int64) NewObject {
		return NewObject{Hash: fmt.Sprintf("%064x", n), SizeBytes: 100, RowCount: rows}
	}
	// load stores a successful load of these files.
	load := func(ctx context.Context, productID int64, branch string, files []NewObject) (Load, error) {
		id, err := c.NextLoadID(ctx)
		if err != nil {
			return Load{}, err
		}
		var contractID int64
		if err := c.pool.QueryRow(ctx, `SELECT max(id) FROM contracts WHERE product_id = $1`, productID).Scan(&contractID); err != nil {
			return Load{}, err
		}
		rows := rowsIn(files)
		var uses []ContractUse
		if rows > 0 {
			uses = []ContractUse{{ContractID: contractID, Counts: Counts{Read: rows, Valid: rows}}}
		}
		return c.FinishLoad(ctx, Load{
			ID: id, ProductID: productID, Branch: branch, ContractID: contractID, Message: "load", State: Succeeded,
			Counts: Counts{Read: rows, Valid: rows}, Contracts: uses, StartedAt: time.Now(),
		}, LoadFiles{Valid: files})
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
		first, err := load(t.Context(), p, "dev", []NewObject{two, one, two})
		if err != nil || first.Added != 12 || first.CommitID == nil {
			t.Fatalf("first = %+v, err = %v; want 12 rows", first, err)
		}
		second, err := load(t.Context(), p, "dev", []NewObject{three, one})
		if err != nil || second.Added != 9 || second.CommitID == nil {
			t.Fatalf("second = %+v, err = %v; want 9 rows", second, err)
		}
		hashes, rows := held(t, p)
		if !slices.Equal(hashes, []string{one.Hash, two.Hash, three.Hash}) || rows != 21 {
			t.Fatalf("branch holds %v with %d rows", hashes, rows)
		}

		again, err := load(t.Context(), p, "dev", []NewObject{one, three})
		if err != nil || again.Added != 0 || again.CommitID != nil {
			t.Fatalf("repeat = %+v, err = %v; want no commit", again, err)
		}
		if b, err := c.GetBranch(t.Context(), p, "dev"); err != nil || b.HeadCommitID != *second.CommitID {
			t.Fatalf("branch = %+v, err = %v; want it still at %d", b, err, *second.CommitID)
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
				got, err := load(t.Context(), p, "dev", files)
				added[i] = got.Added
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
		if _, err := load(t.Context(), p, "nope", []NewObject{file(0x41, 1)}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("unknown branch: err = %v, want ErrNotFound", err)
		}
		if _, err := load(t.Context(), p, "dev", []NewObject{file(0x42, 1), file(0x41, 2)}); !errors.Is(err, ErrMismatch) {
			t.Fatalf("changed row count: err = %v, want ErrMismatch", err)
		}
		if hashes, _ := held(t, p); len(hashes) != 0 {
			t.Fatalf("branch holds %v after failed appends", hashes)
		}
	})
}
