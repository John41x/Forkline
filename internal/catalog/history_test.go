package catalog

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"golang.org/x/sync/errgroup"
)

var (
	hashA = strings.Repeat("a", 64)
	hashB = strings.Repeat("b", 64)
)

// Subtests share one database, so each one works in its own products and hashes.
func TestHistory(t *testing.T) {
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

	for _, hash := range []string{hashA, hashB} {
		if err := c.PutObject(t.Context(), hash, 10, 1); err != nil {
			t.Fatal(err)
		}
	}

	product := func(t *testing.T, name string) int64 {
		t.Helper()
		p, err := c.CreateProduct(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		return p.ID
	}
	commit := func(t *testing.T, productID int64, parent *int64, message string, hashes ...string) int64 {
		t.Helper()
		got, err := c.CreateCommit(t.Context(), productID, parent, message, hashes)
		if err != nil {
			t.Fatal(err)
		}
		return got.ID
	}
	branch := func(t *testing.T, productID int64, name string, commitID int64) {
		t.Helper()
		if _, err := c.CreateBranch(t.Context(), productID, name, commitID); err != nil {
			t.Fatal(err)
		}
	}
	// stored counts a product's commits and file list entries.
	stored := func(t *testing.T, productID int64) (commits, files int) {
		t.Helper()
		err := c.pool.QueryRow(t.Context(), `
			SELECT count(DISTINCT c.id), count(co.object_hash)
			FROM commits c LEFT JOIN commit_objects co ON co.commit_id = c.id
			WHERE c.product_id = $1`, productID).Scan(&commits, &files)
		if err != nil {
			t.Fatal(err)
		}
		return commits, files
	}
	messages := func(t *testing.T, product, branch string, limit int) []string {
		t.Helper()
		commits, err := c.BranchHistory(t.Context(), product, branch, limit)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, commit := range commits {
			got = append(got, commit.Message)
		}
		return got
	}

	t.Run("concurrent puts of one object", func(t *testing.T) {
		t.Parallel()
		hash := strings.Repeat("c", 64)
		var g errgroup.Group
		for range 16 {
			g.Go(func() error { return c.PutObject(t.Context(), hash, 10, 1) })
		}
		if err := g.Wait(); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := c.pool.QueryRow(t.Context(), `SELECT count(*) FROM objects WHERE hash = $1`, hash).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("%d rows, want 1", n)
		}
	})

	t.Run("mismatched object", func(t *testing.T) {
		t.Parallel()
		hash := strings.Repeat("d", 64)
		if err := c.PutObject(t.Context(), hash, 10, 1); err != nil {
			t.Fatal(err)
		}
		for _, changed := range [][2]int64{{11, 1}, {10, 2}} {
			if err := c.PutObject(t.Context(), hash, changed[0], changed[1]); !errors.Is(err, ErrMismatch) {
				t.Fatalf("size and rows %v: err = %v, want ErrMismatch", changed, err)
			}
		}
		var size, rows int64
		if err := c.pool.QueryRow(t.Context(), `SELECT size_bytes, row_count FROM objects WHERE hash = $1`, hash).Scan(&size, &rows); err != nil {
			t.Fatal(err)
		}
		if size != 10 || rows != 1 {
			t.Fatalf("object = %d bytes, %d rows; want the original 10 and 1", size, rows)
		}
	})

	t.Run("commit file list", func(t *testing.T) {
		t.Parallel()
		p := product(t, "files")
		id := commit(t, p, nil, "files", hashB, hashA, hashB)
		objects, err := c.CommitObjects(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if len(objects) != 2 || objects[0].Hash != hashA || objects[1].Hash != hashB || objects[0].SizeBytes != 10 || objects[0].RowCount != 1 {
			t.Fatalf("objects = %+v, want a then b once each", objects)
		}

		empty, err := c.CommitObjects(t.Context(), commit(t, p, &id, "empty"))
		if err != nil || empty == nil || len(empty) != 0 {
			t.Fatalf("objects = %#v, err = %v; want an empty slice", empty, err)
		}
		if _, err := c.CommitObjects(t.Context(), 1<<40); !errors.Is(err, ErrNotFound) {
			t.Fatalf("unknown commit: err = %v, want ErrNotFound", err)
		}
	})

	t.Run("rejected commit leaves nothing", func(t *testing.T) {
		t.Parallel()
		p := product(t, "rejected")
		other := product(t, "rejected-other")
		foreign := commit(t, other, nil, "foreign")
		unknown, unissued := int64(0), int64(1<<40)

		tests := []struct {
			name    string
			product int64
			parent  *int64
			hashes  []string
		}{
			{"unknown object beside a known one", p, nil, []string{hashA, strings.Repeat("e", 64)}},
			{"unknown product", 1 << 40, nil, []string{hashA}},
			{"parent in another product", p, &foreign, []string{hashA}},
			{"unknown parent", p, &unknown, []string{hashA}},
			{"parent ID not issued yet", p, &unissued, []string{hashA}},
		}
		for _, tt := range tests {
			if _, err := c.CreateCommit(t.Context(), tt.product, tt.parent, "x", tt.hashes); !errors.Is(err, ErrNotFound) {
				t.Errorf("%s: err = %v, want ErrNotFound", tt.name, err)
			}
		}
		if commits, files := stored(t, p); commits != 0 || files != 0 {
			t.Fatalf("stored %d commits and %d files, want none", commits, files)
		}
	})

	t.Run("branches", func(t *testing.T) {
		t.Parallel()
		p := product(t, "branching")
		other := product(t, "branching-other")
		head := commit(t, p, nil, "first", hashA, hashB)
		commits, files := stored(t, p)

		created, err := c.CreateBranch(t.Context(), p, "dev", head)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.GetBranch(t.Context(), p, "dev")
		if err != nil {
			t.Fatal(err)
		}
		if got != created || got.HeadCommitID != head {
			t.Fatalf("got %+v, created %+v, want head %d", got, created, head)
		}
		if gotCommits, gotFiles := stored(t, p); gotCommits != commits || gotFiles != files {
			t.Fatalf("branching changed commits %d->%d, files %d->%d", commits, gotCommits, files, gotFiles)
		}

		tests := []struct {
			name    string
			product int64
			branch  string
			commit  int64
			want    error
		}{
			{"taken name", p, "dev", head, ErrExists},
			{"commit of another product", other, "dev", head, ErrNotFound},
			{"unknown commit", p, "uat", 1 << 40, ErrNotFound},
			{"unknown product", 1 << 40, "uat", head, ErrNotFound},
		}
		for _, tt := range tests {
			if _, err := c.CreateBranch(t.Context(), tt.product, tt.branch, tt.commit); !errors.Is(err, tt.want) {
				t.Errorf("%s: err = %v, want %v", tt.name, err, tt.want)
			}
		}
		if _, err := c.GetBranch(t.Context(), other, "dev"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("branch of another product: err = %v, want ErrNotFound", err)
		}
	})

	t.Run("history of diverged branches", func(t *testing.T) {
		t.Parallel()
		p := product(t, "diverged")
		root := commit(t, p, nil, "root")
		shared := commit(t, p, &root, "shared")
		// Interleaved, so ordering by ID alone would mix the branches.
		dev1 := commit(t, p, &shared, "dev1")
		uat1 := commit(t, p, &shared, "uat1")
		dev2 := commit(t, p, &dev1, "dev2")
		branch(t, p, "dev", dev2)
		branch(t, p, "uat", uat1)

		other := product(t, "diverged-other")
		branch(t, other, "dev", commit(t, other, nil, "other"))

		tests := []struct {
			product, branch string
			limit           int
			want            []string
		}{
			{"diverged", "dev", 50, []string{"dev2", "dev1", "shared", "root"}},
			{"diverged", "uat", 50, []string{"uat1", "shared", "root"}},
			{"diverged", "dev", 2, []string{"dev2", "dev1"}},
			{"diverged-other", "dev", 50, []string{"other"}},
		}
		for _, tt := range tests {
			if got := messages(t, tt.product, tt.branch, tt.limit); !slices.Equal(got, tt.want) {
				t.Errorf("%s/%s limit %d = %v, want %v", tt.product, tt.branch, tt.limit, got, tt.want)
			}
		}

		history, err := c.BranchHistory(t.Context(), "diverged", "dev", 50)
		if err != nil {
			t.Fatal(err)
		}
		if history[0].ParentID == nil || *history[0].ParentID != dev1 || history[3].ParentID != nil {
			t.Fatalf("parents wrong in %+v", history)
		}
		for _, missing := range [][2]string{{"diverged", "nope"}, {"nope", "dev"}, {"diverged-other", "uat"}} {
			if _, err := c.BranchHistory(t.Context(), missing[0], missing[1], 50); !errors.Is(err, ErrNotFound) {
				t.Errorf("%v: err = %v, want ErrNotFound", missing, err)
			}
		}
	})
}
