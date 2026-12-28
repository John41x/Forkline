package catalog

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/contract"
)

func TestLoads(t *testing.T) {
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
	p, err := c.CreateProduct(t.Context(), "parcels")
	if err != nil {
		t.Fatal(err)
	}
	root, err := c.CreateEmptyBranch(t.Context(), "parcels", "dev")
	if err != nil {
		t.Fatal(err)
	}
	ct, err := contract.Parse([]byte(`{"columns":[{"name":"a","type":"bool"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	version, err := c.PutContract(t.Context(), "parcels", ct)
	if err != nil {
		t.Fatal(err)
	}

	newLoad := func(state LoadState, valid, quarantined int64) Load {
		t.Helper()
		id, err := c.NextLoadID(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return Load{
			ID: id, Product: "parcels", ProductID: p.ID, Branch: "dev", ContractID: version.ID, Message: "nightly",
			State: state, Counts: Counts{Read: valid + quarantined, Valid: valid, Quarantined: quarantined},
			Reasons: []Reason{}, StartedAt: time.Now().UTC().Truncate(time.Microsecond),
		}
	}
	file := func(n int, rows int64) NewObject {
		return NewObject{Hash: fmt.Sprintf("%064x", n), SizeBytes: 100, RowCount: rows}
	}
	head := func() int64 {
		t.Helper()
		b, err := c.GetBranch(t.Context(), p.ID, "dev")
		if err != nil {
			t.Fatal(err)
		}
		return b.HeadCommitID
	}

	// Nothing may be stored unless every record that was read is in one of the files.
	short := newLoad(Succeeded, 5, 3)
	for name, files := range map[string]LoadFiles{
		"quarantined": {Valid: []NewObject{file(1, 5)}, Quarantined: []NewObject{file(2, 2)}},
		"valid":       {Valid: []NewObject{file(1, 4)}, Quarantined: []NewObject{file(2, 3)}},
	} {
		if _, err := c.FinishLoad(t.Context(), short, files); err == nil {
			t.Fatalf("stored a load with a %s record missing", name)
		}
	}
	unbalanced := newLoad(Failed, 5, 3)
	unbalanced.Read++
	if _, err := c.FinishLoad(t.Context(), unbalanced, LoadFiles{}); !hasCode(err, checkViolation) {
		t.Fatalf("read more than valid and quarantined together: err = %v, want a check violation", err)
	}

	// The load row fails last, and must take the commit with it.
	orphan := newLoad(Succeeded, 5, 0)
	orphan.ContractID = 1 << 40
	if _, err := c.FinishLoad(t.Context(), orphan, LoadFiles{Valid: []NewObject{file(1, 5)}}); !hasCode(err, foreignKeyViolation) {
		t.Fatalf("unknown contract: err = %v, want a foreign key violation", err)
	}
	if got := head(); got != root.HeadCommitID {
		t.Fatalf("branch moved to %d although the load was not stored", got)
	}

	good := newLoad(Succeeded, 5, 3)
	good.Reasons = []Reason{
		{Violation: contract.Violation{Column: "a\x00", Rule: contract.Unexpected}, Records: 2},
		{Violation: contract.Violation{Rule: contract.Malformed}, Records: 1},
	}
	// Not in hash order, and one file twice, as order is what tells records apart.
	quarantined := []NewObject{file(9, 1), file(3, 1), file(9, 1)}
	stored, err := c.FinishLoad(t.Context(), good, LoadFiles{Valid: []NewObject{file(1, 5)}, Quarantined: quarantined})
	if err != nil {
		t.Fatal(err)
	}
	if stored.Added != 5 || stored.CommitID == nil || *stored.CommitID != head() || stored.FinishedAt == nil {
		t.Fatalf("stored as %+v with the branch at %d", stored, head())
	}
	objects, err := c.CommitObjects(t.Context(), head())
	if err != nil || len(objects) != 1 || objects[0].Hash != file(1, 5).Hash {
		t.Fatalf("branch holds %+v, err = %v; want only the valid file", objects, err)
	}
	got, files, err := c.GetLoad(t.Context(), good.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.FinishedAt.Equal(*stored.FinishedAt) || !got.StartedAt.Equal(stored.StartedAt) {
		t.Fatalf("times %v to %v, want %v to %v", got.StartedAt, got.FinishedAt, stored.StartedAt, stored.FinishedAt)
	}
	got.StartedAt, got.FinishedAt = stored.StartedAt, stored.FinishedAt
	if !reflect.DeepEqual(got, stored) {
		t.Fatalf("read back %+v, want %+v", got, stored)
	}
	if len(files) != len(quarantined) {
		t.Fatalf("%d quarantine files, want %d", len(files), len(quarantined))
	}
	for i, f := range files {
		if f.Hash != quarantined[i].Hash {
			t.Fatalf("quarantine file %d is %s, want %s", i, f.Hash, quarantined[i].Hash)
		}
	}

	// A second attempt after an unclear outcome must not count the load twice.
	if _, err := c.FinishLoad(t.Context(), good, LoadFiles{Valid: []NewObject{file(4, 5)}, Quarantined: quarantined}); !hasCode(err, uniqueViolation) {
		t.Fatalf("stored one load twice: err = %v", err)
	}
	if got := head(); got != *stored.CommitID {
		t.Fatalf("branch moved to %d on the second attempt", got)
	}

	// Failed and cancelled loads are listed, but add nothing even if given files.
	failed := newLoad(Failed, 2, 0)
	failed.Error, failed.Added = "it broke", 2
	if got, err := c.FinishLoad(t.Context(), failed, LoadFiles{Valid: []NewObject{file(5, 2)}}); err != nil || got.CommitID != nil || got.Added != 0 {
		t.Fatalf("failed load stored as %+v, err = %v", got, err)
	}
	if got := head(); got != *stored.CommitID {
		t.Fatalf("a failed load moved the branch to %d", got)
	}
	if _, err := c.FinishLoad(t.Context(), newLoad(Running, 0, 0), LoadFiles{}); !hasCode(err, checkViolation) {
		t.Fatalf("stored a running load: err = %v", err)
	}

	loads, err := c.ListLoads(t.Context(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(loads) != 2 || loads[0].ID != failed.ID || loads[0].Error != "it broke" || loads[1].ID != good.ID {
		t.Fatalf("listed %+v, want the failed load, then the good one", loads)
	}
	if loads, err := c.ListLoads(t.Context(), 1); err != nil || len(loads) != 1 || loads[0].ID != failed.ID {
		t.Fatalf("listed %+v with a limit of 1, err = %v", loads, err)
	}
	if _, _, err := c.GetLoad(t.Context(), 1<<40); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown load: err = %v, want ErrNotFound", err)
	}

	// The schema refuses a commit from another product.
	other, err := c.CreateProduct(t.Context(), "orders")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.pool.Exec(t.Context(), `UPDATE loads SET product_id = $1 WHERE id = $2`, other.ID, good.ID)
	if !hasCode(err, foreignKeyViolation) {
		t.Fatalf("load with another product's commit: err = %v", err)
	}
}
