package catalog

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/contract"
)

func TestCommitFile(t *testing.T) {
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
	file := func(n int) NewObject {
		return NewObject{Hash: fmt.Sprintf("%064x", n), SizeBytes: 100 + int64(n), RowCount: 1}
	}
	// load gives a new product one commit with the valid file, and a quarantine file beside it.
	load := func(product string, valid, quarantined NewObject) int64 {
		t.Helper()
		p, err := c.CreateProduct(t.Context(), product)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.CreateEmptyBranch(t.Context(), product, "dev"); err != nil {
			t.Fatal(err)
		}
		version, err := c.PutContract(t.Context(), product, ct)
		if err != nil {
			t.Fatal(err)
		}
		id, err := c.NextLoadID(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		counts := Counts{Read: 2, Valid: 1, Quarantined: 1}
		stored, err := c.FinishLoad(t.Context(), Load{
			ID: id, Product: product, ProductID: p.ID, Branch: "dev", ContractID: version.ID, State: Succeeded,
			Counts: counts, Contracts: []ContractUse{{ContractID: version.ID, Counts: counts}}, StartedAt: time.Now().UTC(),
		}, LoadFiles{Valid: []NewObject{valid}, Quarantined: []NewObject{quarantined}})
		if err != nil {
			t.Fatal(err)
		}
		return *stored.CommitID
	}
	parcels := load("parcels", file(1), file(2))
	crates := load("crates", file(3), file(4))

	got, err := c.CommitFile(t.Context(), "parcels", parcels, file(1).Hash)
	if err != nil || got.Hash != file(1).Hash || got.SizeBytes != 101 || got.RowCount != 1 || got.CreatedAt.IsZero() {
		t.Fatalf("got %+v, %v", got, err)
	}
	for name, test := range map[string]struct {
		product string
		commit  int64
		hash    string
	}{
		"another product's commit":   {"parcels", crates, file(3).Hash},
		"a file of another commit":   {"parcels", parcels, file(3).Hash},
		"a quarantine file":          {"parcels", parcels, file(2).Hash},
		"an unknown product":         {"nothing", parcels, file(1).Hash},
		"an unknown commit":          {"parcels", 1 << 40, file(1).Hash},
		"a hash that does not exist": {"parcels", parcels, file(9).Hash},
	} {
		if got, err := c.CommitFile(t.Context(), test.product, test.commit, test.hash); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s: got %+v, %v; want ErrNotFound", name, got, err)
		}
	}
}
