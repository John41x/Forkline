package catalog

import (
	"errors"
	"testing"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/jackc/pgx/v5"
)

func TestContracts(t *testing.T) {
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
	for _, name := range []string{"orders", "shipments"} {
		if _, err := c.CreateProduct(t.Context(), name); err != nil {
			t.Fatal(err)
		}
	}
	parse := func(body string) contract.Contract {
		t.Helper()
		ct, err := contract.Parse([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		return ct
	}

	if _, err := c.CurrentContract(t.Context(), "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown product: err = %v, want ErrNotFound", err)
	}
	if _, err := c.CurrentContract(t.Context(), "shipments"); !errors.Is(err, ErrNoContract) {
		t.Fatalf("no contract yet: err = %v, want ErrNoContract", err)
	}
	if _, err := c.PutContract(t.Context(), "nope", parse(`{"columns":[{"name":"a","type":"bool"}]}`)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("contract for an unknown product: err = %v, want ErrNotFound", err)
	}
	if _, err := c.PutContract(t.Context(), "shipments", contract.Contract{}); err == nil {
		t.Fatal("stored a contract without columns")
	}

	// A bound, a fraction and U+0000 are the values most likely to change on the way.
	first := parse(`{"columns":[{"name":"a\u0000","type":"string","allowed":["\u0000","x"]},
		{"name":"n","type":"int64","min":-9007199254740991},{"name":"f","type":"float64","nullable":true,"max":0.1}]}`)
	// Two writers send the same contract, and only one version may be stored. The product
	// is held until both are waiting, as chance rarely makes them overlap.
	results := make(chan error, 2)
	err = pgx.BeginFunc(t.Context(), c.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `SELECT FROM products WHERE name = 'shipments' FOR UPDATE`); err != nil {
			return err
		}
		for range 2 {
			go func() {
				_, err := c.PutContract(t.Context(), "shipments", first)
				results <- err
			}()
		}
		return waitForBlocked(t.Context(), tx, 2)
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var versions int
	if err := c.pool.QueryRow(t.Context(), `SELECT count(*) FROM contracts`).Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if versions != 1 {
		t.Fatalf("%d versions of one contract, want 1", versions)
	}
	stored, err := c.CurrentContract(t.Context(), "shipments")
	if err != nil {
		t.Fatal(err)
	}
	if changes := contract.Diff(first, stored.Contract); len(changes) != 0 {
		t.Fatalf("contract changed in storage: %+v", changes)
	}

	second, err := c.PutContract(t.Context(), "shipments", parse(`{"columns":[{"name":"b","type":"bool"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	current, err := c.CurrentContract(t.Context(), "shipments")
	if err != nil {
		t.Fatal(err)
	}
	if second.ID <= stored.ID || current.ID != second.ID || current.Contract.Columns[0].Name != "b" {
		t.Fatalf("current = %+v after storing %+v", current, second)
	}

	// Going back to an old contract is a change like any other, so it is a new version.
	third, err := c.PutContract(t.Context(), "shipments", first)
	if err != nil || third.ID <= second.ID {
		t.Fatalf("restored contract has version %d after %d, err = %v", third.ID, second.ID, err)
	}

	products, err := c.ListProducts(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if products[0].ContractID != nil || products[1].ContractID == nil || *products[1].ContractID != third.ID {
		t.Fatalf("listed contracts %v and %v, want none and %d", products[0].ContractID, products[1].ContractID, third.ID)
	}

	// A change of the limit alone is a new version, and it is kept. Zero is the limit
	// most easily lost on the way, as if it had been left out.
	last := third.ID
	for _, limit := range []float64{0.05, 0} {
		limited := first
		limited.QuarantineLimit = &limit
		for sent := range 2 {
			v, err := c.PutContract(t.Context(), "shipments", limited)
			if err != nil {
				t.Fatal(err)
			}
			if sent == 0 && v.ID <= last || sent == 1 && v.ID != last {
				t.Fatalf("limit %g sent %d times before: version %d after %d", limit, sent, v.ID, last)
			}
			last = v.ID
		}
		current, err := c.CurrentContract(t.Context(), "shipments")
		if err != nil {
			t.Fatal(err)
		}
		if current.ID != last || current.Contract.BreachLimit() != limit {
			t.Fatalf("current is %d with limit %g, want %d with %g", current.ID, current.Contract.BreachLimit(), last, limit)
		}
	}
}
