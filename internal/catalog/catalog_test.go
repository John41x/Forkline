package catalog

import (
	"errors"
	"testing"
)

func TestProducts(t *testing.T) {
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

	shipments, err := c.CreateProduct(t.Context(), "shipments")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateProduct(t.Context(), "orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateProduct(t.Context(), "orders"); !errors.Is(err, ErrExists) {
		t.Fatalf("duplicate name: err = %v, want ErrExists", err)
	}

	// Two branches on one commit must not duplicate their product.
	_, err = c.pool.Exec(t.Context(), `
		WITH c AS (INSERT INTO commits (product_id, message) VALUES ($1, 'first') RETURNING id)
		INSERT INTO branches (product_id, name, head_commit_id)
		SELECT $1, b, c.id FROM c, unnest(ARRAY['uat', 'dev']) b`, shipments.ID)
	if err != nil {
		t.Fatal(err)
	}

	products, err := c.ListProducts(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(products) != 2 || products[0].Name != "orders" || products[1].Name != "shipments" {
		t.Fatalf("products = %+v, want orders then shipments", products)
	}
	if n := len(products[0].Branches); n != 0 {
		t.Fatalf("orders has %d branches, want 0", n)
	}
	got := products[1].Branches
	if len(got) != 2 || got[0].Name != "dev" || got[1].Name != "uat" || got[0].HeadCommitID != got[1].HeadCommitID {
		t.Fatalf("shipments branches = %+v, want dev and uat on one commit", got)
	}
}
