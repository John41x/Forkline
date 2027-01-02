package catalog

import (
	"errors"
	"reflect"
	"testing"

	"github.com/John41x/Forkline/internal/lineage"
	"github.com/jackc/pgx/v5"
)

func TestLineage(t *testing.T) {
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
	for _, name := range []string{"a", "b", "c"} {
		if _, err := c.CreateProduct(t.Context(), name); err != nil {
			t.Fatal(err)
		}
	}
	set := func(product string, inputs ...lineage.Input) {
		t.Helper()
		if err := c.SetInputs(t.Context(), product, inputs); err != nil {
			t.Fatal(err)
		}
	}
	want := func(a, b, cc []lineage.Input) {
		t.Helper()
		all := map[string][]lineage.Input{"a": a, "b": b, "c": cc}
		for name := range all {
			if all[name] == nil {
				all[name] = []lineage.Input{}
			}
		}
		got, err := c.Lineage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, all) {
			t.Fatalf("lineage = %+v, want %+v", got, all)
		}
	}
	columnRows := func() (n int) {
		t.Helper()
		if err := c.pool.QueryRow(t.Context(), `SELECT count(*) FROM column_inputs`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	want(nil, nil, nil)
	detail := lineage.Input{Product: "a", Columns: map[string][]string{"total": {"pieces", "weight"}, "id": {"id"}}}
	set("b", detail)
	set("c", lineage.Input{Product: "b"}, lineage.Input{Product: "a"})
	want(nil, []lineage.Input{detail}, []lineage.Input{{Product: "a"}, {Product: "b"}})
	if n := columnRows(); n != 3 {
		t.Fatalf("%d column rows, want 3", n)
	}

	for _, tt := range []struct {
		product, upstream string
	}{{"nope", "a"}, {"b", "nope"}} {
		err := c.SetInputs(t.Context(), tt.product, []lineage.Input{{Product: tt.upstream}})
		if !errors.Is(err, ErrNotFound) || err.Error() != `product "nope": not found` {
			t.Fatalf("%s from %s: err = %v", tt.product, tt.upstream, err)
		}
	}
	if err := c.SetInputs(t.Context(), "nope", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("clearing an unknown product: err = %v", err)
	}
	for _, upstream := range []string{"a", "c"} {
		var cycle *lineage.CycleError
		if err := c.SetInputs(t.Context(), "a", []lineage.Input{{Product: upstream}}); !errors.As(err, &cycle) {
			t.Fatalf("a from %s: err = %v, want a circle", upstream, err)
		}
	}
	want(nil, []lineage.Input{detail}, []lineage.Input{{Product: "a"}, {Product: "b"}})

	set("b", lineage.Input{Product: "a", Columns: map[string][]string{"id": {"key"}}})
	if n := columnRows(); n != 1 {
		t.Fatalf("%d column rows after replacing, want 1", n)
	}
	set("b")
	set("c")
	want(nil, nil, nil)
	if n := columnRows(); n != 0 {
		t.Fatalf("%d column rows after clearing, want 0", n)
	}

	// Each change alone is fine, and together they are a circle. The lock is held until
	// both are waiting, as chance rarely makes them overlap.
	for range 3 {
		set("a")
		set("b")
		results := make(chan error, 2)
		err := pgx.BeginFunc(t.Context(), c.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(t.Context(), `SELECT pg_advisory_xact_lock($1)`, lineageLock); err != nil {
				return err
			}
			for _, pair := range [][2]string{{"a", "b"}, {"b", "a"}} {
				go func() {
					results <- c.SetInputs(t.Context(), pair[0], []lineage.Input{{Product: pair[1]}})
				}()
			}
			return waitForBlocked(t.Context(), tx, 2)
		})
		if err != nil {
			t.Fatal(err)
		}
		succeeded := 0
		for range 2 {
			err := <-results
			var cycle *lineage.CycleError
			if err == nil {
				succeeded++
			} else if !errors.As(err, &cycle) {
				t.Fatal(err)
			}
		}
		if succeeded != 1 {
			t.Fatalf("%d of two opposite changes succeeded, want 1", succeeded)
		}
	}
}
