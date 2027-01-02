package catalog

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/John41x/Forkline/internal/lineage"
	"github.com/jackc/pgx/v5"
)

// lineageLock is the advisory lock that writers of the graph take turns on. Any number
// will do that nothing else in this database locks.
const lineageLock int64 = 0x666f726b_6c696e65

// SetInputs replaces what a product is made from. It returns ErrNotFound if the product or
// an input does not exist, and a *lineage.CycleError if the products would form a circle.
func (c *Catalog) SetInputs(ctx context.Context, product string, inputs []lineage.Input) error {
	return pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		// Two changes can each be fine and make a circle together, and locking rows
		// would not see that, so one change at a time looks at the whole graph.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, lineageLock); err != nil {
			return fmt.Errorf("lock lineage: %w", err)
		}
		graph, err := readLineage(ctx, tx)
		if err != nil {
			return err
		}
		if _, ok := graph[product]; !ok {
			return fmt.Errorf("product %q: %w", product, ErrNotFound)
		}
		for _, in := range inputs {
			if _, ok := graph[in.Product]; !ok {
				return fmt.Errorf("product %q: %w", in.Product, ErrNotFound)
			}
		}
		graph[product] = inputs
		if _, err := lineage.New(graph); err != nil {
			return fmt.Errorf("set inputs of %q: %w", product, err)
		}

		// The columns of an old input go with it.
		_, err = tx.Exec(ctx, `DELETE FROM product_inputs WHERE product_id = (SELECT id FROM products WHERE name = $1)`, product)
		if err != nil {
			return fmt.Errorf("delete inputs: %w", err)
		}
		for _, in := range inputs {
			_, err := tx.Exec(ctx, `
				INSERT INTO product_inputs (product_id, upstream_id)
				SELECT p.id, u.id FROM products p, products u WHERE p.name = $1 AND u.name = $2`, product, in.Product)
			if err != nil {
				return fmt.Errorf("insert input %q: %w", in.Product, err)
			}
			for _, column := range slices.Sorted(maps.Keys(in.Columns)) {
				_, err := tx.Exec(ctx, `
					INSERT INTO column_inputs (product_id, upstream_id, column_name, upstream_column)
					SELECT p.id, u.id, $3, from_column
					FROM products p, products u, unnest($4::text[]) from_column
					WHERE p.name = $1 AND u.name = $2`, product, in.Product, column, in.Columns[column])
				if err != nil {
					return fmt.Errorf("insert column %q of input %q: %w", column, in.Product, err)
				}
			}
		}
		return nil
	})
}

// Lineage returns the inputs of every product, sorted by name, as are their columns.
func (c *Catalog) Lineage(ctx context.Context) (map[string][]lineage.Input, error) {
	return readLineage(ctx, c.pool)
}

// readLineage reads the whole graph in one statement, so that it is of one moment.
func readLineage(ctx context.Context, q interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}) (map[string][]lineage.Input, error) {
	// The C collation sorts as Go does.
	rows, err := q.Query(ctx, `
		SELECT p.name, u.name, c.column_name, c.upstream_column
		FROM products p
		LEFT JOIN product_inputs i ON i.product_id = p.id
		LEFT JOIN products u ON u.id = i.upstream_id
		LEFT JOIN column_inputs c ON c.product_id = i.product_id AND c.upstream_id = i.upstream_id
		ORDER BY p.name COLLATE "C", u.name COLLATE "C", c.column_name COLLATE "C", c.upstream_column COLLATE "C"`)
	if err != nil {
		return nil, fmt.Errorf("query lineage: %w", err)
	}
	graph := map[string][]lineage.Input{}
	var (
		product                          string
		upstream, column, upstreamColumn *string
	)
	_, err = pgx.ForEachRow(rows, []any{&product, &upstream, &column, &upstreamColumn}, func() error {
		list := graph[product]
		if list == nil {
			list = []lineage.Input{}
		}
		if upstream != nil {
			if len(list) == 0 || list[len(list)-1].Product != *upstream {
				list = append(list, lineage.Input{Product: *upstream})
			}
			if column != nil {
				in := &list[len(list)-1]
				if in.Columns == nil {
					in.Columns = map[string][]string{}
				}
				in.Columns[*column] = append(in.Columns[*column], *upstreamColumn)
			}
		}
		graph[product] = list
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read lineage: %w", err)
	}
	return graph, nil
}
