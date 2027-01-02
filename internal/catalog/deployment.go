package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Deployment is one release of the code that makes a product's data on a branch.
type Deployment struct {
	ID         int64     `json:"id"`
	Product    string    `json:"product"`
	Branch     string    `json:"branch"`
	Version    string    `json:"version"`
	Columns    []string  `json:"columns"` // what it changes; nil if not said
	HeadCommit int64     `json:"head_commit_id"`
	CreatedAt  time.Time `json:"created_at"`
}

// Arrival is data that reached a product between a good load and a breach, all of it made by
// the same release.
type Arrival struct {
	Product string
	Commits []AddedCommit // oldest first
	// Breached are those of the loads that had a breach themselves.
	Breached []int64
	// Release is the deployment that took effect with this data, or nil if the data came from
	// one that was in use before.
	Release *Deployment
}

// AddedCommit is a commit made by a load. What its parent lacks is what the load added.
type AddedCommit struct{ ID, Parent int64 }

// Suspects is what is known about the origin of a breach.
type Suspects struct {
	// Onset is the first load of an unbroken run of breached ones up to the load asked about.
	Onset int64
	// LastGood is the load before Onset; 0 if there is none.
	LastGood int64
	Arrivals []Arrival // in the order the releases were deployed, older data first; never nil
}

// Deploy records a release on a branch, as of now. columns is nil if it is not known what
// the release changes.
func (c *Catalog) Deploy(ctx context.Context, product, branch, version string, columns []string) (Deployment, error) {
	d := Deployment{Product: product, Branch: branch, Version: version, Columns: columns}
	err := c.pool.QueryRow(ctx, `
		INSERT INTO deployments (product_id, branch, version, columns, head_commit_id, created_at)
		SELECT b.product_id, b.name, $3, $4, b.head_commit_id, $5
		FROM products p JOIN branches b ON b.product_id = p.id
		WHERE p.name = $1 AND b.name = $2
		RETURNING id, head_commit_id, created_at`,
		product, branch, version, columns, time.Now().UTC(),
	).Scan(&d.ID, &d.HeadCommit, &d.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Deployment{}, fmt.Errorf("branch %q of product %q: %w", branch, product, ErrNotFound)
	}
	if err != nil {
		return Deployment{}, fmt.Errorf("insert deployment: %w", err)
	}
	return d, nil
}

// ListDeployments returns a product's latest deployments, newest first.
func (c *Catalog) ListDeployments(ctx context.Context, product string, limit int) ([]Deployment, error) {
	// The left join tells a product without deployments from a missing one.
	rows, err := c.pool.Query(ctx, `
		SELECT d.id, d.branch, d.version, d.columns, d.head_commit_id, d.created_at
		FROM products p LEFT JOIN deployments d ON d.product_id = p.id
		WHERE p.name = $1 ORDER BY d.position DESC LIMIT $2`, product, limit)
	if err != nil {
		return nil, fmt.Errorf("query deployments: %w", err)
	}
	defer rows.Close()
	found, list := false, []Deployment{}
	for rows.Next() {
		found = true
		var id, head *int64
		var branch, version *string
		var at *time.Time
		var columns []string
		if err := rows.Scan(&id, &branch, &version, &columns, &head, &at); err != nil {
			return nil, fmt.Errorf("read deployments: %w", err)
		}
		if id != nil {
			list = append(list, Deployment{*id, product, *branch, *version, columns, *head, *at})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read deployments: %w", err)
	}
	if !found {
		return nil, fmt.Errorf("product %q: %w", product, ErrNotFound)
	}
	return list, nil
}

// Suspects finds what could have caused the breach of a load: the data that reached its product
// and everything that product is made from, on the same branch, after the last good load and no
// later than the first bad one. A release takes effect with the first load after it, so one
// without any load is not listed. A load without a breach gives ErrNotFound.
func (c *Catalog) Suspects(ctx context.Context, loadID int64) (Suspects, error) {
	s := Suspects{Arrivals: []Arrival{}}
	var productID int64
	var branch string
	err := c.pool.QueryRow(ctx, `
		WITH ours AS (
			SELECT l.id, l.product_id, l.branch,
				EXISTS (SELECT FROM load_contracts u WHERE u.load_id = l.id AND u.breach_batch IS NOT NULL) AS breached
			FROM loads l JOIN loads bad ON bad.product_id = l.product_id AND bad.branch = l.branch
			WHERE bad.id = $1 AND l.id <= bad.id AND l.state = 'succeeded' AND l.read > 0
		), runs AS (
			-- Of each load, the last good one up to it.
			SELECT *, coalesce(max(id) FILTER (WHERE NOT breached) OVER (ORDER BY id), 0) AS last_good FROM ours
		)
		SELECT r.product_id, r.branch, r.last_good, (SELECT min(id) FROM ours WHERE ours.id > r.last_good)
		FROM runs r WHERE r.id = $1 AND r.breached`, loadID,
	).Scan(&productID, &branch, &s.LastGood, &s.Onset)
	if errors.Is(err, pgx.ErrNoRows) {
		return Suspects{}, fmt.Errorf("breach of load %d: %w", loadID, ErrNotFound)
	}
	if err != nil {
		return Suspects{}, fmt.Errorf("query breach: %w", err)
	}

	rows, err := c.pool.Query(ctx, `
		WITH RECURSIVE related AS (
			SELECT $1::bigint AS id
			UNION -- not UNION ALL: a product reached by two ways counts once
			SELECT i.upstream_id FROM related r JOIN product_inputs i ON i.product_id = r.id
		), releases AS (
			SELECT d.* FROM deployments d JOIN related r ON r.id = d.product_id WHERE d.branch = $2
			UNION ALL -- the time before the first release
			SELECT NULL, r.id, $2, NULL, NULL, NULL, 0, NULL FROM related r
		), eras AS (
			SELECT *, lead(position) OVER (PARTITION BY product_id ORDER BY position) AS until FROM releases
		)
		SELECT p.name, e.id, e.version, e.columns, e.head_commit_id, e.created_at,
			effect.first_load > $3, effect.commits, effect.parents, effect.breached
		FROM eras e JOIN products p ON p.id = e.product_id CROSS JOIN LATERAL (
			SELECT min(l.id) AS first_load, max(l.id) AS last_load,
				coalesce(array_agg(c.id ORDER BY l.id) FILTER (WHERE c.id IS NOT NULL AND l.id > $3), '{}') AS commits,
				coalesce(array_agg(coalesce(c.parent_id, 0) ORDER BY l.id) FILTER (WHERE c.id IS NOT NULL AND l.id > $3), '{}') AS parents,
				coalesce(array_agg(l.id ORDER BY l.id) FILTER (WHERE l.id > $3 AND EXISTS (
					SELECT FROM load_contracts u WHERE u.load_id = l.id AND u.breach_batch IS NOT NULL)), '{}') AS breached
			FROM loads l LEFT JOIN commits c ON c.id = l.commit_id
			WHERE l.product_id = e.product_id AND l.branch = $2 AND l.state = 'succeeded' AND l.read > 0
				AND l.id > e.position AND (e.until IS NULL OR l.id < e.until) AND l.id <= $4
		) effect
		WHERE effect.last_load > $3
		ORDER BY e.position, p.name`, productID, branch, s.LastGood, s.Onset)
	if err != nil {
		return Suspects{}, fmt.Errorf("query arrivals: %w", err)
	}
	s.Arrivals, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Arrival, error) {
		var a Arrival
		var id, head *int64
		var version *string
		var columns []string
		var at *time.Time
		var fresh bool
		var commits, parents []int64
		if err := row.Scan(&a.Product, &id, &version, &columns, &head, &at, &fresh, &commits, &parents, &a.Breached); err != nil {
			return Arrival{}, err
		}
		for i := range commits {
			a.Commits = append(a.Commits, AddedCommit{commits[i], parents[i]})
		}
		if id != nil && fresh {
			a.Release = &Deployment{*id, a.Product, branch, *version, columns, *head, *at}
		}
		return a, nil
	})
	if err != nil {
		return Suspects{}, fmt.Errorf("read arrivals: %w", err)
	}
	return s, nil
}
