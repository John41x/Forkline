package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrExists reports that a name is already taken.
var ErrExists = errors.New("already exists")

// SQLSTATE codes that callers need to tell apart.
const (
	uniqueViolation     = "23505"
	foreignKeyViolation = "23503"
	checkViolation      = "23514"
)

// Product is a dataset with its own commit history.
type Product struct {
	ID         int64     `json:"id"`
	Name       string    `json:"name"`
	CreatedAt  time.Time `json:"created_at"`
	ContractID *int64    `json:"contract_id"` // nil until a contract is stored
	Branches   []Branch  `json:"branches"`
}

// Branch is a named pointer to a commit.
type Branch struct {
	Name         string    `json:"name"`
	HeadCommitID int64     `json:"head_commit_id"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// Catalog reads and writes metadata through a connection pool.
type Catalog struct {
	pool *pgxpool.Pool
}

// querier is a pool or a transaction.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Open creates a Catalog. The schema must already be migrated.
func Open(ctx context.Context, databaseURL string) (*Catalog, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("create connection pool: %w", err)
	}
	return &Catalog{pool: pool}, nil
}

// Close releases every connection.
func (c *Catalog) Close() { c.pool.Close() }

// Ping reports whether the database can be reached.
func (c *Catalog) Ping(ctx context.Context) error { return c.pool.Ping(ctx) }

// CreateProduct adds a product, or returns ErrExists if the name is taken.
func (c *Catalog) CreateProduct(ctx context.Context, name string) (Product, error) {
	p := Product{Name: name, Branches: []Branch{}}
	err := c.pool.QueryRow(ctx,
		`INSERT INTO products (name) VALUES ($1) RETURNING id, created_at`, name,
	).Scan(&p.ID, &p.CreatedAt)

	if hasCode(err, uniqueViolation) {
		return Product{}, fmt.Errorf("product %q: %w", name, ErrExists)
	}
	if err != nil {
		return Product{}, fmt.Errorf("insert product: %w", err)
	}
	return p, nil
}

// ListProducts returns every product by name, each with its branches by name.
func (c *Catalog) ListProducts(ctx context.Context) ([]Product, error) {
	// The left join keeps products that have no branches yet.
	rows, err := c.pool.Query(ctx, `
		SELECT p.id, p.name, p.created_at,
			(SELECT max(id) FROM contracts WHERE product_id = p.id), b.name, b.head_commit_id, b.updated_at
		FROM products p
		LEFT JOIN branches b ON b.product_id = p.id
		ORDER BY p.name, b.name`)
	if err != nil {
		return nil, fmt.Errorf("query products: %w", err)
	}

	products := []Product{}
	var (
		p          Product
		branchName *string
		headID     *int64
		updatedAt  *time.Time
	)
	_, err = pgx.ForEachRow(rows, []any{&p.ID, &p.Name, &p.CreatedAt, &p.ContractID, &branchName, &headID, &updatedAt}, func() error {
		if len(products) == 0 || products[len(products)-1].ID != p.ID {
			products = append(products, Product{ID: p.ID, Name: p.Name, CreatedAt: p.CreatedAt, ContractID: p.ContractID, Branches: []Branch{}})
		}
		if branchName != nil {
			last := &products[len(products)-1]
			last.Branches = append(last.Branches, Branch{Name: *branchName, HeadCommitID: *headID, UpdatedAt: *updatedAt})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read products: %w", err)
	}
	return products, nil
}

// asPgError returns the error Postgres reported, or nil if err is something else.
func asPgError(err error) *pgconn.PgError {
	var pgErr *pgconn.PgError
	errors.As(err, &pgErr)
	return pgErr
}

func hasCode(err error, code string) bool {
	pgErr := asPgError(err)
	return pgErr != nil && pgErr.Code == code
}
