package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/jackc/pgx/v5"
)

// ErrNoContract reports that a product exists but has no contract yet.
var ErrNoContract = errors.New("no contract")

// ContractVersion is one stored version of a product's contract.
type ContractVersion struct {
	ID        int64             `json:"id"`
	ProductID int64             `json:"-"`
	Contract  contract.Contract `json:"contract"`
	CreatedAt time.Time         `json:"created_at"`
}

// PutContract makes ct the product's current contract. If it means the same as the
// current one, no version is added and the current one is returned.
func (c *Catalog) PutContract(ctx context.Context, product string, ct contract.Contract) (ContractVersion, error) {
	// Reading a contract back checks it, so an invalid one must not get in.
	if _, err := ct.Validator(); err != nil {
		return ContractVersion{}, fmt.Errorf("put contract: %w", err)
	}
	body, err := json.Marshal(ct)
	if err != nil {
		return ContractVersion{}, fmt.Errorf("encode contract: %w", err)
	}

	v := ContractVersion{Contract: ct}
	err = pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		// Writers take turns, so two that send the same contract store it once.
		err := tx.QueryRow(ctx, `SELECT id FROM products WHERE name = $1 FOR UPDATE`, product).Scan(&v.ProductID)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("product %q: %w", product, ErrNotFound)
		}
		if err != nil {
			return fmt.Errorf("lock product: %w", err)
		}
		current, err := currentContract(ctx, tx, product)
		if err != nil && !errors.Is(err, ErrNoContract) {
			return err
		}
		if err == nil && len(contract.Diff(current.Contract, ct)) == 0 {
			v = current
			return nil
		}
		err = tx.QueryRow(ctx,
			`INSERT INTO contracts (product_id, body) VALUES ($1, $2) RETURNING id, created_at`,
			v.ProductID, string(body),
		).Scan(&v.ID, &v.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert contract: %w", err)
		}
		return nil
	})
	if err != nil {
		return ContractVersion{}, err
	}
	return v, nil
}

// CurrentContract returns the newest contract of a product, ErrNoContract if it has
// none, or ErrNotFound if there is no such product.
func (c *Catalog) CurrentContract(ctx context.Context, product string) (ContractVersion, error) {
	return currentContract(ctx, c.pool, product)
}

func currentContract(ctx context.Context, q querier, product string) (ContractVersion, error) {
	var (
		v         ContractVersion
		id        *int64
		body      *string
		createdAt *time.Time
	)
	// The left join tells a product without a contract from a missing product.
	err := q.QueryRow(ctx, `
		SELECT p.id, ct.id, ct.body::text, ct.created_at
		FROM products p
		LEFT JOIN contracts ct ON ct.product_id = p.id
		WHERE p.name = $1
		ORDER BY ct.id DESC
		LIMIT 1`, product,
	).Scan(&v.ProductID, &id, &body, &createdAt)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ContractVersion{}, fmt.Errorf("product %q: %w", product, ErrNotFound)
	case err != nil:
		return ContractVersion{}, fmt.Errorf("query contract: %w", err)
	case id == nil:
		return ContractVersion{}, fmt.Errorf("product %q: %w", product, ErrNoContract)
	}
	v.ID, v.CreatedAt = *id, *createdAt
	if v.Contract, err = contract.Parse([]byte(*body)); err != nil {
		return ContractVersion{}, fmt.Errorf("contract %d: %w", v.ID, err)
	}
	return v, nil
}
