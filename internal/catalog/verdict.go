package catalog

import (
	"context"
	"errors"
	"fmt"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/jackc/pgx/v5"
)

// BlamedRelease is a deployment that was found to have caused the breach of a load.
type BlamedRelease struct {
	DeploymentID int64
	Product      string
	Version      string
	LoadID       int64
}

// SaveVerdict stores what caused the breach of a load. deploymentID is nil unless a single
// release is to blame.
func (c *Catalog) SaveVerdict(ctx context.Context, loadID int64, deploymentID *int64, body []byte) error {
	_, err := c.pool.Exec(ctx, `
		INSERT INTO verdicts (load_id, deployment_id, body) VALUES ($1, $2, $3)
		ON CONFLICT (load_id) DO UPDATE SET deployment_id = excluded.deployment_id, body = excluded.body, created_at = now()`,
		loadID, deploymentID, string(body))
	if hasCode(err, foreignKeyViolation) {
		return fmt.Errorf("load %d or its deployment: %w", loadID, ErrNotFound)
	}
	if err != nil {
		return fmt.Errorf("store verdict: %w", err)
	}
	return nil
}

// Verdict returns the stored verdict on a load.
func (c *Catalog) Verdict(ctx context.Context, loadID int64) ([]byte, error) {
	var body string
	err := c.pool.QueryRow(ctx, `SELECT body::text FROM verdicts WHERE load_id = $1`, loadID).Scan(&body)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("verdict on load %d: %w", loadID, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("query verdict: %w", err)
	}
	return []byte(body), nil
}

// BlamedReleases returns the blamed releases that these commits of a product may carry: those
// of the product or anything it is made from, if a load behind one of the commits ran while
// the release was in use. Products that do not depend on the release are not affected, and
// neither is data loaded after the next release.
func (c *Catalog) BlamedReleases(ctx context.Context, product string, commitIDs []int64) ([]BlamedRelease, error) {
	rows, err := c.pool.Query(ctx, `
		WITH RECURSIVE related AS (
			SELECT id FROM products WHERE name = $1
			UNION
			SELECT i.upstream_id FROM related r JOIN product_inputs i ON i.product_id = r.id
		)
		SELECT d.id, p.name, d.version, min(v.load_id)
		FROM verdicts v
		JOIN deployments d ON d.id = v.deployment_id
		JOIN related r ON r.id = d.product_id
		JOIN products p ON p.id = d.product_id
		WHERE EXISTS (
			SELECT FROM loads l
			WHERE l.commit_id = ANY($2) AND l.branch = d.branch AND l.id > d.position AND NOT EXISTS (
				SELECT FROM deployments n
				WHERE n.product_id = d.product_id AND n.branch = d.branch AND n.position > d.position AND n.position < l.id))
		GROUP BY d.id, p.name ORDER BY d.id`, product, commitIDs)
	if err != nil {
		return nil, fmt.Errorf("query blamed releases: %w", err)
	}
	blamed, err := pgx.CollectRows(rows, pgx.RowToStructByPos[BlamedRelease])
	if err != nil {
		return nil, fmt.Errorf("read blamed releases: %w", err)
	}
	return blamed, nil
}

// GetContract returns one version of a contract.
func (c *Catalog) GetContract(ctx context.Context, id int64) (contract.Contract, error) {
	var body string
	err := c.pool.QueryRow(ctx, `SELECT body::text FROM contracts WHERE id = $1`, id).Scan(&body)
	if errors.Is(err, pgx.ErrNoRows) {
		return contract.Contract{}, fmt.Errorf("contract %d: %w", id, ErrNotFound)
	}
	if err != nil {
		return contract.Contract{}, fmt.Errorf("query contract: %w", err)
	}
	ct, err := contract.Parse([]byte(body))
	if err != nil {
		return contract.Contract{}, fmt.Errorf("contract %d: %w", id, err)
	}
	return ct, nil
}
