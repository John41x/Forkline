package catalog

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3/lock"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"golang.org/x/sync/errgroup"
)

const (
	foreignKeyViolation = "23503"
	checkViolation      = "23514"
)

// startPostgres returns the URL of an empty, disposable database.
func startPostgres(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	ctr, err := postgres.Run(ctx, "postgres:18-alpine", postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	url, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	return url
}

func openDB(t *testing.T, url string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestMigrateConcurrentlyAndRepeatedly(t *testing.T) {
	t.Parallel()
	url := startPostgres(t)

	var g errgroup.Group
	for range 4 {
		g.Go(func() error { return Migrate(t.Context(), url) })
	}
	if err := g.Wait(); err != nil {
		t.Fatalf("concurrent migrate: %v", err)
	}
	if err := Migrate(t.Context(), url); err != nil {
		t.Fatalf("migrate an up-to-date database: %v", err)
	}
}

// The concurrent test rarely hits the race by chance, so hold the lock here
// and require Migrate to leave the schema alone until it is released.
func TestMigrateWaitsForLock(t *testing.T) {
	t.Parallel()
	url := startPostgres(t)
	db := openDB(t, url)

	holder, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	if _, err := holder.ExecContext(t.Context(), `SELECT pg_advisory_lock($1)`, lock.DefaultLockID); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := Migrate(ctx, url); err == nil {
		t.Fatal("Migrate succeeded while another session held the lock")
	}
	var exists bool
	if err := db.QueryRowContext(t.Context(), `SELECT to_regclass('products') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("Migrate changed the schema without holding the lock")
	}

	if _, err := holder.ExecContext(t.Context(), `SELECT pg_advisory_unlock($1)`, lock.DefaultLockID); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(t.Context(), url); err != nil {
		t.Fatalf("migrate after the lock was released: %v", err)
	}
}

func TestMigrationsReverse(t *testing.T) {
	t.Parallel()
	db := openDB(t, startPostgres(t))
	provider, err := newProvider(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(t.Context()); err != nil {
		t.Fatalf("up: %v", err)
	}
	if _, err := provider.DownTo(t.Context(), 0); err != nil {
		t.Fatalf("down: %v", err)
	}
	if _, err := provider.Up(t.Context()); err != nil {
		t.Fatalf("up after down: %v", err)
	}
}

// The schema itself must refuse states that would corrupt history.
func TestSchemaRejectsInvalidHistory(t *testing.T) {
	t.Parallel()
	url := startPostgres(t)
	if err := Migrate(t.Context(), url); err != nil {
		t.Fatal(err)
	}
	db := openDB(t, url)

	insertID := func(query string, args ...any) int64 {
		t.Helper()
		var id int64
		if err := db.QueryRowContext(t.Context(), query, args...).Scan(&id); err != nil {
			t.Fatalf("setup: %v", err)
		}
		return id
	}
	orders := insertID(`INSERT INTO products (name) VALUES ('orders') RETURNING id`)
	shipments := insertID(`INSERT INTO products (name) VALUES ('shipments') RETURNING id`)
	ordersCommit := insertID(`INSERT INTO commits (product_id, message) VALUES ($1, 'first') RETURNING id`, orders)

	tests := []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		{"branch head in another product",
			`INSERT INTO branches (product_id, name, head_commit_id) VALUES ($1, 'dev', $2)`,
			[]any{shipments, ordersCommit}, foreignKeyViolation},
		{"parent in another product",
			`INSERT INTO commits (product_id, parent_id, message) VALUES ($1, $2, 'x')`,
			[]any{shipments, ordersCommit}, foreignKeyViolation},
		{"commit as its own parent",
			`UPDATE commits SET parent_id = id WHERE id = $1`,
			[]any{ordersCommit}, checkViolation},
		{"commit listing an unknown object",
			`INSERT INTO commit_objects (commit_id, object_hash) VALUES ($1, $2)`,
			[]any{ordersCommit, strings.Repeat("a", 64)}, foreignKeyViolation},
		{"object with a malformed hash",
			`INSERT INTO objects (hash, size_bytes, row_count) VALUES ('not-a-hash', 1, 1)`,
			nil, checkViolation},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := db.ExecContext(t.Context(), tt.query, tt.args...)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != tt.want {
				t.Fatalf("err = %v, want SQLSTATE %s", err, tt.want)
			}
		})
	}
}
