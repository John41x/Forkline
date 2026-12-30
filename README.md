# Forkline

Branching, quarantine and deployment tracing for Parquet datasets, written in Go.

Early work in progress. You need Go, a C compiler (for DuckDB) and
a running Docker daemon.

- `make check` runs formatting, vet and race-enabled tests. The catalog tests
  start a disposable PostgreSQL container.
- `make run` starts PostgreSQL, applies migrations and serves the API and web
  console on http://127.0.0.1:8080.
