# Forkline

Branching, quarantine and deployment tracing for Parquet datasets, written in Go.

Data from outside systems is often partly broken. Forkline checks every record
on the way in, keeps the bad ones aside with the reason, and lets you try new
data on a branch before anyone else sees it.

This is work in progress. It loads generated sample shipments only, and has no
login yet, so keep it on your own machine.

## What works

- **Branches.** A branch is one row that points to a commit, and a commit lists
  immutable files. Creating a branch copies no data.
- **Contracts.** A contract says which columns a product has and what values
  they may hold. It can be replaced while a load is running, and applies from
  the next batch on.
- **Quarantine.** A record that breaks its contract is kept byte for byte, with
  its position and every rule it broke. A load is stored only if the records
  read equal the valid and quarantined ones together.
- **Breach reports.** A load reports the first batch in which clearly more than
  10% of the records were quarantined. That is the default; a contract can set
  its own `quarantine_limit`, from 0 to 1.
- **Comparison.** Two branches are compared by rows and columns with DuckDB.
  The rows of files that both branches share are not read.
- **Drift checks.** Data can satisfy its contract and still be wrong, such as
  weights converted twice. The rows a branch adds are checked against all
  earlier ones for more empty values, fewer or more different values, and a
  shifted spread of numbers.
- **Promotion.** Data goes from `dev` to `uat` to `prod`, one stage at a time.
  Before each step Forkline looks for data that would be lost, breaches,
  changed columns and drift. A failed check blocks the step unless someone
  gives a reason, which is kept. Lost data always blocks it. If the next stage
  is still empty, the oldest waiting load is what later ones are compared with.

Still to come: tracing a bad result back to the deployment that caused it.

## Try it

You need Go, a C compiler (for DuckDB) and a running Docker daemon.

`make run` starts PostgreSQL, applies migrations and serves the API and web
console on http://127.0.0.1:8080. The console can do everything below.

```sh
api=http://127.0.0.1:8080/v1

curl -X POST $api/products -d '{"name":"parcels"}'
curl $api/examples/shipment-contract | curl -X PUT $api/products/parcels/contract -d @-
curl -X POST $api/products/parcels/branches -d '{"name":"main"}'
curl -X POST $api/products/parcels/branches -d '{"name":"dev","from":"main"}'

# 5% of these records are deliberately broken.
curl -X POST $api/products/parcels/branches/dev/loads -d '{"records":100000,"fault_rate":0.05}'

# Loads run in the background. Once this one has succeeded:
curl $api/loads
curl $api/loads/1/quarantine
curl "$api/products/parcels/diff?from=main&to=dev"

# Drift needs earlier data to compare with.
curl -X POST $api/products/parcels/branches -d '{"name":"next","from":"dev"}'
curl -X POST $api/products/parcels/branches/next/loads \
  -d '{"records":100000,"seed":2,"drift":"weight_converted_twice"}'
curl "$api/products/parcels/drift?from=dev&to=next"

# What would promoting dev to uat do? Use the two commit numbers it returns.
curl -X POST $api/products/parcels/branches -d '{"name":"uat"}'
curl "$api/products/parcels/promotion-plan?source=dev"
curl -X POST $api/products/parcels/promotions \
  -d '{"source":"dev","source_commit":2,"target_commit":4}'
```

## How it is built

- `internal/store` keeps files under the SHA-256 of their contents, so the same
  data is stored once.
- `internal/catalog` keeps products, commits, branches, contracts and loads in
  PostgreSQL. A branch moves only if it is still where the writer last saw it.
- `internal/contract` checks records, and `internal/ingest` runs loads with a
  fixed number of workers. The same input gives the same files however many
  workers there are.
- `internal/table` and `internal/quarantine` write Parquet files, and
  `internal/diff` compares them and checks for drift.
- `internal/promote` decides whether data may move to the next stage.
- `internal/api` and `internal/ui` are the HTTP API and the web console.

## Tests

`make check` runs formatting, vet and race-enabled tests. The catalog tests
start a disposable PostgreSQL container.
