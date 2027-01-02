-- +goose Up
-- Each release of the code that makes a product's data.
CREATE TABLE deployments (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id   bigint NOT NULL,
    branch       text   NOT NULL,
    version      text   NOT NULL CHECK (version <> ''),
    columns      text[] CHECK (cardinality(columns) > 0), -- what it changes; null if not said
    head_commit_id bigint NOT NULL, -- where the branch was, so the data before the release
    -- Its place among the loads, from the counter that numbers them: a load with a higher
    -- number started after it. Clocks could not tell, as the database's drifts from the server's.
    position     bigint NOT NULL UNIQUE DEFAULT nextval(pg_get_serial_sequence('loads', 'id')),
    created_at   timestamptz NOT NULL,
    FOREIGN KEY (product_id, branch) REFERENCES branches (product_id, name),
    FOREIGN KEY (product_id, head_commit_id) REFERENCES commits (product_id, id)
);
CREATE INDEX deployments_by_branch ON deployments (product_id, branch, position);
CREATE INDEX loads_by_branch ON loads (product_id, branch, id);

-- +goose Down
DROP INDEX loads_by_branch;
DROP TABLE deployments;
