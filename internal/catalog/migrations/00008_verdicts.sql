-- +goose Up
-- What was found to have caused a load's breach. Found again, it replaces the earlier answer.
CREATE TABLE verdicts (
    load_id       bigint PRIMARY KEY REFERENCES loads (id),
    deployment_id bigint REFERENCES deployments (id), -- the one release to blame, if there is one
    body          json NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX verdicts_by_deployment ON verdicts (deployment_id) WHERE deployment_id IS NOT NULL;

-- +goose Down
DROP TABLE verdicts;
