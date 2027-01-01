-- +goose Up
-- Each time a branch was moved to the commit of the stage before it, and what was known then.
CREATE TABLE promotions (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id     bigint NOT NULL REFERENCES products (id),
    source         text   NOT NULL CHECK (source <> ''),
    target         text   NOT NULL CHECK (target <> ''),
    from_commit_id bigint NOT NULL, -- where the target was
    to_commit_id   bigint NOT NULL,
    -- The checks as they were shown. json, not jsonb, which refuses U+0000 in a column name.
    checks         json   NOT NULL,
    reason         text   NOT NULL, -- why it went ahead although a check failed; empty if none did
    created_at     timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (product_id, from_commit_id) REFERENCES commits (product_id, id),
    FOREIGN KEY (product_id, to_commit_id) REFERENCES commits (product_id, id),
    CHECK (source <> target),
    CHECK (from_commit_id <> to_commit_id)
);
CREATE INDEX promotions_by_product ON promotions (product_id, id DESC);
-- The gate asks which loads made the commits it is about to promote.
CREATE INDEX loads_by_commit ON loads (commit_id) WHERE commit_id IS NOT NULL;

-- +goose Down
DROP INDEX loads_by_commit;
DROP TABLE promotions;
