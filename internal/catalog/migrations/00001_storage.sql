-- +goose Up
CREATE TABLE products (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       text NOT NULL UNIQUE CHECK (name <> ''),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- One row per immutable Parquet file, keyed by the SHA-256 of its bytes.
CREATE TABLE objects (
    hash       text PRIMARY KEY CHECK (hash ~ '^[0-9a-f]{64}$'),
    size_bytes bigint NOT NULL CHECK (size_bytes > 0),
    row_count  bigint NOT NULL CHECK (row_count >= 0),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE commits (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id bigint NOT NULL REFERENCES products (id),
    parent_id  bigint,
    message    text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (product_id, id),
    -- Including product_id keeps a commit's parent within its own product.
    FOREIGN KEY (product_id, parent_id) REFERENCES commits (product_id, id),
    CHECK (parent_id < id)
);

-- The full file list of each commit. Commits share files by hash.
CREATE TABLE commit_objects (
    commit_id   bigint NOT NULL REFERENCES commits (id),
    object_hash text   NOT NULL REFERENCES objects (hash),
    PRIMARY KEY (commit_id, object_hash)
);
CREATE INDEX commit_objects_by_object ON commit_objects (object_hash);

-- A branch is only a pointer, so creating one never copies data.
CREATE TABLE branches (
    product_id     bigint NOT NULL REFERENCES products (id),
    name           text   NOT NULL CHECK (name <> ''),
    head_commit_id bigint NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (product_id, name),
    FOREIGN KEY (product_id, head_commit_id) REFERENCES commits (product_id, id)
);

-- +goose Down
DROP TABLE branches;
DROP TABLE commit_objects;
DROP TABLE commits;
DROP TABLE objects;
DROP TABLE products;
