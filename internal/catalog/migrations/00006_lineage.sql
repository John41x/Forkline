-- +goose Up
-- Which products a product is made from. Together these must never form a circle, which
-- the writer checks, as a table constraint cannot.
CREATE TABLE product_inputs (
    product_id  bigint NOT NULL REFERENCES products (id),
    upstream_id bigint NOT NULL REFERENCES products (id),
    PRIMARY KEY (product_id, upstream_id),
    CHECK (product_id <> upstream_id)
);
CREATE INDEX product_inputs_by_upstream ON product_inputs (upstream_id);

-- Which columns of an input a column is made from. An input without any rows here is not
-- known in detail, so every column may depend on all of it.
CREATE TABLE column_inputs (
    product_id      bigint NOT NULL,
    upstream_id     bigint NOT NULL,
    column_name     text   NOT NULL CHECK (column_name <> ''),
    upstream_column text   NOT NULL CHECK (upstream_column <> ''),
    PRIMARY KEY (product_id, upstream_id, column_name, upstream_column),
    FOREIGN KEY (product_id, upstream_id) REFERENCES product_inputs (product_id, upstream_id) ON DELETE CASCADE
);

-- +goose Down
DROP TABLE column_inputs;
DROP TABLE product_inputs;
