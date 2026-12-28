-- +goose Up
-- Every version of a product's contract. The newest is the current one.
CREATE TABLE contracts (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id bigint NOT NULL REFERENCES products (id),
    -- json, not jsonb, which refuses a string holding the character U+0000.
    body       json NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX contracts_by_product ON contracts (product_id, id DESC);

-- +goose Down
DROP TABLE contracts;
