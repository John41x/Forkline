-- +goose Up
-- Each contract a load used, from which batch on. A load has more than one when the contract
-- changed while it ran.
CREATE TABLE load_contracts (
    load_id      bigint NOT NULL REFERENCES loads (id),
    first_batch  int    NOT NULL CHECK (first_batch >= 0),
    contract_id  bigint NOT NULL REFERENCES contracts (id),
    first_record bigint NOT NULL CHECK (first_record >= 0),
    read         bigint NOT NULL CHECK (read > 0),
    valid        bigint NOT NULL CHECK (valid >= 0),
    quarantined  bigint NOT NULL CHECK (quarantined >= 0),
    -- The first batch under this contract with too many quarantined records, if any.
    breach_batch       int,
    breach_record      bigint, -- the batch's first record
    breach_read        bigint,
    breach_quarantined bigint,
    breach_column      text,   -- of the most common violation; empty for a malformed record
    breach_rule        text,
    PRIMARY KEY (load_id, first_batch),
    CONSTRAINT load_contracts_no_record_lost CHECK (read = valid + quarantined),
    CONSTRAINT load_contracts_whole_breach CHECK (
        num_nulls(breach_batch, breach_record, breach_read, breach_quarantined, breach_column, breach_rule) IN (0, 6)),
    CONSTRAINT load_contracts_breach_in_range CHECK (
        breach_batch >= first_batch AND breach_record >= first_record
        AND breach_quarantined BETWEEN 1 AND breach_read AND breach_read <= read)
);
CREATE INDEX load_contracts_by_contract ON load_contracts (contract_id);

-- Loads so far each used one contract. Whether they breached was not recorded.
INSERT INTO load_contracts (load_id, first_batch, contract_id, first_record, read, valid, quarantined)
SELECT id, 0, contract_id, 0, read, valid, quarantined FROM loads WHERE read > 0;

-- +goose Down
DROP TABLE load_contracts;
