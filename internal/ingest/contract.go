package ingest

import (
	"fmt"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/table"
)

// Contract is a stored contract made ready for checking records. It does not change, so
// swapping the contract of a running load is swapping a pointer to one.
type Contract struct {
	id        int64
	validator *contract.Validator
	columns   []table.Column
	limit     float64 // share of quarantined records above which a batch is a breach
}

// NewContract prepares a stored contract.
func NewContract(v catalog.ContractVersion) (*Contract, error) {
	validator, err := v.Contract.Validator()
	if err != nil {
		return nil, fmt.Errorf("contract %d: %w", v.ID, err)
	}
	return &Contract{id: v.ID, validator: validator, columns: v.Contract.TableColumns(), limit: v.Contract.BreachLimit()}, nil
}
