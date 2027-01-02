// Package contract describes what a product's rows must look like, and checks rows against it.
package contract

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/John41x/Forkline/internal/table"
)

// Contract is the columns a product promises.
type Contract struct {
	Columns []Column `json:"columns"`
	// QuarantineLimit is the share of a batch, 0 to 1, that may be quarantined before it
	// is a breach; nil means DefaultQuarantineLimit.
	QuarantineLimit *float64 `json:"quarantine_limit,omitempty"`
}

// DefaultQuarantineLimit is the limit of a contract that sets none.
const DefaultQuarantineLimit = 0.10

// BreachLimit returns the share of quarantined records above which a batch is a breach.
func (c Contract) BreachLimit() float64 {
	if c.QuarantineLimit == nil {
		return DefaultQuarantineLimit
	}
	return *c.QuarantineLimit
}

// Column is one column and the values it may hold.
type Column struct {
	Name     string     `json:"name"`
	Type     table.Type `json:"type"`
	Nullable bool       `json:"nullable,omitempty"`
	Min      *float64   `json:"min,omitempty"`     // inclusive; int64 and float64 columns only
	Max      *float64   `json:"max,omitempty"`     // inclusive
	Allowed  []string   `json:"allowed,omitempty"` // string columns only
}

// Integer bounds stay below this, so that comparing them as float64 is exact: every whole
// number up to 2^53 is a float64, and rounding a larger int64 never moves it across one,
// so a value past a bound is still past it after conversion.
const intBoundLimit = 1 << 53

// Parse reads a contract from JSON and checks it.
func Parse(data []byte) (Contract, error) {
	var c Contract
	// The defaults already refuse duplicate keys, invalid UTF-8 and trailing data.
	// A null string would otherwise be read as "", which in an allowed list permits a value.
	noNull := json.UnmarshalFromFunc(func(d *jsontext.Decoder, _ *string) error {
		if d.PeekKind() == 'n' {
			return errors.New("null is not a string")
		}
		return errors.ErrUnsupported
	})
	if err := json.Unmarshal(data, &c, json.RejectUnknownMembers(true), json.WithUnmarshalers(noNull)); err != nil {
		return Contract{}, fmt.Errorf("parse contract: %w", err)
	}
	if err := c.check(); err != nil {
		return Contract{}, fmt.Errorf("parse contract: %w", err)
	}
	return c, nil
}

// TableColumns returns the columns of a file that holds these rows, in the same order.
func (c Contract) TableColumns() []table.Column {
	columns := make([]table.Column, len(c.Columns))
	for i, column := range c.Columns {
		columns[i] = table.Column{Name: column.Name, Type: column.Type, Nullable: column.Nullable}
	}
	return columns
}

func (c Contract) check() error {
	if len(c.Columns) == 0 {
		return errors.New("no columns")
	}
	// Written so that NaN, which compares false with everything, is refused too.
	if limit := c.BreachLimit(); !(limit >= 0 && limit <= 1) {
		return fmt.Errorf("quarantine_limit %g is not a share from 0 to 1", limit)
	}
	seen := make(map[string]bool, len(c.Columns))
	for _, column := range c.Columns {
		if column.Name == "" || !utf8.ValidString(column.Name) {
			return fmt.Errorf("column name %q is empty or not valid UTF-8", column.Name)
		}
		if seen[column.Name] {
			return fmt.Errorf("column %q appears twice", column.Name)
		}
		seen[column.Name] = true
		if err := column.check(); err != nil {
			return fmt.Errorf("column %q: %w", column.Name, err)
		}
	}
	return nil
}

func (c Column) check() error {
	switch c.Type {
	case table.String, table.Int64, table.Float64, table.Bool, table.Timestamp:
	default:
		return fmt.Errorf("unknown type %q", c.Type)
	}
	for _, bound := range []*float64{c.Min, c.Max} {
		if bound == nil {
			continue
		}
		if c.Type != table.Int64 && c.Type != table.Float64 {
			return fmt.Errorf("min and max do not apply to %s", c.Type)
		}
		if math.IsNaN(*bound) || math.IsInf(*bound, 0) {
			return errors.New("min and max must be finite")
		}
		if c.Type == table.Int64 && (*bound != math.Trunc(*bound) || math.Abs(*bound) >= intBoundLimit) {
			return fmt.Errorf("bound %g is not a whole number below 2^53", *bound)
		}
	}
	if c.Min != nil && c.Max != nil && *c.Min > *c.Max {
		return fmt.Errorf("min %g is above max %g", *c.Min, *c.Max)
	}
	return c.checkAllowed()
}

func (c Column) checkAllowed() error {
	if c.Allowed == nil {
		return nil
	}
	if c.Type != table.String {
		return fmt.Errorf("allowed does not apply to %s", c.Type)
	}
	if len(c.Allowed) == 0 {
		return errors.New("allowed is empty, so no value could pass")
	}
	seen := make(map[string]bool, len(c.Allowed))
	for _, value := range c.Allowed {
		if !utf8.ValidString(value) {
			return fmt.Errorf("allowed value %q is not valid UTF-8", value)
		}
		if seen[value] {
			return fmt.Errorf("allowed value %q appears twice", value)
		}
		seen[value] = true
	}
	return nil
}
