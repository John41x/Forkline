package contract

import (
	"bytes"
	"cmp"
	"encoding/json/jsontext"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/John41x/Forkline/internal/table"
)

// Rule names the check a row failed. Quarantine counts are grouped by it, so the set is small and fixed.
type Rule string

// The rules.
const (
	Malformed  Rule = "malformed"  // not one valid JSON object; Column is empty
	Unexpected Rule = "unexpected" // column not in the contract
	Missing    Rule = "missing"    // key absent from a non-nullable column
	Null       Rule = "null"       // explicit null in a non-nullable column
	WrongType  Rule = "type"
	OutOfRange Rule = "range"
	NotAllowed Rule = "not_allowed"
)

// Violation is one failed check.
type Violation struct {
	Column string `json:"column"`
	Rule   Rule   `json:"rule"`
}

// rfc3339 is the shape of a timestamp. Whether the date exists is left to time.Parse.
var rfc3339 = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]([01]\d|2[0-3]):[0-5]\d)$`)

// Reusing decoders saves about a fifth of the time per record. Reset never writes
// into the record that a decoder read before.
var decoders = sync.Pool{New: func() any { return jsontext.NewDecoder(new(bytes.Buffer)) }}

// Validator checks records against a contract. It does not change, so goroutines may share it.
type Validator struct {
	columns []columnCheck
	index   map[string]int
}

type columnCheck struct {
	name     string
	typ      table.Type
	nullable bool
	min, max *float64
	allowed  map[string]bool // nil when any string will do
}

// Validator checks the contract and copies what it needs from it.
func (c Contract) Validator() (*Validator, error) {
	if err := c.check(); err != nil {
		return nil, fmt.Errorf("contract validator: %w", err)
	}
	v := &Validator{columns: make([]columnCheck, len(c.Columns)), index: make(map[string]int, len(c.Columns))}
	for i, column := range c.Columns {
		check := columnCheck{
			name:     column.Name,
			typ:      column.Type,
			nullable: column.Nullable,
			min:      copyOf(column.Min),
			max:      copyOf(column.Max),
		}
		if column.Allowed != nil {
			check.allowed = make(map[string]bool, len(column.Allowed))
			for _, value := range column.Allowed {
				check.allowed[value] = true
			}
		}
		v.columns[i] = check
		v.index[column.Name] = i
	}
	return v, nil
}

func copyOf(bound *float64) *float64 {
	if bound == nil {
		return nil
	}
	value := *bound
	return &value
}

// Validate reads one record. It returns either the row, with values in the order of the
// contract and nil for null, or every violation, sorted by column.
func (v *Validator) Validate(record []byte) (row []any, violations []Violation) {
	row = make([]any, len(v.columns))
	seen := make([]bool, len(v.columns))
	violations, ok := v.read(record, row, seen)
	if !ok {
		return nil, []Violation{{Rule: Malformed}}
	}
	for i, column := range v.columns {
		if !seen[i] && !column.nullable {
			violations = append(violations, Violation{column.name, Missing})
		}
	}
	if violations == nil {
		return row, nil
	}
	slices.SortFunc(violations, func(a, b Violation) int {
		return cmp.Or(cmp.Compare(a.Column, b.Column), cmp.Compare(a.Rule, b.Rule))
	})
	return nil, violations
}

// read fills the row from the record, and reports false if it is not exactly one JSON object.
// The decoder refuses duplicate keys and invalid UTF-8 at any depth.
func (v *Validator) read(record []byte, row []any, seen []bool) (violations []Violation, ok bool) {
	// The decoder reads a Buffer in place, without copying it, and copies the strings it returns.
	d := decoders.Get().(*jsontext.Decoder)
	defer decoders.Put(d)
	d.Reset(bytes.NewBuffer(record))
	if open, err := d.ReadToken(); err != nil || open.Kind() != '{' {
		return nil, false
	}
	for {
		token, err := d.ReadToken()
		if err != nil {
			return nil, false
		}
		if token.Kind() == '}' {
			break
		}
		name := token.String()
		i, known := v.index[name]
		if !known {
			if d.SkipValue() != nil {
				return nil, false
			}
			violations = append(violations, Violation{name, Unexpected})
			continue
		}
		seen[i] = true
		value, rule, err := v.columns[i].read(d)
		if err != nil {
			return nil, false
		}
		if rule != "" {
			violations = append(violations, Violation{name, rule})
		}
		row[i] = value
	}
	_, err := d.ReadToken()
	return violations, err == io.EOF
}

// read consumes the next value, and returns it or the rule it breaks.
func (c *columnCheck) read(d *jsontext.Decoder) (any, Rule, error) {
	if kind := d.PeekKind(); kind == '{' || kind == '[' {
		return nil, WrongType, d.SkipValue()
	}
	token, err := d.ReadToken()
	if err != nil {
		return nil, "", err
	}
	if token.Kind() == 'n' {
		if c.nullable {
			return nil, "", nil
		}
		return nil, Null, nil
	}
	value, rule := c.convert(token)
	return value, rule, nil
}

// convert checks a scalar that is not null. No type is converted to another.
func (c *columnCheck) convert(token jsontext.Token) (any, Rule) {
	switch kind := token.Kind(); {
	case c.typ == table.String && kind == '"':
		s := token.String()
		if c.allowed != nil && !c.allowed[s] {
			return nil, NotAllowed
		}
		return s, ""
	case c.typ == table.Int64 && kind == '0':
		// Parsed from the text, as float64 would lose the low digits of large numbers.
		n, err := strconv.ParseInt(token.String(), 10, 64)
		if err != nil {
			return nil, WrongType
		}
		if !c.inRange(float64(n)) {
			return nil, OutOfRange
		}
		return n, ""
	case c.typ == table.Float64 && kind == '0':
		f, err := strconv.ParseFloat(token.String(), 64)
		if err != nil {
			return nil, WrongType
		}
		if !c.inRange(f) {
			return nil, OutOfRange
		}
		return f, ""
	case c.typ == table.Bool && (kind == 't' || kind == 'f'):
		return token.Bool(), ""
	case c.typ == table.Timestamp && kind == '"':
		s := token.String()
		// The shape is checked first, as time.Parse also takes a one digit hour and a comma.
		if !rfc3339.MatchString(s) {
			return nil, WrongType
		}
		at, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return nil, WrongType
		}
		// UTC, so that the value does not depend on the machine's zone.
		at = at.UTC()
		if year := at.Year(); year < 1 || year > 9999 {
			return nil, WrongType
		}
		return at, ""
	}
	return nil, WrongType
}

func (c *columnCheck) inRange(f float64) bool {
	return (c.min == nil || f >= *c.min) && (c.max == nil || f <= *c.max)
}
