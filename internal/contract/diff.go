package contract

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"strconv"
)

// Change is one difference between two contracts. Column is empty for a difference in
// the contract as a whole.
type Change struct {
	Column string     `json:"column"`
	Kind   ChangeKind `json:"kind"`
	Old    string     `json:"old,omitempty"`
	New    string     `json:"new,omitempty"`
}

// ChangeKind says what differs.
type ChangeKind string

// The kinds of change.
const (
	Added           ChangeKind = "added"
	Removed         ChangeKind = "removed"
	TypeChanged     ChangeKind = "type"
	NullableChanged ChangeKind = "nullable"
	MinChanged      ChangeKind = "min"
	MaxChanged      ChangeKind = "max"
	AllowedChanged  ChangeKind = "allowed"
	// QuarantineLimitChanged belongs to the contract, not to a column.
	QuarantineLimitChanged ChangeKind = "quarantine_limit"
)

// Diff lists how after differs from before, matching columns by name. It is nil when
// they accept the same rows apart from the order of columns, and have the same breach
// limit, whether it is written out or left to the default.
func Diff(before, after Contract) []Change {
	old := make(map[string]Column, len(before.Columns))
	for _, column := range before.Columns {
		old[column.Name] = column
	}
	var changes []Change
	// The limits in effect are compared, so writing out the default is no change.
	if was, now := boundText(new(before.BreachLimit())), boundText(new(after.BreachLimit())); was != now {
		changes = append(changes, Change{Kind: QuarantineLimitChanged, Old: was, New: now})
	}
	for _, column := range after.Columns {
		was, ok := old[column.Name]
		if !ok {
			changes = append(changes, Change{Column: column.Name, Kind: Added, New: string(column.Type)})
			continue
		}
		delete(old, column.Name)
		oldText, newText := properties(was), properties(column)
		for kind, value := range newText {
			if oldText[kind] != value {
				changes = append(changes, Change{Column: column.Name, Kind: kind, Old: oldText[kind], New: value})
			}
		}
	}
	for name, column := range old {
		changes = append(changes, Change{Column: name, Kind: Removed, Old: string(column.Type)})
	}
	slices.SortFunc(changes, func(a, b Change) int {
		return cmp.Or(cmp.Compare(a.Column, b.Column), cmp.Compare(a.Kind, b.Kind))
	})
	return changes
}

// properties writes each property as text that is the same only for the same meaning.
func properties(c Column) map[ChangeKind]string {
	return map[ChangeKind]string{
		TypeChanged:     string(c.Type),
		NullableChanged: strconv.FormatBool(c.Nullable),
		MinChanged:      boundText(c.Min),
		MaxChanged:      boundText(c.Max),
		AllowedChanged:  allowedText(c.Allowed),
	}
}

func boundText(bound *float64) string {
	if bound == nil {
		return ""
	}
	// Adding zero turns -0, which is the same limit, into 0.
	return strconv.FormatFloat(*bound+0, 'f', -1, 64)
}

// allowedText is a JSON array, so that commas inside values are not ambiguous.
func allowedText(allowed []string) string {
	if allowed == nil {
		return ""
	}
	sorted := slices.Clone(allowed)
	slices.Sort(sorted)
	// A list of strings cannot fail to encode once invalid UTF-8 is let through.
	text, _ := json.Marshal(sorted, jsontext.AllowInvalidUTF8(true))
	return string(text)
}
