package contract

import (
	"cmp"
	"maps"
	"slices"
	"testing"

	"github.com/John41x/Forkline/internal/table"
	"pgregory.net/rapid"
)

// shuffled is the same contract written in another order.
func shuffled(t *rapid.T, c Contract) Contract {
	columns := slices.Clone(c.Columns)
	if len(columns) > 1 {
		columns = rapid.Permutation(columns).Draw(t, "columns")
	}
	for i := range columns {
		if len(columns[i].Allowed) > 1 {
			columns[i].Allowed = rapid.Permutation(columns[i].Allowed).Draw(t, "allowed")
		}
	}
	c.Columns = columns
	return c
}

// drawEdit removes, keeps or redraws each column, may add some and may redraw the limit.
func drawEdit(t *rapid.T, c Contract) Contract {
	edited := Contract{QuarantineLimit: c.QuarantineLimit}
	if rapid.Bool().Draw(t, "new limit") {
		edited.QuarantineLimit = drawLimit(t)
	}
	names := map[string]bool{}
	for _, column := range c.Columns {
		names[column.Name] = true
		switch rapid.SampledFrom([]string{"keep", "remove", "redraw", "nullable"}).Draw(t, "edit") {
		case "keep":
			edited.Columns = append(edited.Columns, column)
		case "redraw":
			edited.Columns = append(edited.Columns, drawColumn(t, column.Name))
		case "nullable":
			column.Nullable = !column.Nullable
			edited.Columns = append(edited.Columns, column)
		}
	}
	for _, name := range rapid.SliceOfNDistinct(nameGenerator, 0, 3, rapid.ID).Draw(t, "added") {
		if !names[name] {
			edited.Columns = append(edited.Columns, drawColumn(t, name))
		}
	}
	return shuffled(t, edited)
}

func same(a, b Column) bool {
	bound := func(a, b *float64) bool { return a == b || a != nil && b != nil && *a == *b }
	x, y := slices.Clone(a.Allowed), slices.Clone(b.Allowed)
	slices.Sort(x)
	slices.Sort(y)
	return a.Type == b.Type && a.Nullable == b.Nullable && bound(a.Min, b.Min) && bound(a.Max, b.Max) &&
		(a.Allowed == nil) == (b.Allowed == nil) && slices.Equal(x, y)
}

func byName(c Contract) map[string]Column {
	columns := map[string]Column{}
	for _, column := range c.Columns {
		columns[column.Name] = column
	}
	return columns
}

func compareChanges(a, b Change) int {
	return cmp.Or(cmp.Compare(a.Column, b.Column), cmp.Compare(a.Kind, b.Kind))
}

func TestDiff(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := drawContract(t)
		if got := Diff(a, shuffled(t, a)); got != nil || Diff(a, a) != nil {
			t.Fatalf("the same contract differs: %v", got)
		}
		b := drawEdit(t, a)
		changes := Diff(a, b)
		if got := Diff(shuffled(t, a), shuffled(t, b)); !slices.Equal(got, changes) {
			t.Fatalf("order matters: %v and %v", changes, got)
		}
		if !slices.IsSortedFunc(changes, compareChanges) {
			t.Fatalf("not sorted: %v", changes)
		}

		mirror := Diff(b, a)
		for i, change := range mirror {
			switch change.Kind {
			case Added:
				change.Kind = Removed
			case Removed:
				change.Kind = Added
			}
			change.Old, change.New = change.New, change.Old
			mirror[i] = change
		}
		slices.SortFunc(mirror, compareChanges)
		if !slices.Equal(mirror, changes) {
			t.Fatalf("Diff(b, a) mirrored = %v, want %v", mirror, changes)
		}

		was, now := byName(a), byName(b)
		differ := map[string]bool{}
		for name, column := range was {
			if other, ok := now[name]; !ok || !same(column, other) {
				differ[name] = true
			}
		}
		for name := range now {
			if _, ok := was[name]; !ok {
				differ[name] = true
			}
		}
		changed := map[string]bool{}
		for _, change := range changes {
			changed[change.Column] = true
		}
		// The limit is listed under the empty name, which no column has.
		if a.BreachLimit() != b.BreachLimit() {
			differ[""] = true
		}
		if !maps.Equal(changed, differ) {
			t.Fatalf("changed columns %v, want %v (%v)", changed, differ, changes)
		}
	})
}

func TestDiffText(t *testing.T) {
	before := Contract{Columns: []Column{
		{Name: "gone", Type: table.Bool},
		{Name: "n", Type: table.Int64, Max: number(1000000)},
		{Name: "s", Type: table.String, Allowed: []string{"b", "a,<c>"}},
		{Name: "zero", Type: table.Float64, Min: number(0)},
	}}
	negative := 0.0
	negative = -negative
	after := Contract{Columns: []Column{
		{Name: "zero", Type: table.Float64, Min: &negative},
		{Name: "s", Type: table.String},
		{Name: "n", Type: table.Float64, Nullable: true, Min: number(1.5)},
		{Name: "new", Type: table.Timestamp},
	}}
	want := []Change{
		{Column: "gone", Kind: Removed, Old: "bool"},
		{Column: "n", Kind: MaxChanged, Old: "1000000"},
		{Column: "n", Kind: MinChanged, New: "1.5"},
		{Column: "n", Kind: NullableChanged, Old: "false", New: "true"},
		{Column: "n", Kind: TypeChanged, Old: "int64", New: "float64"},
		{Column: "new", Kind: Added, New: "timestamp"},
		{Column: "s", Kind: AllowedChanged, Old: `["a,<c>","b"]`},
	}
	if got := Diff(before, after); !slices.Equal(got, want) {
		t.Errorf("Diff = %+v, want %+v", got, want)
	}
}

func TestDiffQuarantineLimit(t *testing.T) {
	limited := func(limit *float64) Contract {
		return Contract{Columns: []Column{{Name: "a", Type: table.Bool}}, QuarantineLimit: limit}
	}
	negative := 0.0
	negative = -negative
	change := func(old, new string) []Change {
		return []Change{{Kind: QuarantineLimitChanged, Old: old, New: new}}
	}
	for name, test := range map[string]struct {
		before, after *float64
		want          []Change
	}{
		"set":             {nil, number(0.05), change("0.1", "0.05")},
		"default written": {nil, number(0.1), nil},
		"default removed": {number(0.1), nil, nil},
		"removed":         {number(0.05), nil, change("0.05", "0.1")},
		"to zero":         {nil, number(0), change("0.1", "0")},
		"negative zero":   {number(0), &negative, nil},
		"to one":          {number(0), number(1), change("0", "1")},
	} {
		if got := Diff(limited(test.before), limited(test.after)); !slices.Equal(got, test.want) {
			t.Errorf("%s: Diff = %+v, want %+v", name, got, test.want)
		}
	}
}
