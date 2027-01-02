package lineage

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"

	"pgregory.net/rapid"
)

// drawDAG draws products and their inputs without circles. The names are shuffled, so
// that order by name says nothing about which is upstream.
func drawDAG(t *rapid.T, size int) ([]string, map[string][]Input) {
	n := rapid.IntRange(1, size).Draw(t, "products")
	all := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	names := rapid.Permutation(all[:n]).Draw(t, "names")
	columns := rapid.SampledFrom([]string{"x", "y", "z"})
	inputs := map[string][]Input{}
	for i, name := range names {
		inputs[name] = nil
		for _, upstream := range names[:i] {
			if !rapid.Bool().Draw(t, "edge") {
				continue
			}
			in := Input{Product: upstream}
			if rapid.Bool().Draw(t, "detailed") {
				in.Columns = rapid.MapOfN(columns, rapid.SliceOfNDistinct(columns, 1, 3, rapid.ID), 1, 3).Draw(t, "columns")
			}
			inputs[name] = append(inputs[name], in)
		}
	}
	return names, inputs
}

// reaches is the simple model: whether "from" is an input of "to", directly or not.
func reaches(inputs map[string][]Input, from, to string) bool {
	return slices.ContainsFunc(inputs[to], func(in Input) bool {
		return in.Product == from || reaches(inputs, from, in.Product)
	})
}

func TestOrderAndReach(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		names, inputs := drawDAG(t, 8)
		g, err := New(inputs)
		if err != nil {
			t.Fatal(err)
		}
		order := g.Order()
		if len(order) != len(names) {
			t.Fatalf("order %v of %v", order, names)
		}
		// Each place holds the first name whose inputs are all placed.
		placed := map[string]bool{}
		for _, got := range order {
			for _, name := range slices.Sorted(slices.Values(names)) {
				if !placed[name] && !slices.ContainsFunc(inputs[name], func(in Input) bool { return !placed[in.Product] }) {
					if name != got {
						t.Fatalf("order %v has %s where %s belongs", order, got, name)
					}
					break
				}
			}
			placed[got] = true
		}
		for _, p := range names {
			up, down := []string{}, []string{}
			for _, other := range order {
				if reaches(inputs, other, p) {
					up = append(up, other)
				}
				if reaches(inputs, p, other) {
					down = append(down, other)
				}
			}
			if got := g.Upstream(p); !reflect.DeepEqual(got, up) {
				t.Fatalf("upstream of %s = %v, want %v", p, got, up)
			}
			if got := g.Downstream(p); !reflect.DeepEqual(got, down) {
				t.Fatalf("downstream of %s = %v, want %v", p, got, down)
			}
		}
	})
}

func TestCircles(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		names, inputs := drawDAG(t, 8)
		upstream := rapid.SampledFrom(names).Draw(t, "upstream")
		product := rapid.SampledFrom(names).Draw(t, "product")
		closes := upstream == product || reaches(inputs, product, upstream)
		inputs[product] = append(inputs[product], Input{Product: upstream})

		_, err := New(inputs)
		if !closes {
			if err != nil {
				t.Fatalf("%s as input of %s refused: %v", upstream, product, err)
			}
			return
		}
		var cycle *CycleError
		if !errors.As(err, &cycle) {
			t.Fatalf("%s as input of %s: err = %v, want a circle", upstream, product, err)
		}
		path := cycle.Path
		if len(path) < 2 || path[0] != path[len(path)-1] {
			t.Fatalf("path %v does not end where it starts", path)
		}
		for i := 1; i < len(path); i++ {
			if !slices.ContainsFunc(inputs[path[i]], func(in Input) bool { return in.Product == path[i-1] }) {
				t.Fatalf("path %v: %s is no input of %s", path, path[i-1], path[i])
			}
		}
		for range 5 {
			_, again := New(maps.Clone(inputs))
			if again.Error() != err.Error() {
				t.Fatalf("same input gave %v and %v", err, again)
			}
		}
	})
}

// A product named only as an input is part of the graph, and may be on its own.
func TestNamedOnlyAsInput(t *testing.T) {
	g, err := New(map[string][]Input{"b": {{Product: "a"}}, "c": nil})
	if err != nil {
		t.Fatal(err)
	}
	if got := g.Order(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("order = %v", got)
	}
	_, err = New(map[string][]Input{"a": {{Product: "a"}}})
	var cycle *CycleError
	if !errors.As(err, &cycle) || !slices.Equal(cycle.Path, []string{"a", "a"}) {
		t.Fatalf("own input: err = %v", err)
	}
}

// bySteps follows every path upstream and adds up what each one brings.
func bySteps(inputs map[string][]Input, whole bool, p string, all bool, names []string, found map[string]map[string]bool, isAll map[string]bool) {
	if found[p] == nil {
		found[p] = map[string]bool{}
	}
	isAll[p] = isAll[p] || all
	for _, name := range names {
		found[p][name] = true
	}
	for _, in := range inputs[p] {
		if whole || len(in.Columns) == 0 {
			bySteps(inputs, whole, in.Product, true, nil, found, isAll)
			continue
		}
		var from []string
		for output, upstream := range in.Columns {
			if all || slices.Contains(names, output) {
				from = append(from, upstream...)
			}
		}
		if len(from) > 0 {
			bySteps(inputs, whole, in.Product, false, from, found, isAll)
		}
	}
}

func TestSources(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		names, inputs := drawDAG(t, 6)
		product := rapid.SampledFrom(names).Draw(t, "product")
		column := rapid.SampledFrom([]string{"", "x", "y", "z", "unknown"}).Draw(t, "column")
		g, err := New(inputs)
		if err != nil {
			t.Fatal(err)
		}

		found, isAll := map[string]map[string]bool{}, map[string]bool{}
		var start []string
		if column != "" {
			start = []string{column}
		}
		bySteps(inputs, column == "", product, column == "", start, found, isAll)
		want := map[string]Columns{}
		for p, set := range found {
			if isAll[p] {
				want[p] = Columns{All: true}
			} else {
				want[p] = Columns{Names: slices.Sorted(maps.Keys(set))}
			}
		}
		if got := g.Sources(product, column); !reflect.DeepEqual(got, want) {
			t.Fatalf("sources of %s.%s = %+v, want %+v", product, column, got, want)
		}
	})
}

// Walking every route through this graph would take 2^60 steps.
func TestSourcesOfDiamonds(t *testing.T) {
	const layers = 60
	name := func(layer, side int) string { return fmt.Sprintf("p%02d-%d", layer, side) }
	inputs := map[string][]Input{}
	both := map[string][]string{"x": {"x", "y"}, "y": {"x", "y"}}
	for layer := 1; layer < layers; layer++ {
		for side := range 2 {
			inputs[name(layer, side)] = []Input{{name(layer-1, 0), both}, {name(layer-1, 1), both}}
		}
	}
	g, err := New(inputs)
	if err != nil {
		t.Fatal(err)
	}
	got := g.Sources(name(layers-1, 0), "x")
	if len(got) != 2*layers-1 || !slices.Equal(got[name(0, 1)].Names, []string{"x", "y"}) {
		t.Fatalf("%d sources, first layer %+v", len(got), got[name(0, 1)])
	}
	if n := len(g.Upstream(name(layers-1, 0))); n != 2*layers-2 {
		t.Fatalf("%d upstream", n)
	}
}

func TestTouches(t *testing.T) {
	some := Columns{Names: []string{"a", "b"}}
	tests := []struct {
		columns Columns
		names   []string
		want    bool
	}{
		{some, []string{"c", "b"}, true},
		{some, []string{"c"}, false},
		{some, nil, true},
		{some, []string{}, true},
		{Columns{All: true}, []string{"c"}, true},
	}
	for _, tt := range tests {
		if got := tt.columns.Touches(tt.names); got != tt.want {
			t.Errorf("%+v touches %v = %v, want %v", tt.columns, tt.names, got, tt.want)
		}
	}
}
