// Package lineage is the graph of which products, and which of their columns, each product
// is made from.
package lineage

import (
	"maps"
	"slices"
	"strings"
)

// Input is one product that another is made from.
type Input struct {
	Product string `json:"product"`
	// Columns maps a column of the product being made to the upstream columns it is made
	// from. Empty means not known in detail: every column may depend on all of the input.
	// Otherwise a column that is not listed does not depend on this input.
	Columns map[string][]string `json:"columns,omitempty"`
}

// CycleError reports products that would be made from themselves.
type CycleError struct {
	Path []string // each is an input of the next, and the last is the first again
}

func (e *CycleError) Error() string { return "circle of inputs: " + strings.Join(e.Path, " -> ") }

// Graph is a set of products and their inputs, without circles.
type Graph struct {
	inputs  map[string][]Input  // by product, sorted by the upstream's name
	outputs map[string][]string // by upstream, the products made from it
	order   []string            // upstream first, ties by name
}

// New builds the graph of the products that are keys of inputs and those named as inputs.
// It returns a *CycleError if they form a circle.
func New(inputs map[string][]Input) (*Graph, error) {
	g := &Graph{inputs: map[string][]Input{}, outputs: map[string][]string{}}
	for product, list := range inputs {
		sorted := slices.Clone(list)
		slices.SortStableFunc(sorted, func(a, b Input) int { return strings.Compare(a.Product, b.Product) })
		g.inputs[product] = sorted
	}
	waiting := map[string]int{} // inputs of each product that are not ordered yet
	for _, product := range slices.Sorted(maps.Keys(g.inputs)) {
		waiting[product] += len(g.inputs[product])
		for _, in := range g.inputs[product] {
			waiting[in.Product] += 0
			g.outputs[in.Product] = append(g.outputs[in.Product], product)
		}
	}

	var ready []string // kept sorted
	for product, n := range waiting {
		if n == 0 {
			ready = append(ready, product)
		}
	}
	slices.Sort(ready)
	for len(ready) > 0 {
		next := ready[0]
		ready = ready[1:]
		g.order = append(g.order, next)
		for _, product := range g.outputs[next] {
			if waiting[product]--; waiting[product] == 0 {
				i, _ := slices.BinarySearch(ready, product)
				ready = slices.Insert(ready, i, product)
			}
		}
	}
	if len(g.order) < len(waiting) {
		return nil, &CycleError{Path: g.circle(waiting)}
	}
	return g, nil
}

// circle finds one among the products that could not be ordered. Each of them still waits
// for an input, so going from input to input must come back to where it has been.
func (g *Graph) circle(waiting map[string]int) []string {
	var at string
	for product, n := range waiting {
		if n > 0 && (at == "" || product < at) {
			at = product
		}
	}
	var path []string
	seen := map[string]int{}
	for {
		if first, ok := seen[at]; ok {
			path = append(path[first:], at)
			slices.Reverse(path) // from upstream to downstream
			return path
		}
		seen[at] = len(path)
		path = append(path, at)
		i := slices.IndexFunc(g.inputs[at], func(in Input) bool { return waiting[in.Product] > 0 })
		at = g.inputs[at][i].Product
	}
}

// Order returns every product, each after all of its inputs, ties by name.
func (g *Graph) Order() []string { return slices.Clone(g.order) }

// Upstream returns every product that this one is made from, directly or not, in the
// order of Order.
func (g *Graph) Upstream(product string) []string {
	return g.reachable(product, func(p string) []string {
		names := make([]string, len(g.inputs[p]))
		for i, in := range g.inputs[p] {
			names[i] = in.Product
		}
		return names
	})
}

// Downstream returns every product that is made from this one, directly or not, in the
// order of Order.
func (g *Graph) Downstream(product string) []string {
	return g.reachable(product, func(p string) []string { return g.outputs[p] })
}

func (g *Graph) reachable(product string, next func(string) []string) []string {
	seen := map[string]bool{}
	todo := []string{product}
	for len(todo) > 0 {
		p := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		for _, n := range next(p) {
			if !seen[n] {
				seen[n] = true
				todo = append(todo, n)
			}
		}
	}
	found := []string{}
	for _, p := range g.order {
		if seen[p] {
			found = append(found, p)
		}
	}
	return found
}

// Columns are some or all of a product's columns.
type Columns struct {
	All   bool
	Names []string // sorted; nil if All
}

// Touches reports whether any of the named columns is among these. No names means it is
// not known which columns, so they may be.
func (c Columns) Touches(names []string) bool {
	return c.All || len(names) == 0 || slices.ContainsFunc(names, func(name string) bool {
		return slices.Contains(c.Names, name)
	})
}

// Sources returns what can influence a column of a product: the columns of the product
// itself and of each upstream product that has any. The column "" stands for the whole
// record, which everything upstream can influence.
func (g *Graph) Sources(product, column string) map[string]Columns {
	found := map[string]Columns{}
	at := slices.Index(g.order, product)
	if at < 0 {
		return found
	}
	all := map[string]bool{product: column == ""}
	names := map[string]map[string]bool{product: {}}
	if column != "" {
		names[product][column] = true
	}
	// Backwards through the order, everything made from a product is done before it, so
	// each is looked at once however many routes lead to it.
	for i := at; i >= 0; i-- {
		p := g.order[i]
		wanted, reached := names[p]
		if !reached {
			continue
		}
		if all[p] {
			found[p] = Columns{All: true}
		} else {
			found[p] = Columns{Names: slices.Sorted(maps.Keys(wanted))}
		}
		for _, in := range g.inputs[p] {
			whole := column == "" || len(in.Columns) == 0
			var from []string
			for output, upstream := range in.Columns {
				if all[p] || wanted[output] {
					from = append(from, upstream...)
				}
			}
			if !whole && len(from) == 0 {
				continue
			}
			if names[in.Product] == nil {
				names[in.Product] = map[string]bool{}
			}
			all[in.Product] = all[in.Product] || whole
			for _, name := range from {
				names[in.Product][name] = true
			}
		}
	}
	return found
}
