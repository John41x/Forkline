package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/lineage"
)

const (
	maxInputs  = 100
	inputsRule = `request body must be a JSON object with inputs, a list of at most 100 different products, ` +
		`each as {"product": name} and optionally columns: {column: [upstream columns]}, ` +
		`without empty or repeated names`
)

// putInputs replaces what a product is made from.
func (h handler) putInputs(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Inputs []lineage.Input `json:"inputs"` // nil if left out, unlike an empty list
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil || json.Unmarshal(data, &body, json.RejectUnknownMembers(true)) != nil || !validInputs(body.Inputs) {
		writeError(w, http.StatusBadRequest, inputsRule)
		return
	}
	product := r.PathValue("product")
	unknown, err := h.unknownColumn(r.Context(), product, body.Inputs)
	if err == nil && unknown != "" {
		writeError(w, http.StatusBadRequest, unknown)
		return
	}
	if err == nil {
		err = h.catalog.SetInputs(r.Context(), product, body.Inputs)
	}
	var cycle *lineage.CycleError
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		// Shown as it is: it only names the product the caller asked for.
		writeError(w, http.StatusNotFound, err.Error())
	case errors.As(err, &cycle):
		writeError(w, http.StatusConflict, "this would make a circle: "+strings.Join(cycle.Path, " -> "))
	case err != nil:
		internalError(w, r, err)
	default:
		slices.SortFunc(body.Inputs, func(a, b lineage.Input) int { return strings.Compare(a.Product, b.Product) })
		for _, in := range body.Inputs {
			for _, from := range in.Columns {
				slices.Sort(from)
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"inputs": body.Inputs})
	}
}

// validInputs checks what can be checked without looking at the products.
func validInputs(inputs []lineage.Input) bool {
	if inputs == nil || len(inputs) > maxInputs {
		return false
	}
	// Postgres text cannot hold U+0000.
	valid := func(name string) bool { return name != "" && !strings.Contains(name, "\x00") }
	products := map[string]bool{}
	for _, in := range inputs {
		if !valid(in.Product) || products[in.Product] {
			return false
		}
		products[in.Product] = true
		for column, from := range in.Columns {
			if !valid(column) || len(from) == 0 {
				return false
			}
			seen := map[string]bool{}
			for _, name := range from {
				if !valid(name) || seen[name] {
					return false
				}
				seen[name] = true
			}
		}
	}
	return true
}

// unknownColumn says which named column a contract does not have, if any. A typo would
// make blame miss a cause. A product without a contract is not checked.
func (h handler) unknownColumn(ctx context.Context, product string, inputs []lineage.Input) (string, error) {
	named := map[string][]string{} // by product, the columns named of it
	for _, in := range inputs {
		for column, from := range in.Columns {
			named[product] = append(named[product], column)
			named[in.Product] = append(named[in.Product], from...)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(named)) {
		version, err := h.catalog.CurrentContract(ctx, name)
		if errors.Is(err, catalog.ErrNoContract) {
			continue
		}
		if err != nil {
			return "", err
		}
		columns := map[string]bool{}
		for _, column := range version.Contract.Columns {
			columns[column.Name] = true
		}
		for _, column := range slices.Sorted(slices.Values(named[name])) {
			if !columns[column] {
				return fmt.Sprintf("the contract of %q has no column %q", name, column), nil
			}
		}
	}
	return "", nil
}

type productInputs struct {
	Name   string          `json:"name"`
	Inputs []lineage.Input `json:"inputs"`
}

// listLineage returns every product with its inputs, upstream first.
func (h handler) listLineage(w http.ResponseWriter, r *http.Request) {
	inputs, err := h.catalog.Lineage(r.Context())
	if err != nil {
		internalError(w, r, err)
		return
	}
	graph, err := lineage.New(inputs)
	if err != nil {
		internalError(w, r, err)
		return
	}
	products := []productInputs{}
	for _, name := range graph.Order() {
		products = append(products, productInputs{name, inputs[name]})
	}
	writeJSON(w, http.StatusOK, map[string]any{"products": products})
}
