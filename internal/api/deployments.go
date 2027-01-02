package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/John41x/Forkline/internal/catalog"
)

const (
	maxVersion = 200 // characters
	deployRule = "request body must be a JSON object with branch and version (at most 200 characters), and " +
		"optionally columns, a list of what the release changes; leave columns out if that is not known"
)

// deploy records a release of the code that makes a product's data. Loads started from now on
// count as made by it.
func (h handler) deploy(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Branch  string   `json:"branch"`
		Version string   `json:"version"`
		Columns []string `json:"columns"` // nil if left out
	}
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body)
	version := strings.TrimSpace(body.Version)
	// Postgres text cannot hold U+0000. An empty list would claim that nothing changes.
	bad := func(s string) bool { return s == "" || strings.Contains(s, "\x00") }
	if err != nil || bad(body.Branch) || bad(version) || utf8.RuneCountInString(version) > maxVersion ||
		body.Columns != nil && len(body.Columns) == 0 || slices.ContainsFunc(body.Columns, bad) {
		writeError(w, http.StatusBadRequest, deployRule)
		return
	}
	product := r.PathValue("product")
	var deployed catalog.Deployment
	var unknown string
	if body.Columns != nil {
		unknown, err = h.unknownColumn(r.Context(), map[string][]string{product: body.Columns})
	}
	if err == nil && unknown != "" {
		writeError(w, http.StatusBadRequest, unknown)
		return
	}
	if err == nil {
		deployed, err = h.catalog.Deploy(r.Context(), product, body.Branch, version, body.Columns)
	}
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, "no product or branch with that name")
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusCreated, deployed)
	}
}

func (h handler) listDeployments(w http.ResponseWriter, r *http.Request) {
	list, err := h.catalog.ListDeployments(r.Context(), r.PathValue("product"), historyLimit)
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, "no product with that name")
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusOK, map[string]any{"deployments": list})
	}
}
