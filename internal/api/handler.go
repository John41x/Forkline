package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/ui"
)

const (
	maxBodyBytes = 1 << 20
	historyLimit = 50
	nameRule     = "name must be 1-63 lowercase letters, digits, hyphens or underscores, starting with a letter or digit"
)

var validName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// Catalog is the metadata storage the API needs.
type Catalog interface {
	Ping(ctx context.Context) error
	CreateProduct(ctx context.Context, name string) (catalog.Product, error)
	ListProducts(ctx context.Context) ([]catalog.Product, error)
	ForkBranch(ctx context.Context, product, name, from string) (catalog.Branch, error)
	CreateEmptyBranch(ctx context.Context, product, name string) (catalog.Branch, error)
	BranchHistory(ctx context.Context, product, branch string, limit int) ([]catalog.Commit, error)
}

type handler struct {
	catalog Catalog
}

// Handler returns the control plane's routes and web console.
func Handler(c Catalog) http.Handler {
	h := handler{catalog: c}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", h.ready)
	mux.HandleFunc("GET /v1/products", h.listProducts)
	mux.HandleFunc("POST /v1/products", h.createProduct)
	mux.HandleFunc("POST /v1/products/{product}/branches", h.createBranch)
	mux.HandleFunc("GET /v1/products/{product}/branches/{branch}/commits", h.branchHistory)
	mux.Handle("GET /", ui.Handler())

	// Stops other websites from posting to a locally running server.
	return http.NewCrossOriginProtection().Handler(mux)
}

// ready reports whether the server can do useful work; healthz only reports
// that the process is running.
func (h handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.catalog.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database is unreachable")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h handler) listProducts(w http.ResponseWriter, r *http.Request) {
	products, err := h.catalog.ListProducts(r.Context())
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"products": products})
}

func (h handler) createProduct(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object with a name")
		return
	}
	if !validName.MatchString(body.Name) {
		writeError(w, http.StatusBadRequest, nameRule)
		return
	}
	product, err := h.catalog.CreateProduct(r.Context(), body.Name)
	if errors.Is(err, catalog.ErrExists) {
		writeError(w, http.StatusConflict, "a product with that name already exists")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, product)
}

// createBranch starts a branch at the head of the branch named in "from", or empty without it.
func (h handler) createBranch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string  `json:"name"`
		From *string `json:"from"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object with a name and an optional from")
		return
	}
	if !validName.MatchString(body.Name) {
		writeError(w, http.StatusBadRequest, nameRule)
		return
	}

	var branch catalog.Branch
	var err error
	if body.From == nil {
		branch, err = h.catalog.CreateEmptyBranch(r.Context(), r.PathValue("product"), body.Name)
	} else {
		branch, err = h.catalog.ForkBranch(r.Context(), r.PathValue("product"), body.Name, *body.From)
	}
	switch {
	case errors.Is(err, catalog.ErrExists):
		writeError(w, http.StatusConflict, "a branch with that name already exists")
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, "no product or source branch with that name")
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusCreated, branch)
	}
}

func (h handler) branchHistory(w http.ResponseWriter, r *http.Request) {
	commits, err := h.catalog.BranchHistory(r.Context(), r.PathValue("product"), r.PathValue("branch"), historyLimit)
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no product or branch with that name")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"commits": commits})
}

// internalError logs the cause and keeps it out of the response.
func internalError(w http.ResponseWriter, r *http.Request, err error) {
	slog.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("write response", "err", err)
	}
}
