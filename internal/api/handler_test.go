package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/John41x/Forkline/internal/catalog"
)

type fakeCatalog struct {
	err     error
	created []string
}

func (f *fakeCatalog) Ping(context.Context) error { return f.err }

func (f *fakeCatalog) ListProducts(context.Context) ([]catalog.Product, error) {
	return []catalog.Product{}, f.err
}

func (f *fakeCatalog) CreateProduct(_ context.Context, name string) (catalog.Product, error) {
	if f.err != nil {
		return catalog.Product{}, f.err
	}
	f.created = append(f.created, name)
	return catalog.Product{Name: name}, nil
}

func (f *fakeCatalog) ForkBranch(_ context.Context, product, name, from string) (catalog.Branch, error) {
	if f.err != nil {
		return catalog.Branch{}, f.err
	}
	f.created = append(f.created, product+"/"+name+" from "+from)
	return catalog.Branch{Name: name}, nil
}

func (f *fakeCatalog) CreateEmptyBranch(_ context.Context, product, name string) (catalog.Branch, error) {
	if f.err != nil {
		return catalog.Branch{}, f.err
	}
	f.created = append(f.created, product+"/"+name)
	return catalog.Branch{Name: name}, nil
}

func (f *fakeCatalog) BranchHistory(context.Context, string, string, int) ([]catalog.Commit, error) {
	return []catalog.Commit{}, f.err
}

func TestRoutes(t *testing.T) {
	down := errors.New("dial tcp 10.0.0.5: refused")
	tests := []struct {
		name, method, path, body string
		catalogErr               error
		want                     int
	}{
		{"healthy without a database", "GET", "/healthz", "", down, 204},
		{"healthz is read-only", "POST", "/healthz", "", nil, 405},
		{"ready", "GET", "/readyz", "", nil, 204},
		{"not ready without a database", "GET", "/readyz", "", down, 503},
		{"list", "GET", "/v1/products", "", nil, 200},
		{"list without a database", "GET", "/v1/products", "", down, 500},
		{"create", "POST", "/v1/products", `{"name":"shipments"}`, nil, 201},
		{"create duplicate", "POST", "/v1/products", `{"name":"shipments"}`, catalog.ErrExists, 409},
		{"create without a name", "POST", "/v1/products", `{}`, nil, 400},
		{"create with a bad name", "POST", "/v1/products", `{"name":"<b>Ship"}`, nil, 400},
		{"create with a long name", "POST", "/v1/products", `{"name":"` + strings.Repeat("a", 64) + `"}`, nil, 400},
		{"create with broken JSON", "POST", "/v1/products", `{"name":`, nil, 400},
		{"create an empty branch", "POST", "/v1/products/shipments/branches", `{"name":"dev"}`, nil, 201},
		{"create duplicate branch", "POST", "/v1/products/shipments/branches", `{"name":"dev"}`, catalog.ErrExists, 409},
		{"create branch from an unknown branch", "POST", "/v1/products/shipments/branches", `{"name":"uat","from":"nope"}`, catalog.ErrNotFound, 404},
		{"create branch with a bad name", "POST", "/v1/products/shipments/branches", `{"name":"a/b"}`, nil, 400},
		{"create branch with broken JSON", "POST", "/v1/products/shipments/branches", `{"name":`, nil, 400},
		{"create branch without a database", "POST", "/v1/products/shipments/branches", `{"name":"dev"}`, down, 500},
		{"history", "GET", "/v1/products/shipments/branches/main/commits", "", nil, 200},
		{"history of an unknown branch", "GET", "/v1/products/shipments/branches/nope/commits", "", catalog.ErrNotFound, 404},
		{"history without a database", "GET", "/v1/products/shipments/branches/main/commits", "", down, 500},
		{"console", "GET", "/", "", nil, 200},
		{"console icon", "GET", "/icon.svg", "", nil, 200},
		{"unknown path", "GET", "/nope", "", nil, 404},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeCatalog{err: tt.catalogErr}
			rec := httptest.NewRecorder()
			Handler(f).ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body)))
			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d", rec.Code, tt.want)
			}
			if strings.Contains(rec.Body.String(), "10.0.0.5") {
				t.Fatal("response leaks the internal error")
			}
			if (len(f.created) == 1) != (tt.want == http.StatusCreated) {
				t.Fatalf("created %v with status %d", f.created, rec.Code)
			}
		})
	}
}

// An empty "from" is a mistake in the request, not a wish for an empty branch.
func TestCreateBranchSource(t *testing.T) {
	for body, want := range map[string]string{
		`{"name":"dev"}`:              "shipments/dev",
		`{"name":"uat","from":"dev"}`: "shipments/uat from dev",
		`{"name":"uat","from":""}`:    "shipments/uat from ",
	} {
		f := &fakeCatalog{}
		rec := httptest.NewRecorder()
		Handler(f).ServeHTTP(rec, httptest.NewRequest("POST", "/v1/products/shipments/branches", strings.NewReader(body)))
		if len(f.created) != 1 || f.created[0] != want {
			t.Errorf("%s created %q, want %q", body, f.created, want)
		}
	}
}

func TestRejectsCrossSitePosts(t *testing.T) {
	f := &fakeCatalog{}
	req := httptest.NewRequest("POST", "/v1/products", strings.NewReader(`{"name":"shipments"}`))
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	rec := httptest.NewRecorder()
	Handler(f).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || len(f.created) != 0 {
		t.Fatalf("status = %d, created = %v; want 403 and nothing created", rec.Code, f.created)
	}
}
