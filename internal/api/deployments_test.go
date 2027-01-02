package api

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/John41x/Forkline/internal/catalog"
)

func (f *fakeCatalog) Deploy(_ context.Context, product, branch, version string, columns []string) (catalog.Deployment, error) {
	f.created = append(f.created, fmt.Sprintf("%s/%s %q %v %v", product, branch, version, columns, columns == nil))
	return catalog.Deployment{ID: 1, Version: version}, f.err
}

func (f *fakeCatalog) ListDeployments(context.Context, string, int) ([]catalog.Deployment, error) {
	return []catalog.Deployment{}, f.err
}

func TestDeployments(t *testing.T) {
	down := errors.New("dial tcp 10.0.0.5: refused")
	gone := fmt.Errorf("x: %w", catalog.ErrNotFound)
	const deployments = "/v1/products/a/deployments"
	for _, tt := range []struct {
		method, path, body string
		err                error
		want               int
		text               string
	}{
		{"POST", deployments, `{"branch":"dev","version":" v2 "}`, nil, 201, `"version":"v2"`},
		{"POST", deployments, `{"branch":"dev","version":"v2","columns":["weight_kg"]}`, nil, 201, ""},
		{"POST", deployments, `{"branch":"dev","version":"v2","columns":["wieght"]}`, nil, 400, "wieght"},
		{"POST", deployments, `{"branch":"dev","version":"v2","columns":[]}`, nil, 400, "leave columns out"},
		{"POST", deployments, `{"branch":"dev","version":"v2","columns":[""]}`, nil, 400, ""},
		{"POST", deployments, `{"branch":"dev","version":"a\u0000"}`, nil, 400, ""},
		{"POST", deployments, `{"branch":"dev","version":"` + strings.Repeat("a", 201) + `"}`, nil, 400, ""},
		{"POST", deployments, `{"branch":"dev"}`, nil, 400, ""},
		{"POST", deployments, `{"version":"v2"}`, nil, 400, ""},
		{"POST", deployments, `[`, nil, 400, ""},
		{"POST", deployments, `{"branch":"dev","version":"v2"}`, gone, 404, ""},
		{"POST", deployments, `{"branch":"dev","version":"v2"}`, down, 500, ""},
		{"GET", deployments, "", nil, 200, `{"deployments":[]}`},
		{"GET", deployments, "", gone, 404, ""},
		{"GET", deployments, "", down, 500, ""},
	} {
		f := &fakeCatalog{err: tt.err}
		rec := httptest.NewRecorder()
		Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).
			ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body)))
		if rec.Code != tt.want || !strings.Contains(rec.Body.String(), tt.text) || strings.Contains(rec.Body.String(), "10.0.0.5") {
			t.Errorf("%s %s %s: %d %s, want %d", tt.method, tt.path, tt.body, rec.Code, rec.Body, tt.want)
		}
		if tt.want == 400 && len(f.created) != 0 {
			t.Errorf("%s deployed %v", tt.body, f.created)
		}
	}
}
