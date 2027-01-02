package api

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/John41x/Forkline/internal/blame"
	"github.com/John41x/Forkline/internal/catalog"
)

func (f *fakeCatalog) Verdict(context.Context, int64) ([]byte, error) {
	return []byte(`{"status":"none"}`), f.err
}

type fakeTracer struct{ err error }

func (f fakeTracer) Trace(_ context.Context, id int64) (blame.Verdict, error) {
	return blame.Verdict{LoadID: id, Status: blame.Found}, f.err
}

func TestBlame(t *testing.T) {
	down := errors.New("dial tcp 10.0.0.5: refused")
	gone := fmt.Errorf("x: %w", catalog.ErrNotFound)
	const trace = "/v1/loads/7/blame"
	for _, tt := range []struct {
		method, path string
		err          error
		want         int
		text         string
	}{
		{"POST", trace, nil, 200, `"load_id":7`},
		{"POST", trace, gone, 404, "breach"},
		{"POST", trace, down, 500, ""},
		{"POST", "/v1/loads/x/blame", nil, 404, ""},
		{"GET", trace, nil, 200, `{"status":"none"}`},
		{"GET", trace, gone, 404, "yet"},
		{"GET", trace, down, 500, ""},
		{"GET", "/v1/loads/x/blame", nil, 404, ""},
	} {
		f := &fakeCatalog{err: tt.err}
		rec := httptest.NewRecorder()
		Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, fakeTracer{tt.err}).
			ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, nil))
		if rec.Code != tt.want || !strings.Contains(rec.Body.String(), tt.text) || strings.Contains(rec.Body.String(), "10.0.0.5") {
			t.Errorf("%s %s: %d %s, want %d", tt.method, tt.path, rec.Code, rec.Body, tt.want)
		}
	}
}
