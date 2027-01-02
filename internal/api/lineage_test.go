package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/lineage"
)

func (f *fakeCatalog) SetInputs(context.Context, string, []lineage.Input) error {
	return f.inputsErr
}

func (f *fakeCatalog) Lineage(context.Context) (map[string][]lineage.Input, error) {
	return map[string][]lineage.Input{"a": {{Product: "b"}}, "b": {}}, f.err
}

func serveLineage(f *fakeCatalog, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).
		ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func TestPutInputs(t *testing.T) {
	down := errors.New("dial tcp 10.0.0.5: refused")
	many := make([]string, maxInputs+1)
	for i := range many {
		many[i] = fmt.Sprintf(`{"product":"p%d"}`, i)
	}
	// The fake's contract is that of the sample shipments, for every product.
	columns := func(column, from string) string {
		return fmt.Sprintf(`{"inputs":[{"product":"b","columns":{%q:[%q]}}]}`, column, from)
	}
	tests := []struct {
		name, body         string
		catalogErr, setErr error
		want               int
		message            string
	}{
		{name: "set", body: columns("weight_kg", "weight_kg"), want: 200, message: `"columns":{"weight_kg":["weight_kg"]}`},
		{name: "clear", body: `{"inputs":[]}`, want: 200, message: `{"inputs":[]}`},
		{name: "not an object", body: `[]`, want: 400},
		{name: "broken", body: `{"inputs":`, want: 400},
		{name: "trailing data", body: `{"inputs":[]} {}`, want: 400},
		{name: "no inputs", body: `{}`, want: 400},
		{name: "null inputs", body: `{"inputs":null}`, want: 400},
		{name: "unknown member", body: `{"inputs":[],"x":1}`, want: 400},
		{name: "unknown member of an input", body: `{"inputs":[{"product":"b","x":1}]}`, want: 400},
		{name: "duplicate product", body: `{"inputs":[{"product":"b"},{"product":"b"}]}`, want: 400},
		{name: "empty product", body: `{"inputs":[{"product":""}]}`, want: 400},
		{name: "empty column", body: columns("", "weight_kg"), want: 400},
		{name: "empty upstream column", body: columns("weight_kg", ""), want: 400},
		{name: "no upstream columns", body: `{"inputs":[{"product":"b","columns":{"weight_kg":[]}}]}`, want: 400},
		{name: "duplicate column", body: `{"inputs":[{"product":"b","columns":{"a":["x"],"a":["y"]}}]}`, want: 400},
		{name: "duplicate upstream column", body: `{"inputs":[{"product":"b","columns":{"weight_kg":["weight_kg","weight_kg"]}}]}`, want: 400},
		{name: "U+0000", body: `{"inputs":[{"product":"b\u0000"}]}`, want: 400},
		{name: "too many", body: `{"inputs":[` + strings.Join(many, ",") + `]}`, want: 400},
		{name: "column not in the contract", body: columns("wieght", "weight_kg"), want: 400, message: "wieght"},
		{name: "upstream column not in the contract", body: columns("weight_kg", "wieght"), want: 400, message: "wieght"},
		{name: "no contract", body: columns("wieght", "other"), catalogErr: catalog.ErrNoContract, want: 200},
		{name: "unknown product with columns", body: columns("a", "b"), catalogErr: fmt.Errorf(`product "nope": %w`, catalog.ErrNotFound), want: 404, message: "nope"},
		{name: "unknown input", body: `{"inputs":[{"product":"nope"}]}`, setErr: fmt.Errorf(`product "nope": %w`, catalog.ErrNotFound), want: 404, message: "nope"},
		{name: "circle", body: `{"inputs":[{"product":"b"}]}`, setErr: fmt.Errorf("set: %w", &lineage.CycleError{Path: []string{"a", "b", "a"}}), want: 409, message: "this would make a circle: a -\\u003e b -\\u003e a"},
		{name: "without a database", body: `{"inputs":[]}`, setErr: down, want: 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeCatalog{err: tt.catalogErr, inputsErr: tt.setErr}
			rec := serveLineage(f, "PUT", "/v1/products/a/inputs", tt.body)
			if rec.Code != tt.want || !strings.Contains(rec.Body.String(), tt.message) {
				t.Fatalf("status = %d, body %s, want %d with %q", rec.Code, rec.Body, tt.want, tt.message)
			}
			if strings.Contains(rec.Body.String(), "10.0.0.5") {
				t.Fatal("response leaks the internal error")
			}
		})
	}
}

func TestListLineage(t *testing.T) {
	rec := serveLineage(&fakeCatalog{}, "GET", "/v1/lineage", "")
	want := `{"products":[{"name":"b","inputs":[]},{"name":"a","inputs":[{"product":"b"}]}]}` + "\n"
	if rec.Code != http.StatusOK || rec.Body.String() != want {
		t.Fatalf("status = %d, body %s, want %s", rec.Code, rec.Body, want)
	}
	if rec := serveLineage(&fakeCatalog{err: errors.New("down")}, "GET", "/v1/lineage", ""); rec.Code != 500 {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}
