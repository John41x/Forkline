package blame

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/diff"
	"github.com/John41x/Forkline/internal/lineage"
	"github.com/John41x/Forkline/internal/table"
)

// fake is a catalog in which commit n holds the files 1 to n, and a drift check that knows
// what is wrong with each file.
type fake struct {
	inputs    map[string][]lineage.Input
	arrivals  []catalog.Arrival
	noGood    bool
	breach    []string // columns; load 100 is the onset, load 50 the last good one
	loads     map[int64]catalog.Load
	contracts map[int64]contract.Contract
	drift     map[int64]diff.DriftResult // by the file that is new
	saved     []byte
	blamed    *int64
	err       error
}

func (f *fake) Suspects(context.Context, int64) (catalog.Suspects, error) {
	s := catalog.Suspects{Onset: 100, LastGood: 50, Arrivals: f.arrivals}
	if f.noGood {
		s.LastGood = 0
	}
	return s, f.err
}

func (f *fake) GetLoad(_ context.Context, id int64) (catalog.Load, []catalog.Object, error) {
	if l, ok := f.loads[id]; ok {
		return l, nil, nil
	}
	l := catalog.Load{ID: id, Product: "reports", Branch: "dev", ContractID: 1, Contracts: []catalog.ContractUse{{ContractID: 1}}}
	if id == 100 {
		l.Contracts = breached(1, f.breach...)
	}
	return l, nil, nil
}

func breached(contractID int64, columns ...string) []catalog.ContractUse {
	var uses []catalog.ContractUse
	for _, c := range columns {
		uses = append(uses, catalog.ContractUse{ContractID: contractID,
			Breach: &catalog.Breach{Violation: contract.Violation{Column: c, Rule: contract.Null}}})
	}
	return uses
}

func (f *fake) GetContract(_ context.Context, id int64) (contract.Contract, error) {
	return f.contracts[id], nil
}

func (f *fake) Lineage(context.Context) (map[string][]lineage.Input, error) { return f.inputs, nil }

func (f *fake) CommitObjects(_ context.Context, id int64) ([]catalog.Object, error) {
	var files []catalog.Object
	for n := range id {
		files = append(files, catalog.Object{Hash: fmt.Sprint(n + 1)})
	}
	return files, nil
}

func (f *fake) SaveVerdict(_ context.Context, _ int64, deployment *int64, body []byte) error {
	f.saved, f.blamed = body, deployment
	return nil
}

func (f *fake) Drift(_ context.Context, before, after []catalog.Object) (diff.DriftResult, error) {
	if len(after) != len(before)+1 {
		return diff.DriftResult{}, fmt.Errorf("compared %d files with %d, want each load on its own", len(before), len(after))
	}
	var id int64
	if _, err := fmt.Sscan(after[len(after)-1].Hash, &id); err != nil {
		return diff.DriftResult{}, err
	}
	result := f.drift[id]
	result.RowsBefore, result.RowsNew = int64(len(before)), 1
	return result, nil
}

func nulls(column string) diff.DriftResult {
	return diff.DriftResult{Columns: []diff.ColumnDrift{{Name: column, Drift: []diff.DriftKind{diff.DriftNulls}}}}
}

// arrival is data of a product from a release, or from none if the version is empty.
func arrival(id int64, product, version string, columns []string, commits ...int64) catalog.Arrival {
	a := catalog.Arrival{Product: product}
	for _, c := range commits {
		a.Commits = append(a.Commits, catalog.AddedCommit{ID: c, Parent: c - 1})
	}
	if version != "" {
		a.Release = &catalog.Deployment{ID: id, Product: product, Branch: "dev", Version: version, Columns: columns}
	}
	return a
}

func TestTrace(t *testing.T) {
	// scans feed parcels, which feed reports; only weight passes all the way. Weather feeds
	// reports in an unknown way.
	inputs := map[string][]lineage.Input{
		"scans": {}, "weather": {}, "crates": {},
		"parcels": {{Product: "scans", Columns: map[string][]string{"weight": {"grams"}, "city": {"zip"}}}},
		"reports": {{Product: "parcels", Columns: map[string][]string{"total": {"weight"}}}, {Product: "weather"}},
	}
	own := arrival(0, "reports", "", nil, 9)
	typeChange := diff.DriftResult{Unmatched: []diff.UnmatchedType{{Name: "grams", Type: table.String, New: true}, {Name: "grams", Type: table.Float64}}}
	gone := diff.DriftResult{Unmatched: []diff.UnmatchedType{{Name: "grams", Type: table.Float64}}}
	limit := 0.01
	tests := []struct {
		name     string
		f        fake
		want     Status
		version  string
		outcomes string // of the findings in order
		detail   string
	}{
		{name: "own release", f: fake{arrivals: []catalog.Arrival{arrival(1, "reports", "r2", nil, 9)}},
			want: Found, version: "r2", outcomes: "cause", detail: "load 100 had the breach"},
		{name: "upstream release, two steps away", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), arrival(2, "parcels", "p2", nil, 5), own},
			drift:    map[int64]diff.DriftResult{3: nulls("grams"), 5: nulls("weight")}},
			want: Found, version: "s2", outcomes: "cause followed followed", detail: "grams changed in commit 3: share of empty values"},
		{name: "upstream release that changed nothing", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), arrival(2, "reports", "r2", nil, 9)}},
			want: Found, version: "r2", outcomes: "unchanged cause"},
		{name: "upstream change in a column that does not reach", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), arrival(2, "reports", "r2", nil, 9)},
			drift:    map[int64]diff.DriftResult{3: nulls("zip")}},
			want: Found, version: "r2", outcomes: "unchanged cause"},
		{name: "breached column made from nothing upstream in detail", f: fake{breach: []string{"note"},
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), arrival(2, "reports", "r2", nil, 9)},
			drift:    map[int64]diff.DriftResult{3: nulls("grams")}},
			want: Found, version: "r2", outcomes: "unrelated cause", detail: "none of its columns can reach note"},
		{name: "good load hides no bad one", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3, 4), own}, drift: map[int64]diff.DriftResult{4: nulls("grams")}},
			want: Found, version: "s2", outcomes: "cause followed"},
		{name: "type change", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), own}, drift: map[int64]diff.DriftResult{3: typeChange}},
			want: Found, version: "s2", outcomes: "cause followed", detail: "grams has type string from commit 3 on"},
		{name: "column gone", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), own}, drift: map[int64]diff.DriftResult{3: gone}},
			want: Found, version: "s2", outcomes: "cause followed", detail: "grams is missing from commit 3"},
		{name: "upstream breach of its own", f: fake{
			arrivals: []catalog.Arrival{{Product: "scans", Commits: []catalog.AddedCommit{{ID: 3, Parent: 2}}, Breached: []int64{70},
				Release: &catalog.Deployment{ID: 1, Product: "scans", Version: "s2"}}, own},
			loads: map[int64]catalog.Load{70: {ID: 70, Product: "scans", Contracts: breached(4, "grams")}}},
			want: Found, version: "s2", outcomes: "cause followed", detail: "load 70 had a breach of its own in grams"},

		{name: "no release at all", f: fake{arrivals: []catalog.Arrival{own}}, want: None, outcomes: "cause"},
		{name: "upstream data changed without a release", f: fake{
			arrivals: []catalog.Arrival{arrival(0, "scans", "", nil, 3), own}, drift: map[int64]diff.DriftResult{3: nulls("grams")}},
			want: None, outcomes: "cause followed"},
		{name: "two upstream releases", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), arrival(2, "weather", "w2", nil, 4), own},
			drift:    map[int64]diff.DriftResult{3: nulls("grams"), 4: nulls("rain")}},
			want: Ambiguous, outcomes: "cause cause followed"},
		{name: "own release on top of changed data without a release", f: fake{
			arrivals: []catalog.Arrival{arrival(0, "scans", "", nil, 3), arrival(1, "weather", "w2", nil, 4), own},
			drift:    map[int64]diff.DriftResult{3: nulls("grams"), 4: nulls("rain")}},
			want: Ambiguous, outcomes: "cause cause followed"},
		{name: "two releases of one product", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", nil, 3), arrival(2, "scans", "s3", nil, 4), own},
			drift:    map[int64]diff.DriftResult{3: nulls("grams"), 4: nulls("grams")}},
			want: Ambiguous, outcomes: "cause cause followed"},
		{name: "nothing to compare with", f: fake{arrivals: []catalog.Arrival{arrival(1, "scans", "s1", nil, 1), own}},
			want: Ambiguous, outcomes: "unknown cause", detail: "there is no earlier data to compare it with"},
		{name: "first load of all", f: fake{noGood: true, arrivals: []catalog.Arrival{arrival(1, "reports", "r1", nil, 9)}},
			want: Ambiguous, outcomes: "unknown"},
		{name: "release that says it changes something else", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "reports", "r2", []string{"note"}, 9)}},
			want: None, outcomes: "cause", detail: "the release does not say that it changes total"},
		{name: "release that says it changes the column", f: fake{
			arrivals: []catalog.Arrival{arrival(1, "scans", "s2", []string{"grams"}, 3), own}, drift: map[int64]diff.DriftResult{3: nulls("grams")}},
			want: Found, version: "s2", outcomes: "cause followed"},
		{name: "contract made stricter", f: fake{
			arrivals:  []catalog.Arrival{arrival(1, "reports", "r2", nil, 9)},
			loads:     map[int64]catalog.Load{100: {ID: 100, Product: "reports", Branch: "dev", ContractID: 2, Contracts: breached(2, "total")}},
			contracts: map[int64]contract.Contract{1: {}, 2: {QuarantineLimit: &limit}}},
			want: Ambiguous, outcomes: "cause"},
		{name: "broken records", f: fake{breach: []string{""},
			arrivals: []catalog.Arrival{arrival(1, "reports", "r2", []string{"note"}, 9)}},
			want: Found, version: "r2", outcomes: "cause"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := tt.f
			f.inputs = inputs
			if f.breach == nil {
				f.breach = []string{"total"}
			}
			v, err := New(&f, &f).Trace(t.Context(), 100)
			if err != nil {
				t.Fatal(err)
			}
			var outcomes, details []string
			for _, x := range v.Findings {
				outcomes = append(outcomes, string(x.Outcome))
				details = append(details, x.Details...)
			}
			version := ""
			if v.Release != nil {
				version = v.Release.Version
			}
			if v.Status != tt.want || version != tt.version || strings.Join(outcomes, " ") != tt.outcomes {
				t.Errorf("%s %q (%v), want %s %q (%s)\n%v", v.Status, version, outcomes, tt.want, tt.version, tt.outcomes, details)
			}
			if tt.detail != "" && !slices.Contains(details, tt.detail) {
				t.Errorf("details %q lack %q", details, tt.detail)
			}
			if (f.blamed != nil) != (tt.want == Found) || f.blamed != nil && *f.blamed != v.Release.ID {
				t.Errorf("stored deployment %v with status %s", f.blamed, v.Status)
			}
			var stored Verdict
			if err := json.Unmarshal(f.saved, &stored); err != nil || !reflect.DeepEqual(stored, v) {
				t.Errorf("stored %+v, %v, want %+v", stored, err, v)
			}
			// The same question must always get the same answer.
			for range 5 {
				again, err := New(&f, &f).Trace(t.Context(), 100)
				if err != nil || !reflect.DeepEqual(again, v) {
					t.Fatalf("second answer %+v, %v, want %+v", again, err, v)
				}
			}
		})
	}
}

func TestTraceWithoutBreach(t *testing.T) {
	f := &fake{err: fmt.Errorf("load 7: %w", catalog.ErrNotFound)}
	if _, err := New(f, f).Trace(t.Context(), 7); !errors.Is(err, catalog.ErrNotFound) || f.saved != nil {
		t.Fatalf("err = %v, stored %s", err, f.saved)
	}
}
