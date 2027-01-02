package promote

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/diff"
	"github.com/John41x/Forkline/internal/table"
)

// fake holds one product. Its commits are 1, 2, 3 and so on, each on top of its parent.
type fake struct {
	heads    map[string]int64
	parents  map[int64]int64
	files    map[int64][]catalog.Object
	loads    []catalog.Load
	drift    diff.DriftResult
	driftErr error
	bad      string // a file with problems that only show when it is checked without others
	checking func() // runs while the drift check does
	checked  int
	done     []catalog.Promotion
	blamed   map[int64]catalog.BlamedRelease // by commit
}

func (f *fake) BlamedReleases(_ context.Context, _ string, ids []int64) ([]catalog.BlamedRelease, error) {
	var found []catalog.BlamedRelease
	for _, id := range ids {
		if r, ok := f.blamed[id]; ok {
			found = append(found, r)
		}
	}
	return found, nil
}

func (f *fake) BranchHistory(_ context.Context, _, branch string, _ int) ([]catalog.Commit, error) {
	id, ok := f.heads[branch]
	if !ok {
		return nil, catalog.ErrNotFound
	}
	return []catalog.Commit{{ID: id}}, nil
}

func (f *fake) CommitObjects(_ context.Context, id int64) ([]catalog.Object, error) {
	return f.files[id], nil
}

func (f *fake) CommitsSince(_ context.Context, base, head int64) ([]catalog.Commit, bool, error) {
	known := map[int64]bool{}
	for id := base; id != 0; id = f.parents[id] {
		known[id] = true
	}
	commits := []catalog.Commit{}
	id := head
	for ; id != 0 && !known[id]; id = f.parents[id] {
		commits = append(commits, catalog.Commit{ID: id})
	}
	return commits, id == base, nil
}

func (f *fake) LoadsOfCommits(_ context.Context, ids []int64) ([]catalog.Load, error) {
	var loads []catalog.Load
	for _, load := range f.loads {
		if slices.Contains(ids, *load.CommitID) {
			loads = append(loads, load)
		}
	}
	return loads, nil
}

func (f *fake) Promote(_ context.Context, _ string, p catalog.Promotion) (catalog.Promotion, error) {
	if f.heads[p.Target] != p.FromCommit {
		return catalog.Promotion{}, catalog.ErrConflict
	}
	f.heads[p.Target] = p.ToCommit
	f.done = append(f.done, p)
	return p, nil
}

func (f *fake) Drift(_ context.Context, before, after []catalog.Object) (diff.DriftResult, error) {
	f.checked++
	if f.bad != "" && len(after) == len(before)+1 && after[len(before)].Hash == f.bad {
		return diff.DriftResult{
			Columns:   []diff.ColumnDrift{{Name: "x", Drift: []diff.DriftKind{diff.DriftDistinct}}},
			Unmatched: []diff.UnmatchedType{{Name: "y", Type: table.Bool}},
		}, nil
	}
	if f.checking != nil {
		f.checking()
	}
	return f.drift, f.driftErr
}

func file(name string, rows int64) catalog.Object { return catalog.Object{Hash: name, RowCount: rows} }

// healthy has uat at commit 2 and dev two commits ahead of it, with nothing wrong.
func healthy() *fake {
	return &fake{
		heads:   map[string]int64{"dev": 4, "uat": 2, "prod": 1},
		parents: map[int64]int64{2: 1, 3: 2, 4: 3},
		files: map[int64][]catalog.Object{
			2: {file("a", 10)}, 3: {file("a", 10), file("b", 5)}, 4: {file("a", 10), file("b", 5), file("c", 7)},
		},
		loads: []catalog.Load{load(3, false), load(4, false)},
		drift: diff.DriftResult{RowsBefore: 10, RowsNew: 12, Columns: []diff.ColumnDrift{{Name: "x", Type: table.Int64}}},
	}
}

func load(commit int64, breached bool) catalog.Load {
	use := catalog.ContractUse{ContractID: 1}
	if breached {
		use.Breach = &catalog.Breach{FirstRecord: 40, Read: 20, Quarantined: 9}
	}
	return catalog.Load{ID: 100 + commit, CommitID: &commit, Contracts: []catalog.ContractUse{use}}
}

// failed returns the names of the failed checks.
func failed(p Plan) []string {
	if blocked := p.blocked(); blocked != nil {
		return blocked.Failed
	}
	return nil
}

func TestPlan(t *testing.T) {
	plan, err := New(healthy(), healthy()).Plan(t.Context(), "parcels", "dev")
	if err != nil {
		t.Fatal(err)
	}
	passed := func(name string, required bool) catalog.Check {
		return catalog.Check{Name: name, Status: catalog.CheckPassed, Details: []string{}, Required: required}
	}
	want := Plan{
		Source: "dev", Target: "uat", SourceCommit: 4, TargetCommit: 2,
		CommitCount: 2, Commits: []catalog.Commit{{ID: 4}, {ID: 3}}, FilesAdded: 2, RowsAdded: 12,
		Checks: []catalog.Check{passed(CheckHistory, true), passed(CheckBreaches, false), passed(CheckColumns, false), passed(CheckDrift, false), passed(CheckReleases, false)},
	}
	if !reflect.DeepEqual(plan, want) {
		t.Errorf("plan %+v, want %+v", plan, want)
	}
}

func TestEachCheckBlocks(t *testing.T) {
	unmatched := func(f *fake, columns ...diff.UnmatchedType) { f.drift.Unmatched = columns }
	for _, tt := range []struct {
		name   string
		change func(*fake)
		check  string // the only one that fails; empty if none does
	}{
		{"breach in new data", func(f *fake) { f.loads[0] = load(3, true) }, CheckBreaches},
		{"breach the target already has", func(f *fake) { f.loads = append(f.loads, load(2, true)) }, ""},
		{"drift", func(f *fake) { f.drift.Columns[0].Drift = []diff.DriftKind{diff.DriftNulls} }, CheckDrift},
		{"blamed release", func(f *fake) {
			f.blamed = map[int64]catalog.BlamedRelease{3: {Product: "scans", Version: "v2", LoadID: 9}}
		}, CheckReleases},
		{"blamed release the target already has", func(f *fake) { f.blamed = map[int64]catalog.BlamedRelease{2: {}} }, ""},
		{"column gone", func(f *fake) { unmatched(f, diff.UnmatchedType{Name: "y", Type: table.Bool}) }, CheckColumns},
		{"column new", func(f *fake) { unmatched(f, diff.UnmatchedType{Name: "y", Type: table.Bool, New: true}) }, ""},
		{"type changed", func(f *fake) {
			unmatched(f, diff.UnmatchedType{Name: "y", Type: table.Bool}, diff.UnmatchedType{Name: "y", Type: table.String, New: true})
		}, CheckColumns},
		{"type partly changed", func(f *fake) { unmatched(f, diff.UnmatchedType{Name: "x", Type: table.Float64, New: true}) }, CheckColumns},
		// Accepted earlier, so the target has both types already.
		{"old type no longer used", func(f *fake) { unmatched(f, diff.UnmatchedType{Name: "x", Type: table.Float64}) }, ""},
		{"target has its own commit", func(f *fake) {
			f.heads["uat"], f.parents[5], f.files[5] = 5, 2, []catalog.Object{file("z", 1)}
		}, CheckHistory},
		{"target is empty and unrelated", func(f *fake) { f.heads["uat"] = 5 }, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := healthy()
			tt.change(f)
			planner := New(f, f)
			plan, err := planner.Plan(t.Context(), "parcels", "dev")
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tt.check != "" {
				want = []string{tt.check}
			}
			if got := failed(plan); !slices.Equal(got, want) {
				t.Fatalf("failed checks %v, want %v: %+v", got, want, plan.Checks)
			}

			// What the plan says is what the gate does.
			target := f.heads["uat"]
			_, err = planner.Promote(t.Context(), "parcels", "dev", plan.SourceCommit, plan.TargetCommit, "")
			var blocked *BlockedError
			if want == nil {
				if err != nil || f.heads["uat"] != 4 {
					t.Fatalf("err = %v with uat at %d, want it promoted", err, f.heads["uat"])
				}
				return
			}
			if !errors.As(err, &blocked) || !slices.Equal(blocked.Failed, want) || f.heads["uat"] != target {
				t.Fatalf("err = %v with uat at %d, want it blocked by %v", err, f.heads["uat"], want)
			}

			// A reason overrules every check but the one that protects the target's own data.
			done, err := planner.Promote(t.Context(), "parcels", "dev", plan.SourceCommit, plan.TargetCommit, "agreed")
			if tt.check == CheckHistory {
				if !errors.As(err, &blocked) || f.heads["uat"] != target {
					t.Fatalf("a reason overruled the history check: %v", err)
				}
			} else if err != nil || done.Reason != "agreed" || f.heads["uat"] != 4 || !reflect.DeepEqual(done.Checks, plan.Checks) {
				t.Fatalf("with a reason: %+v, %v", done, err)
			}
		})
	}
}

func TestFirstPromotion(t *testing.T) {
	const note = "uat has no rows yet, so later commits were compared with commit 2"
	for _, tt := range []struct {
		name           string
		dev            int64
		bad            string
		status         catalog.CheckStatus
		columns, drift []string
		checked        int
	}{
		{"one load has nothing to compare with", 2, "", catalog.CheckSkipped,
			[]string{"uat has no rows yet, so there is nothing to compare with"},
			[]string{"uat has no rows yet, so there is nothing to compare with"}, 0},
		{"later loads are compared with the oldest", 4, "", catalog.CheckPassed, []string{note}, []string{note}, 2},
		{"a bad later load fails", 4, "b", catalog.CheckFailed,
			[]string{"commit 3: y is missing from the new data", note},
			[]string{"commit 3: x changed: number of different values", note}, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := healthy()
			f.heads["uat"], f.heads["dev"], f.bad = 1, tt.dev, tt.bad
			plan, err := New(f, f).Plan(t.Context(), "parcels", "dev")
			if err != nil {
				t.Fatal(err)
			}
			want := []catalog.Check{
				{Name: CheckColumns, Status: tt.status, Details: tt.columns},
				{Name: CheckDrift, Status: tt.status, Details: tt.drift},
			}
			if !reflect.DeepEqual(plan.Checks[2:4], want) || f.checked != tt.checked {
				t.Errorf("%d comparisons and checks %+v, want %d and %+v", f.checked, plan.Checks[2:4], tt.checked, want)
			}
		})
	}

	// A breach counts whether or not there is anything to compare with.
	f := healthy()
	f.heads["uat"], f.heads["dev"] = 1, 2
	f.loads[0] = load(2, true)
	plan, err := New(f, f).Plan(t.Context(), "parcels", "dev")
	if err != nil {
		t.Fatal(err)
	}
	if got := failed(plan); !slices.Equal(got, []string{CheckBreaches}) {
		t.Errorf("failed checks %v, want the breach only", got)
	}
}

func TestLaterLoadDoesNotHideBadOne(t *testing.T) {
	f := healthy()
	f.bad = "b" // from commit 3, and commit 4 adds more
	plan, err := New(f, f).Plan(t.Context(), "parcels", "dev")
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"commit 3: y is missing from the new data"}, {"commit 3: x changed: number of different values"}}
	if got := [][]string{plan.Checks[2].Details, plan.Checks[3].Details}; !reflect.DeepEqual(got, want) {
		t.Errorf("details %q, want %q", got, want)
	}
	if f.checked != 2 {
		t.Errorf("%d drift checks, want one for each commit", f.checked)
	}
}

func TestStages(t *testing.T) {
	f := healthy()
	planner := New(f, f)
	for _, branch := range []string{"prod", "main", ""} {
		if _, err := planner.Plan(t.Context(), "parcels", branch); !errors.Is(err, ErrStage) {
			t.Errorf("from %q: err = %v, want ErrStage", branch, err)
		}
		if _, err := planner.Promote(t.Context(), "parcels", branch, 4, 2, "please"); !errors.Is(err, ErrStage) {
			t.Errorf("from %q: err = %v, want ErrStage", branch, err)
		}
	}
	delete(f.heads, "uat")
	if _, err := planner.Plan(t.Context(), "parcels", "dev"); !errors.Is(err, catalog.ErrNotFound) {
		t.Errorf("without uat: err = %v, want ErrNotFound", err)
	}
}

func TestOnlyWhatWasSeenIsPromoted(t *testing.T) {
	for name, change := range map[string]func(*fake){
		"source moved before":            func(f *fake) { f.heads["dev"] = 3 },
		"target moved before":            func(f *fake) { f.heads["uat"] = 3 },
		"target moved during the checks": func(f *fake) { f.checking = func() { f.heads["uat"] = 3 } },
		"target already there":           func(f *fake) { f.heads["uat"] = 4 },
	} {
		f := healthy()
		change(f)
		if _, err := New(f, f).Promote(t.Context(), "parcels", "dev", 4, 2, "please"); !errors.Is(err, ErrStale) || len(f.done) != 0 {
			t.Errorf("%s: err = %v with %d promotions, want ErrStale and none", name, err, len(f.done))
		}
	}

	// Data that arrives in dev during the checks does not come along.
	f := healthy()
	f.checking = func() { f.heads["dev"] = 6 }
	if _, err := New(f, f).Promote(t.Context(), "parcels", "dev", 4, 2, ""); err != nil || f.heads["uat"] != 4 {
		t.Errorf("err = %v with uat at %d, want 4", err, f.heads["uat"])
	}
}

func TestReasonIsKeptOnlyIfNeeded(t *testing.T) {
	f := healthy()
	done, err := New(f, f).Promote(t.Context(), "parcels", "dev", 4, 2, "just in case")
	if err != nil || done.Reason != "" {
		t.Errorf("reason %q, err = %v; want none, as no check failed", done.Reason, err)
	}
}

func TestUpToDate(t *testing.T) {
	f := healthy()
	f.heads["uat"] = 4
	plan, err := New(f, f).Plan(t.Context(), "parcels", "dev")
	if err != nil || !plan.UpToDate || f.checked != 0 || plan.Checks == nil || plan.Commits == nil {
		t.Errorf("plan %+v, err = %v, %d drift checks; want up to date without any", plan, err, f.checked)
	}
	if _, err := New(f, f).Promote(t.Context(), "parcels", "dev", 4, 4, ""); !errors.Is(err, ErrStale) {
		t.Errorf("err = %v, want ErrStale", err)
	}
}

func TestFailedCheckIsNotAPass(t *testing.T) {
	f := healthy()
	f.driftErr = errors.New("disk full")
	if _, err := New(f, f).Promote(t.Context(), "parcels", "dev", 4, 2, "please"); !errors.Is(err, f.driftErr) || len(f.done) != 0 {
		t.Errorf("err = %v with %d promotions, want the error and none", err, len(f.done))
	}
}

func TestLongHistoryIsCut(t *testing.T) {
	f := healthy()
	for id := int64(5); id <= 40; id++ {
		f.parents[id] = id - 1
	}
	f.heads["dev"] = 40
	// A breach in a commit that is not listed still counts.
	f.loads[0] = load(3, true)
	plan, err := New(f, f).Plan(t.Context(), "parcels", "dev")
	if err != nil {
		t.Fatal(err)
	}
	if plan.CommitCount != 38 || len(plan.Commits) != shownCommits || fmt.Sprint(failed(plan)) != "[breaches]" {
		t.Errorf("%d commits, %d shown, failed %v", plan.CommitCount, len(plan.Commits), failed(plan))
	}
}
