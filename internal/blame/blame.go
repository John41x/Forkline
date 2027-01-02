// Package blame traces a breach back to the release that caused it.
package blame

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/diff"
	"github.com/John41x/Forkline/internal/lineage"
)

// Status is the answer. A wrong name is worse than none, so a release is only named if it is
// the single explanation.
type Status string

const (
	Found     Status = "found"     // one release explains the breach, and nothing else does
	Ambiguous Status = "ambiguous" // a release may be the cause, but so may something else
	None      Status = "none"      // no release explains it
)

// Outcome says what part some data played.
type Outcome string

const (
	Cause     Outcome = "cause"     // it changed, and nothing it is made from had
	Followed  Outcome = "followed"  // it changed, but so had something it is made from
	Unchanged Outcome = "unchanged" // it looks like the data before it
	Unrelated Outcome = "unrelated" // it cannot influence the column
	Unknown   Outcome = "unknown"   // there is no earlier data to compare it with
)

// Finding is what was found out about the data that one release brought, or that came
// without a new release.
type Finding struct {
	Product string              `json:"product"`
	Release *catalog.Deployment `json:"release"` // nil if no new release brought the data
	Outcome Outcome             `json:"outcome"`
	Details []string            `json:"details"`
}

// Verdict explains a breach.
type Verdict struct {
	LoadID   int64  `json:"load_id"`
	Product  string `json:"product"`
	Branch   string `json:"branch"`
	Onset    int64  `json:"onset_load_id"`     // the first load of this run of breaches
	LastGood int64  `json:"last_good_load_id"` // 0 if there is none
	// Violations are the most common ones of the batches that breached.
	Violations []contract.Violation `json:"violations"`
	Status     Status               `json:"status"`
	Release    *catalog.Deployment  `json:"release"` // only if found
	// ContractChanges are those since the last good load that touch the same columns, as
	// stricter rules can cause a breach without any change in the data.
	ContractChanges []contract.Change `json:"contract_changes"`
	Findings        []Finding         `json:"findings"`
}

// Catalog is the metadata storage that blame needs.
type Catalog interface {
	Suspects(ctx context.Context, loadID int64) (catalog.Suspects, error)
	GetLoad(ctx context.Context, id int64) (catalog.Load, []catalog.Object, error)
	GetContract(ctx context.Context, id int64) (contract.Contract, error)
	Lineage(ctx context.Context) (map[string][]lineage.Input, error)
	CommitObjects(ctx context.Context, commitID int64) ([]catalog.Object, error)
	SaveVerdict(ctx context.Context, loadID int64, deploymentID *int64, body []byte) error
}

// Drifter compares the data one version adds with an earlier version.
type Drifter interface {
	Drift(ctx context.Context, before, after []catalog.Object) (diff.DriftResult, error)
}

// Tracer finds the causes of breaches.
type Tracer struct {
	catalog Catalog
	drifter Drifter
}

// New returns a tracer.
func New(c Catalog, d Drifter) *Tracer {
	return &Tracer{catalog: c, drifter: d}
}

// suspect is an arrival with what was learned about it.
type suspect struct {
	catalog.Arrival
	relevant lineage.Columns // those that can influence the breach
	outcome  Outcome         // Cause for any change, until the inputs have been looked at
	changed  []string        // columns that changed, of the relevant ones; "" is the whole record
	details  []string
}

// Trace explains the breach of a load and stores the verdict. The load must be finished.
// Without a breach the error is catalog.ErrNotFound.
func (t *Tracer) Trace(ctx context.Context, loadID int64) (Verdict, error) {
	v, err := t.trace(ctx, loadID)
	if err != nil {
		return Verdict{}, fmt.Errorf("trace load %d: %w", loadID, err)
	}
	body, err := json.Marshal(v)
	if err != nil {
		return Verdict{}, fmt.Errorf("encode verdict: %w", err)
	}
	var id *int64
	if v.Release != nil {
		id = &v.Release.ID
	}
	return v, t.catalog.SaveVerdict(ctx, loadID, id, body)
}

func (t *Tracer) trace(ctx context.Context, loadID int64) (Verdict, error) {
	found, err := t.catalog.Suspects(ctx, loadID)
	if err != nil {
		return Verdict{}, err
	}
	onset, _, err := t.catalog.GetLoad(ctx, found.Onset)
	if err != nil {
		return Verdict{}, err
	}
	inputs, err := t.catalog.Lineage(ctx)
	if err != nil {
		return Verdict{}, err
	}
	graph, err := lineage.New(inputs)
	if err != nil {
		return Verdict{}, err
	}
	v := Verdict{
		LoadID: loadID, Product: onset.Product, Branch: onset.Branch, Onset: found.Onset, LastGood: found.LastGood,
		Violations: []contract.Violation{}, ContractChanges: []contract.Change{}, Findings: []Finding{},
	}
	var columns []string
	for _, use := range onset.Contracts {
		if use.Breach != nil {
			v.Violations = append(v.Violations, use.Breach.Violation)
			columns = append(columns, use.Breach.Column)
		}
	}
	if v.ContractChanges, err = t.contractChanges(ctx, found, onset, columns); err != nil {
		return Verdict{}, err
	}

	suspects := make([]suspect, len(found.Arrivals))
	for i, arrival := range found.Arrivals {
		if suspects[i], err = t.examine(ctx, graph, arrival, v, columns); err != nil {
			return Verdict{}, err
		}
	}
	// Decided from the outcomes as examined, so that the order plays no part.
	var followed []int
	for i, s := range suspects {
		if (s.outcome == Cause || s.outcome == Unknown) && slices.ContainsFunc(suspects, func(up suspect) bool {
			return up.outcome == Cause && reaches(graph, up, s)
		}) {
			followed = append(followed, i)
		}
	}
	for _, i := range followed {
		suspects[i].outcome = Followed
	}
	v.decide(suspects)
	return v, nil
}

// decide names a release only if it is the single cause left.
func (v *Verdict) decide(suspects []suspect) {
	var causes []*catalog.Deployment
	others := len(v.ContractChanges) // things that are no release but may be the cause
	sure := true
	for _, s := range suspects {
		v.Findings = append(v.Findings, Finding{s.Product, s.Release, s.outcome, s.details})
		if s.outcome != Cause && s.outcome != Unknown {
			continue
		}
		sure = sure && s.outcome == Cause
		switch {
		case s.Release != nil && overlap(s.changed, s.Release.Columns):
			causes = append(causes, s.Release)
		case s.Product != v.Product:
			others++
		}
	}
	switch {
	case len(causes) == 0:
		v.Status = None
	case len(causes) == 1 && others == 0 && sure:
		v.Status, v.Release = Found, causes[0]
	default:
		v.Status = Ambiguous
	}
}

// examine finds out whether an arrival changed anything that can influence the columns.
func (t *Tracer) examine(ctx context.Context, graph *lineage.Graph, a catalog.Arrival, v Verdict, columns []string) (suspect, error) {
	s := suspect{Arrival: a, outcome: Unrelated, details: []string{}}
	related := false
	for _, column := range columns {
		if c, ok := graph.Sources(v.Product, column)[a.Product]; ok {
			related = true
			s.relevant.All = s.relevant.All || c.All
			s.relevant.Names = append(s.relevant.Names, c.Names...)
		}
	}
	if !related {
		s.details = append(s.details, "none of its columns can reach "+named(columns))
		return s, nil
	}

	// The breach itself is the change. Its records are in quarantine and not in the files.
	if a.Product == v.Product {
		s.outcome, s.changed = Cause, columns
		s.details = append(s.details, fmt.Sprintf("load %d had the breach", v.Onset))
		if v.LastGood == 0 {
			s.outcome = Unknown
			s.details = append(s.details, "no earlier load was good, so it may always have been like this")
		}
		if a.Release != nil && !overlap(columns, a.Release.Columns) {
			s.details = append(s.details, "the release does not say that it changes "+named(columns))
		}
		return s, nil
	}

	s.outcome = Unchanged
	note := func(column, text string) {
		if !touches(s.relevant, column) {
			return
		}
		s.outcome = Cause
		if !slices.Contains(s.changed, column) {
			s.changed = append(s.changed, column)
		}
		if !slices.Contains(s.details, text) {
			s.details = append(s.details, text)
		}
	}
	for _, id := range a.Breached {
		load, _, err := t.catalog.GetLoad(ctx, id)
		if err != nil {
			return suspect{}, err
		}
		for _, use := range load.Contracts {
			if use.Breach != nil {
				note(use.Breach.Column, fmt.Sprintf("load %d had a breach of its own in %s", id, named([]string{use.Breach.Column})))
			}
		}
	}
	compared, err := t.compare(ctx, a, note)
	if err != nil {
		return suspect{}, err
	}
	if !compared && s.outcome == Unchanged {
		s.outcome = Unknown
		s.details = append(s.details, "there is no earlier data to compare it with")
	}
	if s.outcome == Cause && a.Release != nil && !overlap(s.changed, a.Release.Columns) {
		s.details = append(s.details, "the release does not say that it changes "+named(s.changed))
	}
	return s, nil
}

// compare notes every column in which the data of an arrival differs from the data before it.
// Each load is compared on its own, as a good one would otherwise hide a bad one. It returns
// false if there is new data but none before it.
func (t *Tracer) compare(ctx context.Context, a catalog.Arrival, note func(column, text string)) (bool, error) {
	var before []catalog.Object
	for i, commit := range a.Commits {
		had, err := t.objects(ctx, commit.Parent)
		if err != nil {
			return false, err
		}
		if i == 0 {
			before = had
		}
		has, err := t.objects(ctx, commit.ID)
		if err != nil {
			return false, err
		}
		after := slices.Clone(before)
		for _, file := range has {
			if !slices.ContainsFunc(had, func(other catalog.Object) bool { return other.Hash == file.Hash }) {
				after = append(after, file)
			}
		}
		result, err := t.drifter.Drift(ctx, before, after)
		if err != nil {
			return false, err
		}
		if result.RowsNew == 0 {
			continue
		}
		if result.RowsBefore == 0 {
			return false, nil
		}
		current := map[string]bool{}
		for _, c := range result.Columns {
			current[c.Name] = true
			for _, kind := range c.Drift {
				note(c.Name, fmt.Sprintf("%s changed in commit %d: %s", c.Name, commit.ID, driftText[kind]))
			}
		}
		for _, c := range result.Unmatched {
			if c.New {
				current[c.Name] = true
				note(c.Name, fmt.Sprintf("%s has type %s from commit %d on", c.Name, c.Type, commit.ID))
			}
		}
		for _, c := range result.Unmatched {
			if !current[c.Name] {
				note(c.Name, fmt.Sprintf("%s is missing from commit %d", c.Name, commit.ID))
			}
		}
	}
	return true, nil
}

// objects returns the files of a commit; commit 0 is the time before the first one.
func (t *Tracer) objects(ctx context.Context, commitID int64) ([]catalog.Object, error) {
	if commitID == 0 {
		return nil, nil
	}
	return t.catalog.CommitObjects(ctx, commitID)
}

var driftText = map[diff.DriftKind]string{
	diff.DriftNulls:        "share of empty values",
	diff.DriftDistinct:     "number of different values",
	diff.DriftDistribution: "spread of values",
}

// contractChanges returns the changes between the contract of the last good load and that of
// the breach which can explain it.
func (t *Tracer) contractChanges(ctx context.Context, found catalog.Suspects, onset catalog.Load, columns []string) ([]contract.Change, error) {
	relevant := []contract.Change{}
	if found.LastGood == 0 {
		return relevant, nil
	}
	good, _, err := t.catalog.GetLoad(ctx, found.LastGood)
	if err != nil {
		return nil, err
	}
	was := good.ContractID
	if n := len(good.Contracts); n > 0 {
		was = good.Contracts[n-1].ContractID
	}
	for _, use := range onset.Contracts {
		if use.Breach == nil || use.ContractID == was {
			continue
		}
		before, err := t.catalog.GetContract(ctx, was)
		if err != nil {
			return nil, err
		}
		after, err := t.catalog.GetContract(ctx, use.ContractID)
		if err != nil {
			return nil, err
		}
		for _, change := range contract.Diff(before, after) {
			if (change.Kind == contract.QuarantineLimitChanged || slices.Contains(columns, change.Column)) && !slices.Contains(relevant, change) {
				relevant = append(relevant, change)
			}
		}
	}
	return relevant, nil
}

// reaches says whether a change in up can have caused the one in s.
func reaches(graph *lineage.Graph, up, s suspect) bool {
	if up.Product == s.Product {
		return false
	}
	targets := s.changed
	if len(targets) == 0 {
		targets = []string{""}
	}
	for _, column := range targets {
		if c, ok := graph.Sources(s.Product, column)[up.Product]; ok &&
			slices.ContainsFunc(up.changed, func(name string) bool { return touches(c, name) }) {
			return true
		}
	}
	return false
}

// touches says whether a column is one of c. "" stands for the whole record.
func touches(c lineage.Columns, column string) bool {
	return column == "" || c.Touches([]string{column})
}

// overlap says whether a release can have changed one of the columns. Unless it says what it
// changes, it can have changed anything.
func overlap(changed, declared []string) bool {
	if declared == nil || len(changed) == 0 || slices.Contains(changed, "") {
		return true
	}
	return slices.ContainsFunc(changed, func(name string) bool { return slices.Contains(declared, name) })
}

// named lists columns for a person, each once.
func named(columns []string) string {
	set := map[string]bool{}
	for _, c := range columns {
		if c == "" {
			c = "the whole record"
		}
		set[c] = true
	}
	text := ""
	for i, c := range slices.Sorted(maps.Keys(set)) {
		if i > 0 {
			text += ", "
		}
		text += c
	}
	return text
}
