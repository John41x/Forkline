// Package promote decides whether a product's data may move to the next stage, and moves it.
package promote

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/diff"
	"github.com/John41x/Forkline/internal/table"
)

// Stages are the branches that data passes through. Only the next one can be promoted to, so
// prod never holds data that has not been in uat.
var Stages = []string{"dev", "uat", "prod"}

const shownCommits = 20

var (
	// ErrStage reports a branch that is not promoted from: the last stage, or not a stage.
	ErrStage = errors.New("no stage after this branch")
	// ErrStale reports that a branch has moved since the plan was made.
	ErrStale = errors.New("a branch has moved since the plan was made")
)

// BlockedError says which checks stop a promotion.
type BlockedError struct {
	Failed   []string // names of the failed checks
	Required bool     // one of them cannot be overruled
}

func (e *BlockedError) Error() string {
	return "blocked by: " + strings.Join(e.Failed, ", ")
}

// Names of the checks, in the order they are made.
const (
	CheckHistory  = "history"
	CheckBreaches = "breaches"
	CheckColumns  = "columns"
	CheckDrift    = "drift"
	CheckReleases = "releases"
)

// Catalog is the metadata storage that promotion needs.
type Catalog interface {
	BranchHistory(ctx context.Context, product, branch string, limit int) ([]catalog.Commit, error)
	CommitObjects(ctx context.Context, commitID int64) ([]catalog.Object, error)
	CommitsSince(ctx context.Context, base, head int64) ([]catalog.Commit, bool, error)
	LoadsOfCommits(ctx context.Context, commitIDs []int64) ([]catalog.Load, error)
	BlamedReleases(ctx context.Context, product string, commitIDs []int64) ([]catalog.BlamedRelease, error)
	Promote(ctx context.Context, product string, p catalog.Promotion) (catalog.Promotion, error)
}

// Drifter compares the data one version adds with an earlier version.
type Drifter interface {
	Drift(ctx context.Context, before, after []catalog.Object) (diff.DriftResult, error)
}

// Plan says what a promotion would do and whether anything speaks against it. It describes two
// commits, which never change, so it stays true even if a branch moves.
type Plan struct {
	Source       string           `json:"source"`
	Target       string           `json:"target"`
	SourceCommit int64            `json:"source_commit"`
	TargetCommit int64            `json:"target_commit"`
	UpToDate     bool             `json:"up_to_date"` // there is nothing to promote, so nothing was checked
	CommitCount  int              `json:"commit_count"`
	Commits      []catalog.Commit `json:"commits"` // what the target would gain: the newest of them, newest first
	FilesAdded   int              `json:"files_added"`
	RowsAdded    int64            `json:"rows_added"`
	Checks       []catalog.Check  `json:"checks"`
}

// blocked returns an error if a check failed, or nil.
func (p Plan) blocked() *BlockedError {
	var e BlockedError
	for _, check := range p.Checks {
		if check.Status == catalog.CheckFailed {
			e.Failed = append(e.Failed, check.Name)
			e.Required = e.Required || check.Required
		}
	}
	if e.Failed == nil {
		return nil
	}
	return &e
}

// Planner plans promotions and carries them out.
type Planner struct {
	catalog Catalog
	drifter Drifter
}

// New returns a planner.
func New(c Catalog, d Drifter) *Planner {
	return &Planner{catalog: c, drifter: d}
}

// Plan checks whether source can be promoted to the stage after it.
func (p *Planner) Plan(ctx context.Context, product, source string) (Plan, error) {
	plan, err := p.heads(ctx, product, source)
	if err != nil {
		return Plan{}, err
	}
	return p.check(ctx, product, plan)
}

// Promote makes the plan for these two commits again and, if nothing blocks it, moves the target.
// The caller names the commits it saw, so that nothing is promoted unseen. A reason overrules
// failed checks, except required ones.
func (p *Planner) Promote(ctx context.Context, product, source string, sourceCommit, targetCommit int64, reason string) (catalog.Promotion, error) {
	plan, err := p.heads(ctx, product, source)
	if err != nil {
		return catalog.Promotion{}, err
	}
	if plan.SourceCommit != sourceCommit || plan.TargetCommit != targetCommit {
		return catalog.Promotion{}, ErrStale
	}
	if plan, err = p.check(ctx, product, plan); err != nil {
		return catalog.Promotion{}, err
	}
	if plan.UpToDate {
		return catalog.Promotion{}, ErrStale
	}
	if blocked := plan.blocked(); blocked == nil {
		reason = "" // Nothing was overruled.
	} else if blocked.Required || reason == "" {
		return catalog.Promotion{}, blocked
	}
	done, err := p.catalog.Promote(ctx, product, catalog.Promotion{
		Source: source, Target: plan.Target, FromCommit: targetCommit, ToCommit: sourceCommit,
		Checks: plan.Checks, Reason: reason,
	})
	// The checks take time, and the target may have moved meanwhile.
	if errors.Is(err, catalog.ErrConflict) {
		return catalog.Promotion{}, ErrStale
	}
	return done, err
}

func (p *Planner) heads(ctx context.Context, product, source string) (Plan, error) {
	i := slices.Index(Stages, source)
	if i < 0 || i == len(Stages)-1 {
		return Plan{}, fmt.Errorf("branch %q: %w", source, ErrStage)
	}
	plan := Plan{Source: source, Target: Stages[i+1], Commits: []catalog.Commit{}, Checks: []catalog.Check{}}
	for name, commit := range map[string]*int64{plan.Source: &plan.SourceCommit, plan.Target: &plan.TargetCommit} {
		head, err := p.catalog.BranchHistory(ctx, product, name, 1)
		if err != nil {
			return Plan{}, fmt.Errorf("branch %q: %w", name, err)
		}
		*commit = head[0].ID
	}
	plan.UpToDate = plan.SourceCommit == plan.TargetCommit
	return plan, nil
}

func (p *Planner) check(ctx context.Context, product string, plan Plan) (Plan, error) {
	if plan.UpToDate {
		return plan, nil
	}
	commits, ahead, err := p.catalog.CommitsSince(ctx, plan.TargetCommit, plan.SourceCommit)
	if err != nil {
		return Plan{}, err
	}
	before, err := p.catalog.CommitObjects(ctx, plan.TargetCommit)
	if err != nil {
		return Plan{}, err
	}
	after, err := p.catalog.CommitObjects(ctx, plan.SourceCommit)
	if err != nil {
		return Plan{}, err
	}
	plan.CommitCount, plan.Commits = len(commits), commits[:min(len(commits), shownCommits)]
	pending := map[string]catalog.Object{} // files the target lacks
	for _, file := range after {
		pending[file.Hash] = file
	}
	for _, file := range before {
		delete(pending, file.Hash)
	}
	plan.FilesAdded = len(pending)
	for _, file := range pending {
		plan.RowsAdded += file.RowCount
	}

	// A branch without files has nothing to lose, whatever it was created from.
	history := checked(CheckHistory, nil)
	history.Required = true
	if !ahead && len(before) > 0 {
		history.Status = catalog.CheckFailed
		history.Details = []string{fmt.Sprintf("%s has changes that %s does not, and they would be lost", plan.Target, plan.Source)}
	}

	breaches, err := p.breaches(ctx, commits)
	if err != nil {
		return Plan{}, err
	}
	releases, err := p.blamed(ctx, product, commits)
	if err != nil {
		return Plan{}, err
	}
	found, err := p.compare(ctx, commits, before, pending)
	if err != nil {
		return Plan{}, err
	}
	plan.Checks = []catalog.Check{history, checked(CheckBreaches, breaches), checked(CheckColumns, found.columns), checked(CheckDrift, found.drift), checked(CheckReleases, releases)}
	if !hasRows(before) {
		for i := range plan.Checks[2:4] {
			check := &plan.Checks[2+i]
			if found.compared {
				check.Details = append(check.Details, fmt.Sprintf("%s has no rows yet, so later commits were compared with commit %d", plan.Target, found.baseline))
				continue
			}
			check.Status = catalog.CheckSkipped
			check.Details = []string{plan.Target + " has no rows yet, so there is nothing to compare with"}
		}
	}
	return plan, nil
}

func hasRows(files []catalog.Object) bool {
	return slices.ContainsFunc(files, func(file catalog.Object) bool { return file.RowCount > 0 })
}

// comparison is what comparing the pending commits found.
type comparison struct {
	columns, drift []string // problems
	compared       bool     // at least one commit had something to be compared with
	baseline       int64    // the commit that stood in for a target without rows
}

// compare checks the pending files against the target's. It takes those of each commit on
// their own, as a later good load would otherwise hide an earlier bad one. If the target has
// no rows, the oldest commit that has some takes its place, or a first promotion would let
// everything through.
func (p *Planner) compare(ctx context.Context, commits []catalog.Commit, before []catalog.Object, pending map[string]catalog.Object) (comparison, error) {
	var found comparison
	left := maps.Clone(pending)
	for _, commit := range slices.Backward(commits) {
		files, err := p.catalog.CommitObjects(ctx, commit.ID)
		if err != nil {
			return comparison{}, err
		}
		after := slices.Clone(before)
		for _, file := range files {
			if _, ok := left[file.Hash]; ok {
				delete(left, file.Hash)
				after = append(after, file)
			}
		}
		if len(after) == len(before) {
			continue
		}
		if !hasRows(before) {
			before, found.baseline = after, commit.ID
			continue
		}
		result, err := p.drifter.Drift(ctx, before, after)
		if err != nil {
			return comparison{}, err
		}
		found.compared = true
		for _, problem := range columnChanges(result) {
			found.columns = append(found.columns, fmt.Sprintf("commit %d: %s", commit.ID, problem))
		}
		for _, problem := range drifted(result) {
			found.drift = append(found.drift, fmt.Sprintf("commit %d: %s", commit.ID, problem))
		}
	}
	return found, nil
}

// checked returns a check that failed if there are any problems.
func checked(name string, problems []string) catalog.Check {
	if len(problems) == 0 {
		return catalog.Check{Name: name, Status: catalog.CheckPassed, Details: []string{}}
	}
	return catalog.Check{Name: name, Status: catalog.CheckFailed, Details: problems}
}

// blamed finds the releases that were found to have caused a breach somewhere, and that this
// data may carry too. Only products that depend on such a release are held up by it.
func (p *Planner) blamed(ctx context.Context, product string, commits []catalog.Commit) ([]string, error) {
	found, err := p.catalog.BlamedReleases(ctx, product, commitIDs(commits))
	if err != nil {
		return nil, err
	}
	var problems []string
	for _, r := range found {
		problems = append(problems, fmt.Sprintf("release %s of %s caused the breach of load %d", r.Version, r.Product, r.LoadID))
	}
	return problems, nil
}

func commitIDs(commits []catalog.Commit) []int64 {
	ids := make([]int64, len(commits))
	for i, commit := range commits {
		ids[i] = commit.ID
	}
	return ids
}

// breaches finds the loads behind these commits that had a batch with too many bad records.
func (p *Planner) breaches(ctx context.Context, commits []catalog.Commit) ([]string, error) {
	loads, err := p.catalog.LoadsOfCommits(ctx, commitIDs(commits))
	if err != nil {
		return nil, err
	}
	var problems []string
	for _, load := range loads {
		for _, use := range load.Contracts {
			if b := use.Breach; b != nil {
				problems = append(problems, fmt.Sprintf("load %d, contract %d: %d of %d records in the batch at record %d were quarantined",
					load.ID, use.ContractID, b.Quarantined, b.Read, b.FirstRecord+1))
			}
		}
	}
	return problems, nil
}

// columnChanges finds columns that readers of the target rely on and that the new data lacks or
// has with another type. An entirely new column breaks nobody.
func columnChanges(result diff.DriftResult) []string {
	old, current := map[string][]table.Type{}, map[string][]table.Type{}
	for _, c := range result.Columns {
		old[c.Name] = append(old[c.Name], c.Type)
		current[c.Name] = append(current[c.Name], c.Type)
	}
	for _, c := range result.Unmatched {
		if c.New {
			current[c.Name] = append(current[c.Name], c.Type)
		} else {
			old[c.Name] = append(old[c.Name], c.Type)
		}
	}
	// By name, and a name with several types is reported once.
	var problems []string
	for _, c := range result.Unmatched {
		var problem string
		switch {
		case current[c.Name] == nil:
			problem = fmt.Sprintf("%s is missing from the new data", c.Name)
		case c.New && old[c.Name] != nil:
			problem = fmt.Sprintf("%s was %s and is now %s", c.Name, types(old[c.Name]), types(current[c.Name]))
		}
		if problem != "" && !slices.Contains(problems, problem) {
			problems = append(problems, problem)
		}
	}
	return problems
}

func types(list []table.Type) string {
	names := make([]string, len(list))
	for i, t := range list {
		names[i] = string(t)
	}
	slices.Sort(names)
	return strings.Join(names, " and ")
}

var driftText = map[diff.DriftKind]string{
	diff.DriftNulls:        "share of empty values",
	diff.DriftDistinct:     "number of different values",
	diff.DriftDistribution: "spread of values",
}

func drifted(result diff.DriftResult) []string {
	var problems []string
	for _, c := range result.Columns {
		if len(c.Drift) == 0 {
			continue
		}
		moved := make([]string, len(c.Drift))
		for i, kind := range c.Drift {
			moved[i] = driftText[kind]
		}
		problems = append(problems, fmt.Sprintf("%s changed: %s", c.Name, strings.Join(moved, ", ")))
	}
	return problems
}
