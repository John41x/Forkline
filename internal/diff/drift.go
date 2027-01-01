package diff

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/table"
)

// DriftKind names a statistic that moved further than chance explains.
type DriftKind string

const (
	DriftNulls        DriftKind = "nulls"
	DriftDistinct     DriftKind = "distinct"
	DriftDistribution DriftKind = "distribution"
)

// DriftResult says how the data that the second version adds differs from the first version.
type DriftResult struct {
	RowsBefore int64           `json:"rows_before"` // all rows of the first version
	RowsNew    int64           `json:"rows_new"`    // rows of the files only the second version has
	Columns    []ColumnDrift   `json:"columns"`     // columns that both have, by name and then type
	Unmatched  []UnmatchedType `json:"unmatched"`   // columns that only one has, so nothing was checked
}

// UnmatchedType is a column, with its type, that occurs in the old or the new data but not in both.
type UnmatchedType struct {
	Name string     `json:"name"`
	Type table.Type `json:"type"`
	New  bool       `json:"new"` // it is in the new data
}

// ColumnDrift compares one column. Statistics that do not suit the column are left out.
type ColumnDrift struct {
	Name   string      `json:"name"`
	Type   table.Type  `json:"type"`
	Before ColumnStats `json:"before"`
	New    ColumnStats `json:"new"`
	// SampleRows is the number of rows that Distinct is given for. More rows hold more distinct
	// values, so the two sides are only comparable at the same size. 0 if this was not checked.
	SampleRows int64 `json:"sample_rows"`
	// Gap is the largest difference between the shares of values up to any point, 0 to 1.
	Gap   *float64    `json:"gap"`
	Drift []DriftKind `json:"drift"` // what moved, in the order of the constants
}

// ColumnStats describes a column over the rows of the files that have it.
type ColumnStats struct {
	Rows      int64    `json:"rows"`
	Nulls     int64    `json:"nulls"`
	Distinct  float64  `json:"distinct"`   // expected among SampleRows rows
	Quantiles []string `json:"quantiles"`  // 5%, 50% and 95% as text; numbers only
	TrueShare *float64 `json:"true_share"` // bools only
}

// A statistic drifts when it moves by enough to matter and by more than chance explains.
const (
	nullShift     = 0.05   // of the rows
	nullErrors    = 3      // standard errors
	distinctShift = 0.2    // of the old count
	distinctOdds  = 0.0027 // as rare as three standard errors
	gapShift      = 0.1    // of the rows
	gapCritical   = 1.95   // Kolmogorov-Smirnov at a level of 0.001
	leastSample   = 20     // rows at which distinct values are counted, if there are that many
)

// Drift compares the rows that after adds with all rows of before.
func (e *Engine) Drift(ctx context.Context, before, after []catalog.Object) (DriftResult, error) {
	shared, removed, added := split(before, after)
	old := slices.Concat(shared, removed)
	result := DriftResult{
		RowsBefore: rowCount(old), RowsNew: rowCount(added),
		Columns: []ColumnDrift{}, Unmatched: []UnmatchedType{},
	}
	// Only the added files are new, or a large table would hide what its latest load brought.
	if result.RowsBefore == 0 || result.RowsNew == 0 {
		return result, nil
	}

	release, err := e.acquire(ctx)
	if err != nil {
		return DriftResult{}, err
	}
	defer release()
	if err := e.drift(ctx, old, added, &result); err != nil {
		// DuckDB reports an interrupted query in its own words.
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return DriftResult{}, fmt.Errorf("check drift: %w", err)
	}
	return result, nil
}

func (e *Engine) drift(ctx context.Context, before, added []catalog.Object, result *DriftResult) error {
	oldFiles, err := e.open(ctx, before)
	if err != nil {
		return err
	}
	newFiles, err := e.open(ctx, added)
	if err != nil {
		return err
	}
	s, err := e.newSession(ctx)
	if err != nil {
		return err
	}
	defer s.close()

	for _, c := range columnsOf(oldFiles, newFiles) {
		// A file without the column says nothing about it, which is not the same as null.
		inOld, inNew := filesWith(c, oldFiles), filesWith(c, newFiles)
		if len(inOld) == 0 || len(inNew) == 0 {
			result.Unmatched = append(result.Unmatched, UnmatchedType{c.name, c.kind, len(inOld) == 0})
			continue
		}
		drift, err := s.columnDrift(ctx, c, inOld, inNew)
		if err != nil {
			return fmt.Errorf("column %q: %w", c.name, err)
		}
		result.Columns = append(result.Columns, drift)
	}
	return s.close()
}

func filesWith(c column, files []dataFile) []dataFile {
	var with []dataFile
	for _, file := range files {
		if slices.ContainsFunc(file.columns, func(f table.Column) bool { return f.Name == c.name && f.Type == c.kind }) {
			with = append(with, file)
		}
	}
	return with
}

// valueGroup stands for all values that occur equally often on each side.
type valueGroup struct {
	null          bool
	before, after int64 // rows that hold each such value
	values        int64
}

func (s *session) columnDrift(ctx context.Context, c column, before, after []dataFile) (ColumnDrift, error) {
	d := ColumnDrift{
		Name: c.name, Type: c.kind, Drift: []DriftKind{},
		Before: ColumnStats{Quantiles: []string{}}, New: ColumnStats{Quantiles: []string{}},
	}
	// Timestamps move on and bytes are opaque, so only their nulls count.
	compared := c.kind != table.Timestamp && c.kind != table.Bytes
	value := "k0"
	if !compared {
		value = "nullif(k0 IS NULL, true)" // null or false, to save grouping the values
	}
	columns := []column{c}
	parts := append(selects(columns, before, 0), selects(columns, after, 1)...)
	err := s.exec(ctx, fmt.Sprintf(`
		CREATE TEMP TABLE vals AS
		SELECT %s AS v, count(*) FILTER (side = 0) AS b, count(*) FILTER (side = 1) AS n
		FROM (%s) AS t(k0, side) GROUP BY 1`, value, strings.Join(parts, " UNION ALL ")))
	if err != nil {
		return d, fmt.Errorf("count values: %w", err)
	}
	groups, err := s.valueGroups(ctx)
	if err != nil {
		return d, fmt.Errorf("read value counts: %w", err)
	}

	var distinctBefore, distinctNew int64 // over all rows of a side
	for _, g := range groups {
		d.Before.Rows += g.before * g.values
		d.New.Rows += g.after * g.values
		if g.null {
			d.Before.Nulls += g.before * g.values
			d.New.Nulls += g.after * g.values
			continue
		}
		if g.before > 0 {
			distinctBefore += g.values
		}
		if g.after > 0 {
			distinctNew += g.values
		}
	}
	n1, n2 := d.Before.Rows-d.Before.Nulls, d.New.Rows-d.New.Nulls

	if nullsMoved(d.Before, d.New) {
		d.Drift = append(d.Drift, DriftNulls)
	}
	if compared && n1 > 0 && n2 > 0 {
		m := min(n1, n2)
		// A tenth, as a baseline of several loads may repeat every ID once for each load.
		d.SampleRows = min(m, max(leastSample, m/10))
		for _, g := range groups {
			if !g.null {
				d.Before.Distinct += float64(g.values) * present(n1, g.before, d.SampleRows)
				d.New.Distinct += float64(g.values) * present(n2, g.after, d.SampleRows)
			}
		}
		if math.Abs(d.New.Distinct-d.Before.Distinct) > distinctShift*d.Before.Distinct &&
			(unlikelySplit(groups, n1, n2, distinctBefore) || unlikelySplit(groups, n2, n1, distinctNew)) {
			d.Drift = append(d.Drift, DriftDistinct)
		}
	}

	switch c.kind {
	case table.Int64, table.Float64, table.Bool:
		// Nearly unique integers are IDs, whose range moves with time.
		id := c.kind == table.Int64 && distinctBefore*100 >= n1*99 && distinctNew*100 >= n2*99
		gap, err := s.distribution(ctx, c.kind, n1, n2, &d)
		if err != nil {
			return d, err
		}
		if n1 > 0 && n2 > 0 && !id {
			d.Gap = &gap
			if gap > gapShift+gapCritical*math.Sqrt(1/float64(n1)+1/float64(n2)) {
				d.Drift = append(d.Drift, DriftDistribution)
			}
		}
	}
	if err := s.exec(ctx, "DROP TABLE vals"); err != nil {
		return d, fmt.Errorf("drop value counts: %w", err)
	}
	return d, nil
}

// valueGroups is small however many values there are: only so many different counts fit into the rows.
func (s *session) valueGroups(ctx context.Context) ([]valueGroup, error) {
	// Ordered, so that sums of fractions come out the same every time.
	found, err := s.conn.QueryContext(ctx,
		"SELECT v IS NULL, b, n, count(*) FROM vals GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
	if err != nil {
		return nil, err
	}
	defer found.Close()
	var groups []valueGroup
	for found.Next() {
		var g valueGroup
		if err := found.Scan(&g.null, &g.before, &g.after, &g.values); err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}
	return groups, found.Err()
}

// nullsMoved is a pooled test of two proportions. The continuity correction keeps one rare
// null in a load of a few rows from raising an alarm.
func nullsMoved(before, after ColumnStats) bool {
	if before.Rows == 0 || after.Rows == 0 {
		return false
	}
	n1, n2 := float64(before.Rows), float64(after.Rows)
	shift := math.Abs(float64(after.Nulls)/n2 - float64(before.Nulls)/n1)
	p := float64(before.Nulls+after.Nulls) / (n1 + n2)
	return shift > nullShift && shift-(1/n1+1/n2)/2 > nullErrors*math.Sqrt(p*(1-p)*(1/n1+1/n2))
}

// logMiss is the log of the probability that k of n rows, drawn at random, include none of the
// f rows that hold a value: C(n-f, k) / C(n, k).
func logMiss(n, f, k int64) float64 {
	if n-f < k {
		return math.Inf(-1)
	}
	// f and k can be swapped. With one of them small, a sum is exact where the difference of
	// huge logarithms would lose the small result.
	few, many := min(f, k), max(f, k)
	if few <= 256 {
		sum := 0.0
		for j := range few {
			sum += math.Log1p(-float64(many) / float64(n-j))
		}
		return sum
	}
	lg := func(x int64) float64 {
		v, _ := math.Lgamma(float64(x + 1))
		return v
	}
	return (lg(n-f) - lg(n-f-k)) - (lg(n) - lg(n-k))
}

// present is the probability that a value held by f of n rows is among k of them.
func present(n, f, k int64) float64 {
	return -math.Expm1(logMiss(n, f, k))
}

// unlikelySplit says whether one side's number of distinct values is too far from what a random
// split of all rows into these two sizes would give. Bennett's inequality bounds how likely that is.
func unlikelySplit(groups []valueGroup, size, other, observed int64) bool {
	var mean, variance float64
	for _, g := range groups {
		if !g.null {
			log := logMiss(size+other, g.before+g.after, size)
			q := -math.Expm1(log)
			mean += float64(g.values) * q
			variance += float64(g.values) * q * math.Exp(log)
		}
	}
	t := math.Abs(float64(observed) - mean)
	if variance == 0 {
		return t > 1e-6*max(1, mean)
	}
	u := t / variance
	return 2*math.Exp(-variance*((1+u)*math.Log1p(u)-u)) < distinctOdds
}

// distribution fills in the quantiles or shares of true and returns the Kolmogorov-Smirnov gap,
// which means nothing if a side has no values.
func (s *session) distribution(ctx context.Context, kind table.Type, n1, n2 int64, d *ColumnDrift) (float64, error) {
	percents := []int{5, 50, 95}
	items := []string{fmt.Sprintf("max(abs(b / %d - n / %d))", max(n1, 1), max(n2, 1))}
	for _, side := range []struct {
		name string
		rows int64
	}{{"b", n1}, {"n", n2}} {
		for _, percent := range percents {
			// In whole numbers, so that no rounding moves a quantile.
			items = append(items, "min(v) FILTER ("+side.name+" * 100 >= "+strconv.FormatInt(side.rows, 10)+" * "+strconv.Itoa(percent)+")")
		}
	}
	var gap *float64
	values := make([]any, 2*len(percents))
	targets := []any{&gap}
	for i := range values {
		targets = append(targets, &values[i])
	}
	err := s.conn.QueryRowContext(ctx, `
		WITH shares AS (SELECT v, sum(b) OVER w AS b, sum(n) OVER w AS n
			FROM vals WHERE v IS NOT NULL WINDOW w AS (ORDER BY v))
		SELECT `+strings.Join(items, ", ")+" FROM shares").Scan(targets...)
	if err != nil {
		return 0, fmt.Errorf("compare distributions: %w", err)
	}

	for i, side := range []*ColumnStats{&d.Before, &d.New} {
		rows := []int64{n1, n2}[i]
		if rows == 0 {
			continue
		}
		if kind == table.Bool {
			var trues int64
			column := []string{"b", "n"}[i]
			err := s.conn.QueryRowContext(ctx, "SELECT coalesce(sum("+column+") FILTER (v), 0)::BIGINT FROM vals").Scan(&trues)
			if err != nil {
				return 0, fmt.Errorf("count true values: %w", err)
			}
			share := float64(trues) / float64(rows)
			side.TrueShare = &share
			continue
		}
		for _, value := range values[i*len(percents) : (i+1)*len(percents)] {
			side.Quantiles = append(side.Quantiles, textOf(value))
		}
	}
	if gap == nil {
		return 0, nil
	}
	return *gap, nil
}
