package ingest

import (
	"cmp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
)

// The name of an unexpected column comes from the data, so both limits are needed to
// keep the reasons of a load small.
const (
	maxNameBytes = 200
	maxReasons   = 1000 // distinct pairs of column and rule
)

// tally counts the violations of one batch, keeping the order in which they first appear,
// which is what decides the pairs a load keeps.
type tally struct {
	index   map[contract.Violation]int
	reasons []catalog.Reason
}

func (t *tally) add(violations []contract.Violation) {
	if t.index == nil {
		t.index = map[contract.Violation]int{}
	}
	for _, v := range violations {
		if v.Rule == contract.Unexpected {
			v.Column = shorten(v.Column)
		}
		i, ok := t.index[v]
		if !ok {
			i = len(t.reasons)
			t.index[v] = i
			t.reasons = append(t.reasons, catalog.Reason{Violation: v})
		}
		t.reasons[i].Records++
	}
}

// shorten cuts a long name between two characters.
func shorten(name string) string {
	if len(name) <= maxNameBytes {
		return name
	}
	end := maxNameBytes
	for !utf8.RuneStart(name[end]) {
		end--
	}
	// Cloned so that the long name can be freed.
	return strings.Clone(name[:end])
}

// reasonCounts are the reasons of a load. Past maxReasons pairs, a new one is counted
// under its rule with no column.
type reasonCounts map[contract.Violation]int64

func (c reasonCounts) add(batch []catalog.Reason) {
	for _, r := range batch {
		key := r.Violation
		if _, ok := c[key]; !ok && len(c) >= maxReasons {
			key.Column = ""
		}
		c[key] += r.Records
	}
}

// sorted returns the reasons, most records first.
func (c reasonCounts) sorted() []catalog.Reason {
	reasons := make([]catalog.Reason, 0, len(c))
	for v, records := range c {
		reasons = append(reasons, catalog.Reason{Violation: v, Records: records})
	}
	slices.SortFunc(reasons, compareReasons)
	return reasons
}

// compareReasons puts the reason with most records first, then goes by column and rule.
func compareReasons(a, b catalog.Reason) int {
	return cmp.Or(cmp.Compare(b.Records, a.Records), cmp.Compare(a.Column, b.Column), cmp.Compare(a.Rule, b.Rule))
}
