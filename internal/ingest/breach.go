package ingest

import (
	"math"

	"github.com/John41x/Forkline/internal/catalog"
)

// tooMany reports whether a batch shows, beyond chance, that more than the share limit of
// such records are bad. It compares the lower end of the Wilson interval at three standard
// deviations, so that at a limit of a tenth one bad record in a batch of five is not an
// alarm, but five are.
func tooMany(counts catalog.Counts, limit float64) bool {
	// Without a bad record there is no breach and no reason to name, although rounding
	// can put the bound below just above 0.
	if counts.Quarantined == 0 {
		return false
	}
	// A limit of 0 allows no bad record, so there is no chance to allow for.
	if limit == 0 {
		return true
	}
	const z2 = 3 * 3
	n := float64(counts.Read)
	rate := float64(counts.Quarantined) / n
	low := (rate + z2/(2*n) - 3*math.Sqrt(rate*(1-rate)/n+z2/(4*n*n))) / (1 + z2/n)
	return low > limit
}
