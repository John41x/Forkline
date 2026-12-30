package ingest

import (
	"math"

	"github.com/John41x/Forkline/internal/catalog"
)

// maxQuarantineRate is the share of quarantined records above which a batch is a breach.
const maxQuarantineRate = 0.10

// tooMany reports whether a batch shows, beyond chance, that more than maxQuarantineRate of
// such records are bad. It compares the lower end of the Wilson interval at three standard
// deviations, so that one bad record in a batch of five is not an alarm, but five are.
func tooMany(counts catalog.Counts) bool {
	if counts.Read == 0 {
		return false
	}
	const z2 = 3 * 3
	n := float64(counts.Read)
	rate := float64(counts.Quarantined) / n
	low := (rate + z2/(2*n) - 3*math.Sqrt(rate*(1-rate)/n+z2/(4*n*n))) / (1 + z2/n)
	return low > maxQuarantineRate
}
