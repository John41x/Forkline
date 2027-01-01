package synth

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"io"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/contract"
)

func generator(t testing.TB, cfg Config) *Generator {
	t.Helper()
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func generate(t *testing.T, cfg Config, n int) []Record {
	t.Helper()
	g := generator(t, cfg)
	records := make([]Record, n)
	for i := range records {
		records[i] = g.Next()
	}
	return records
}

func TestValidatorReportsExactlyTheFault(t *testing.T) {
	validator, err := Contract().Validator()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[contract.Violation]bool{}
	below, above := map[string]bool{}, map[string]bool{}
	for _, seed := range []uint64{0, 1, 42, math.MaxUint64} {
		for i, record := range generate(t, Config{Seed: seed, FaultRate: 0.5}, 5000) {
			_, got := validator.Validate(record.JSON)
			var want []contract.Violation
			if record.Fault != nil {
				want = []contract.Violation{*record.Fault}
				seen[*record.Fault] = true
			}
			if !slices.Equal(got, want) {
				t.Fatalf("seed %d record %d %s: got %v, want %v", seed, i, record.JSON, got, want)
			}
			if record.Fault != nil && record.Fault.Rule == contract.OutOfRange {
				var values map[string]any
				if err := json.Unmarshal(record.JSON, &values); err != nil {
					t.Fatal(err)
				}
				name := record.Fault.Column
				c := Contract().Columns[slices.IndexFunc(Contract().Columns, func(c contract.Column) bool { return c.Name == name })]
				if value := values[name].(float64); value < *c.Min {
					below[name] = true
				} else {
					above[name] = true
				}
			}
		}
	}

	want := map[contract.Violation]bool{{Rule: contract.Malformed}: true, {Column: "note", Rule: contract.Unexpected}: true}
	for _, c := range Contract().Columns {
		want[contract.Violation{Column: c.Name, Rule: contract.WrongType}] = true
		if !c.Nullable {
			want[contract.Violation{Column: c.Name, Rule: contract.Missing}] = true
			want[contract.Violation{Column: c.Name, Rule: contract.Null}] = true
		}
		if c.Allowed != nil {
			want[contract.Violation{Column: c.Name, Rule: contract.NotAllowed}] = true
		}
		if c.Min != nil || c.Max != nil {
			want[contract.Violation{Column: c.Name, Rule: contract.OutOfRange}] = true
		}
		if c.Min != nil && !below[c.Name] {
			t.Errorf("%s was never below its minimum", c.Name)
		}
		if c.Max != nil && !above[c.Name] {
			t.Errorf("%s was never above its maximum", c.Name)
		}
	}
	for violation := range want {
		if !seen[violation] {
			t.Errorf("never produced %v", violation)
		}
	}
	for violation := range seen {
		if !want[violation] {
			t.Errorf("unforeseen %v", violation)
		}
	}
}

func TestDeterminism(t *testing.T) {
	cfg := Config{Seed: 7, FaultRate: 0.3}
	first, second := generate(t, cfg, 2000), generate(t, cfg, 2000)
	cfg.Seed = 8
	other := generate(t, cfg, 2000)
	same := 0
	for i := range first {
		a, b := first[i], second[i]
		if !bytes.Equal(a.JSON, b.JSON) || (a.Fault == nil) != (b.Fault == nil) || a.Fault != nil && *a.Fault != *b.Fault {
			t.Fatalf("record %d differs between runs: %s and %s", i, a.JSON, b.JSON)
		}
		if bytes.Equal(a.JSON, other[i].JSON) {
			same++
		}
	}
	// Two seeds may break a record down to the same short prefix.
	if same > len(first)/100 {
		t.Errorf("seeds 7 and 8 share %d records", same)
	}
}

// Two runs in one process cannot show that another machine or Go version gives
// the same records. A deliberate change to the generator changes this hash.
func TestOutputIsPinned(t *testing.T) {
	h := sha256.New()
	for _, record := range generate(t, Config{Seed: 7, FaultRate: 0.3}, 2000) {
		h.Write(append(record.JSON, '\n'))
	}
	const want = "3e21b04441ed147f7e035ee0a5f3994728114885acae3889a6dd025fb618acd2"
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		t.Fatalf("hash = %s, want %s", got, want)
	}
}

func TestFaultsDoNotShiftValidRecords(t *testing.T) {
	clean := generate(t, Config{Seed: 3}, 5000)
	for _, cfg := range []Config{
		{Seed: 3, FaultRate: 0.3},
		{Seed: 3, FaultRate: 0.3, Faults: []contract.Rule{contract.Malformed, contract.OutOfRange}},
	} {
		for i, record := range generate(t, cfg, len(clean)) {
			if record.Fault == nil && !bytes.Equal(record.JSON, clean[i].JSON) {
				t.Fatalf("record %d moved: %s, was %s", i, record.JSON, clean[i].JSON)
			}
		}
	}
}

func TestFaultShare(t *testing.T) {
	const n = 20000
	for _, rate := range []float64{0, 0.05, 0.3, 0.9, 1} {
		faulty := 0
		for _, record := range generate(t, Config{Seed: 11, FaultRate: rate}, n) {
			if record.Fault != nil {
				faulty++
			}
		}
		// Five standard deviations of a binomial share, which is nothing at rates 0 and 1.
		tolerance := 5 * math.Sqrt(rate*(1-rate)/n)
		if share := float64(faulty) / n; math.Abs(share-rate) > tolerance {
			t.Errorf("rate %g: share %g is more than %g away", rate, share, tolerance)
		}
	}
}

func TestRestrictedFaults(t *testing.T) {
	faults := []contract.Rule{contract.Null, contract.NotAllowed}
	g := generator(t, Config{Seed: 5, FaultRate: 1, Faults: faults})
	// The generator must have its own copy.
	faults[0], faults[1] = contract.Malformed, contract.Malformed
	counts := map[contract.Rule]int{}
	const n = 4000
	for range n {
		counts[g.Next().Fault.Rule]++
	}
	// Five standard deviations of an even split.
	limit := 5 * math.Sqrt(n/4)
	if len(counts) != 2 || math.Abs(float64(counts[contract.Null])-n/2) > limit ||
		math.Abs(float64(counts[contract.NotAllowed])-n/2) > limit {
		t.Errorf("counts %v, want null and not_allowed about equally", counts)
	}
}

func TestShipmentsMakeSense(t *testing.T) {
	ids := map[string]bool{}
	for i, record := range generate(t, Config{Seed: 9}, 5000) {
		var s struct {
			ID          string     `json:"shipment_id"`
			Status      string     `json:"status"`
			Origin      string     `json:"origin"`
			Destination string     `json:"destination"`
			Shipped     time.Time  `json:"shipped_at"`
			Delivered   *time.Time `json:"delivered_at"`
		}
		if err := json.Unmarshal(record.JSON, &s); err != nil {
			t.Fatal(err)
		}
		switch {
		case ids[s.ID]:
			t.Fatalf("record %d repeats id %s", i, s.ID)
		case s.Origin == s.Destination:
			t.Fatalf("record %d goes nowhere: %s", i, record.JSON)
		case (s.Status == "delivered") != (s.Delivered != nil):
			t.Fatalf("record %d: status and delivered_at disagree: %s", i, record.JSON)
		case s.Delivered != nil && !s.Delivered.After(s.Shipped):
			t.Fatalf("record %d arrives before it leaves: %s", i, record.JSON)
		case s.Shipped.Year() < 2026:
			t.Fatalf("record %d is before the base date: %s", i, record.JSON)
		}
		ids[s.ID] = true
	}
}

func TestBadConfig(t *testing.T) {
	for name, cfg := range map[string]Config{
		"negative rate":  {FaultRate: -0.1},
		"rate above one": {FaultRate: 1.1},
		"NaN rate":       {FaultRate: math.NaN()},
		"infinite rate":  {FaultRate: math.Inf(1)},
		"unknown rule":   {Faults: []contract.Rule{"typo"}},
		"empty rule":     {Faults: []contract.Rule{""}},
		"duplicate rule": {Faults: []contract.Rule{contract.Null, contract.Missing, contract.Null}},
		"unknown drift":  {Drift: "typo"},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestRecordsAreNotOverwritten(t *testing.T) {
	g := generator(t, Config{Seed: 2, FaultRate: 0.5})
	var kept, copies [][]byte
	for range 500 {
		record := g.Next()
		kept = append(kept, record.JSON)
		copies = append(copies, bytes.Clone(record.JSON))
	}
	for i := range kept {
		if !bytes.Equal(kept[i], copies[i]) {
			t.Fatalf("record %d changed to %s", i, kept[i])
		}
	}
}

func TestDriftChangesOnlyItsColumn(t *testing.T) {
	validator, err := Contract().Validator()
	if err != nil {
		t.Fatal(err)
	}
	decode := func(record Record) map[string]any {
		var values map[string]any
		if err := json.Unmarshal(record.JSON, &values); err != nil {
			t.Fatalf("%s: %v", record.JSON, err)
		}
		return values
	}
	for drift, column := range map[Drift]string{
		WeightConvertedTwice: "weight_kg",
		DeliveryDatesLost:    "delivered_at",
		OneCarrier:           "carrier",
	} {
		for _, rate := range []float64{0, 0.3} {
			plain := generate(t, Config{Seed: 13, FaultRate: rate}, 5000)
			changed := 0
			for i, record := range generate(t, Config{Seed: 13, FaultRate: rate, Drift: drift}, len(plain)) {
				was := plain[i]
				if (record.Fault == nil) != (was.Fault == nil) || record.Fault != nil && *record.Fault != *was.Fault {
					t.Fatalf("%s record %d: fault %v, was %v", drift, i, record.Fault, was.Fault)
				}
				if record.Fault == nil {
					if _, got := validator.Validate(record.JSON); got != nil {
						t.Fatalf("%s record %d %s: %v", drift, i, record.JSON, got)
					}
				} else if record.Fault.Rule == contract.Malformed {
					continue // cut short at a point that depends on the length
				}
				got, want := decode(record), decode(was)
				if got[column] != want[column] {
					changed++
					switch drift {
					case WeightConvertedTwice:
						if w := max(math.Round(want[column].(float64)*4.5359237)/10, 0.1); got[column] != w {
							t.Fatalf("record %d weighs %v, want %v", i, got[column], w)
						}
					case DeliveryDatesLost:
						broken := record.Fault != nil && record.Fault.Column == "status"
						if got[column] != nil || !broken && got["status"] != "delivered" {
							t.Fatalf("record %d: %s, was %s", i, record.JSON, was.JSON)
						}
					case OneCarrier:
						if got[column] != carriers[0] {
							t.Fatalf("record %d went with %v", i, got[column])
						}
					}
					got[column] = want[column]
				}
				if !maps.Equal(got, want) {
					t.Fatalf("%s record %d: %s, was %s", drift, i, record.JSON, was.JSON)
				}
			}
			if changed == 0 {
				t.Errorf("%s at rate %g changed nothing", drift, rate)
			}
		}
	}
}

func TestHalfTheDeliveryDatesAreLost(t *testing.T) {
	delivered, lost := 0, 0
	for _, record := range generate(t, Config{Seed: 17, Drift: DeliveryDatesLost}, 20000) {
		var s struct {
			Status    string     `json:"status"`
			Delivered *time.Time `json:"delivered_at"`
		}
		if err := json.Unmarshal(record.JSON, &s); err != nil {
			t.Fatal(err)
		}
		if s.Status == "delivered" {
			delivered++
			if s.Delivered == nil {
				lost++
			}
		}
	}
	// Five standard deviations of an even split.
	if math.Abs(float64(lost)-float64(delivered)/2) > 5*math.Sqrt(float64(delivered)/4) {
		t.Errorf("%d of %d delivery dates lost, want about half", lost, delivered)
	}
}

func BenchmarkNext(b *testing.B) {
	g := generator(b, Config{Seed: 1, FaultRate: 0.05})
	b.ReportAllocs()
	for b.Loop() {
		g.Next()
	}
}

func TestSourceStopsAfterItsRecords(t *testing.T) {
	cfg := Config{Seed: 3, FaultRate: 0.2}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewSource(cfg, 100)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		got, err := s.Next(t.Context())
		if want := g.Next().JSON; err != nil || string(got) != string(want) {
			t.Fatalf("record %d = %s, err = %v; want %s", i, got, err, want)
		}
	}
	for range 2 {
		if got, err := s.Next(t.Context()); got != nil || err != io.EOF {
			t.Fatalf("after the end: %s, %v; want io.EOF", got, err)
		}
	}
}
