package catalog

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/contract"
)

func TestDeployments(t *testing.T) {
	t.Parallel()
	url := startPostgres(t)
	if err := Migrate(t.Context(), url); err != nil {
		t.Fatal(err)
	}
	c, err := Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ct, err := contract.Parse([]byte(`{"columns":[{"name":"a","type":"bool"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	// scans feed parcels, which feed reports; weather feeds both; crates are unrelated.
	ids, versions := map[string]int64{}, map[string]int64{}
	for _, name := range []string{"scans", "weather", "parcels", "reports", "crates"} {
		p, err := c.CreateProduct(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		v, err := c.PutContract(t.Context(), name, ct)
		if err != nil {
			t.Fatal(err)
		}
		ids[name], versions[name] = p.ID, v.ID
		for _, branch := range []string{"dev", "uat"} {
			if _, err := c.CreateEmptyBranch(t.Context(), name, branch); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, edge := range [][2]string{{"parcels", "scans"}, {"reports", "parcels"}, {"parcels", "weather"}, {"reports", "weather"}} {
		if _, err := c.pool.Exec(t.Context(), `INSERT INTO product_inputs VALUES ($1, $2)`, ids[edge[0]], ids[edge[1]]); err != nil {
			t.Fatal(err)
		}
	}
	files := 0
	load := func(product, branch string, state LoadState, breached bool) Load {
		t.Helper()
		id, err := c.NextLoadID(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		files++
		object := func(kind int) []NewObject {
			return []NewObject{{Hash: fmt.Sprintf("%063x%d", files, kind), SizeBytes: 1, RowCount: 1}}
		}
		counts := Counts{Read: 2, Valid: 1, Quarantined: 1}
		use := ContractUse{ContractID: versions[product], Counts: counts}
		if breached {
			use.Breach = &Breach{Read: 2, Quarantined: 1, Violation: contract.Violation{Column: "a", Rule: contract.Null}}
		}
		l := Load{ID: id, Product: product, ProductID: ids[product], Branch: branch, ContractID: versions[product],
			State: state, Counts: counts, Contracts: []ContractUse{use}, StartedAt: time.Now()}
		var stored LoadFiles
		if state == Succeeded {
			stored = LoadFiles{Valid: object(0), Quarantined: object(1)}
		}
		done, err := c.FinishLoad(t.Context(), l, stored)
		if err != nil {
			t.Fatal(err)
		}
		return done
	}
	good := func(product string) Load { return load(product, "dev", Succeeded, false) }
	bad := func(product string) Load { return load(product, "dev", Succeeded, true) }
	deploy := func(product, branch, version string, columns ...string) Deployment {
		t.Helper()
		d, err := c.Deploy(t.Context(), product, branch, version, columns)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	suspects := func(l Load) Suspects {
		t.Helper()
		s, err := c.Suspects(t.Context(), l.ID)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	// names lists the releases, and the products whose data came without one in brackets.
	names := func(s Suspects) []string {
		list := []string{}
		for _, a := range s.Arrivals {
			if a.Release == nil {
				list = append(list, "("+a.Product+")")
			} else {
				list = append(list, a.Release.Version)
			}
		}
		return list
	}

	deploy("scans", "dev", "scans-old")
	good("scans")
	deploy("reports", "dev", "reports-old")
	before := good("reports")
	old := good("scans")                     // new data from the old release
	deploy("scans", "dev", "scans-replaced") // replaced before any load ran on it
	scans := deploy("scans", "dev", "scans-new", "a", "b")
	first := good("scans")
	second := bad("scans")
	deploy("weather", "dev", "weather-idle") // no load since
	deploy("weather", "uat", "weather-uat")
	load("weather", "uat", Succeeded, false)
	deploy("crates", "dev", "crates-new")
	good("crates")
	deploy("parcels", "dev", "parcels-failed")
	load("parcels", "dev", Failed, false)
	reports := deploy("reports", "dev", "reports-new")
	onset := bad("reports")
	deploy("parcels", "dev", "parcels-late")
	good("parcels")
	good("scans")
	again := bad("reports")

	added := func(l Load) AddedCommit {
		t.Helper()
		var a AddedCommit
		if err := c.pool.QueryRow(t.Context(), `SELECT id, parent_id FROM commits WHERE id = $1`, *l.CommitID).Scan(&a.ID, &a.Parent); err != nil {
			t.Fatal(err)
		}
		return a
	}
	want := Suspects{Onset: onset.ID, LastGood: before.ID, Arrivals: []Arrival{
		{Product: "scans", Commits: []AddedCommit{added(old)}, Breached: []int64{}},
		{Product: "scans", Commits: []AddedCommit{added(first), added(second)}, Breached: []int64{second.ID}, Release: &scans},
		{Product: "reports", Commits: []AddedCommit{added(onset)}, Breached: []int64{onset.ID}, Release: &reports},
	}}
	for _, l := range []Load{onset, again} {
		got := suspects(l)
		for i, a := range got.Arrivals {
			if i < len(want.Arrivals) && a.Release != nil && want.Arrivals[i].Release != nil &&
				a.Release.CreatedAt.Sub(want.Arrivals[i].Release.CreatedAt).Abs() < time.Microsecond {
				a.Release.CreatedAt = want.Arrivals[i].Release.CreatedAt // Postgres keeps microseconds
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("suspects of load %d: %v\n%+v, want\n%+v", l.ID, names(got), got, want)
		}
	}
	if scans.HeadCommit >= *first.CommitID {
		t.Errorf("deployment has head %d, want the one before commit %d", scans.HeadCommit, *first.CommitID)
	}

	// After a good load the search starts afresh.
	good("reports")
	deploy("weather", "dev", "weather-new")
	good("weather")
	if got := suspects(bad("reports")); !slices.Equal(names(got), []string{"(reports)", "weather-new"}) {
		t.Errorf("after a good load: %v", names(got))
	}
	// Without an earlier load everything is a suspect.
	if got := suspects(load("parcels", "uat", Succeeded, true)); got.LastGood != 0 || !slices.Equal(names(got), []string{"(parcels)", "weather-uat"}) {
		t.Errorf("first load of a branch: %+v", got)
	}
	// A load that began before a deployment ran on the old release, even if it ends later.
	early, err := c.NextLoadID(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	deploy("crates", "dev", "crates-next")
	counts := Counts{Read: 1, Quarantined: 1}
	if _, err := c.FinishLoad(t.Context(), Load{ID: early, Product: "crates", ProductID: ids["crates"], Branch: "dev",
		ContractID: versions["crates"], State: Succeeded, Counts: counts, StartedAt: time.Now(),
		Contracts: []ContractUse{{ContractID: versions["crates"], Counts: counts,
			Breach: &Breach{Read: 1, Quarantined: 1, Violation: contract.Violation{Rule: contract.Malformed}}}},
	}, LoadFiles{Quarantined: []NewObject{{Hash: fmt.Sprintf("%064x", 1<<40), SizeBytes: 1, RowCount: 1}}}); err != nil {
		t.Fatal(err)
	}
	if got := suspects(Load{ID: early}); !slices.Equal(names(got), []string{"(crates)"}) {
		t.Errorf("load older than the deployment: %v", names(got))
	}

	// A blamed release holds up what was loaded while it was in use, by it or from it.
	if err := c.SaveVerdict(t.Context(), onset.ID, nil, []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	held := func(product string, loads ...Load) []BlamedRelease {
		t.Helper()
		var ids []int64
		for _, l := range loads {
			ids = append(ids, *l.CommitID)
		}
		found, err := c.BlamedReleases(t.Context(), product, ids)
		if err != nil {
			t.Fatal(err)
		}
		return found
	}
	if got := held("scans", first, second); len(got) != 0 {
		t.Errorf("without a culprit %+v is held up", got)
	}
	if err := c.SaveVerdict(t.Context(), onset.ID, &scans.ID, []byte(`{"n":2}`)); err != nil {
		t.Fatal(err)
	}
	if body, err := c.Verdict(t.Context(), onset.ID); err != nil || string(body) != `{"n":2}` {
		t.Errorf("verdict %s, %v", body, err)
	}
	blamed := []BlamedRelease{{DeploymentID: scans.ID, Product: "scans", Version: "scans-new", LoadID: onset.ID}}
	deploy("scans", "dev", "scans-fixed")
	fixed, later := good("scans"), good("reports")
	crates := good("crates")
	for _, tt := range []struct {
		name, product string
		loads         []Load
		want          []BlamedRelease
	}{
		{"its own data", "scans", []Load{first}, blamed},
		{"data made from it", "reports", []Load{before, onset}, blamed},
		{"data from before it", "scans", []Load{old}, nil},
		{"data made before it", "reports", []Load{before}, nil},
		{"its own data after the fix", "scans", []Load{fixed}, nil},
		{"data made after the fix", "reports", []Load{later}, nil},
		{"an unrelated product", "crates", []Load{crates}, nil},
		{"nothing waiting", "scans", nil, nil},
	} {
		if got := held(tt.product, tt.loads...); !slices.Equal(got, tt.want) {
			t.Errorf("%s: held up by %+v, want %+v", tt.name, got, tt.want)
		}
	}
	if _, err := c.Verdict(t.Context(), before.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("load without a verdict: err = %v", err)
	}
	if err := c.SaveVerdict(t.Context(), 1<<40, nil, []byte(`{}`)); !errors.Is(err, ErrNotFound) {
		t.Errorf("verdict on an unknown load: err = %v", err)
	}
	if got, err := c.GetContract(t.Context(), versions["scans"]); err != nil || !reflect.DeepEqual(got, ct) {
		t.Errorf("contract %+v, %v", got, err)
	}
	if _, err := c.GetContract(t.Context(), 1<<40); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown contract: err = %v", err)
	}

	for name, id := range map[string]int64{"a good load": before.ID, "an unknown load": 1 << 40} {
		if _, err := c.Suspects(t.Context(), id); !errors.Is(err, ErrNotFound) {
			t.Errorf("%s: err = %v, want ErrNotFound", name, err)
		}
	}
	for _, missing := range [][2]string{{"nope", "dev"}, {"parcels", "nope"}} {
		if _, err := c.Deploy(t.Context(), missing[0], missing[1], "v", nil); !errors.Is(err, ErrNotFound) {
			t.Errorf("deploy to %v: err = %v, want ErrNotFound", missing, err)
		}
	}
	list, err := c.ListDeployments(t.Context(), "scans", 2)
	if err != nil || len(list) != 2 || list[0].Version != "scans-fixed" || list[0].Columns != nil ||
		list[1].Version != "scans-new" || !slices.Equal(list[1].Columns, []string{"a", "b"}) {
		t.Errorf("listed %+v, %v", list, err)
	}
	if _, err := c.CreateProduct(t.Context(), "fresh"); err != nil {
		t.Fatal(err)
	}
	if list, err := c.ListDeployments(t.Context(), "fresh", 2); err != nil || list == nil || len(list) != 0 {
		t.Errorf("no deployments: %v, %v", list, err)
	}
	if _, err := c.ListDeployments(t.Context(), "nope", 2); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown product: err = %v", err)
	}
}
