package catalog

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/John41x/Forkline/internal/contract"
)

func TestPromotions(t *testing.T) {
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
	p, err := c.CreateProduct(t.Context(), "parcels")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateProduct(t.Context(), "orders"); err != nil {
		t.Fatal(err)
	}
	commit := func(parent *int64) int64 {
		t.Helper()
		made, err := c.CreateCommit(t.Context(), p.ID, parent, "step", nil)
		if err != nil {
			t.Fatal(err)
		}
		return made.ID
	}
	first := commit(nil)
	second := commit(&first)
	third := commit(&second)
	side := commit(&first)
	other := commit(nil)

	for _, tt := range []struct {
		name       string
		base, head int64
		want       []int64
		ahead      bool
	}{
		{"ahead", first, third, []int64{third, second}, true},
		{"same", third, third, []int64{}, true},
		{"diverged", side, third, []int64{third, second}, false},
		{"behind", third, first, []int64{}, false},
		{"unrelated", other, second, []int64{second, first}, false},
	} {
		commits, ahead, err := c.CommitsSince(t.Context(), tt.base, tt.head)
		if err != nil {
			t.Fatal(err)
		}
		got := []int64{}
		for _, commit := range commits {
			got = append(got, commit.ID)
		}
		if !reflect.DeepEqual(got, tt.want) || ahead != tt.ahead {
			t.Errorf("%s: %v, %v; want %v, %v", tt.name, got, ahead, tt.want, tt.ahead)
		}
	}
	if _, err := c.CreateBranch(t.Context(), p.ID, "uat", first); err != nil {
		t.Fatal(err)
	}
	head := func() int64 {
		t.Helper()
		b, err := c.GetBranch(t.Context(), p.ID, "uat")
		if err != nil {
			t.Fatal(err)
		}
		return b.HeadCommitID
	}
	list := func(product string) []Promotion {
		t.Helper()
		promotions, err := c.ListPromotions(t.Context(), product, 10)
		if err != nil {
			t.Fatal(err)
		}
		return promotions
	}
	want := Promotion{
		Source: "dev", Target: "uat", FromCommit: first, ToCommit: second, Reason: "agreed",
		// Postgres text and jsonb refuse U+0000, which a column name may contain.
		Checks: []Check{{Name: "drift", Status: CheckFailed, Details: []string{"a\x00b changed"}}},
	}
	done, err := c.Promote(t.Context(), "parcels", want)
	if err != nil {
		t.Fatal(err)
	}
	if head() != second {
		t.Fatalf("uat is at %d, want %d", head(), second)
	}

	// A promotion that fails leaves neither a move nor a record.
	for name, tt := range map[string]struct {
		product string
		change  func(*Promotion)
		want    error
	}{
		"target has moved": {"parcels", func(p *Promotion) { p.FromCommit, p.ToCommit = first, third }, ErrConflict},
		"unknown commit":   {"parcels", func(p *Promotion) { p.FromCommit, p.ToCommit = second, 1<<40 }, ErrNotFound},
		"unknown target":   {"parcels", func(p *Promotion) { p.FromCommit, p.ToCommit, p.Target = second, third, "x" }, ErrNotFound},
		"unknown product":  {"nope", func(p *Promotion) { p.FromCommit, p.ToCommit = second, third }, ErrNotFound},
		"record refused":   {"parcels", func(p *Promotion) { p.FromCommit, p.ToCommit, p.Source = second, third, "uat" }, nil},
	} {
		attempt := want
		tt.change(&attempt)
		_, err := c.Promote(t.Context(), tt.product, attempt)
		if err == nil || tt.want != nil && !errors.Is(err, tt.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tt.want)
		}
		if head() != second || len(list("parcels")) != 1 {
			t.Fatalf("%s: uat is at %d with %d promotions, want %d and 1", name, head(), len(list("parcels")), second)
		}
	}

	later := want
	later.FromCommit, later.ToCommit, later.Checks, later.Reason = second, third, []Check{}, ""
	if later, err = c.Promote(t.Context(), "parcels", later); err != nil {
		t.Fatal(err)
	}
	got := list("parcels")
	for i := range got {
		if !got[i].CreatedAt.Equal([]Promotion{later, done}[i].CreatedAt) {
			t.Errorf("promotion %d has another time than when it was made", got[i].ID)
		}
		got[i].CreatedAt = time.Time{}
	}
	later.CreatedAt, done.CreatedAt = time.Time{}, time.Time{}
	if !reflect.DeepEqual(got, []Promotion{later, done}) {
		t.Errorf("promotions %+v, want %+v and %+v", got, later, done)
	}
	if other := list("orders"); other == nil || len(other) != 0 {
		t.Errorf("another product has promotions %v, want an empty list", other)
	}
	if _, err := c.ListPromotions(t.Context(), "nope", 10); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown product: err = %v, want ErrNotFound", err)
	}
}

func TestLoadsOfCommits(t *testing.T) {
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
	p, err := c.CreateProduct(t.Context(), "parcels")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateEmptyBranch(t.Context(), "parcels", "dev"); err != nil {
		t.Fatal(err)
	}
	ct, err := contract.Parse([]byte(`{"columns":[{"name":"a","type":"bool"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	version, err := c.PutContract(t.Context(), "parcels", ct)
	if err != nil {
		t.Fatal(err)
	}
	load := func(file string, breach *Breach) Load {
		t.Helper()
		id, err := c.NextLoadID(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		counts := Counts{Read: 5, Valid: 3, Quarantined: 2}
		object := func(digit string, rows int64) []NewObject {
			return []NewObject{{Hash: digit + file, SizeBytes: 1, RowCount: rows}}
		}
		done, err := c.FinishLoad(t.Context(), Load{
			ID: id, Product: "parcels", ProductID: p.ID, Branch: "dev", ContractID: version.ID, State: Succeeded,
			Counts: counts, Contracts: []ContractUse{{ContractID: version.ID, Counts: counts, Breach: breach}}, StartedAt: time.Now(),
		}, LoadFiles{Valid: object("0", 3), Quarantined: object("1", 2)})
		if err != nil {
			t.Fatal(err)
		}
		return done
	}
	name := func(digit string) string { return digit + strings.Repeat("0", 62) }
	bad := load(name("a"), &Breach{Read: 5, Quarantined: 2, Violation: contract.Violation{Column: "a", Rule: contract.Null}})
	good := load(name("b"), nil)
	repeated := load(name("b"), nil)
	if repeated.CommitID != nil {
		t.Fatal("repeating a load made a commit")
	}

	got, err := c.LoadsOfCommits(t.Context(), []int64{*good.CommitID, *bad.CommitID})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != bad.ID || got[1].ID != good.ID || got[0].Contracts[0].Breach == nil || got[1].Contracts[0].Breach != nil {
		t.Errorf("loads %+v, want the one with the breach and then the other", got)
	}
	if got, err := c.LoadsOfCommits(t.Context(), []int64{*good.CommitID}); err != nil || len(got) != 1 || got[0].ID != good.ID {
		t.Errorf("loads of one commit: %+v, %v", got, err)
	}
}
