package quarantine

import (
	"bytes"
	"errors"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"testing"

	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/store"
	"github.com/John41x/Forkline/internal/table"
	"pgregory.net/rapid"
)

func openStore(t testing.TB) *store.Store {
	t.Helper()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func write(s *store.Store, records []Record) (table.File, error) {
	w, err := Create(s)
	if err != nil {
		return table.File{}, err
	}
	defer w.Abort()
	for _, r := range records {
		// The caller may reuse the bytes as soon as Write returns.
		reused := bytes.Clone(r.Data)
		r.Data = reused
		if err := w.Write(r); err != nil {
			return table.File{}, err
		}
		clear(reused)
	}
	return w.Commit()
}

func readAll(s *store.Store, hash string) ([]Record, error) {
	var records []Record
	for r, err := range (Reader{s}).Read(hash) {
		if err != nil {
			return records, err
		}
		// Kept past the next step, which Data must survive.
		records = append(records, r)
	}
	return records, nil
}

func equal(a, b Record) bool {
	return a.Position == b.Position && bytes.Equal(a.Data, b.Data) && slices.Equal(a.Violations, b.Violations)
}

func TestRoundTrip(t *testing.T) {
	t.Parallel()
	st := openStore(t)
	name := rapid.OneOf(rapid.String(), rapid.SampledFrom([]string{"", "a\x00b", `"\`, "\u2028<&>"}))
	record := rapid.Custom(func(t *rapid.T) Record {
		violations := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) contract.Violation {
			return contract.Violation{
				Column: name.Draw(t, "column"),
				Rule:   rapid.SampledFrom([]contract.Rule{contract.Malformed, contract.Unexpected, contract.Null}).Draw(t, "rule"),
			}
		}), 1, 4).Draw(t, "violations")
		return Record{
			Position:   rapid.Int64Min(0).Draw(t, "position"),
			Data:       rapid.SliceOf(rapid.Byte()).Draw(t, "data"),
			Violations: violations,
		}
	})
	rapid.Check(t, func(rt *rapid.T) {
		// Enough to need several reads of the row buffer.
		want := rapid.SliceOfN(record, 0, 50).Draw(rt, "records")
		file, err := write(st, want)
		if err != nil {
			rt.Fatal(err)
		}
		got, err := readAll(st, file.Hash)
		if err != nil {
			rt.Fatal(err)
		}
		if file.Rows != int64(len(want)) || !slices.EqualFunc(got, want, equal) {
			rt.Fatalf("%d rows, read %+v, want %+v", file.Rows, got, want)
		}
	})
}

// many returns records that fill several pages and row groups.
func many() []Record {
	records := make([]Record, 2000)
	for i := range records {
		records[i] = Record{
			Position:   int64(i),
			Data:       []byte(strings.Repeat(string(rune('a'+i%26)), 20_000)),
			Violations: []contract.Violation{{Rule: contract.Malformed}},
		}
	}
	return records
}

func TestReadManyRowGroups(t *testing.T) {
	t.Parallel()
	st := openStore(t)
	want := many()
	file, err := write(st, want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAll(st, file.Hash)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.EqualFunc(got, want, equal) {
		t.Errorf("read %d records that differ from the %d written", len(got), len(want))
	}
}

// Not parallel, as it counts the open files of the whole process.
func TestReadBreakClosesFile(t *testing.T) {
	st := openStore(t)
	file, err := write(st, many()[:100])
	if err != nil {
		t.Fatal(err)
	}
	// A collection would close forgotten files and hide the leak.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	open := func() int {
		entries, err := os.ReadDir("/dev/fd")
		if err != nil {
			t.Skip("open files cannot be counted here:", err)
		}
		return len(entries)
	}
	before := open()
	for range 50 {
		seen := 0
		for _, err := range Read(st, file.Hash) {
			if err != nil {
				t.Fatal(err)
			}
			if seen++; seen == 3 {
				break
			}
		}
		if seen != 3 {
			t.Fatalf("%d records seen, want 3", seen)
		}
	}
	if after := open(); after > before {
		t.Errorf("%d files open after, %d before", after, before)
	}
}

func TestReadErrors(t *testing.T) {
	t.Parallel()
	st := openStore(t)
	if _, err := readAll(st, strings.Repeat("0", 64)); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown hash: %v, want store.ErrNotFound", err)
	}
	w, err := table.Create(st, []table.Column{{Name: "position", Type: table.Int64}})
	if err != nil {
		t.Fatal(err)
	}
	other, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(st, other.Hash); err == nil {
		t.Error("a data file was read as a quarantine file")
	}
}

func TestWriteNeedsViolations(t *testing.T) {
	t.Parallel()
	w, err := Create(openStore(t))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	if err := w.Write(Record{Data: []byte("{}")}); err == nil {
		t.Error("a record without violations was written")
	}
}
