package ingest

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/quarantine"
)

// records read back from a source until its end.
func drain(t *testing.T, src Source) []string {
	t.Helper()
	var kept [][]byte
	for {
		record, err := src.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		kept = append(kept, record)
	}
	// Turned into strings only now, as the caller may keep every record.
	var got []string
	for _, record := range kept {
		got = append(got, string(record))
	}
	return got
}

func TestSpool(t *testing.T) {
	t.Parallel()
	const maxRecord = 8
	long := strings.Repeat("x", maxRecord)
	for _, test := range []struct {
		name, body string
		maxBytes   int64
		want       []string
		err        error
		mention    string
	}{
		{name: "lines", body: "a\nb\n", want: []string{"a", "b"}},
		{name: "blank lines", body: "\n a\n\n \t\r\nb\n\n", want: []string{" a", "b"}},
		{name: "other white space is a record", body: "\f\n", want: []string{"\f"}},
		{name: "CRLF", body: "a\r\nb\r\n", want: []string{"a", "b"}},
		{name: "no last newline", body: "a\nb", want: []string{"a", "b"}},
		{name: "only blanks", body: "\n \r\n\t", err: ErrNoRecords},
		{name: "empty", body: "", err: ErrNoRecords},
		{name: "longest line", body: long + "\n" + long + "\r\n" + long, want: []string{long, long, long}},
		{name: "one over", body: "a\n\n" + long + "x\n", err: ErrRecordTooLong, mention: "line 3:"},
		{name: "one over, no newline", body: "a\n" + long + "x", err: ErrRecordTooLong, mention: "line 2:"},
		{name: "far over", body: "a\n" + strings.Repeat("x", 100) + "\n", err: ErrRecordTooLong, mention: "line 2:"},
		{name: "largest body", body: "ab\ncd\n", maxBytes: 6, want: []string{"ab", "cd"}},
		{name: "body one over", body: "ab\ncd\ne", maxBytes: 6, err: ErrUploadTooLarge},
		{name: "blank body one over", body: "\n\n\n", maxBytes: 2, err: ErrUploadTooLarge},
	} {
		maxBytes := test.maxBytes
		if maxBytes == 0 {
			maxBytes = 1000
		}
		// The directory is not there yet.
		dir := filepath.Join(t.TempDir(), "tmp")
		src, n, err := spool(dir, strings.NewReader(test.body), maxBytes, maxRecord)
		if !errors.Is(err, test.err) || (test.mention != "" && !strings.Contains(err.Error(), test.mention)) {
			t.Errorf("%s: error %v, want %v %s", test.name, err, test.err, test.mention)
			continue
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("%s: %d files left in the spool directory, %v", test.name, len(entries), err)
		}
		if src == nil {
			continue
		}
		if got := drain(t, src); !slices.Equal(got, test.want) || n != int64(len(test.want)) {
			t.Errorf("%s: %d records %q, want %q", test.name, n, got, test.want)
		}
		if err := src.Close(); err != nil {
			t.Errorf("%s: close: %v", test.name, err)
		}
	}
}

// A body that breaks off must start no load, whatever had arrived of it.
func TestStartUploadBrokenBody(t *testing.T) {
	t.Parallel()
	for _, sent := range []string{"", "{}\n", "{}\n{\"half", strings.Repeat("{}\n", 30_000)} {
		c := &fakeCatalog{}
		l, dir := newLoader(t, c)
		l.cfg.SpoolDir = filepath.Join(dir, "tmp")
		body := io.MultiReader(strings.NewReader(sent), iotest.ErrReader(io.ErrUnexpectedEOF))
		_, err := l.StartUpload(context.Background(), "parcels", "main", body)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("after %d bytes: error %v", len(sent), err)
		}
		if len(list(t, l)) != 0 || c.lastID != 0 {
			t.Errorf("after %d bytes: a load was started", len(sent))
		}
		checkNoTemp(t, dir)
	}
}

type countingReader struct{ reads atomic.Int64 }

func (r *countingReader) Read([]byte) (int, error) {
	r.reads.Add(1)
	return 0, io.EOF
}

func TestStartUploadChecksFirst(t *testing.T) {
	t.Parallel()
	l, _ := newLoader(t, &fakeCatalog{})
	for _, test := range []struct {
		product, branch string
		want            error
	}{
		{"nothing", "main", catalog.ErrNotFound},
		{"bare", "main", catalog.ErrNoContract},
		{"parcels", "nothing", catalog.ErrNotFound},
	} {
		body := &countingReader{}
		_, err := l.StartUpload(context.Background(), test.product, test.branch, body)
		if !errors.Is(err, test.want) || body.reads.Load() != 0 {
			t.Errorf("%s/%s: %v after %d reads, want %v and none", test.product, test.branch, err, body.reads.Load(), test.want)
		}
	}
}

// An upload gives the same files as the same records from any other source.
func TestStartUploadMatchesRun(t *testing.T) {
	t.Parallel()
	all, _ := generate(t, 1, 0.2, 95)
	// Places among the records, of which blank lines are not one.
	bad := []int{0, 37, 94}
	for _, i := range bad {
		all[i] = []byte("not JSON " + strconv.Itoa(i))
	}
	var body strings.Builder
	for i, record := range all {
		if i%10 == 0 {
			body.WriteString("\n")
		}
		body.Write(record)
		body.WriteString("\r\n")
	}

	c := &fakeCatalog{}
	l, dir := newLoader(t, c)
	l.cfg.SpoolDir = filepath.Join(dir, "tmp")
	load, err := l.StartUpload(context.Background(), "parcels", "main", strings.NewReader(body.String()))
	if err != nil {
		t.Fatal(err)
	}
	if load.Message != "upload: 95 records" {
		t.Errorf("message %q", load.Message)
	}
	done := wait(t, l, load.ID)
	if done.State != catalog.Succeeded || done.Read != 95 {
		t.Fatalf("ended as %+v", done)
	}
	checkNoTemp(t, dir)

	version, err := c.CurrentContract(context.Background(), "parcels")
	if err != nil {
		t.Fatal(err)
	}
	ct, err := NewContract(version)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := openStore(t)
	direct, err := Run(context.Background(), &sliceSource{records: all}, func() *Contract { return ct }, st, l.cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	stored := c.calls()[0].files
	if !slices.Equal(stored.Valid, objects(direct.Files)) || !slices.Equal(stored.Quarantined, objects(direct.Quarantined)) {
		t.Errorf("upload stored %+v, a run %+v and %+v", stored, direct.Files, direct.Quarantined)
	}

	found := map[int64]string{}
	for _, file := range stored.Quarantined {
		for record, err := range quarantine.Read(l.store, file.Hash) {
			if err != nil {
				t.Fatal(err)
			}
			found[record.Position] = string(record.Data)
		}
	}
	for _, i := range bad {
		if found[int64(i)] != string(all[i]) {
			t.Errorf("record %d is quarantined as %q", i, found[int64(i)])
		}
	}
}

// closingSource notes that it was closed.
type closingSource struct {
	gatedSource
	closed atomic.Int64
}

func (s *closingSource) Close() error {
	s.closed.Add(1)
	return nil
}

func TestLoaderClosesSource(t *testing.T) {
	captureLog(t)
	l, _ := newLoader(t, &fakeCatalog{})
	all, _ := generate(t, 1, 0, 5)
	succeeds := &closingSource{gatedSource: gatedSource{records: all}}
	fails := &closingSource{gatedSource: gatedSource{err: errors.New("unreadable")}}
	for _, src := range []*closingSource{succeeds, fails} {
		wait(t, l, start(t, l, src).ID)
		if n := src.closed.Load(); n != 1 {
			t.Errorf("closed %d times", n)
		}
	}

	var held []*closingSource
	for range maxRunning {
		src := &closingSource{gatedSource: gatedSource{gate: make(chan struct{})}}
		start(t, l, src)
		held = append(held, src)
	}
	// Start leaves a refused source to its caller, and an upload has no caller that has it.
	kept := &closingSource{}
	if _, err := l.Start(context.Background(), "parcels", "main", "m", kept); !errors.Is(err, ErrBusy) || kept.closed.Load() != 0 {
		t.Errorf("Start: %v, closed %d times", err, kept.closed.Load())
	}
	refused := &closingSource{}
	if _, err := l.startOwned(context.Background(), "parcels", "main", "m", refused); !errors.Is(err, ErrBusy) || refused.closed.Load() != 1 {
		t.Errorf("startOwned: %v, closed %d times", err, refused.closed.Load())
	}
	if _, err := l.StartUpload(context.Background(), "parcels", "main", strings.NewReader("{}\n")); !errors.Is(err, ErrBusy) {
		t.Errorf("StartUpload: %v, want ErrBusy", err)
	}

	l.Close() // cancels the loads that are held
	for _, src := range held {
		if n := src.closed.Load(); n != 1 {
			t.Errorf("a cancelled load closed its source %d times", n)
		}
	}
}
