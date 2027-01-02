package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/ingest"
	"github.com/John41x/Forkline/internal/store"
)

const recordsPath = "/v1/products/shipments/branches/main/records"

func upload(ctx context.Context, l *fakeLoader, body io.Reader) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", recordsPath, body).WithContext(ctx)
	Handler(&fakeCatalog{}, l, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, req)
	return rec
}

func TestUpload(t *testing.T) {
	l := &fakeLoader{}
	rec := upload(context.Background(), l, strings.NewReader("{}\n{}\n"))
	if rec.Code != http.StatusAccepted || len(l.records) != 1 || l.records[0] != 2 {
		t.Fatalf("status = %d, body %s, records %v", rec.Code, rec.Body, l.records)
	}
}

func TestUploadErrors(t *testing.T) {
	for _, tt := range []struct {
		err                    error
		want                   int
		retryAfter, connection string
		mention                string
	}{
		{err: ingest.ErrNoRecords, want: 400, mention: "no records"},
		{err: fmt.Errorf("line 7: %w", ingest.ErrRecordTooLong), want: 400, mention: "line 7"},
		{err: ingest.ErrUploadTooLarge, want: 413, connection: "close", mention: "too large"},
		{err: catalog.ErrNotFound, want: 404},
		{err: catalog.ErrNoContract, want: 409},
		{err: ingest.ErrBusy, want: 429, retryAfter: "1"},
		{err: ingest.ErrClosed, want: 503},
		{err: errors.New("dial tcp 10.0.0.5: refused"), want: 500},
	} {
		rec := upload(context.Background(), &fakeLoader{err: tt.err}, strings.NewReader("{}\n"))
		header := rec.Header()
		if rec.Code != tt.want || header.Get("Retry-After") != tt.retryAfter || header.Get("Connection") != tt.connection ||
			!strings.Contains(rec.Body.String(), tt.mention) || strings.Contains(rec.Body.String(), "10.0.0.5") {
			t.Errorf("%v: status = %d, headers %v, body %s", tt.err, rec.Code, header, rec.Body)
		}
	}

	rec := upload(context.Background(), &fakeLoader{}, iotest.ErrReader(io.ErrUnexpectedEOF))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "broke off") {
		t.Errorf("broken body: status = %d, body %s", rec.Code, rec.Body)
	}

	log := captureLog(t)
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	rec = upload(gone, &fakeLoader{err: context.Canceled}, strings.NewReader("{}\n"))
	if rec.Body.Len() != 0 || log.Len() != 0 {
		t.Errorf("client gone: body %s, log %s", rec.Body, log)
	}
}

// uploadCatalog lets a real loader run over the fake.
type uploadCatalog struct {
	fakeCatalog
	reserve  func(context.Context) error
	started  atomic.Int64
	finished atomic.Int64
}

func (c *uploadCatalog) GetBranch(context.Context, int64, string) (catalog.Branch, error) {
	return catalog.Branch{}, nil
}

func (c *uploadCatalog) NextLoadID(ctx context.Context) (int64, error) {
	if c.reserve != nil {
		if err := c.reserve(ctx); err != nil {
			return 0, err
		}
	}
	return c.started.Add(1), nil
}

func (c *uploadCatalog) FinishLoad(_ context.Context, load catalog.Load, _ catalog.LoadFiles) (catalog.Load, error) {
	c.finished.Add(1)
	return load, nil
}

func (c *uploadCatalog) ListLoads(context.Context, int) ([]catalog.Load, error) { return nil, nil }

// serveUploads runs the API with a real loader on a real connection.
func serveUploads(t *testing.T, c *uploadCatalog, cfg ingest.Config) (*httptest.Server, string) {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg.SpoolDir = t.TempDir()
	l := ingest.NewLoader(context.Background(), c, st, cfg)
	t.Cleanup(l.Close)
	server := httptest.NewServer(Handler(c, l, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, st, nil))
	t.Cleanup(server.Close)
	return server, cfg.SpoolDir
}

func setIdleTimeout(t *testing.T, d time.Duration) {
	old := uploadIdleTimeout
	uploadIdleTimeout = d
	// Registered before the server's cleanup, so restored after the server has closed.
	t.Cleanup(func() { uploadIdleTimeout = old })
}

// A connection that breaks, or a sender that stalls, leaves no load behind.
func TestUploadBrokenConnection(t *testing.T) {
	for _, tt := range []struct {
		name, framing string
		stall         bool
	}{
		{name: "short of its length", framing: "Content-Length: 1000\r\n\r\n{}\n{}\n"},
		{name: "cut inside chunks", framing: "Transfer-Encoding: chunked\r\n\r\n6\r\n{}\n{}\n\r\n"},
		{name: "stalled", framing: "Content-Length: 1000\r\n\r\n{}\n", stall: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.stall {
				setIdleTimeout(t, 200*time.Millisecond)
			}
			c := &uploadCatalog{}
			server, spool := serveUploads(t, c, ingest.Config{})
			conn, err := net.Dial("tcp", server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(10 * time.Second))
			fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: test\r\n%s", recordsPath, tt.framing)
			if !tt.stall {
				// Only the sending side, so that the answer can still be read.
				if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusBadRequest {
				t.Errorf("status = %d, body %s", resp.StatusCode, body)
			}
			if c.started.Load() != 0 || c.finished.Load() != 0 {
				t.Errorf("%d loads started", c.started.Load())
			}
			if entries, err := os.ReadDir(spool); err != nil || len(entries) != 0 {
				t.Errorf("spool holds %d files, %v", len(entries), err)
			}
		})
	}
}

func TestUploadTooLargeOverHTTP(t *testing.T) {
	c := &uploadCatalog{}
	server, _ := serveUploads(t, c, ingest.Config{MaxUploadBytes: 100})
	resp, err := http.Post(server.URL+recordsPath, "", strings.NewReader(strings.Repeat("{}\n", 100)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge || !resp.Close || c.started.Load() != 0 {
		t.Errorf("status = %d, close %v, %d loads", resp.StatusCode, resp.Close, c.started.Load())
	}
}

// A slow upload may take longer than the idle timeout, and what follows it is not cut off.
func TestUploadSlowSender(t *testing.T) {
	const idle = 500 * time.Millisecond
	setIdleTimeout(t, idle)
	c := &uploadCatalog{reserve: func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(idle + 200*time.Millisecond):
			return nil
		}
	}}
	server, _ := serveUploads(t, c, ingest.Config{})

	body, send := io.Pipe()
	go func() {
		for range 8 {
			time.Sleep(100 * time.Millisecond)
			io.WriteString(send, "{}\n")
		}
		send.Close()
	}()
	resp, err := server.Client().Post(server.URL+recordsPath, "", body)
	if err != nil {
		t.Fatal(err)
	}
	answer, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || !strings.Contains(string(answer), "upload: 8 records") {
		t.Fatalf("status = %d, body %s", resp.StatusCode, answer)
	}

	time.Sleep(idle + 200*time.Millisecond)
	reused := false
	ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
	})
	req, err := http.NewRequestWithContext(ctx, "GET", server.URL+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || !reused {
		t.Errorf("status = %d, connection reused %v", resp.StatusCode, reused)
	}
}

// oneFile is a catalog in which commit 5 of shipments holds one file.
type oneFile struct {
	fakeCatalog
	object catalog.Object
}

func (c *oneFile) CommitFile(_ context.Context, product string, commit int64, hash string) (catalog.Object, error) {
	if product != "shipments" || commit != 5 || hash != c.object.Hash {
		return catalog.Object{}, catalog.ErrNotFound
	}
	return c.object, nil
}

func TestDownload(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	w, err := st.Create()
	if err != nil {
		t.Fatal(err)
	}
	const content = "0123456789"
	io.WriteString(w, content)
	stored, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}
	c := &oneFile{object: catalog.Object{Hash: stored.Hash, SizeBytes: stored.SizeBytes, CreatedAt: time.Now()}}
	h := Handler(c, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, st, nil)
	get := func(method, path string, headers ...string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		for i := 0; i < len(headers); i += 2 {
			req.Header.Set(headers[i], headers[i+1])
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	path := "/v1/products/shipments/commits/5/files/" + stored.Hash
	etag := `"` + stored.Hash + `"`

	rec := get("GET", path)
	if rec.Code != 200 || rec.Body.String() != content {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
	for name, want := range map[string]string{
		"ETag":                   etag,
		"Cache-Control":          "private, max-age=31536000, immutable",
		"Content-Type":           "application/vnd.apache.parquet",
		"Content-Disposition":    `attachment; filename="` + stored.Hash + `.parquet"`,
		"X-Content-Type-Options": "nosniff",
	} {
		if got := rec.Header().Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if rec := get("HEAD", path); rec.Code != 200 || rec.Body.Len() != 0 || rec.Header().Get("Content-Length") != "10" {
		t.Errorf("HEAD: status = %d, headers %v", rec.Code, rec.Header())
	}
	if rec := get("GET", path, "Range", "bytes=2-4"); rec.Code != 206 || rec.Body.String() != "234" {
		t.Errorf("range: status = %d, body %s", rec.Code, rec.Body)
	}
	if rec := get("GET", path, "If-None-Match", etag); rec.Code != 304 || rec.Body.Len() != 0 {
		t.Errorf("cached: status = %d, body %s", rec.Code, rec.Body)
	}
	for _, wrong := range []string{
		"/v1/products/crates/commits/5/files/" + stored.Hash,
		"/v1/products/shipments/commits/6/files/" + stored.Hash,
		"/v1/products/shipments/commits/five/files/" + stored.Hash,
		"/v1/products/shipments/commits/5/files/" + strings.Repeat("a", 64),
		"/v1/products/shipments/commits/5/files/%00",
	} {
		if rec := get("GET", wrong); rec.Code != 404 || strings.Contains(rec.Body.String(), content) {
			t.Errorf("%s: status = %d, body %s", wrong, rec.Code, rec.Body)
		}
	}

	// Listed by a commit but gone from the store, which is not the caller's mistake.
	captureLog(t)
	if err := os.Remove(filepath.Join(dir, "objects", stored.Hash)); err != nil {
		t.Fatal(err)
	}
	if rec := get("GET", path); rec.Code != 500 || rec.Header().Get("Cache-Control") != "" {
		t.Errorf("missing file: status = %d, headers %v", rec.Code, rec.Header())
	}
}

func TestBranchFiles(t *testing.T) {
	list := func(c *fakeCatalog, branch string) (int, string) {
		rec := httptest.NewRecorder()
		Handler(c, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec,
			httptest.NewRequest("GET", "/v1/products/shipments/branches/"+branch+"/files", nil))
		return rec.Code, rec.Body.String()
	}
	c := &fakeCatalog{heads: map[string]int64{"dev": 5}, rows: []int64{3, 4}}
	code, body := list(c, "dev")
	var got struct {
		CommitID int64        `json:"commit_id"`
		Rows     int64        `json:"rows"`
		Files    []branchFile `json:"files"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil || code != 200 {
		t.Fatalf("status = %d, body %s", code, body)
	}
	want := branchFile{Hash: "5", Rows: 4, URL: "/v1/products/shipments/commits/5/files/5"}
	if got.CommitID != 5 || got.Rows != 7 || len(got.Files) != 2 || got.Files[1] != want {
		t.Errorf("listed %s", body)
	}
	c.rows = []int64{}
	if code, body := list(c, "dev"); code != 200 || !strings.Contains(body, `"files":[]`) {
		t.Errorf("empty branch: status = %d, body %s", code, body)
	}
	if code, _ := list(c, "nope"); code != 404 {
		t.Errorf("unknown branch: status = %d", code)
	}
}

// captureLog collects what is logged until the test ends. Tests that use it cannot be parallel.
func captureLog(t *testing.T) *bytes.Buffer {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &log
}
