package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/diff"
	"github.com/John41x/Forkline/internal/ingest"
	"github.com/John41x/Forkline/internal/promote"
	"github.com/John41x/Forkline/internal/quarantine"
	"github.com/John41x/Forkline/internal/synth"
)

type fakeCatalog struct {
	err     error
	created []string
	put     []contract.Contract
	load    catalog.Load
	files   []catalog.Object
	// what SetInputs answers
	inputsErr error
	heads     map[string]int64 // by branch; the commit's files are named after its number
	rows      []int64          // if not nil, the rows of each file of a commit, otherwise one file
}

func (f *fakeCatalog) GetLoad(context.Context, int64) (catalog.Load, []catalog.Object, error) {
	return f.load, f.files, f.err
}

type fakeQuarantine struct {
	files  map[string][]quarantine.Record
	err    error // yielded after a file's records
	opened []string
}

func (f *fakeQuarantine) Read(hash string) iter.Seq2[quarantine.Record, error] {
	return func(yield func(quarantine.Record, error) bool) {
		f.opened = append(f.opened, hash)
		for _, record := range f.files[hash] {
			if !yield(record, nil) {
				return
			}
		}
		if f.err != nil {
			yield(quarantine.Record{}, f.err)
		}
	}
}

func (f *fakeCatalog) PutContract(_ context.Context, _ string, ct contract.Contract) (catalog.ContractVersion, error) {
	if f.err != nil {
		return catalog.ContractVersion{}, f.err
	}
	f.put = append(f.put, ct)
	return catalog.ContractVersion{ID: 1, Contract: ct}, nil
}

func (f *fakeCatalog) CurrentContract(context.Context, string) (catalog.ContractVersion, error) {
	return catalog.ContractVersion{ID: 1, Contract: synth.Contract()}, f.err
}

type fakeLoader struct {
	err      error
	messages []string
	records  []int // how many records each started source gave
	swapped  []catalog.ContractVersion
	running  int // loads a swap says it changed
	swapErr  error
}

func (f *fakeLoader) SwapContract(v catalog.ContractVersion) (int, error) {
	f.swapped = append(f.swapped, v)
	return f.running, f.swapErr
}

func (f *fakeLoader) Start(ctx context.Context, product, branch, message string, src ingest.Source) (catalog.Load, error) {
	if f.err != nil {
		return catalog.Load{}, f.err
	}
	n := 0
	for {
		if _, err := src.Next(ctx); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return catalog.Load{}, err
		}
		n++
	}
	f.messages = append(f.messages, message)
	f.records = append(f.records, n)
	return catalog.Load{ID: 1, Product: product, Branch: branch, Message: message, State: catalog.Running}, nil
}

func (f *fakeLoader) StartUpload(_ context.Context, product, branch string, body io.Reader) (catalog.Load, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return catalog.Load{}, err
	}
	if f.err != nil {
		return catalog.Load{}, f.err
	}
	f.records = append(f.records, strings.Count(string(data), "\n"))
	return catalog.Load{ID: 1, Product: product, Branch: branch, State: catalog.Running}, nil
}

func (f *fakeLoader) List(context.Context) ([]catalog.Load, error) {
	return []catalog.Load{}, f.err
}

func (f *fakeCatalog) Ping(context.Context) error { return f.err }

func (f *fakeCatalog) ListProducts(context.Context) ([]catalog.Product, error) {
	return []catalog.Product{}, f.err
}

func (f *fakeCatalog) CreateProduct(_ context.Context, name string) (catalog.Product, error) {
	if f.err != nil {
		return catalog.Product{}, f.err
	}
	f.created = append(f.created, name)
	return catalog.Product{Name: name}, nil
}

func (f *fakeCatalog) ForkBranch(_ context.Context, product, name, from string) (catalog.Branch, error) {
	if f.err != nil {
		return catalog.Branch{}, f.err
	}
	f.created = append(f.created, product+"/"+name+" from "+from)
	return catalog.Branch{Name: name}, nil
}

func (f *fakeCatalog) CreateEmptyBranch(_ context.Context, product, name string) (catalog.Branch, error) {
	if f.err != nil {
		return catalog.Branch{}, f.err
	}
	f.created = append(f.created, product+"/"+name)
	return catalog.Branch{Name: name}, nil
}

func (f *fakeCatalog) CommitObjects(_ context.Context, id int64) ([]catalog.Object, error) {
	if f.rows == nil {
		return []catalog.Object{{Hash: fmt.Sprint(id)}}, f.err
	}
	objects := []catalog.Object{}
	for _, rows := range f.rows {
		objects = append(objects, catalog.Object{Hash: fmt.Sprint(id), RowCount: rows})
	}
	return objects, f.err
}

func (f *fakeCatalog) CommitFile(context.Context, string, int64, string) (catalog.Object, error) {
	return catalog.Object{}, f.err
}

func (f *fakeCatalog) BranchHistory(_ context.Context, _, branch string, _ int) ([]catalog.Commit, error) {
	if f.heads != nil {
		id, ok := f.heads[branch]
		if !ok {
			return nil, catalog.ErrNotFound
		}
		return []catalog.Commit{{ID: id}}, f.err
	}
	return []catalog.Commit{}, f.err
}

const goodContract = `{"columns":[{"name":"parcel_id","type":"string"}]}`

func TestRoutes(t *testing.T) {
	down := errors.New("dial tcp 10.0.0.5: refused")
	tests := []struct {
		name, method, path, body string
		catalogErr               error
		want                     int
	}{
		{"healthy without a database", "GET", "/healthz", "", down, 204},
		{"healthz is read-only", "POST", "/healthz", "", nil, 405},
		{"ready", "GET", "/readyz", "", nil, 204},
		{"not ready without a database", "GET", "/readyz", "", down, 503},
		{"list", "GET", "/v1/products", "", nil, 200},
		{"list without a database", "GET", "/v1/products", "", down, 500},
		{"create", "POST", "/v1/products", `{"name":"shipments"}`, nil, 201},
		{"create duplicate", "POST", "/v1/products", `{"name":"shipments"}`, catalog.ErrExists, 409},
		{"create without a name", "POST", "/v1/products", `{}`, nil, 400},
		{"create with a bad name", "POST", "/v1/products", `{"name":"<b>Ship"}`, nil, 400},
		{"create with a long name", "POST", "/v1/products", `{"name":"` + strings.Repeat("a", 64) + `"}`, nil, 400},
		{"create with broken JSON", "POST", "/v1/products", `{"name":`, nil, 400},
		{"create an empty branch", "POST", "/v1/products/shipments/branches", `{"name":"dev"}`, nil, 201},
		{"create duplicate branch", "POST", "/v1/products/shipments/branches", `{"name":"dev"}`, catalog.ErrExists, 409},
		{"create branch from an unknown branch", "POST", "/v1/products/shipments/branches", `{"name":"uat","from":"nope"}`, catalog.ErrNotFound, 404},
		{"create branch with a bad name", "POST", "/v1/products/shipments/branches", `{"name":"a/b"}`, nil, 400},
		{"create branch with broken JSON", "POST", "/v1/products/shipments/branches", `{"name":`, nil, 400},
		{"create branch without a database", "POST", "/v1/products/shipments/branches", `{"name":"dev"}`, down, 500},
		{"history", "GET", "/v1/products/shipments/branches/main/commits", "", nil, 200},
		{"history of an unknown branch", "GET", "/v1/products/shipments/branches/nope/commits", "", catalog.ErrNotFound, 404},
		{"history without a database", "GET", "/v1/products/shipments/branches/main/commits", "", down, 500},
		{"contract", "GET", "/v1/products/shipments/contract", "", nil, 200},
		{"contract of an unknown product", "GET", "/v1/products/nope/contract", "", catalog.ErrNotFound, 404},
		{"contract not set yet", "GET", "/v1/products/shipments/contract", "", catalog.ErrNoContract, 404},
		{"contract without a database", "GET", "/v1/products/shipments/contract", "", down, 500},
		{"set a contract", "PUT", "/v1/products/shipments/contract", goodContract, nil, 200},
		{"set a contract on an unknown product", "PUT", "/v1/products/nope/contract", goodContract, catalog.ErrNotFound, 404},
		{"set a broken contract", "PUT", "/v1/products/shipments/contract", `{"columns":`, nil, 400},
		{"set a contract without a database", "PUT", "/v1/products/shipments/contract", goodContract, down, 500},
		{"example contract", "GET", "/v1/examples/shipment-contract", "", down, 200},
		{"start a load", "POST", "/v1/products/shipments/branches/main/loads", `{"records":3}`, nil, 202},
		{"loads", "GET", "/v1/loads", "", nil, 200},
		{"quarantine", "GET", "/v1/loads/1/quarantine", "", nil, 200},
		{"quarantine of an unknown load", "GET", "/v1/loads/9/quarantine", "", catalog.ErrNotFound, 404},
		{"quarantine of something not a number", "GET", "/v1/loads/first/quarantine", "", nil, 404},
		{"quarantine without a database", "GET", "/v1/loads/1/quarantine", "", down, 500},
		{"promotions", "GET", "/v1/products/shipments/promotions", "", nil, 200},
		{"promotions of an unknown product", "GET", "/v1/products/nope/promotions", "", catalog.ErrNotFound, 404},
		{"promotions without a database", "GET", "/v1/products/shipments/promotions", "", down, 500},
		{"console", "GET", "/", "", nil, 200},
		{"console icon", "GET", "/icon.svg", "", nil, 200},
		{"unknown path", "GET", "/nope", "", nil, 404},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeCatalog{err: tt.catalogErr}
			rec := httptest.NewRecorder()
			Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body)))
			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d", rec.Code, tt.want)
			}
			if strings.Contains(rec.Body.String(), "10.0.0.5") {
				t.Fatal("response leaks the internal error")
			}
			if (len(f.created) == 1) != (tt.want == http.StatusCreated) {
				t.Fatalf("created %v with status %d", f.created, rec.Code)
			}
		})
	}
}

// An empty "from" is a mistake in the request, not a wish for an empty branch.
func TestCreateBranchSource(t *testing.T) {
	for body, want := range map[string]string{
		`{"name":"dev"}`:              "shipments/dev",
		`{"name":"uat","from":"dev"}`: "shipments/uat from dev",
		`{"name":"uat","from":""}`:    "shipments/uat from ",
	} {
		f := &fakeCatalog{}
		rec := httptest.NewRecorder()
		Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, httptest.NewRequest("POST", "/v1/products/shipments/branches", strings.NewReader(body)))
		if len(f.created) != 1 || f.created[0] != want {
			t.Errorf("%s created %q, want %q", body, f.created, want)
		}
	}
}

func TestRejectsCrossSitePosts(t *testing.T) {
	f := &fakeCatalog{}
	req := httptest.NewRequest("POST", "/v1/products", strings.NewReader(`{"name":"shipments"}`))
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	rec := httptest.NewRecorder()
	Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || len(f.created) != 0 {
		t.Fatalf("status = %d, created = %v; want 403 and nothing created", rec.Code, f.created)
	}
}

func startLoad(l *fakeLoader, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/products/shipments/branches/main/loads", strings.NewReader(body))
	Handler(&fakeCatalog{}, l, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, req)
	return rec
}

func TestStartLoadInput(t *testing.T) {
	for body, message := range map[string]string{
		`{"records":1}`:                              "sample load: 1 records, seed 1, fault rate 0",
		`{"records":5,"seed":0,"fault_rate":1}`:      "sample load: 5 records, seed 0, fault rate 1",
		`{"records":200,"seed":7,"fault_rate":0.05}`: "sample load: 200 records, seed 7, fault rate 0.05",
		`{"records":2,"drift":"one_carrier"}`:        "sample load: 2 records, seed 1, fault rate 0, drift one_carrier",
	} {
		l := &fakeLoader{}
		if rec := startLoad(l, body); rec.Code != http.StatusAccepted {
			t.Errorf("%s: status = %d, want 202", body, rec.Code)
		} else if len(l.messages) != 1 || l.messages[0] != message {
			t.Errorf("%s: message = %q, want %q", body, l.messages, message)
		}
	}

	for _, body := range []string{
		``, `{}`, `{"records":0}`, `{"records":-1}`, `{"records":10000001}`, `{"records":1.5}`,
		`{"records":"10"}`, `{"records":1,"seed":-1}`, `{"records":1,"fault_rate":-0.1}`,
		`{"records":1,"fault_rate":1.01}`, `{"records":1,"drift":"typo"}`, `{"records":1,"pad":"` + strings.Repeat("a", maxBodyBytes) + `"}`,
	} {
		l := &fakeLoader{}
		rec := startLoad(l, body)
		if rec.Code != http.StatusBadRequest || len(l.messages) != 0 {
			t.Errorf("%.60s: status = %d, started %d; want 400 and nothing started", body, rec.Code, len(l.messages))
		}
		if !strings.Contains(rec.Body.String(), "10,000,000") {
			t.Errorf("%.60s: response %s does not say what is allowed", body, rec.Body)
		}
	}
}

func TestStartLoadSize(t *testing.T) {
	l := &fakeLoader{}
	startLoad(l, `{"records":1234}`)
	if len(l.records) != 1 || l.records[0] != 1234 {
		t.Fatalf("source gave %v records, want 1234", l.records)
	}
}

func TestStartLoadErrors(t *testing.T) {
	for _, tt := range []struct {
		err        error
		want       int
		retryAfter string
	}{
		{catalog.ErrNotFound, 404, ""},
		{catalog.ErrNoContract, 409, ""},
		{ingest.ErrBusy, 429, "1"},
		{ingest.ErrClosed, 503, ""},
		{errors.New("dial tcp 10.0.0.5: refused"), 500, ""},
	} {
		rec := startLoad(&fakeLoader{err: tt.err}, `{"records":1}`)
		if rec.Code != tt.want || rec.Header().Get("Retry-After") != tt.retryAfter {
			t.Errorf("%v: status = %d, Retry-After = %q; want %d, %q",
				tt.err, rec.Code, rec.Header().Get("Retry-After"), tt.want, tt.retryAfter)
		}
		if strings.Contains(rec.Body.String(), "10.0.0.5") {
			t.Error("response leaks the internal error")
		}
	}
}

func TestPutContractInput(t *testing.T) {
	for _, tt := range []struct{ name, body, mention string }{
		{"wrong column", `{"columns":[{"name":"parcel_id","type":"string"},{"name":"weight","type":"heavy"}]}`, `column "weight"`},
		{"over the limit", goodContract + strings.Repeat(" ", maxBodyBytes), "1 MiB"},
	} {
		f := &fakeCatalog{}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("PUT", "/v1/products/shipments/contract", strings.NewReader(tt.body))
		Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, req)

		var got struct{ Error string }
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if rec.Code != http.StatusBadRequest || len(f.put) != 0 || !strings.Contains(got.Error, tt.mention) {
			t.Errorf("%s: status = %d, stored %d, error %q; want 400, nothing stored and %q",
				tt.name, rec.Code, len(f.put), got.Error, tt.mention)
		}
	}
}

// The console offers the example as a starting point, so saving it unchanged must work.
func TestExampleContractCanBeSaved(t *testing.T) {
	f := &fakeCatalog{}
	h := Handler(f, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil)
	example := httptest.NewRecorder()
	h.ServeHTTP(example, httptest.NewRequest("GET", "/v1/examples/shipment-contract", nil))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("PUT", "/v1/products/shipments/contract", example.Body))
	if rec.Code != http.StatusOK || len(f.put) != 1 || len(contract.Diff(f.put[0], synth.Contract())) != 0 {
		t.Fatalf("status = %d, stored %v; want the generator's contract", rec.Code, f.put)
	}
}

func TestListLoadsError(t *testing.T) {
	rec := httptest.NewRecorder()
	l := &fakeLoader{err: errors.New("dial tcp 10.0.0.5: refused")}
	Handler(&fakeCatalog{}, l, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/v1/loads", nil))
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "10.0.0.5") {
		t.Fatalf("status = %d, body %s; want 500 without the cause", rec.Code, rec.Body)
	}
}

type quarantineAnswer struct {
	Quarantined int64
	Reasons     []catalog.Reason
	Records     []quarantinedRecord
}

func getQuarantine(t *testing.T, c *fakeCatalog, q *fakeQuarantine) quarantineAnswer {
	t.Helper()
	rec := httptest.NewRecorder()
	Handler(c, &fakeLoader{}, q, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/v1/loads/1/quarantine", nil))
	var got quarantineAnswer
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
	return got
}

func TestQuarantineShowsFirstRecords(t *testing.T) {
	c := &fakeCatalog{load: catalog.Load{Counts: catalog.Counts{Quarantined: 90}}}
	q := &fakeQuarantine{files: map[string][]quarantine.Record{}}
	position := int64(0)
	for _, hash := range []string{"a", "b", "c", "d"} {
		c.files = append(c.files, catalog.Object{Hash: hash})
		size := 30
		if hash == "b" {
			size = 20 // so the limit falls exactly on the end of a file
		}
		for range size {
			q.files[hash] = append(q.files[hash], quarantine.Record{Position: position, Data: []byte("{}")})
			position++
		}
	}

	got := getQuarantine(t, c, q)
	if got.Quarantined != 90 || len(got.Records) != shownRecords {
		t.Fatalf("total %d, shown %d; want 90 and %d", got.Quarantined, len(got.Records), shownRecords)
	}
	for i, record := range got.Records {
		if record.Position != int64(i) {
			t.Fatalf("record %d has position %d", i, record.Position)
		}
	}
	if !slices.Equal(q.opened, []string{"a", "b"}) {
		t.Fatalf("opened %v, want only a and b", q.opened)
	}
}

func TestQuarantineWithoutRecords(t *testing.T) {
	got := getQuarantine(t, &fakeCatalog{}, &fakeQuarantine{})
	if got.Records == nil || got.Reasons == nil {
		t.Fatalf("records %v, reasons %v; want empty lists, not null", got.Records, got.Reasons)
	}
}

func TestQuarantineText(t *testing.T) {
	full := strings.Repeat("a", shownBytes)
	for _, tt := range []struct {
		name, data, want string
		truncated        bool
	}{
		{"short", `{"a":1}`, `{"a":1}`, false},
		{"just fits", full, full, false},
		{"one too long", full + "a", full, true},
		{"cut inside a character", full[1:] + "€", full[1:], true},
		{"invalid UTF-8", "a\xffb", "a\uFFFDb", false},
		{"replacements count towards the limit", full[1:] + "\xff", full[1:], true},
	} {
		c := &fakeCatalog{files: []catalog.Object{{Hash: "a"}}}
		q := &fakeQuarantine{files: map[string][]quarantine.Record{"a": {{Data: []byte(tt.data)}}}}
		got := getQuarantine(t, c, q).Records[0]
		if got.Text != tt.want || got.Truncated != tt.truncated || !utf8.ValidString(got.Text) {
			t.Errorf("%s: %d bytes, truncated %v; want %d, %v", tt.name, len(got.Text), got.Truncated, len(tt.want), tt.truncated)
		}
	}
}

// A file that fails part way must not pass for a short list.
func TestQuarantineReadError(t *testing.T) {
	c := &fakeCatalog{files: []catalog.Object{{Hash: "a"}}}
	q := &fakeQuarantine{
		files: map[string][]quarantine.Record{"a": {{Data: []byte("{}")}}},
		err:   errors.New("open /srv/data/a: permission denied"),
	}
	rec := httptest.NewRecorder()
	Handler(c, &fakeLoader{}, q, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/v1/loads/1/quarantine", nil))
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "/srv/data") {
		t.Fatalf("status = %d, body %s; want 500 without the cause", rec.Code, rec.Body)
	}
}

func TestPutContractSwapsRunningLoads(t *testing.T) {
	put := func(l *fakeLoader) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("PUT", "/v1/products/shipments/contract", strings.NewReader(goodContract))
		Handler(&fakeCatalog{}, l, &fakeQuarantine{}, &fakeDiffer{}, &fakePromoter{}, nil, nil).ServeHTTP(rec, req)
		return rec
	}

	l := &fakeLoader{running: 2}
	rec := put(l)
	var got struct {
		ID           int64             `json:"id"`
		Contract     contract.Contract `json:"contract"`
		RunningLoads *int              `json:"running_loads"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 200 || got.ID != 1 || len(got.Contract.Columns) != 1 || got.RunningLoads == nil || *got.RunningLoads != 2 {
		t.Errorf("%d: %s", rec.Code, rec.Body)
	}
	if len(l.swapped) != 1 || l.swapped[0].ID != 1 || len(l.swapped[0].Contract.Columns) != 1 {
		t.Errorf("swapped %+v, want the stored version", l.swapped)
	}

	rec = put(&fakeLoader{swapErr: errors.New("dial tcp 10.0.0.5: refused")})
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "10.0.0.5") {
		t.Errorf("%d: %s", rec.Code, rec.Body)
	}
}

type fakeDiffer struct {
	compared [][]catalog.Object
	result   diff.Result
	drift    diff.DriftResult
	err      error
}

func (f *fakeDiffer) Drift(_ context.Context, before, after []catalog.Object) (diff.DriftResult, error) {
	f.compared = append(f.compared, before, after)
	return f.drift, f.err
}

func (f *fakeDiffer) Compare(_ context.Context, before, after []catalog.Object) (diff.Result, error) {
	f.compared = append(f.compared, before, after)
	return f.result, f.err
}

func TestCompareBranches(t *testing.T) {
	d := &fakeDiffer{result: diff.Result{RowsAdded: 7, Columns: []diff.ColumnChange{}, Removed: []diff.Row{}, Added: []diff.Row{}}}
	h := Handler(&fakeCatalog{heads: map[string]int64{"uat": 3, "dev": 5}}, &fakeLoader{}, &fakeQuarantine{}, d, &fakePromoter{}, nil, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/products/p/diff?from=uat&to=dev", nil))
	want := `{"from":{"branch":"uat","commit_id":3},"to":{"branch":"dev","commit_id":5},` +
		`"files":{"shared":0,"removed":0,"added":0},"columns":[],"rows_removed":0,"rows_added":7,"removed":[],"added":[]}`
	if got := strings.TrimSpace(rec.Body.String()); rec.Code != 200 || got != want {
		t.Fatalf("got %d %s, want %s", rec.Code, got, want)
	}
	if len(d.compared) != 2 || d.compared[0][0].Hash != "3" || d.compared[1][0].Hash != "5" {
		t.Fatalf("compared %v, want the files of commit 3 and then those of 5", d.compared)
	}
}

func TestCheckDrift(t *testing.T) {
	d := &fakeDiffer{drift: diff.DriftResult{RowsBefore: 9, RowsNew: 7, Columns: []diff.ColumnDrift{}, Unmatched: []diff.UnmatchedType{}}}
	h := Handler(&fakeCatalog{heads: map[string]int64{"uat": 3, "dev": 5}}, &fakeLoader{}, &fakeQuarantine{}, d, &fakePromoter{}, nil, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/products/p/drift?from=uat&to=dev", nil))
	want := `{"from":{"branch":"uat","commit_id":3},"to":{"branch":"dev","commit_id":5},` +
		`"rows_before":9,"rows_new":7,"columns":[],"unmatched":[]}`
	if got := strings.TrimSpace(rec.Body.String()); rec.Code != 200 || got != want {
		t.Fatalf("got %d %s, want %s", rec.Code, got, want)
	}
	if len(d.compared) != 2 || d.compared[0][0].Hash != "3" || d.compared[1][0].Hash != "5" {
		t.Fatalf("compared %v, want the files of commit 3 and then those of 5", d.compared)
	}
}

func TestCompareBranchesErrors(t *testing.T) {
	secret := errors.New("open /secret/path")
	for _, tt := range []struct {
		name, query string
		err         error
		want        int
	}{
		{"no from", "to=dev", nil, 400},
		{"no to", "from=dev", nil, 400},
		{"unknown from", "from=x&to=dev", nil, 404},
		{"unknown to", "from=dev&to=x", nil, 404},
		{"comparison fails", "from=dev&to=dev", secret, 500},
	} {
		for _, route := range []string{"diff", "drift"} {
			t.Run(route+": "+tt.name, func(t *testing.T) {
				d := &fakeDiffer{err: tt.err}
				h := Handler(&fakeCatalog{heads: map[string]int64{"dev": 5}}, &fakeLoader{}, &fakeQuarantine{}, d, &fakePromoter{}, nil, nil)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/products/p/"+route+"?"+tt.query, nil))
				if rec.Code != tt.want || strings.Contains(rec.Body.String(), "secret") {
					t.Fatalf("got %d %s, want %d without the cause", rec.Code, rec.Body, tt.want)
				}
				if tt.want == 404 && !strings.Contains(rec.Body.String(), `\"x\"`) {
					t.Errorf("%s does not name the missing branch", rec.Body)
				}
			})
		}
	}
}

func (f *fakeCatalog) ListPromotions(context.Context, string, int) ([]catalog.Promotion, error) {
	return []catalog.Promotion{}, f.err
}

type fakePromoter struct {
	err   error
	calls []string
}

func (f *fakePromoter) Plan(_ context.Context, product, source string) (promote.Plan, error) {
	f.calls = append(f.calls, fmt.Sprint("plan ", product, " ", source))
	return promote.Plan{Source: source}, f.err
}

func (f *fakePromoter) Promote(_ context.Context, product, source string, sourceCommit, targetCommit int64, reason string) (catalog.Promotion, error) {
	f.calls = append(f.calls, fmt.Sprintf("promote %s %s %d over %d: %q", product, source, sourceCommit, targetCommit, reason))
	return catalog.Promotion{ID: 1, Source: source}, f.err
}

func promotion(p *fakePromoter, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	Handler(&fakeCatalog{}, &fakeLoader{}, &fakeQuarantine{}, &fakeDiffer{}, p, nil, nil).ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func TestPromotionInput(t *testing.T) {
	p := &fakePromoter{}
	if rec := promotion(p, "GET", "/v1/products/parcels/promotion-plan?source=dev", ""); rec.Code != 200 {
		t.Errorf("plan: status = %d", rec.Code)
	}
	if rec := promotion(p, "POST", "/v1/products/parcels/promotions", `{"source":"uat","source_commit":7,"target_commit":3,"reason":" new carrier \n"}`); rec.Code != 201 {
		t.Errorf("promote: status = %d", rec.Code)
	}
	if want := []string{"plan parcels dev", `promote parcels uat 7 over 3: "new carrier"`}; !slices.Equal(p.calls, want) {
		t.Errorf("calls %q, want %q", p.calls, want)
	}

	// 500 characters are allowed, however many bytes they take.
	body := func(reason string) string {
		return `{"source":"dev","source_commit":7,"target_commit":3,"reason":"` + reason + `"}`
	}
	if rec := promotion(&fakePromoter{}, "POST", "/v1/products/p/promotions", body(strings.Repeat("é", 500))); rec.Code != 201 {
		t.Errorf("500 characters: status = %d, want 201", rec.Code)
	}
	for _, bad := range []string{
		``, `{}`, `{"source":"dev"}`, `{"source_commit":7,"target_commit":3}`, `{"source":"dev","source_commit":"7","target_commit":3}`,
		body(strings.Repeat("a", 501)), body(`a\u0000b`),
	} {
		p := &fakePromoter{}
		if rec := promotion(p, "POST", "/v1/products/p/promotions", bad); rec.Code != 400 || len(p.calls) != 0 {
			t.Errorf("%.60s: status = %d with calls %v, want 400 and none", bad, rec.Code, p.calls)
		}
	}
}

func TestPromotionErrors(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want int
		text string
	}{
		{fmt.Errorf("x: %w", promote.ErrStage), 400, "dev to uat to prod"},
		{fmt.Errorf("x: %w", catalog.ErrNotFound), 404, "branches"},
		{promote.ErrStale, 409, "check again"},
		{&promote.BlockedError{Failed: []string{"breaches", "drift"}}, 409, "breaches, drift; give a reason"},
		{&promote.BlockedError{Failed: []string{"history"}, Required: true}, 409, `history"`},
		{errors.New("dial tcp 10.0.0.5: refused"), 500, "internal error"},
	} {
		for method, path := range map[string]string{"GET": "promotion-plan?source=dev", "POST": "promotions"} {
			rec := promotion(&fakePromoter{err: tt.err}, method, "/v1/products/p/"+path, `{"source":"dev","source_commit":7,"target_commit":3}`)
			if rec.Code != tt.want || !strings.Contains(rec.Body.String(), tt.text) || strings.Contains(rec.Body.String(), "10.0.0.5") {
				t.Errorf("%s with %v: %d %s", method, tt.err, rec.Code, rec.Body)
			}
		}
	}
}
