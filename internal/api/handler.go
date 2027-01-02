package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/John41x/Forkline/internal/blame"
	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/contract"
	"github.com/John41x/Forkline/internal/diff"
	"github.com/John41x/Forkline/internal/ingest"
	"github.com/John41x/Forkline/internal/lineage"
	"github.com/John41x/Forkline/internal/promote"
	"github.com/John41x/Forkline/internal/quarantine"
	"github.com/John41x/Forkline/internal/synth"
	"github.com/John41x/Forkline/internal/ui"
)

const (
	maxBodyBytes = 1 << 20
	historyLimit = 50
	nameRule     = "name must be 1-63 lowercase letters, digits, hyphens or underscores, starting with a letter or digit"
	maxRecords   = 10_000_000
	maxReason    = 500 // characters
	promoteRule  = "request body must be a JSON object with source (dev or uat), source_commit and target_commit " +
		"(from the plan), and optionally reason (at most 500 characters)"
	shownRecords = 50    // quarantined records in one answer
	shownBytes   = 2_000 // of each record's text
	loadRule     = "request body must be a JSON object with records (a whole number from 1 to 10,000,000), " +
		"and optionally seed (a whole number, 0 or more), fault_rate (a number from 0 to 1) and drift " +
		"(weight_converted_twice, delivery_dates_lost or one_carrier)"
)

var validName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// Catalog is the metadata storage the API needs.
type Catalog interface {
	Ping(ctx context.Context) error
	CreateProduct(ctx context.Context, name string) (catalog.Product, error)
	ListProducts(ctx context.Context) ([]catalog.Product, error)
	ForkBranch(ctx context.Context, product, name, from string) (catalog.Branch, error)
	CreateEmptyBranch(ctx context.Context, product, name string) (catalog.Branch, error)
	BranchHistory(ctx context.Context, product, branch string, limit int) ([]catalog.Commit, error)
	CommitObjects(ctx context.Context, commitID int64) ([]catalog.Object, error)
	PutContract(ctx context.Context, product string, ct contract.Contract) (catalog.ContractVersion, error)
	CurrentContract(ctx context.Context, product string) (catalog.ContractVersion, error)
	GetLoad(ctx context.Context, id int64) (catalog.Load, []catalog.Object, error)
	ListPromotions(ctx context.Context, product string, limit int) ([]catalog.Promotion, error)
	CommitFile(ctx context.Context, product string, commitID int64, hash string) (catalog.Object, error)
	SetInputs(ctx context.Context, product string, inputs []lineage.Input) error
	Lineage(ctx context.Context) (map[string][]lineage.Input, error)
	Deploy(ctx context.Context, product, branch, version string, columns []string) (catalog.Deployment, error)
	ListDeployments(ctx context.Context, product string, limit int) ([]catalog.Deployment, error)
	Verdict(ctx context.Context, loadID int64) ([]byte, error)
}

// Files finds the stored files.
type Files interface {
	Path(hash string) (string, error)
}

// Loader runs the loads the API starts.
type Loader interface {
	Start(ctx context.Context, product, branch, message string, src ingest.Source) (catalog.Load, error)
	StartUpload(ctx context.Context, product, branch string, body io.Reader) (catalog.Load, error)
	List(ctx context.Context) ([]catalog.Load, error)
	SwapContract(v catalog.ContractVersion) (int, error)
}

// Quarantine reads the files that hold the records which broke their contract.
type Quarantine interface {
	Read(hash string) iter.Seq2[quarantine.Record, error]
}

// Differ compares the rows of two versions of a product.
type Differ interface {
	Compare(ctx context.Context, before, after []catalog.Object) (diff.Result, error)
	Drift(ctx context.Context, before, after []catalog.Object) (diff.DriftResult, error)
}

// Promoter moves data from one stage to the next.
type Promoter interface {
	Plan(ctx context.Context, product, source string) (promote.Plan, error)
	Promote(ctx context.Context, product, source string, sourceCommit, targetCommit int64, reason string) (catalog.Promotion, error)
}

// Tracer finds what caused a breach.
type Tracer interface {
	Trace(ctx context.Context, loadID int64) (blame.Verdict, error)
}

type handler struct {
	catalog    Catalog
	loader     Loader
	quarantine Quarantine
	differ     Differ
	promoter   Promoter
	files      Files
	tracer     Tracer
}

// Handler returns the control plane's routes and web console.
func Handler(c Catalog, l Loader, q Quarantine, d Differ, p Promoter, files Files, t Tracer) http.Handler {
	h := handler{catalog: c, loader: l, quarantine: q, differ: d, promoter: p, files: files, tracer: t}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", h.ready)
	mux.HandleFunc("GET /v1/products", h.listProducts)
	mux.HandleFunc("POST /v1/products", h.createProduct)
	mux.HandleFunc("POST /v1/products/{product}/branches", h.createBranch)
	mux.HandleFunc("GET /v1/products/{product}/branches/{branch}/commits", h.branchHistory)
	mux.HandleFunc("PUT /v1/products/{product}/inputs", h.putInputs)
	mux.HandleFunc("GET /v1/lineage", h.listLineage)
	mux.HandleFunc("GET /v1/products/{product}/deployments", h.listDeployments)
	mux.HandleFunc("POST /v1/products/{product}/deployments", h.deploy)
	mux.HandleFunc("GET /v1/loads/{id}/blame", h.verdict)
	mux.HandleFunc("POST /v1/loads/{id}/blame", h.trace)
	mux.HandleFunc("GET /v1/products/{product}/diff", h.compareBranches)
	mux.HandleFunc("GET /v1/products/{product}/drift", h.checkDrift)
	mux.HandleFunc("GET /v1/products/{product}/promotion-plan", h.planPromotion)
	mux.HandleFunc("GET /v1/products/{product}/promotions", h.listPromotions)
	mux.HandleFunc("POST /v1/products/{product}/promotions", h.promote)
	mux.HandleFunc("GET /v1/products/{product}/contract", h.currentContract)
	mux.HandleFunc("PUT /v1/products/{product}/contract", h.putContract)
	mux.HandleFunc("GET /v1/examples/shipment-contract", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, synth.Contract())
	})
	mux.HandleFunc("POST /v1/products/{product}/branches/{branch}/loads", h.startLoad)
	mux.HandleFunc("POST /v1/products/{product}/branches/{branch}/records", h.uploadRecords)
	mux.HandleFunc("GET /v1/products/{product}/branches/{branch}/files", h.branchFiles)
	mux.HandleFunc("GET /v1/products/{product}/commits/{commit}/files/{hash}", h.commitFile)
	mux.HandleFunc("GET /v1/loads", h.listLoads)
	mux.HandleFunc("GET /v1/loads/{id}/quarantine", h.quarantinedRecords)
	mux.Handle("GET /", ui.Handler())

	// Stops other websites from posting to a locally running server.
	return http.NewCrossOriginProtection().Handler(mux)
}

// ready reports whether the server can do useful work; healthz only reports
// that the process is running.
func (h handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.catalog.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database is unreachable")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h handler) listProducts(w http.ResponseWriter, r *http.Request) {
	products, err := h.catalog.ListProducts(r.Context())
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"products": products})
}

func (h handler) createProduct(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object with a name")
		return
	}
	if !validName.MatchString(body.Name) {
		writeError(w, http.StatusBadRequest, nameRule)
		return
	}
	product, err := h.catalog.CreateProduct(r.Context(), body.Name)
	if errors.Is(err, catalog.ErrExists) {
		writeError(w, http.StatusConflict, "a product with that name already exists")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, product)
}

// createBranch starts a branch at the head of the branch named in "from", or empty without it.
func (h handler) createBranch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string  `json:"name"`
		From *string `json:"from"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object with a name and an optional from")
		return
	}
	if !validName.MatchString(body.Name) {
		writeError(w, http.StatusBadRequest, nameRule)
		return
	}

	var branch catalog.Branch
	var err error
	if body.From == nil {
		branch, err = h.catalog.CreateEmptyBranch(r.Context(), r.PathValue("product"), body.Name)
	} else {
		branch, err = h.catalog.ForkBranch(r.Context(), r.PathValue("product"), body.Name, *body.From)
	}
	switch {
	case errors.Is(err, catalog.ErrExists):
		writeError(w, http.StatusConflict, "a branch with that name already exists")
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, "no product or source branch with that name")
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusCreated, branch)
	}
}

func (h handler) branchHistory(w http.ResponseWriter, r *http.Request) {
	commits, err := h.catalog.BranchHistory(r.Context(), r.PathValue("product"), r.PathValue("branch"), historyLimit)
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no product or branch with that name")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"commits": commits})
}

type comparedBranch struct {
	Branch   string `json:"branch"`
	CommitID int64  `json:"commit_id"`
}

// twoBranches reads the files of the branches named in "from" and "to". If it returns false,
// it has already answered the request.
func (h handler) twoBranches(w http.ResponseWriter, r *http.Request) (branches [2]comparedBranch, files [2][]catalog.Object, ok bool) {
	names := []string{r.URL.Query().Get("from"), r.URL.Query().Get("to")}
	if names[0] == "" || names[1] == "" {
		writeError(w, http.StatusBadRequest, "from and to must each name a branch")
		return branches, files, false
	}
	for i, name := range names {
		head, err := h.catalog.BranchHistory(r.Context(), r.PathValue("product"), name, 1)
		if errors.Is(err, catalog.ErrNotFound) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("no product with that name, or it has no branch %q", name))
			return branches, files, false
		}
		if err == nil {
			branches[i] = comparedBranch{name, head[0].ID}
			// A commit never changes, so it does not matter if the branch moves from here on.
			files[i], err = h.catalog.CommitObjects(r.Context(), head[0].ID)
		}
		if err != nil {
			internalError(w, r, err)
			return branches, files, false
		}
	}
	return branches, files, true
}

// compareBranches says how the rows of the branch "to" differ from those of the branch "from".
func (h handler) compareBranches(w http.ResponseWriter, r *http.Request) {
	branches, files, ok := h.twoBranches(w, r)
	if !ok {
		return
	}
	result, err := h.differ.Compare(r.Context(), files[0], files[1])
	if r.Context().Err() != nil {
		return // The client has gone, which also stops the comparison.
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		From comparedBranch `json:"from"`
		To   comparedBranch `json:"to"`
		diff.Result
	}{branches[0], branches[1], result})
}

// checkDrift says whether the data that the branch "to" adds looks like that of the branch "from".
func (h handler) checkDrift(w http.ResponseWriter, r *http.Request) {
	branches, files, ok := h.twoBranches(w, r)
	if !ok {
		return
	}
	result, err := h.differ.Drift(r.Context(), files[0], files[1])
	if r.Context().Err() != nil {
		return // The client has gone, which also stops the check.
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		From comparedBranch `json:"from"`
		To   comparedBranch `json:"to"`
		diff.DriftResult
	}{branches[0], branches[1], result})
}

// planPromotion says what promoting the branch "source" would do, and what speaks against it.
func (h handler) planPromotion(w http.ResponseWriter, r *http.Request) {
	plan, err := h.promoter.Plan(r.Context(), r.PathValue("product"), r.URL.Query().Get("source"))
	if err != nil {
		promotionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (h handler) promote(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Source       string `json:"source"`
		SourceCommit int64  `json:"source_commit"`
		TargetCommit int64  `json:"target_commit"`
		Reason       string `json:"reason"`
	}
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body)
	reason := strings.TrimSpace(body.Reason)
	// Postgres text cannot hold U+0000.
	if err != nil || body.Source == "" || body.SourceCommit < 1 || body.TargetCommit < 1 ||
		utf8.RuneCountInString(reason) > maxReason || strings.Contains(reason, "\x00") {
		writeError(w, http.StatusBadRequest, promoteRule)
		return
	}
	done, err := h.promoter.Promote(r.Context(), r.PathValue("product"), body.Source, body.SourceCommit, body.TargetCommit, reason)
	if err != nil {
		promotionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, done)
}

func promotionError(w http.ResponseWriter, r *http.Request, err error) {
	var blocked *promote.BlockedError
	switch {
	case r.Context().Err() != nil:
		// The client has gone, which also stops the checks.
	case errors.Is(err, promote.ErrStage):
		writeError(w, http.StatusBadRequest, "source must be dev or uat; data goes from dev to uat to prod")
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, "no product with that name, or it lacks one of the two branches")
	case errors.Is(err, promote.ErrStale):
		writeError(w, http.StatusConflict, "a branch has moved since this was checked; check again")
	case errors.As(err, &blocked):
		message := blocked.Error()
		if !blocked.Required {
			message += "; give a reason to promote anyway"
		}
		writeError(w, http.StatusConflict, message)
	default:
		internalError(w, r, err)
	}
}

func (h handler) listPromotions(w http.ResponseWriter, r *http.Request) {
	promotions, err := h.catalog.ListPromotions(r.Context(), r.PathValue("product"), historyLimit)
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no product with that name")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"promotions": promotions})
}

func (h handler) currentContract(w http.ResponseWriter, r *http.Request) {
	version, err := h.catalog.CurrentContract(r.Context(), r.PathValue("product"))
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, "no product with that name")
	case errors.Is(err, catalog.ErrNoContract):
		writeError(w, http.StatusNotFound, "this product has no contract yet")
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusOK, version)
	}
}

func (h handler) putContract(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		writeError(w, http.StatusBadRequest, "could not read the request body; a contract must be at most 1 MiB")
		return
	}
	ct, err := contract.Parse(data)
	if err != nil {
		// Shown as it is: it describes only what the caller sent, and says which column is wrong.
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	version, err := h.catalog.PutContract(r.Context(), r.PathValue("product"), ct)
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no product with that name")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	// Also when nothing changed, so that saving again repairs a swap that was missed.
	running, err := h.loader.SwapContract(version)
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		catalog.ContractVersion
		RunningLoads int `json:"running_loads"`
	}{version, running})
}

// startLoad loads generated sample shipments into a branch, in the background.
func (h handler) startLoad(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Records   int64       `json:"records"`
		Seed      *uint64     `json:"seed"`
		FaultRate float64     `json:"fault_rate"`
		Drift     synth.Drift `json:"drift"`
	}
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body)
	if err != nil || body.Records < 1 || body.Records > maxRecords || body.FaultRate < 0 || body.FaultRate > 1 {
		writeError(w, http.StatusBadRequest, loadRule)
		return
	}
	seed := uint64(1)
	if body.Seed != nil {
		seed = *body.Seed
	}
	src, err := synth.NewSource(synth.Config{Seed: seed, FaultRate: body.FaultRate, Drift: body.Drift}, body.Records)
	if err != nil {
		// Only an unknown drift is left to be wrong.
		writeError(w, http.StatusBadRequest, loadRule)
		return
	}
	message := fmt.Sprintf("sample load: %d records, seed %d, fault rate %s",
		body.Records, seed, strconv.FormatFloat(body.FaultRate, 'f', -1, 64))
	if body.Drift != "" {
		message += ", drift " + string(body.Drift)
	}

	load, err := h.loader.Start(r.Context(), r.PathValue("product"), r.PathValue("branch"), message, src)
	answerLoad(w, r, load, err)
}

// answerLoad answers a request to start a load.
func answerLoad(w http.ResponseWriter, r *http.Request, load catalog.Load, err error) {
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, "no product or branch with that name")
	case errors.Is(err, catalog.ErrNoContract):
		writeError(w, http.StatusConflict, "this product has no contract yet; set one first")
	case errors.Is(err, ingest.ErrBusy):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "too many loads are running; try again shortly")
	case errors.Is(err, ingest.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, "the server is shutting down")
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusAccepted, load)
	}
}

func (h handler) listLoads(w http.ResponseWriter, r *http.Request) {
	loads, err := h.loader.List(r.Context())
	if err != nil {
		internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"loads": loads})
}

type quarantinedRecord struct {
	Position   int64                `json:"position"`
	Text       string               `json:"text"`
	Truncated  bool                 `json:"truncated"`
	Violations []contract.Violation `json:"violations"`
}

// quarantinedRecords shows why a load's records were rejected, with the first few of them.
func (h handler) quarantinedRecords(w http.ResponseWriter, r *http.Request) {
	const notFound = "no finished load with that number"
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusNotFound, notFound)
		return
	}
	load, files, err := h.catalog.GetLoad(r.Context(), id)
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, notFound)
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	records, err := h.firstRecords(files)
	if err != nil {
		internalError(w, r, err)
		return
	}
	reasons := load.Reasons
	if reasons == nil {
		reasons = []catalog.Reason{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"quarantined": load.Quarantined, "reasons": reasons, "records": records})
}

// firstRecords reads the files in order, and opens no more of them than it needs.
func (h handler) firstRecords(files []catalog.Object) ([]quarantinedRecord, error) {
	records := []quarantinedRecord{}
	for _, file := range files {
		if len(records) == shownRecords {
			break
		}
		for record, err := range h.quarantine.Read(file.Hash) {
			if err != nil {
				return nil, fmt.Errorf("read quarantine file %s: %w", file.Hash, err)
			}
			text, truncated := shownText(record.Data)
			records = append(records, quarantinedRecord{record.Position, text, truncated, record.Violations})
			if len(records) == shownRecords {
				break
			}
		}
	}
	return records, nil
}

// shownText makes a record safe to put in JSON, and short enough to send.
func shownText(data []byte) (string, bool) {
	text := strings.ToValidUTF8(string(data), string(utf8.RuneError))
	if len(text) <= shownBytes {
		return text, false
	}
	end := shownBytes
	for !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end], true
}

// internalError logs the cause and keeps it out of the response.
func internalError(w http.ResponseWriter, r *http.Request, err error) {
	slog.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("write response", "err", err)
	}
}
