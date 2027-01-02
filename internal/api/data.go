package api

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/ingest"
)

// uploadIdleTimeout is how long an upload may send nothing. A variable so that tests can
// shorten it.
var uploadIdleTimeout = 30 * time.Second

var validHash = regexp.MustCompile(`^[0-9a-f]{64}$`)

// timedBody gives every read of a request body its own deadline, so that an upload may take
// long but not stall. It remembers why reading failed.
type timedBody struct {
	body io.Reader
	conn *http.ResponseController
	err  error
}

func (b *timedBody) Read(p []byte) (int, error) {
	if err := b.deadline(time.Now().Add(uploadIdleTimeout)); err != nil {
		b.err = err
		return 0, err
	}
	n, err := b.body.Read(p)
	switch {
	case err == io.EOF:
		// A deadline that ran out later would cancel the request while the load starts.
		// If it cannot be lifted the connection is gone, and the request with it.
		b.deadline(time.Time{})
	case err != nil:
		// The deadline stays, as the server reads on to clear away what was not read, and
		// would wait for ever on a sender that has stalled.
		b.err = err
	}
	return n, err
}

func (b *timedBody) deadline(t time.Time) error {
	// Without deadlines, as in some tests, there is nothing to set.
	if err := b.conn.SetReadDeadline(t); !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

// uploadRecords loads the newline-delimited records of the body into a branch, in the background.
func (h handler) uploadRecords(w http.ResponseWriter, r *http.Request) {
	body := &timedBody{body: r.Body, conn: http.NewResponseController(w)}
	load, err := h.loader.StartUpload(r.Context(), r.PathValue("product"), r.PathValue("branch"), body)
	switch {
	case err != nil && body.err != nil:
		// Answered although the client has most likely gone, as one that only stopped
		// sending would otherwise be told that all went well.
		writeError(w, http.StatusBadRequest, "the request body broke off or stalled; nothing was loaded")
	case errors.Is(err, ingest.ErrUploadTooLarge):
		// The rest of the body is not wanted.
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
	case errors.Is(err, ingest.ErrRecordTooLong), errors.Is(err, ingest.ErrNoRecords):
		writeError(w, http.StatusBadRequest, err.Error())
	case err != nil && r.Context().Err() != nil:
		// The client has gone.
	default:
		answerLoad(w, r, load, err)
	}
}

type branchFile struct {
	Hash      string `json:"hash"`
	SizeBytes int64  `json:"size_bytes"`
	Rows      int64  `json:"rows"`
	URL       string `json:"url"`
}

// branchFiles lists the files of a branch's head. Their URLs name the commit, so that a
// reader keeps one version of the data even if the branch moves meanwhile.
func (h handler) branchFiles(w http.ResponseWriter, r *http.Request) {
	product := r.PathValue("product")
	head, err := h.catalog.BranchHistory(r.Context(), product, r.PathValue("branch"), 1)
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no product or branch with that name")
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	objects, err := h.catalog.CommitObjects(r.Context(), head[0].ID)
	if err != nil {
		internalError(w, r, err)
		return
	}
	files := []branchFile{}
	var rows int64
	for _, o := range objects {
		rows += o.RowCount
		files = append(files, branchFile{o.Hash, o.SizeBytes, o.RowCount,
			fmt.Sprintf("/v1/products/%s/commits/%d/files/%s", url.PathEscape(product), head[0].ID, o.Hash)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"commit_id": head[0].ID, "rows": rows, "files": files})
}

// commitFile sends one Parquet file of a commit, whole or in the ranges asked for.
func (h handler) commitFile(w http.ResponseWriter, r *http.Request) {
	const notFound = "no such file in that commit of the product"
	commit, err := strconv.ParseInt(r.PathValue("commit"), 10, 64)
	// Anything else is no file's name, and the database refuses some of it.
	if err != nil || !validHash.MatchString(r.PathValue("hash")) {
		writeError(w, http.StatusNotFound, notFound)
		return
	}
	object, err := h.catalog.CommitFile(r.Context(), r.PathValue("product"), commit, r.PathValue("hash"))
	if errors.Is(err, catalog.ErrNotFound) {
		writeError(w, http.StatusNotFound, notFound)
		return
	}
	if err != nil {
		internalError(w, r, err)
		return
	}
	// A file that a commit lists and the store lacks is the server's fault.
	path, err := h.files.Path(object.Hash)
	if err != nil {
		internalError(w, r, err)
		return
	}
	file, err := os.Open(path)
	if err != nil {
		internalError(w, r, err)
		return
	}
	defer file.Close()

	header := w.Header()
	header.Set("ETag", `"`+object.Hash+`"`)
	header.Set("Cache-Control", "private, max-age=31536000, immutable")
	header.Set("Content-Type", "application/vnd.apache.parquet")
	header.Set("Content-Disposition", `attachment; filename="`+object.Hash+`.parquet"`)
	header.Set("X-Content-Type-Options", "nosniff")
	http.ServeContent(w, r, "", object.CreatedAt, file)
}
