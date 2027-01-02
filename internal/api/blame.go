package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/John41x/Forkline/internal/catalog"
)

const noBreach = "no finished load with that number that had a breach"

// trace works out what caused the breach of a load, and keeps the answer.
func (h handler) trace(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusNotFound, noBreach)
		return
	}
	verdict, err := h.tracer.Trace(r.Context(), id)
	switch {
	case err != nil && r.Context().Err() != nil:
		// The client has gone, which also stops the search.
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, noBreach)
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusOK, verdict)
	}
}

// verdict returns the answer that trace kept.
func (h handler) verdict(w http.ResponseWriter, r *http.Request) {
	const none = "nobody has looked for the cause of that load yet"
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusNotFound, none)
		return
	}
	body, err := h.catalog.Verdict(r.Context(), id)
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		writeError(w, http.StatusNotFound, none)
	case err != nil:
		internalError(w, r, err)
	default:
		writeJSON(w, http.StatusOK, json.RawMessage(body))
	}
}
