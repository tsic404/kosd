package instance

import (
	"encoding/json"
	"net/http"

	"github.com/tsic404/kosd/pkg/controlplane"
)

// API is the HTTP surface of the per-instance reads (C-120, C-122, C-123). It
// expects the identity middleware in front of it: every request carries a
// resolved session, and the session is what the visibility rules judge.
type API struct {
	service *Service
}

// NewAPI builds the HTTP surface.
func NewAPI(service *Service) *API {
	return &API{service: service}
}

// Handler serves the instance routes. The history route is read-only: no route
// replays a record into an operation (C-123).
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/rollback-preflight", a.rollbackPreflight)
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/uninstall-preflight", a.uninstallPreflight)
	mux.HandleFunc("GET /api/v1/instances/{namespace}/{name}/changes", a.changes)
	return mux
}

// rollbackPreflight reports the previous successful version a rollback would
// return to and the difference it would write (C-120).
func (a *API) rollbackPreflight(w http.ResponseWriter, r *http.Request) {
	preview, failure := a.service.RollbackPreview(r.Context(), r.PathValue("namespace"), r.PathValue("name"))
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

// uninstallPreflight itemizes what an uninstall removes, keeps and leaves
// untouched (C-122).
func (a *API) uninstallPreflight(w http.ResponseWriter, r *http.Request) {
	preview, failure := a.service.UninstallPreview(r.Context(), r.PathValue("namespace"), r.PathValue("name"))
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

// changes reads one instance's change history (C-123).
func (a *API) changes(w http.ResponseWriter, r *http.Request) {
	history, failure := a.service.Changes(r.Context(), r.PathValue("namespace"), r.PathValue("name"))
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, history)
}

// writeJSON writes one JSON answer.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
