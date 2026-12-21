package instance

import (
	"encoding/json"
	"net/http"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// API is the HTTP surface of the per-instance operation routes (C-120, C-122,
// C-123, APPSTORE-C-84). It expects the identity middleware in front of it:
// every request carries a resolved session, and the session is what the
// visibility rules judge.
type API struct {
	service *Service
}

// NewAPI builds the HTTP surface.
func NewAPI(service *Service) *API {
	return &API{service: service}
}

// Handler serves the instance routes. The history route is read-only: no route
// replays a record into an operation (C-123). The rollback and uninstall
// preflight routes branch on the negotiation header: an absent header keeps the
// legacy response, an exact v1 header returns the C-88 envelope, and any other
// combination is a 409 (APPSTORE-C-88).
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/upgrade-preflight", a.upgradePreflight)
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/upgrade", a.upgradeConfirm)
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/rollback-preflight", a.rollbackPreflight)
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/rollback", a.rollbackConfirm)
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/uninstall-preflight", a.uninstallPreflight)
	mux.HandleFunc("POST /api/v1/instances/{namespace}/{name}/uninstall", a.uninstallConfirm)
	mux.HandleFunc("GET /api/v1/instances/{namespace}/{name}/changes", a.changes)
	return mux
}

// requireV1 writes the 409 answer when the request does not carry exactly one
// preview-confirm-v1 negotiation header, and reports whether it does
// (APPSTORE-C-88).
func requireV1(w http.ResponseWriter, r *http.Request) bool {
	if !controlplane.FromRequest(r).Valid {
		controlplane.WriteError(w, &controlplane.Error{
			Code:               controlplane.CodeInstanceActionProtocolUnsupported,
			Message:            "实例动作协议协商头缺失、未知或重复，请使用 preview-confirm-v1",
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		})
		return false
	}
	return true
}

// sessionOf reads the resolved session of one request.
func sessionOf(r *http.Request) (identity.Session, bool) {
	return identity.FromContext(r.Context())
}

// requireSessionAndRole checks the session and acting role ahead of the v1
// protocol gate, so unauthenticated callers get 401 and read-only guests get
// 403 instead of a 409 protocol error (APPSTORE-C-88).
func requireSessionAndRole(w http.ResponseWriter, r *http.Request) (identity.Session, bool) {
	session, ok := sessionOf(r)
	if !ok {
		controlplane.WriteError(w, unauthenticatedFailure())
		return identity.Session{}, false
	}
	if session.Role != write.RoleOwner && session.Role != write.RoleMember {
		controlplane.WriteError(w, actionForbidden(instanceRef(r.PathValue("namespace"), r.PathValue("name"))))
		return identity.Session{}, false
	}
	return session, true
}

// readTargetDigest reads the upgrade preflight body's targetDigest field.
func readTargetDigest(r *http.Request) (string, bool) {
	var body struct {
		TargetDigest string `json:"targetDigest"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return "", false
	}
	return body.TargetDigest, true
}

// readPreviewRef reads the confirmation body's previewRef field.
func readPreviewRef(r *http.Request) (string, bool) {
	var body struct {
		PreviewRef string `json:"previewRef"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return "", false
	}
	return body.PreviewRef, true
}

// upgradePreflight computes the v1 upgrade preflight (APPSTORE-C-84). The
// negotiation header must be exactly preview-confirm-v1.
func (a *API) upgradePreflight(w http.ResponseWriter, r *http.Request) {
	session, ok := requireSessionAndRole(w, r)
	if !ok {
		return
	}
	if !requireV1(w, r) {
		return
	}
	targetDigest, ok := readTargetDigest(r)
	if !ok {
		controlplane.WriteError(w, invalidActionRequest(instanceRef(r.PathValue("namespace"), r.PathValue("name")), "预检正文必须是含 targetDigest 的 JSON 对象"))
		return
	}
	response, failure := a.service.v1UpgradePreflight(r.Context(), session, r.PathValue("namespace"), r.PathValue("name"), targetDigest)
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

// upgradeConfirm verifies and executes one upgrade confirmation
// (APPSTORE-C-84).
func (a *API) upgradeConfirm(w http.ResponseWriter, r *http.Request) {
	a.confirm(w, r, extension.InstanceActionUpgrade)
}

// rollbackPreflight serves the rollback preflight: an absent negotiation header
// keeps the legacy C-120 response, an exact v1 header returns the C-88
// envelope, and any other header is a 409 (APPSTORE-C-88).
func (a *API) rollbackPreflight(w http.ResponseWriter, r *http.Request) {
	negotiation := controlplane.FromRequest(r)
	switch {
	case !negotiation.Present:
		preview, failure := a.service.RollbackPreview(r.Context(), r.PathValue("namespace"), r.PathValue("name"))
		if failure != nil {
			controlplane.WriteError(w, failure)
			return
		}
		writeJSON(w, http.StatusOK, preview)
	case !negotiation.Valid:
		if _, ok := requireSessionAndRole(w, r); !ok {
			return
		}
		requireV1(w, r)
	default:
		session, ok := requireSessionAndRole(w, r)
		if !ok {
			return
		}
		response, failure := a.service.v1RollbackPreflight(r.Context(), session, r.PathValue("namespace"), r.PathValue("name"))
		if failure != nil {
			controlplane.WriteError(w, failure)
			return
		}
		writeJSON(w, http.StatusOK, response)
	}
}

// rollbackConfirm verifies and executes one rollback confirmation
// (APPSTORE-C-84).
func (a *API) rollbackConfirm(w http.ResponseWriter, r *http.Request) {
	a.confirm(w, r, extension.InstanceActionRollback)
}

// uninstallPreflight serves the uninstall preflight: an absent negotiation
// header keeps the legacy C-122 response, an exact v1 header returns the C-88
// envelope, and any other header is a 409 (APPSTORE-C-88).
func (a *API) uninstallPreflight(w http.ResponseWriter, r *http.Request) {
	negotiation := controlplane.FromRequest(r)
	switch {
	case !negotiation.Present:
		preview, failure := a.service.UninstallPreview(r.Context(), r.PathValue("namespace"), r.PathValue("name"))
		if failure != nil {
			controlplane.WriteError(w, failure)
			return
		}
		writeJSON(w, http.StatusOK, preview)
	case !negotiation.Valid:
		if _, ok := requireSessionAndRole(w, r); !ok {
			return
		}
		requireV1(w, r)
	default:
		session, ok := requireSessionAndRole(w, r)
		if !ok {
			return
		}
		response, failure := a.service.v1UninstallPreflight(r.Context(), session, r.PathValue("namespace"), r.PathValue("name"))
		if failure != nil {
			controlplane.WriteError(w, failure)
			return
		}
		writeJSON(w, http.StatusOK, response)
	}
}

// uninstallConfirm verifies and executes one uninstall confirmation
// (APPSTORE-C-84).
func (a *API) uninstallConfirm(w http.ResponseWriter, r *http.Request) {
	a.confirm(w, r, extension.InstanceActionUninstall)
}

// confirm serves one confirmation endpoint: it requires the v1 negotiation
// header, reads the session and the preview reference, and executes the
// confirmation.
func (a *API) confirm(w http.ResponseWriter, r *http.Request, action string) {
	session, ok := requireSessionAndRole(w, r)
	if !ok {
		return
	}
	if !requireV1(w, r) {
		return
	}
	previewRef, ok := readPreviewRef(r)
	if !ok {
		controlplane.WriteError(w, invalidActionRequest(instanceRef(r.PathValue("namespace"), r.PathValue("name")), "确认正文必须是含 previewRef 的 JSON 对象"))
		return
	}
	response, failure := a.service.v1Confirm(r.Context(), session, r.PathValue("namespace"), r.PathValue("name"), action, previewRef)
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	writeJSON(w, http.StatusAccepted, response)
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
