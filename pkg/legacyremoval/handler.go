package legacyremoval

import (
	"io"
	"net/http"
	"strings"

	"github.com/tsic404/kosd/pkg/identity"
)

// Handler mounts the four frozen public routes (KOSD-C-132). It authenticates
// only the original console session cookie and enforces the console HTTPS
// origin on the three POST actions (KOSD-C-133, KOSD-C-136, KOSD-C-137).
type Handler struct {
	Service *Service
}

// NewHandler builds the public route handler for one service.
func NewHandler(service *Service) *Handler {
	return &Handler{Service: service}
}

type selectionItem struct {
	SelectionToken string `json:"selectionToken"`
}

type selectionResponse struct {
	Selections []selectionItem `json:"selections"`
}

type handleResponse struct {
	LegacyRemovalHandle string `json:"legacyRemovalHandle"`
}

type action int

const (
	actionNone action = iota
	actionSelect
	actionExchange
	actionSubmit
	actionResult
)

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.Service == nil {
		writeFailure(w, internalFailure(StageValidate))
		return
	}
	path := r.URL.Path
	current := actionNone
	expectedMethod := ""
	stage := ""
	requestID := ""
	switch {
	case path == SelectionsPath:
		current, expectedMethod, stage = actionSelect, http.MethodPost, StageSelect
	case path == ExchangePath:
		current, expectedMethod, stage = actionExchange, http.MethodPost, StageExchange
	case path == RequestsPath:
		current, expectedMethod, stage = actionSubmit, http.MethodPost, StageSubmit
	case strings.HasPrefix(path, RequestPrefix):
		rest := strings.TrimPrefix(path, RequestPrefix)
		if rest == "" || strings.Contains(rest, "/") {
			http.NotFound(w, r)
			return
		}
		current, expectedMethod, stage = actionResult, http.MethodGet, StageResult
		requestID = rest
	default:
		http.NotFound(w, r)
		return
	}
	if r.Method != expectedMethod {
		writeFailure(w, methodNotAllowed(expectedMethod))
		return
	}
	if current != actionResult {
		origin := h.Service.Origin()
		values := r.Header.Values("Origin")
		if !origin.Configured() || len(values) != 1 || values[0] != origin.OriginHeader() {
			writeFailure(w, forbidden(stage))
			return
		}
	}
	cookie, ok := identity.ExtractConsoleSessionCookie(r)
	if !ok {
		writeFailure(w, unauthenticated())
		return
	}
	session, failure := h.Service.AuthenticateCookie(r.Context(), cookie)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	if r.URL.RawQuery != "" {
		writeFailure(w, invalidRequest("请求不接受查询参数"))
		return
	}
	switch current {
	case actionSelect:
		h.selectAction(w, r, session)
	case actionExchange:
		h.exchangeAction(w, r, session)
	case actionSubmit:
		h.submitAction(w, r, session)
	case actionResult:
		h.resultAction(w, r, session, requestID)
	}
}

func (h *Handler) selectAction(w http.ResponseWriter, r *http.Request, session identity.Session) {
	body, failure := decodeJSONObject(r)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	for key := range body {
		if isOverrideKey(key) {
			writeFailure(w, forbidden(StageSelect))
			return
		}
		if key != "application" {
			writeFailure(w, invalidRequest("请求包含未声明的字段"))
			return
		}
	}
	var selection *ApplicationSelection
	if raw, present := body["application"]; present {
		object, ok := raw.(map[string]any)
		if !ok {
			writeFailure(w, invalidRequest("application 必须是对象"))
			return
		}
		for key := range object {
			if key != "uid" && key != "resourceVersion" {
				writeFailure(w, invalidRequest("application 包含未声明的字段"))
				return
			}
		}
		uid, okUID := requiredString(object, "uid")
		version, okVersion := requiredString(object, "resourceVersion")
		if !okUID || !okVersion {
			writeFailure(w, invalidRequest("application 缺少必填字段"))
			return
		}
		selection = &ApplicationSelection{UID: uid, ResourceVersion: version}
	}
	tokens, failure := h.Service.Select(r.Context(), session, selection)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	items := make([]selectionItem, 0, len(tokens))
	for _, token := range tokens {
		items = append(items, selectionItem{SelectionToken: token})
	}
	writeJSON(w, http.StatusOK, selectionResponse{Selections: items})
}

func (h *Handler) exchangeAction(w http.ResponseWriter, r *http.Request, session identity.Session) {
	body, failure := decodeJSONObject(r)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	if _, present := body["application"]; present {
		writeFailure(w, forbidden(StageExchange))
		return
	}
	for key := range body {
		if isOverrideKey(key) {
			writeFailure(w, forbidden(StageExchange))
			return
		}
		if key != "selectionToken" {
			writeFailure(w, invalidRequest("请求包含未声明的字段"))
			return
		}
	}
	token, ok := requiredString(body, "selectionToken")
	if !ok {
		writeFailure(w, invalidRequest("缺少 selectionToken"))
		return
	}
	handle, failure := h.Service.Exchange(r.Context(), session, token)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, handleResponse{LegacyRemovalHandle: handle})
}

func (h *Handler) submitAction(w http.ResponseWriter, r *http.Request, session identity.Session) {
	body, failure := decodeJSONObject(r)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	if _, present := body["application"]; present {
		writeFailure(w, forbidden(StageSubmit))
		return
	}
	for key := range body {
		if isOverrideKey(key) {
			writeFailure(w, forbidden(StageSubmit))
			return
		}
		if key != "legacyRemovalHandle" && key != "requestId" {
			writeFailure(w, invalidRequest("请求包含未声明的字段"))
			return
		}
	}
	handle, okHandle := requiredString(body, "legacyRemovalHandle")
	requestID, okRequest := requiredString(body, "requestId")
	if !okHandle || !okRequest || !validRequestID(requestID) {
		writeFailure(w, invalidRequest("缺少或非法的 legacyRemovalHandle/requestId"))
		return
	}
	result, status, failure := h.Service.Submit(r.Context(), session, handle, requestID)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	writeJSON(w, status, result)
}

func (h *Handler) resultAction(w http.ResponseWriter, r *http.Request, session identity.Session, requestID string) {
	if r.Body != nil {
		data, err := io.ReadAll(io.LimitReader(r.Body, 1))
		if err != nil || len(data) > 0 {
			writeFailure(w, invalidRequest("GET 读回不接受请求正文"))
			return
		}
	}
	result, failure := h.Service.ReadResult(r.Context(), session, requestID)
	if failure != nil {
		writeFailure(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// isOverrideKey classifies fields that attempt to supply another identity,
// role, installation, scope or target instead of the authenticated binding
// (KOSD-C-135).
func isOverrideKey(key string) bool {
	switch key {
	case "username", "user", "account", "accountId", "actor", "role",
		"installation", "installationUID", "installUID", "install",
		"declaration", "extension", "namespace", "target", "targetUID",
		"entry", "entryUID", "object", "objectUID", "objectRef",
		"operation", "selected", "credentials", "credential", "token",
		"bearer", "session", "sessionId", "sessionHash",
		"owner", "spec", "status", "cleanupState", "resourceVersion",
		"name", "group", "kind", "resource", "fenceEpoch", "writeFence":
		return true
	default:
		return false
	}
}
