package pages

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
)

// API is the HTTP surface of the page shell.
type API struct {
	service *Service
	// authorizer judges a page read that carries an application token
	// (KOSD-C-85). The page surface asks the same seam the resource surface
	// asks, so the token's origin, current declaration, role and issue-time
	// grants are enforced before any page renders. Nil keeps the surface
	// session-only: an application identity is then refused rather than
	// rendered without the intersection.
	authorizer controlplane.Authorizer
}

// NewAPI builds the HTTP surface over the shell. A nil authorizer keeps the
// surface session-only.
func NewAPI(service *Service, authorizer controlplane.Authorizer) *API {
	return &API{service: service, authorizer: authorizer}
}

// RefuseWrites answers write methods on the page read routes before any session
// is resolved, then hands every other request to next (KOSD-C-89). Mount it in
// front of the identity middleware, where it can keep the refusal independent
// of the caller.
func (a *API) RefuseWrites(next http.Handler) http.Handler {
	if next == nil {
		next = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, pageRoute := pageReadRoute(r.URL.EscapedPath())
		if !pageRoute || isReadMethod(r.Method) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Allow", "GET, HEAD")
		controlplane.WriteError(w, a.writeRefusal(id))
	})
}

// Handler serves the page routes. It expects the identity middleware in front
// of it: every request carries a resolved session (C-63).
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/pages", a.list)
	mux.HandleFunc("GET /api/v1/pages/{id}", a.read)
	return a.RefuseWrites(mux)
}

// pageReadRoute reports whether escapedPath addresses the page read surface
// and, for the single-page route, the page identity. ServeMux matches on the
// escaped path and unescapes each segment; a percent-encoded slash therefore
// stays inside one wildcard segment instead of becoming a path separator.
// Only a literal dot segment is cleaned before matching, so an encoded dot
// remains a page identity.
func pageReadRoute(escapedPath string) (string, bool) {
	segments := strings.Split(escapedPath, "/")
	if len(segments) < 4 || len(segments) > 5 || segments[0] != "" {
		return "", false
	}
	for index, want := range []string{"api", "v1", "pages"} {
		segment, ok := decodeSegment(segments[index+1])
		if !ok || segment != want {
			return "", false
		}
	}
	switch len(segments) {
	case 4:
		return "", true
	case 5:
		id, ok := decodeSegment(segments[4])
		if !ok {
			return "", false
		}
		if id == "" || id == "/" || segments[4] == "." || segments[4] == ".." {
			return "", false
		}
		return id, true
	}
	return "", false
}

// decodeSegment follows ServeMux's segment decoding: an encoded slash stays
// inside one segment, and an invalid escape cannot name a page route because
// ServeMux treats it as a literal segment.
func decodeSegment(segment string) (string, bool) {
	decoded, err := url.PathUnescape(segment)
	if err != nil {
		return "", false
	}
	return decoded, true
}

// isReadMethod reports the methods the page read routes serve. Everything else
// is a write or an unsupported method, and the surface refuses it uniformly.
func isReadMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

// writeRefusal is the C-12 answer to a write method on a page read route. It
// names the page's declared read-only reason when there is one; otherwise it
// points the caller at page actions or the domain API (KOSD-C-89).
func (a *API) writeRefusal(id string) *controlplane.Error {
	message := "页面读取面只读，写操作经页面动作或对应领域接口提交"
	if id != "" {
		if page, found := a.service.declaredPage(id); found {
			if page.ReadOnly && strings.TrimSpace(page.ReadOnlyReason) != "" {
				message = "页面 " + id + " 只读：" + page.ReadOnlyReason
			} else {
				message = "页面 " + id + " 的读取面只读，写操作经页面动作或对应领域接口提交"
			}
		}
	}
	return &controlplane.Error{
		Code:               controlplane.CodePageReadOnly,
		Message:            message,
		Stage:              controlplane.StageValidate,
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// list returns the pages the caller's role may see (C-22). An application
// token receives no page actions (KOSD-C-85).
func (a *API) list(w http.ResponseWriter, r *http.Request) {
	session, failure := a.readIdentity(r.Context())
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	ctx := WithInstanceActionProtocol(r.Context(), controlplane.FromRequest(r))
	writeJSON(w, http.StatusOK, map[string]any{"items": a.service.ListForRead(ctx, session)})
}

// read renders one page, trimmed to the caller's role (C-22, C-53).
func (a *API) read(w http.ResponseWriter, r *http.Request) {
	session, failure := a.readIdentity(r.Context())
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	// An application token's authorizer travels with its read, so every object a
	// reader projects is judged by the same rule set, whatever class it belongs
	// to (KOSD-C-85). A console session keeps the readers' own C-59
	// visibility rule.
	ctx := r.Context()
	if _, ok := identity.AppFromContext(ctx); ok {
		ctx = controlplane.WithPageReadAuthorizer(ctx, a.authorizer)
	}
	ctx = WithInstanceActionProtocol(ctx, controlplane.FromRequest(r))
	page, failure := a.service.Read(ctx, session, r.PathValue("id"))
	if failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// readIdentity resolves the identity one page read runs for: the console
// session, or the account behind an application token (KOSD-C-85). An
// application identity is admitted by the control plane's rule set first, so a
// token whose declaration was withdrawn, whose role the account lost, or whose
// request origin is not the declared entry origin is refused instead of
// rendered. The page then renders for the token's account: readers apply the
// token's issue-time range to the objects they project, and the page projection
// omits write entries and narrows links (KOSD-C-85).
func (a *API) readIdentity(ctx context.Context) (identity.Session, *controlplane.Error) {
	if session, ok := identity.FromContext(ctx); ok {
		return session, nil
	}
	app, ok := identity.AppFromContext(ctx)
	if !ok {
		return identity.Session{}, unauthenticated()
	}
	if a.authorizer == nil {
		return identity.Session{}, denied()
	}
	if _, err := a.authorizer.Decide(ctx, controlplane.Request{Verb: controlplane.VerbRead, Admit: true}); err != nil {
		if errors.Is(err, controlplane.ErrUnavailable) {
			return identity.Session{}, unavailable()
		}
		return identity.Session{}, denied()
	}
	return identity.Session{Username: app.Binding.Account, Role: app.Role}, nil
}

// denied is the answer to an identity the control plane refuses the page
// surface (KOSD-C-85, KOSD-C-86).
func denied() *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodePermissionDenied,
		Message:            "当前身份没有这个权限",
		Stage:              controlplane.StageAuthorize,
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// unavailable is the answer when the rule set cannot determine whether the
// identity may read, which is never a pass and never a refusal (KOSD-C-86).
func unavailable() *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeServiceUnavailable,
		Message:            "无法确定该身份的有效性或授权",
		Stage:              controlplane.StageAuthorize,
		Retryable:          true,
		RequiresUserAction: false,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// unauthenticated is the answer to a request without a session (C-63).
func unauthenticated() *controlplane.Error {
	return &controlplane.Error{
		Code:               controlplane.CodeUnauthenticated,
		Message:            "会话无效或已过期，请重新登录",
		Stage:              controlplane.StageAuthorize,
		RequiresUserAction: true,
		SideEffects:        controlplane.SideEffectsNone,
	}
}

// writeJSON writes a JSON body.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
