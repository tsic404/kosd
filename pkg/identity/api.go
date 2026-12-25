package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// maxBodyBytes bounds one request body, matching the control plane's limit.
const maxBodyBytes = 1 << 20

// Auth paths that stay reachable while a first-login password must change.
const (
	loginPath    = "/api/v1/auth/login"
	logoutPath   = "/api/v1/auth/logout"
	sessionPath  = "/api/v1/auth/session"
	passwordPath = "/api/v1/auth/password"
)

// windowTokenPath is where the console host takes the token it hands to one
// window (KOSD-C-75). The routes below it need a console session, so an
// application token can never mint or end one.
const windowTokenPath = "/api/v1/app-tokens"

// BootstrapOwnerPath delivers the first Owner's one-time password for the
// external control plane (C-68). It is the only other route that needs no
// session.
const BootstrapOwnerPath = "/api/v1/bootstrap/owner"

// API serves accounts and sessions and gates the rest of the control plane
// behind a session (C-63, C-68).
type API struct {
	service *Service
	// appTokens resolves window application tokens; nil keeps the surface
	// session-only.
	appTokens apptoken.Verifier
	// appIssuer mints the tokens the control plane keeps; nil leaves the
	// window-token routes unmounted.
	appIssuer *AppTokenIssuer
}

// NewAPI builds the HTTP surface of the account service.
func NewAPI(service *Service) *API {
	return &API{service: service}
}

// NewAPIWithAppTokens builds the account surface with the application token
// verifier the control plane owns and, when an issuer is given, the routes the
// console host uses to take a token for a window (KOSD-C-75, KOSD-C-86).
func NewAPIWithAppTokens(service *Service, tokens apptoken.Verifier, issuer *AppTokenIssuer) *API {
	return &API{service: service, appTokens: tokens, appIssuer: issuer}
}

// Handler mounts the identity routes and falls through to next for everything
// else. Every route except login and the first Owner's claim requires a session
// (C-63, C-68).
func (a *API) Handler(next http.Handler) http.Handler {
	if next == nil {
		next = http.NotFoundHandler()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+loginPath, a.login)
	mux.HandleFunc("POST "+BootstrapOwnerPath, a.claimFirstOwner)
	mux.HandleFunc("POST "+logoutPath, a.logout)
	mux.HandleFunc("GET "+sessionPath, a.session)
	mux.HandleFunc("PUT "+passwordPath, a.changePassword)
	mux.HandleFunc("GET /api/v1/preferences/{extension}", a.listPreferences)
	mux.HandleFunc("PUT /api/v1/preferences/{extension}/{key}", a.setPreference)
	mux.HandleFunc("GET /api/v1/accounts", a.listAccounts)
	mux.HandleFunc("POST /api/v1/accounts", a.createAccount)
	mux.HandleFunc("PUT /api/v1/accounts/{name}", a.updateAccount)
	mux.HandleFunc("DELETE /api/v1/accounts/{name}", a.deleteAccount)
	if a.appIssuer != nil {
		mux.HandleFunc("POST "+windowTokenPath, a.issueWindowToken)
		mux.HandleFunc("DELETE "+windowTokenPath+"/{windowId}", a.revokeWindowToken)
	}
	mux.Handle("/", next)
	return a.protect(mux)
}

// protect resolves the bearer token, puts the session on the request context
// and refuses requests the session cannot make.
func (a *API) protect(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && (r.URL.Path == loginPath || r.URL.Path == BootstrapOwnerPath) {
			next.ServeHTTP(w, r)
			return
		}
		token, ok := bearerToken(r)
		if !ok {
			a.refuse(w, r, ErrUnauthenticated)
			return
		}
		session, err := a.service.Authenticate(r.Context(), token)
		if err != nil {
			if a.appTokens != nil && errors.Is(err, ErrUnauthenticated) {
				if a.serveAppToken(w, r, token, next) {
					return
				}
			}
			a.refuse(w, r, err)
			return
		}
		if session.MustChangePassword && !allowedBeforePasswordChange(r.URL.Path) {
			a.refuse(w, r, fmt.Errorf("%w: a one-time password is still in use", ErrPasswordChangeRequired))
			return
		}
		if session.Degraded && isWriteRequest(r) {
			controlplane.WriteError(w, failureFor(ErrUnavailable))
			return
		}
		next.ServeHTTP(w, r.WithContext(withSessionToken(withSession(r.Context(), session), token)))
	})
}

// refuse writes the account gate's answer. A terminal route answers a missing
// or unusable console session in the terminal vocabulary (KOSD-C-91), so a
// browser distinguishes it from a generic account refusal.
func (a *API) refuse(w http.ResponseWriter, r *http.Request, err error) {
	failure := failureFor(err)
	if strings.HasPrefix(r.URL.Path, "/api/v1/terminal/") &&
		(errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrPasswordChangeRequired)) {
		failure.Code = controlplane.CodeTerminalUnauthenticated
		failure.Message = "终端会话缺少有效的控制台登录"
	}
	controlplane.WriteError(w, failure)
}

// serveAppToken resolves an application token and, when it is usable, serves
// the request under the application identity (KOSD-C-85, KOSD-C-86). It reports
// whether it answered.
func (a *API) serveAppToken(w http.ResponseWriter, r *http.Request, token string, next http.Handler) bool {
	binding, err := a.appTokens.Verify(r.Context(), token)
	if err != nil {
		if errors.Is(err, apptoken.ErrUnavailable) {
			controlplane.WriteError(w, failureFor(ErrServiceUnavailable))
			return true
		}
		// A token no verifier knows stays unauthenticated.
		return false
	}
	verb := "read"
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		verb = strings.ToLower(r.Method)
	}
	if verb != "read" || !appReadPath(r.URL.Path) {
		// Writes and reads outside KOSD-C-85's callable set are refused before
		// any handler runs, so neither a write nor an out-of-set read can leave
		// a state change or return protected content.
		controlplane.WriteError(w, failureFor(fmt.Errorf("%w: an application token reads only the declared read surface", ErrPermissionDenied)))
		a.service.recordAppAccess(r.Context(), binding, verb, http.StatusForbidden)
		return true
	}
	role, err := a.service.roleOf(r.Context(), binding.Account)
	if err != nil {
		controlplane.WriteError(w, failureFor(err))
		a.service.recordAppAccess(r.Context(), binding, verb, http.StatusForbidden)
		return true
	}
	// Both the recorded binding and the incoming header are reduced to the
	// browser's origin serialization, so an explicit default port in either one
	// does not make a correct request look foreign (KOSD-C-87).
	binding.Origin = apptoken.NormalizeOrigin(binding.Origin)
	identity := AppIdentity{Binding: binding, Role: role, Origin: apptoken.NormalizeOrigin(r.Header.Get("Origin"))}
	recorder := &statusRecorder{ResponseWriter: w}
	next.ServeHTTP(recorder, r.WithContext(withApp(r.Context(), identity)))
	a.service.recordAppAccess(r.Context(), binding, verb, recorder.statusCode())
	return true
}

// appReadPath reports whether one path belongs to the read surface an
// application token may call (KOSD-C-85): resource lists and single reads, the
// Pod projection, page read projections, logs, events and the diagnostics
// evidence chain. Every other endpoint, including the account surface, is
// outside the callable set.
func appReadPath(path string) bool {
	switch {
	case strings.HasPrefix(path, "/api/v1/resources/"):
		return true
	case strings.HasPrefix(path, "/api/v1/pods/"):
		return true
	case strings.HasPrefix(path, "/api/v1/logs/"):
		return true
	case path == "/api/v1/events":
		return true
	case strings.HasPrefix(path, "/api/v1/diagnostics/"):
		return true
	case path == "/api/v1/pages":
		return true
	case strings.HasPrefix(path, "/api/v1/pages/"):
		return true
	default:
		return false
	}
}

// AppReadPath reports whether one control-plane path belongs to the read
// surface an application token may call (KOSD-C-85). The page projection uses
// the same set to keep only links a token can reach.
func AppReadPath(path string) bool {
	return appReadPath(path)
}

// statusRecorder keeps the status one handler answered with so the audit trail
// can tell an accepted read from a refused one.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

// WriteHeader records the status before passing it on.
func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// statusCode is the answered status; a handler that only wrote a body answered
// 200.
func (r *statusRecorder) statusCode() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}

// AppIdentity is the application identity an application token resolves to
// (KOSD-C-86): the verified binding, the account's current role and the origin
// the request carried.
type AppIdentity struct {
	// Binding is what the token was issued with.
	Binding apptoken.Binding
	// Role is the account's role read for this request.
	Role write.Role
	// Origin is the request's Origin header (KOSD-C-87).
	Origin string
}

// appContextKey is private so no other package can forge an application
// identity.
type appContextKey struct{}

// withApp records the resolved application identity on a request context.
func withApp(ctx context.Context, identity AppIdentity) context.Context {
	return context.WithValue(ctx, appContextKey{}, identity)
}

// AppFromContext returns the application identity the middleware resolved.
func AppFromContext(ctx context.Context) (AppIdentity, bool) {
	identity, ok := ctx.Value(appContextKey{}).(AppIdentity)
	return identity, ok
}

// login trades a login name and password for a session (C-63).
func (a *API) login(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if failure := decodeBody(r, &request); failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	login, err := a.service.Login(r.Context(), request.Username, request.Password)
	if err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	if login.Cookie != "" {
		SetConsoleSessionCookie(w, login.Cookie)
	}
	writeJSON(w, http.StatusOK, loginResponse{Token: login.Token, sessionResponse: sessionOf(login.Session)})
}

// claimFirstOwner delivers the first Owner's one-time password once, inside the
// window the installation opened (C-68). Only a request from the control
// plane's own host is served; the transport address decides, because a header
// is caller-supplied. The write replaces the first Owner's password and ends its
// sessions, so every attempt reaches the audit trail (C-14).
func (a *API) claimFirstOwner(w http.ResponseWriter, r *http.Request) {
	actor := Operator(r.Context())
	if actor == "" {
		// The claim route carries no session, so the trail names the control
		// plane acting on its own, the way every other session-less write does
		// (C-14).
		actor = string(write.SubjectAPIProcess)
	}
	if !fromLoopback(r) {
		a.recordClaim(r.Context(), actor, a.service.FirstOwnerName(r.Context()), controlplane.ResultRejected)
		controlplane.WriteError(w, failureFor(fmt.Errorf("%w: the claim must come from the control-plane host", ErrPermissionDenied)))
		return
	}
	bootstrap, err := a.service.ClaimFirstOwner(r.Context())
	if err != nil {
		a.recordClaim(r.Context(), actor, a.service.FirstOwnerName(r.Context()), controlplane.ResultRejected)
		controlplane.WriteError(w, failureFor(err))
		return
	}
	a.recordClaim(r.Context(), actor, bootstrap.Username, controlplane.ResultAccepted)
	writeJSON(w, http.StatusOK, bootstrapResponse{
		Username:        bootstrap.Username,
		OneTimePassword: bootstrap.OneTimePassword,
	})
}

// recordClaim appends one claim attempt (C-14). A database that holds no first
// Owner names no account, and the trail records no account rather than one with
// an empty name: every record names exactly one write.
func (a *API) recordClaim(ctx context.Context, actor, username, result string) {
	if username == "" {
		return
	}
	a.service.RecordAudit(ctx, actor, username, "update", result)
}

// fromLoopback reports whether the request arrived from the control plane's own
// host (C-68).
func fromLoopback(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	address := net.ParseIP(host)
	return address != nil && address.IsLoopback()
}

// logout revokes the session that makes the request.
func (a *API) logout(w http.ResponseWriter, r *http.Request) {
	token, ok := bearerToken(r)
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	if err := a.service.Logout(r.Context(), token); err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	if a.service.ConsoleSessions() {
		ClearConsoleSessionCookie(w)
	}
	w.WriteHeader(http.StatusNoContent)
}

// windowTokenRequest names the window the console host opens a token for.
type windowTokenRequest struct {
	Application string `json:"application"`
	Extension   string `json:"extension"`
	WindowID    string `json:"windowId"`
	Origin      string `json:"origin"`
}

// windowTokenResponse carries one minted token back to the host.
type windowTokenResponse struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// issueWindowToken mints the token one window holds (KOSD-C-75). The console
// session is the caller: the host opens the window and the control plane keeps
// the token, so the value it hands over is one it can verify itself.
func (a *API) issueWindowToken(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	var request windowTokenRequest
	if failure := decodeBody(r, &request); failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	window, err := a.appIssuer.Issue(r.Context(), session, WindowTokenRequest{
		Application: request.Application,
		Extension:   request.Extension,
		WindowID:    request.WindowID,
		Origin:      request.Origin,
	})
	if err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	writeJSON(w, http.StatusCreated, windowTokenResponse{
		Token:     window.Token,
		ExpiresAt: window.ExpiresAt,
	})
}

// revokeWindowToken ends the token of one window, which is what closing the
// window does (KOSD-C-75). Only the account that opened it ends it.
func (a *API) revokeWindowToken(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	if err := a.appIssuer.RevokeWindow(r.Context(), session.Username, r.PathValue("windowId")); err != nil {
		controlplane.WriteError(w, failureFor(fmt.Errorf("%w: %v", ErrUnavailable, err)))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// session reports the identity and the remaining validity of the session.
func (a *API) session(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	writeJSON(w, http.StatusOK, sessionOf(session))
}

// changePassword replaces the caller's own password; every other session of
// the account is revoked (C-63).
func (a *API) changePassword(w http.ResponseWriter, r *http.Request) {
	token, ok := bearerToken(r)
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	var request struct {
		CurrentPassword string `json:"currentPassword"`
		NewPassword     string `json:"newPassword"`
	}
	if failure := decodeBody(r, &request); failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	session, _ := FromContext(r.Context())
	if err := a.service.ChangePassword(r.Context(), token, request.CurrentPassword, request.NewPassword); err != nil {
		a.service.RecordAudit(r.Context(), session.Username, session.Username, "update", controlplane.ResultRejected)
		controlplane.WriteError(w, failureFor(err))
		return
	}
	a.service.RecordAudit(r.Context(), session.Username, session.Username, "update", controlplane.ResultAccepted)
	w.WriteHeader(http.StatusNoContent)
}

// listAccounts returns every account. Only an Owner may read them.
func (a *API) listAccounts(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	accounts, err := a.service.ListAccounts(r.Context(), session)
	if err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	items := make([]accountResponse, 0, len(accounts))
	for _, account := range accounts {
		items = append(items, accountResponseOf(account))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// createAccount adds an account with a one-time password (C-63).
func (a *API) createAccount(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	var request struct {
		Username        string `json:"username"`
		Role            string `json:"role"`
		OneTimePassword string `json:"oneTimePassword"`
	}
	if failure := decodeBody(r, &request); failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	if err := validateAccountTarget(request.Username); err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	created, err := a.service.CreateAccount(r.Context(), session, NewAccount{
		Username:        request.Username,
		Role:            write.Role(request.Role),
		OneTimePassword: request.OneTimePassword,
	})
	if err != nil {
		a.service.RecordAudit(r.Context(), session.Username, request.Username, "create", controlplane.ResultRejected)
		controlplane.WriteError(w, failureFor(err))
		return
	}
	a.service.RecordAudit(r.Context(), session.Username, created.Account.Username, "create", controlplane.ResultAccepted)
	writeJSON(w, http.StatusCreated, accountCreatedResponse{
		accountResponse: accountResponseOf(created.Account),
		OneTimePassword: created.OneTimePassword,
	})
}

// updateAccount changes a role or the disabled state (C-63).
func (a *API) updateAccount(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	var request AccountChange
	if failure := decodeBody(r, &request); failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	if err := validateAccountTarget(r.PathValue("name")); err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	account, err := a.service.UpdateAccount(r.Context(), session, r.PathValue("name"), request)
	if err != nil {
		a.service.RecordAudit(r.Context(), session.Username, r.PathValue("name"), "update", controlplane.ResultRejected)
		controlplane.WriteError(w, failureFor(err))
		return
	}
	a.service.RecordAudit(r.Context(), session.Username, account.Username, "update", controlplane.ResultAccepted)
	writeJSON(w, http.StatusOK, accountResponseOf(account))
}

// deleteAccount removes an account that no longer owns objects (C-60, C-63).
func (a *API) deleteAccount(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	if err := validateAccountTarget(r.PathValue("name")); err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	if err := a.service.DeleteAccount(r.Context(), session, r.PathValue("name")); err != nil {
		a.service.RecordAudit(r.Context(), session.Username, r.PathValue("name"), "delete", controlplane.ResultRejected)
		controlplane.WriteError(w, failureFor(err))
		return
	}
	a.service.RecordAudit(r.Context(), session.Username, r.PathValue("name"), "delete", controlplane.ResultAccepted)
	w.WriteHeader(http.StatusNoContent)
}

// listPreferences returns the signed-in account's preferences inside one
// extension's domain; keys the schema no longer declares are absent (C-27).
func (a *API) listPreferences(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	identifier := r.PathValue("extension")
	values, err := a.service.Preferences(r.Context(), session, identifier)
	if err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	writeJSON(w, http.StatusOK, preferenceResponse{Extension: identifier, Items: values})
}

// setPreference stores one preference of the signed-in account. The extension
// must still declare the key, so a withdrawn extension's data cannot be
// rewritten (C-27).
func (a *API) setPreference(w http.ResponseWriter, r *http.Request) {
	session, ok := FromContext(r.Context())
	if !ok {
		controlplane.WriteError(w, failureFor(ErrUnauthenticated))
		return
	}
	var request struct {
		Value string `json:"value"`
	}
	if failure := decodeBody(r, &request); failure != nil {
		controlplane.WriteError(w, failure)
		return
	}
	if err := a.service.SetPreference(r.Context(), session, r.PathValue("extension"), r.PathValue("key"), request.Value); err != nil {
		controlplane.WriteError(w, failureFor(err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// preferenceResponse is one account's preferences in one extension's domain.
type preferenceResponse struct {
	// Extension is the domain the values belong to.
	Extension string `json:"extension"`
	// Items carries the declared keys that hold a value.
	Items map[string]string `json:"items"`
}

// Authorizer is the C-59 gate over control-plane resources: every request must
// carry the session the identity middleware resolved, and the policy decides
// what that session may see and write.
type Authorizer struct {
	// Policy is the rule set C-59 and C-60 own. A nil policy keeps the role
	// gate only: a Guest reads, every other role passes.
	Policy *access.Policy
}

// Decide implements controlplane.Authorizer. The actor travels back with the
// decision so the audit stream records who was refused as well (C-14).
func (a Authorizer) Decide(ctx context.Context, request controlplane.Request) (controlplane.Grant, error) {
	if app, ok := AppFromContext(ctx); ok {
		return a.decideApp(ctx, app, request)
	}
	session, ok := FromContext(ctx)
	if !ok {
		return controlplane.Grant{}, ErrUnauthenticated
	}
	if a.Policy == nil {
		grant := controlplane.Grant{
			Actor: session.Username, AccountID: session.AccountID,
			Role: string(session.Role), SessionHash: session.TokenHash(),
		}
		switch request.Verb {
		case controlplane.VerbRead, controlplane.VerbPlan:
			return grant, nil
		}
		if session.Role == write.RoleGuest {
			return grant, fmt.Errorf("%w: Guest is read-only", ErrPermissionDenied)
		}
		return grant, nil
	}
	grant, err := a.Policy.Decide(ctx, access.Session{
		Username: session.Username, AccountID: session.AccountID, Role: session.Role,
	}, request)
	grant.AccountID = session.AccountID
	grant.Role = string(session.Role)
	grant.SessionHash = session.TokenHash()
	switch {
	case err == nil:
		return grant, nil
	case errors.Is(err, controlplane.ErrHidden):
		// A hidden object is answered as absent, not as a refusal (C-59).
		return grant, controlplane.ErrHidden
	case errors.Is(err, controlplane.ErrUnavailable):
		// The rule set exists but cannot answer; this third failure class must
		// survive the seam unchanged so a row can stay unknown instead of
		// reading as a permission refusal (KOSD-C-53).
		return grant, controlplane.ErrUnavailable
	default:
		return grant, fmt.Errorf("%w: %v", ErrPermissionDenied, err)
	}
}

// decideApp judges one request that carries an application token (KOSD-C-85,
// KOSD-C-86). The account's current role travels with it, so a demotion takes
// effect on the next request.
func (a Authorizer) decideApp(ctx context.Context, app AppIdentity, request controlplane.Request) (controlplane.Grant, error) {
	if a.Policy == nil {
		// An application identity carries a restricted range and two origins, so
		// nothing but the C-85 rule set can judge it. Missing that rule set is an
		// answer the control plane does not have, not a permission (KOSD-C-86).
		return controlplane.Grant{Actor: app.Binding.Account}, controlplane.ErrUnavailable
	}
	grant, err := a.Policy.Decide(ctx, access.Session{
		Username: app.Binding.Account,
		Role:     app.Role,
		App: &access.AppSession{
			Extension:   app.Binding.Extension,
			AppID:       app.Binding.AppID,
			Origin:      app.Origin,
			TokenOrigin: app.Binding.Origin,
			Grants:      app.Binding.Grants,
			Objects:     app.Binding.Objects,
		},
	}, request)
	switch {
	case err == nil:
		return grant, nil
	case errors.Is(err, controlplane.ErrHidden):
		// A collection read drops the object; a single read is an out-of-scope
		// read and is answered as permission denied, never as an absent object
		// (KOSD-C-85, KOSD-C-86).
		if request.Filter {
			return grant, controlplane.ErrHidden
		}
		return grant, fmt.Errorf("%w: the token does not admit %s", ErrPermissionDenied, request.Ref.String())
	case errors.Is(err, controlplane.ErrUnavailable):
		// The rule set exists but cannot answer. That is the third failure class
		// and it must survive this seam unchanged, or the read path would judge
		// it as a refusal (KOSD-C-86).
		return grant, controlplane.ErrUnavailable
	case errors.Is(err, controlplane.ErrUnadmitted):
		// The identity is refused the surface itself, which is a permission
		// answer rather than a subject the caller may not see (KOSD-C-86).
		return grant, fmt.Errorf("%w: the application identity is not admitted", ErrPermissionDenied)
	default:
		return grant, fmt.Errorf("%w: %v", ErrPermissionDenied, err)
	}
}

// sessionContextKey is private so no other package can forge a session.
type sessionContextKey struct{}

// withSession records the resolved session on a request context.
func withSession(ctx context.Context, session Session) context.Context {
	return context.WithValue(ctx, sessionContextKey{}, session)
}

// WithSession records a resolved session on a context, which is the seam the
// authorization rule set and every domain reader takes the caller from (C-63).
// The identity middleware resolves sessions with it; a host that has already
// resolved one passes it the same way instead of re-reading a request.
func WithSession(ctx context.Context, session Session) context.Context {
	return withSession(ctx, session)
}

// FromContext returns the session the identity middleware resolved.
func FromContext(ctx context.Context) (Session, bool) {
	session, ok := ctx.Value(sessionContextKey{}).(Session)
	return session, ok
}

// sessionTokenKey is private so no other package can forge the original token.
type sessionTokenKey struct{}

// withSessionToken keeps the raw bearer token next to the resolved session: the
// extension executor re-verifies that same session independently before it
// submits a user write (KOSD-C-104).
func withSessionToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, sessionTokenKey{}, token)
}

// TokenFromContext returns the raw bearer token the identity middleware
// verified. It is absent for an application token, which never writes.
func TokenFromContext(ctx context.Context) (string, bool) {
	token, ok := ctx.Value(sessionTokenKey{}).(string)
	return token, ok && token != ""
}

// sessionResponse is the session as a caller reads it; the remaining bounds are
// how "剩余有效期可读" (C-63) is answered.
type sessionResponse struct {
	// Username is the login name.
	Username string `json:"username"`
	// Role is the current role.
	Role string `json:"role"`
	// MustChangePassword marks a one-time password still in use.
	MustChangePassword bool `json:"mustChangePassword"`
	// ExpiresAt is the earlier of the two deadlines.
	ExpiresAt time.Time `json:"expiresAt"`
	// RemainingSeconds is the usable time left if the session stays idle.
	RemainingSeconds int64 `json:"remainingSeconds"`
	// IdleRemainingSeconds is the idle bound left.
	IdleRemainingSeconds int64 `json:"idleRemainingSeconds"`
	// AbsoluteRemainingSeconds is the fixed bound left.
	AbsoluteRemainingSeconds int64 `json:"absoluteRemainingSeconds"`
}

// bootstrapResponse is the single delivery of the first Owner's password
// (C-68): it appears once, and a second claim returns none.
type bootstrapResponse struct {
	// Username is the first Owner's login name.
	Username string `json:"username"`
	// OneTimePassword is the password the first login must replace.
	OneTimePassword string `json:"oneTimePassword"`
}

// loginResponse adds the bearer token to the session.
type loginResponse struct {
	// Token is the bearer token; the caller sends it as "Bearer <token>".
	Token string `json:"token"`
	sessionResponse
}

// accountResponse is one account as the API returns it.
type accountResponse struct {
	// Username is the login name.
	Username string `json:"username"`
	// Role is the current role.
	Role string `json:"role"`
	// Disabled tells whether login is refused.
	Disabled bool `json:"disabled"`
	// MustChangePassword marks a one-time password still in use.
	MustChangePassword bool `json:"mustChangePassword"`
	// CreatedAt is when the account was created.
	CreatedAt time.Time `json:"createdAt"`
}

// accountCreatedResponse adds the generated one-time password. It appears once
// and is not stored anywhere in clear (C-63).
type accountCreatedResponse struct {
	accountResponse
	// OneTimePassword is set only when the service generated it.
	OneTimePassword string `json:"oneTimePassword,omitempty"`
}

// sessionOf renders a session response.
func sessionOf(session Session) sessionResponse {
	return sessionResponse{
		Username:                 session.Username,
		Role:                     string(session.Role),
		MustChangePassword:       session.MustChangePassword,
		ExpiresAt:                session.ExpiresAt,
		RemainingSeconds:         seconds(session.Remaining),
		IdleRemainingSeconds:     seconds(session.IdleRemaining),
		AbsoluteRemainingSeconds: seconds(session.AbsoluteRemaining),
	}
}

// accountResponseOf renders an account response.
func accountResponseOf(account Account) accountResponse {
	return accountResponse{
		Username:           account.Username,
		Role:               string(account.Role),
		Disabled:           account.Disabled,
		MustChangePassword: account.MustChangePassword,
		CreatedAt:          account.CreatedAt,
	}
}

// seconds rounds a duration up so a just-issued bound does not read one second
// short.
func seconds(remaining time.Duration) int64 {
	if remaining <= 0 {
		return 0
	}
	return int64((remaining + time.Second - 1) / time.Second)
}

// failureFor maps a domain failure to the stable envelope (C-12).
func failureFor(err error) *controlplane.Error {
	var (
		locked     *LockedError
		validation *ValidationError
		hasObjects *HasObjectsError
	)
	switch {
	case errors.As(err, &locked):
		return &controlplane.Error{
			Code:               controlplane.CodeAccountLocked,
			Message:            "登录名已锁定，请稍后重试",
			Stage:              controlplane.StageValidate,
			Retryable:          true,
			RequiresUserAction: false,
			SideEffects:        controlplane.SideEffectsNone,
			RetryAfterSeconds:  seconds(locked.Remaining),
		}
	case errors.As(err, &hasObjects):
		objects := make([]controlplane.ObjectRef, 0, len(hasObjects.Objects))
		for _, object := range hasObjects.Objects {
			objects = append(objects, controlplane.ObjectRef{
				Group: api.Group, Kind: object.Kind, Namespace: object.Namespace, Name: object.Name,
			})
		}
		return &controlplane.Error{
			Code:               controlplane.CodeAccountHasObjects,
			Message:            fmt.Sprintf("账号仍拥有 %d 个对象，请先转移归属再删除", len(objects)),
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
			OwnedObjects:       objects,
		}
	case errors.As(err, &validation):
		return &controlplane.Error{
			Code:               controlplane.CodeInvalidField,
			Message:            validation.Message,
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrPasswordChangeRequired):
		return &controlplane.Error{
			Code:               controlplane.CodePasswordChangeRequired,
			Message:            "首次登录必须先修改口令",
			Stage:              controlplane.StageAuthorize,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrLoginFailed):
		return &controlplane.Error{
			Code:               controlplane.CodeLoginFailed,
			Message:            "登录名或口令不正确",
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrUnauthenticated):
		return &controlplane.Error{
			Code:               controlplane.CodeUnauthenticated,
			Message:            "会话无效或已过期，请重新登录",
			Stage:              controlplane.StageAuthorize,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrNotFound):
		return &controlplane.Error{
			Code:               controlplane.CodeNotFound,
			Message:            "账号不存在",
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrPreferenceDomain):
		return &controlplane.Error{
			Code:               controlplane.CodeNotFound,
			Message:            "没有生效的扩展声明这个偏好域",
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrUsernameTaken):
		return &controlplane.Error{
			Code:               controlplane.CodeAccountExists,
			Message:            "登录名已被占用",
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrPermissionDenied):
		return &controlplane.Error{
			Code:               controlplane.CodePermissionDenied,
			Message:            "当前身份没有这个权限",
			Stage:              controlplane.StageAuthorize,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrBootstrapClosed):
		return &controlplane.Error{
			Code:               controlplane.CodeBootstrapClosed,
			Message:            "首个 Owner 的领取窗口未开启、已领取或已过期",
			Stage:              controlplane.StageAuthorize,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrLastOwner):
		return &controlplane.Error{
			Code:               controlplane.CodeLastOwner,
			Message:            "最后一个 Owner 不能被停用、降级或删除",
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrCurrentPassword):
		return &controlplane.Error{
			Code:               controlplane.CodeInvalidField,
			Message:            "当前口令不正确",
			Stage:              controlplane.StageValidate,
			RequiresUserAction: true,
			SideEffects:        controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrOwnershipUnavailable):
		return &controlplane.Error{
			Code:        controlplane.CodeOwnershipCheckFailed,
			Message:     "暂时无法确认账号拥有的对象，请稍后重试",
			Stage:       controlplane.StageRead,
			Retryable:   true,
			SideEffects: controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrUnavailable):
		return &controlplane.Error{
			Code:        controlplane.CodeDatabaseUnavailable,
			Message:     "控制面数据库暂不可用，请稍后重试",
			Stage:       controlplane.StageApply,
			Retryable:   true,
			SideEffects: controlplane.SideEffectsNone,
		}
	case errors.Is(err, ErrServiceUnavailable):
		return &controlplane.Error{
			Code:        controlplane.CodeServiceUnavailable,
			Message:     "暂时无法确定令牌有效性或授权，请稍后重试",
			Stage:       controlplane.StageAuthorize,
			Retryable:   true,
			SideEffects: controlplane.SideEffectsNone,
		}
	default:
		return &controlplane.Error{
			Code:        controlplane.CodeInternal,
			Message:     "请求失败，请稍后重试",
			Stage:       controlplane.StageApply,
			Retryable:   true,
			SideEffects: controlplane.SideEffectsNone,
		}
	}
}

// decodeBody reads a bounded, strict JSON body.
func decodeBody(r *http.Request, target any) *controlplane.Error {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return &controlplane.Error{
			Code: controlplane.CodeInvalidRequest, Message: "读取请求体失败",
			Stage: controlplane.StageValidate, RequiresUserAction: true, SideEffects: controlplane.SideEffectsNone,
		}
	}
	if len(body) > maxBodyBytes {
		return &controlplane.Error{
			Code: controlplane.CodeInvalidRequest, Message: "请求体超过 1 MiB",
			Stage: controlplane.StageValidate, RequiresUserAction: true, SideEffects: controlplane.SideEffectsNone,
		}
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return &controlplane.Error{
			Code: controlplane.CodeInvalidRequest, Message: "请求体不能为空",
			Stage: controlplane.StageValidate, RequiresUserAction: true, SideEffects: controlplane.SideEffectsNone,
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return &controlplane.Error{
			Code: controlplane.CodeInvalidRequest, Message: "请求体不是合法的 JSON 对象：" + err.Error(),
			Stage: controlplane.StageValidate, RequiresUserAction: true, SideEffects: controlplane.SideEffectsNone,
		}
	}
	return nil
}

// writeJSON writes a JSON body.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// bearerToken reads the bearer token of a request.
func bearerToken(r *http.Request) (string, bool) {
	scheme, token, found := strings.Cut(r.Header.Get("Authorization"), " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return "", false
	}
	return token, true
}

// allowedBeforePasswordChange names the only routes a first-login session may
// reach before it replaces its one-time password (C-63).
func allowedBeforePasswordChange(path string) bool {
	switch path {
	case passwordPath, logoutPath, sessionPath:
		return true
	default:
		return false
	}
}

// isWriteRequest classifies a request for the database-unavailable rule: a
// signed-in session keeps reading, writes wait for the database (C-61). A plan
// request writes nothing, so it counts as a read (C-62).
func isWriteRequest(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	}
	return !(r.Method == http.MethodPost && r.URL.Path == "/api/v1/plan-requests")
}
