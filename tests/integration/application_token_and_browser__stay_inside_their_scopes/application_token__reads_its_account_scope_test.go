// This file carries the control-plane half of KOSD-TC-159's application-token
// criterion: a valid application token reads the same scope as its account's
// session, while an out-of-scope read and every write are refused in the same
// category and leave no state behind (KOSD-C-86, KOSD-C-12). The token is
// minted by the control plane's own issuer over the install snapshot, and the
// gate assembles the process's production order.
//
// The browser half is the desktop BFF's: it must relay this same token unchanged
// and answer the same read. That half lives in kos-dashboard (DASH-TC-140 /
// DASH-TC-164) because the front imports this module; it cannot be started here
// without an import cycle.
package application_token_and_browser

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/kernel"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/panel"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	// memberVisibleApp is the application the member may read; ownerOnlyApp is
	// the one their issue-time scope excludes.
	memberVisibleApp = "member-visible"
	ownerOnlyApp     = "owner-only"
)

// TestApplicationToken__reads_its_account_scope runs the production gate with
// the control plane's own application-token table, mints one token for a
// member's window, and compares it with the member's session and the owner's.
func TestApplicationToken__reads_its_account_scope(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, widgetsGroup, "v1", "Widget", "widgets", true)
	installation := cluster.InstallPackage(t, "widgets", scopedDeclaration(), extension.MemoryArtifacts{})
	registry := installation.Registry()
	ctx := context.Background()
	clock := harness.NewClock(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))

	store, err := identity.Open(ctx, identity.OpenOptions{
		Path: filepath.Join(t.TempDir(), "kos.db"),
		Now:  clock.Now,
	})
	if err != nil {
		t.Fatalf("open the control-plane database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	tokens, err := identity.NewAppTokens(store, registry)
	if err != nil {
		t.Fatalf("open the application-token table: %v", err)
	}
	t.Cleanup(func() { _ = tokens.Close() })

	trail := identity.AuditTrail{Store: store}
	service := identity.New(store, identity.Config{
		Now:         clock.Now,
		Owned:       identity.ClusterOwnedObjects{Dynamic: cluster.Dynamic},
		Preferences: registry,
		Auditor:     trail,
		AppTokens:   tokens,
		Log:         slog.New(slog.DiscardHandler),
	})
	policy := &access.Policy{
		Objects:    controlplane.NewClusterSource(cluster.Dynamic),
		Extensions: registry,
	}
	domain, err := controlplane.New(controlplane.Config{
		Dynamic:    cluster.Dynamic,
		Extensions: registry,
		Authorizer: identity.Authorizer{Policy: policy},
		Auditor:    trail,
		Now:        clock.Now,
		Log:        slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("build the control plane: %v", err)
	}
	t.Cleanup(domain.Close)
	pagesAPI := pages.NewAPI(panel.New(registry, panel.Config{
		Dynamic: cluster.Dynamic, Audit: store, Now: clock.Now,
	}), identity.Authorizer{Policy: policy})
	gate := kernel.Gate{
		Accounts: service,
		Tokens:   tokens,
		Policy:   policy,
		Domain:   domain,
		Pages:    pagesAPI,
		Next:     domain.Handler(),
	}
	server := httptest.NewServer(gate.Handler())
	t.Cleanup(server.Close)

	ownerToken, ownerSession := controlPlaneOwner(t, ctx, service)
	memberToken, memberSession := controlPlaneMember(t, ctx, service, ownerSession)

	// The member may read the first application; the owner-only one is outside
	// their visibility and therefore outside the token's issue-time range.
	createApplication(t, cluster, memberVisibleApp, ownerName, member)
	createApplication(t, cluster, ownerOnlyApp, ownerName)

	issuer := identity.NewAppTokenIssuer(service, tokens, policy)
	window, err := issuer.Issue(ctx, memberSession, identity.WindowTokenRequest{
		Application: appID,
		Extension:   "demo.widgets",
		WindowID:    "window-1",
		Origin:      appEntry,
	})
	if err != nil {
		t.Fatalf("issue the window application token: %v", err)
	}
	if window.Token == "" {
		t.Fatal("the issuer returned no token")
	}

	// The application token reads exactly the collection the member's session
	// reads, which is the same identity and the same range (KOSD-C-85, KOSD-C-86).
	status, appBody := appTokenCall(t, server, http.MethodGet,
		"/api/v1/resources/Application?namespace="+harness.Namespace, window.Token, nil)
	if status != http.StatusOK {
		t.Fatalf("in-scope read with the application token = %d %v", status, appBody)
	}
	status, memberBody := appTokenCall(t, server, http.MethodGet,
		"/api/v1/resources/Application?namespace="+harness.Namespace, memberToken, nil)
	if status != http.StatusOK {
		t.Fatalf("in-scope read with the member session = %d %v", status, memberBody)
	}
	if got, want := applicationNames(t, appBody), applicationNames(t, memberBody); !reflect.DeepEqual(got, want) {
		t.Fatalf("application token read = %v, member session read = %v", got, want)
	}
	if got, want := applicationNames(t, appBody), []string{memberVisibleApp}; !reflect.DeepEqual(got, want) {
		t.Fatalf("application token read = %v, want the member's visible %v", got, want)
	}

	// The owner's session sees both, so the equality above is the member's scope
	// and not an empty set common to every caller.
	status, ownerBody := appTokenCall(t, server, http.MethodGet,
		"/api/v1/resources/Application?namespace="+harness.Namespace, ownerToken, nil)
	if status != http.StatusOK {
		t.Fatalf("in-scope read with the owner session = %d %v", status, ownerBody)
	}
	if got, want := applicationNames(t, ownerBody), []string{memberVisibleApp, ownerOnlyApp}; !reflect.DeepEqual(got, want) {
		t.Fatalf("owner session read = %v, want both applications %v", got, want)
	}

	// The installed class has no read scope in the current declaration, so
	// neither the application token nor the member's console session may read
	// it (KOSD-C-18, KOSD-C-85, KOSD-C-86); the token refusal keeps the
	// permission category and no object content.
	widgetsPath := "/api/v1/resources/Widget?apiVersion=" + widgetsGroup +
		"/v1&namespace=" + harness.Namespace
	status, appBody = appTokenCall(t, server, http.MethodGet, widgetsPath, window.Token, nil)
	if status != http.StatusForbidden || harness.String(appBody, "error", "code") != controlplane.CodePermissionDenied {
		t.Fatalf("out-of-scope read with the application token = %d %v, want 403 permission_denied", status, appBody)
	}
	appCode := harness.String(appBody, "error", "code")
	if _, leaked := appBody["items"]; leaked {
		t.Fatalf("the refused read returned object content: %v", appBody)
	}
	status, memberBody = appTokenCall(t, server, http.MethodGet, widgetsPath, memberToken, nil)
	if status != http.StatusNotFound {
		t.Fatalf("the member session read an undeclared class = %d %v, want 404 not_found", status, memberBody)
	}
	// A write with the application token is refused before any handler runs,
	// and the cluster keeps its two applications.
	status, appBody = appTokenCall(t, server, http.MethodPost,
		"/api/v1/resources/Application?namespace="+harness.Namespace, window.Token,
		map[string]any{
			"apiVersion": api.Group + "/v1beta1",
			"kind":       "Application",
			"metadata":   map[string]any{"name": "forged", "namespace": harness.Namespace},
			"spec":       map[string]any{},
		})
	if status != http.StatusForbidden || harness.String(appBody, "error", "code") != appCode {
		t.Fatalf("write with the application token = %d %v, want %s", status, appBody, appCode)
	}
	if got := applicationNames(t, listApplications(t, server, ownerToken)); !reflect.DeepEqual(got,
		[]string{memberVisibleApp, ownerOnlyApp}) {
		t.Fatalf("applications after the refused write = %v, want the two unchanged", got)
	}

	// The token is not a session: the account surface stays outside C-85's
	// read set, so it cannot read or widen the identity (KOSD-C-86).
	status, appBody = appTokenCall(t, server, http.MethodGet, "/api/v1/auth/session", window.Token, nil)
	if status != http.StatusForbidden {
		t.Fatalf("session read with the application token = %d %v, want 403", status, appBody)
	}

	// The audit trail names the application's account and extension, not the
	// owner's session the handshake began from (KOSD-C-86).
	entries, err := store.AuditEntries(ctx, 100)
	if err != nil {
		t.Fatalf("read the audit trail: %v", err)
	}
	found := false
	for _, entry := range entries {
		if entry.Actor == member && entry.Extension == "demo.widgets" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("the audit trail carries no application read by %s: %+v", member, entries)
	}
}

// scopedDeclaration installs the same page and window application as
// declaration() and adds the read permission an application token needs to read
// the application projection (KOSD-C-85).
func scopedDeclaration() extension.Declaration {
	declared := declaration()
	declared.Contributions.ObjectClasses = []extension.ObjectClass{{
		Group: widgetsGroup, Kind: "Widget", Resource: "widgets",
		Versions: []string{"v1"}, Namespaced: true,
	}}
	declared.Permissions = []extension.Permission{{
		Contribution: "Application",
		ReadScope: extension.ReadScope{
			Kinds: []extension.GroupKind{{Group: api.Group, Kind: "Application"}},
		},
	}}
	return declared
}

// controlPlaneOwner creates the first Owner and returns a token and session.
func controlPlaneOwner(t *testing.T, ctx context.Context, service *identity.Service) (string, identity.Session) {
	t.Helper()
	bootstrap, err := service.BootstrapOwner(ctx, ownerName)
	if err != nil {
		t.Fatalf("create the first Owner: %v", err)
	}
	token, session := controlPlaneSignIn(t, ctx, service, ownerName, bootstrap.OneTimePassword)
	if err := service.ChangePassword(ctx, token, bootstrap.OneTimePassword, ownerPass); err != nil {
		t.Fatalf("replace the one-time password: %v", err)
	}
	token, session = controlPlaneSignIn(t, ctx, service, ownerName, ownerPass)
	return token, session
}

// controlPlaneMember creates one member and returns a token and session.
func controlPlaneMember(t *testing.T, ctx context.Context, service *identity.Service,
	owner identity.Session) (string, identity.Session) {
	t.Helper()
	created, err := service.CreateAccount(ctx, owner, identity.NewAccount{
		Username: member,
		Role:     write.RoleMember,
	})
	if err != nil {
		t.Fatalf("create the member account: %v", err)
	}
	token, _ := controlPlaneSignIn(t, ctx, service, member, created.OneTimePassword)
	if err := service.ChangePassword(ctx, token, created.OneTimePassword, memberKey); err != nil {
		t.Fatalf("replace the member's one-time password: %v", err)
	}
	token, session := controlPlaneSignIn(t, ctx, service, member, memberKey)
	return token, session
}

// controlPlaneSignIn trades one password for a session token and its identity.
func controlPlaneSignIn(t *testing.T, ctx context.Context, service *identity.Service,
	username, password string) (string, identity.Session) {
	t.Helper()
	login, err := service.Login(ctx, username, password)
	if err != nil {
		t.Fatalf("sign %s in: %v", username, err)
	}
	return login.Token, login.Session
}

// createApplication stores one application whose owner and visibility decide
// whether the member can read it (KOSD-C-59).
func createApplication(t *testing.T, cluster *harness.Cluster, name, owner string, members ...string) {
	t.Helper()
	listed := make([]any, 0, len(members))
	for _, account := range members {
		listed = append(listed, account)
	}
	cluster.Create(t, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/v1beta1",
		"kind":       "Application",
		"metadata":   map[string]any{"name": name, "namespace": harness.Namespace},
		"spec": map[string]any{
			"owner": owner,
			"visibility": map[string]any{
				"members":     listed,
				"allowGuests": false,
			},
		},
	}})
}

// appTokenCall sends one request with a token and the application's origin.
func appTokenCall(t *testing.T, server *httptest.Server, method, path, token string,
	body any) (int, map[string]any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode the request body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, server.URL+path, reader)
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Origin", appEntry)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the response: %v", err)
	}
	decoded := map[string]any{}
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &decoded); err != nil {
			t.Fatalf("decode %s: %v", payload, err)
		}
	}
	return response.StatusCode, decoded
}

// listApplications reads the collection as one session.
func listApplications(t *testing.T, server *httptest.Server, token string) map[string]any {
	t.Helper()
	status, body := appTokenCall(t, server, http.MethodGet,
		"/api/v1/resources/Application?namespace="+harness.Namespace, token, nil)
	if status != http.StatusOK {
		t.Fatalf("list applications = %d %v", status, body)
	}
	return body
}

// applicationNames lists the application names in one collection read.
func applicationNames(t *testing.T, body map[string]any) []string {
	t.Helper()
	names := make([]string, 0, len(harness.Items(t, body)))
	for _, item := range harness.Items(t, body) {
		names = append(names, harness.String(item, "object", "metadata", "name"))
	}
	sort.Strings(names)
	return names
}
