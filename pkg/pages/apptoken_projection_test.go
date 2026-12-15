package pages

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

const projectionOrigin = "https://app-center.example.test"

// projectedApplication is the row value shape a product reader projects with
// per-instance links (APPSTORE-C-86, KOSD-C-85).
type projectedApplication struct {
	Namespace string            `json:"namespace"`
	Name      string            `json:"name"`
	Phase     string            `json:"phase"`
	Links     map[string]string `json:"links,omitempty"`
}

// projectionLinks returns the links one installed application row carries: the
// three instance operations outside the token read surface and two declared
// reads the token may follow.
func projectionLinks(namespace, name string) map[string]string {
	base := "/api/v1/instances/" + namespace + "/" + name
	return map[string]string{
		"rollbackPreflight":  base + "/rollback-preflight",
		"uninstallPreflight": base + "/uninstall-preflight",
		"changes":            base + "/changes",
		"logs":               "/api/v1/logs/" + namespace + "/" + name,
		"page":               "/api/v1/pages/app-center",
	}
}

// projectionPage declares the page used by the projection cases: one row-wise
// server item with write actions and one local item carrying an entry.
func projectionPage() declarations {
	return declarations{{
		ID: "app-center", Title: "应用中心", Location: "panel",
		Items: []extension.PageItem{
			{ID: "installed", Label: "已安装应用", Source: extension.PageSourceComputed, Reference: "demo/installed", Action: "upgrade"},
			{ID: "entries", Label: "可安装应用", Source: extension.PageSourceLocal, Store: "entries", Action: "install"},
		},
		Actions: []extension.Action{
			{ID: "install", Method: http.MethodPost, Path: "/api/v1/resources/Application"},
			{ID: "upgrade", Method: http.MethodPut, Path: "/api/v1/resources/Application"},
			{ID: "uninstall", Method: http.MethodDelete, Path: "/api/v1/resources/Application", RequiredRole: string(write.RoleOwner)},
		},
	}}
}

// projectionRows returns the two installed application rows for one reader
// identity. The source judges writability per session: Owner writes both,
// alice writes only her application, bob and the guest write neither.
func projectionRows(session identity.Session) []Row {
	shared := projectedApplication{
		Namespace: "apps", Name: "shared", Phase: "Ready",
		Links: projectionLinks("apps", "shared"),
	}
	other := projectedApplication{
		Namespace: "apps2", Name: "shared", Phase: "Degraded",
		Links: map[string]string{
			"rollbackPreflight":  "/api/v1/instances/apps2/shared/rollback-preflight",
			"uninstallPreflight": "/api/v1/instances/apps2/shared/uninstall-preflight",
			"changes":            "/api/v1/instances/apps2/shared/changes",
		},
	}
	const noWrite = "当前会话没有该实例的写权限"
	switch session.Username {
	case "root":
		return []Row{{Value: shared, Writable: true}, {Value: other, Writable: true}}
	case "alice":
		return []Row{{Value: shared, Writable: true}, {Value: other, Writable: false, Reason: "只拥有另一个实例"}}
	default:
		return []Row{{Value: shared, Writable: false, Reason: noWrite}, {Value: other, Writable: false, Reason: noWrite}}
	}
}

// projectionAPI builds the page surface over the projection page.
func projectionAPI(now time.Time) *API {
	service := New(projectionPage(), Config{
		Readings: readingsFunc(func(_ context.Context, session identity.Session, _ extension.PageItem) (Reading, *controlplane.Error) {
			rows := projectionRows(session)
			values := make([]projectedApplication, 0, len(rows))
			for _, row := range rows {
				values = append(values, row.Value.(projectedApplication))
			}
			return Reading{Value: values, ObservedAt: now, Rows: rows}, nil
		}),
		Now: func() time.Time { return now },
	})
	return NewAPI(service, controlplane.AllowAll{})
}

// projectionTokenVerifier answers one fixed application token per identity.
type projectionTokenVerifier map[string]apptoken.Binding

// Verify implements apptoken.Verifier.
func (v projectionTokenVerifier) Verify(_ context.Context, token string) (apptoken.Binding, error) {
	binding, ok := v[token]
	if !ok {
		return apptoken.Binding{}, apptoken.ErrInvalid
	}
	return binding, nil
}

// openProjectionTokenServer mounts the page surface behind the identity gate
// with the four accounts the projection cases use (KOSD-C-86).
func openProjectionTokenServer(t *testing.T, api *API) *httptest.Server {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store, err := identity.Open(ctx, identity.OpenOptions{
		Path: filepath.Join(t.TempDir(), "kos.db"),
		Now:  clock,
	})
	if err != nil {
		t.Fatalf("open the identity store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	users := map[string]write.Role{
		"root": write.RoleOwner, "alice": write.RoleMember,
		"bob": write.RoleMember, "visitor": write.RoleGuest,
	}
	for username, role := range users {
		if err := store.CreateUser(ctx, identity.User{
			ID: "user-" + username, Username: username, Role: role,
			PasswordHash: "digest", CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatalf("seed the %s account: %v", username, err)
		}
	}
	service := identity.New(store, identity.Config{Now: clock})
	tokens := projectionTokenVerifier{}
	for username := range users {
		tokens["token-"+username] = apptoken.Binding{
			AppID: "app-center", Extension: "demo.apps", Account: username,
			WindowID: "w1", Origin: projectionOrigin,
			Grants: []apptoken.Grant{{Group: "kos.tsic.top", Kind: "Application"}},
		}
	}
	accounts := identity.NewAPIWithAppTokens(service, tokens, nil).Handler(api.Handler())
	server := httptest.NewServer(api.RefuseWrites(accounts))
	t.Cleanup(server.Close)
	return server
}

// serviceTokenCall reads one page path through the identity gate.
func serviceTokenCall(t *testing.T, server *httptest.Server, token, path string) map[string]any {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Origin", projectionOrigin)
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the response: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d %s, want 200", path, response.StatusCode, payload)
	}
	return decodeProjectionMap(t, payload)
}

// serviceSessionCall reads one page path under a console session.
func serviceSessionCall(t *testing.T, api *API, session identity.Session, path string) map[string]any {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, path, nil)
	request = request.WithContext(identity.WithSession(request.Context(), session))
	recorder := httptest.NewRecorder()
	api.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET %s as %s = %d %s, want 200", path, session.Username, recorder.Code, recorder.Body.String())
	}
	return decodeProjectionMap(t, recorder.Body.Bytes())
}

// decodeProjectionMap decodes one JSON object response.
func decodeProjectionMap(t *testing.T, payload []byte) map[string]any {
	t.Helper()
	decoded := map[string]any{}
	decoder := json.NewDecoder(strings.NewReader(string(payload)))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		t.Fatalf("decode %s: %v", payload, err)
	}
	return decoded
}

// projectionItems indexes page items by identity.
func projectionItems(t *testing.T, page map[string]any) map[string]map[string]any {
	t.Helper()
	rawItems, ok := page["items"].([]any)
	if !ok {
		t.Fatalf("page carries no items array: %v", page)
	}
	items := map[string]map[string]any{}
	for _, raw := range rawItems {
		item, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("page item = %v, want an object", raw)
		}
		id, _ := item["id"].(string)
		items[id] = item
	}
	return items
}

// assertNoForbiddenKeys walks one decoded page response and rejects the write
// surface keys a window token must never receive (KOSD-C-85, APPSTORE-C-86).
func assertNoForbiddenKeys(t *testing.T, value any) {
	t.Helper()
	switch typed := value.(type) {
	case map[string]any:
		for key, entry := range typed {
			switch key {
			case "entry", "rollbackPreflight", "uninstallPreflight", "changes":
				t.Fatalf("window page response carries forbidden key %q: %v", key, typed)
			}
			if key == "writable" && entry == true {
				t.Fatalf("window page response carries writable true: %v", typed)
			}
			assertNoForbiddenKeys(t, entry)
		}
	case []any:
		for _, entry := range typed {
			assertNoForbiddenKeys(t, entry)
		}
	}
}

// assertWindowLinks checks one sanitized row value keeps only token-readable
// links and preserves the readable fields.
func assertWindowLinks(t *testing.T, value map[string]any, namespace, name, phase string, wantLinks []string) {
	t.Helper()
	if value["namespace"] != namespace || value["name"] != name || value["phase"] != phase {
		t.Fatalf("readable fields = %v, want %s/%s %s", value, namespace, name, phase)
	}
	links, found := value["links"]
	if len(wantLinks) == 0 {
		if found {
			t.Fatalf("links = %v, want the key omitted", links)
		}
		return
	}
	if !found {
		t.Fatalf("links missing, want %v", wantLinks)
	}
	got, ok := links.(map[string]any)
	if !ok || len(got) != len(wantLinks) {
		t.Fatalf("links = %v, want exactly %v", links, wantLinks)
	}
	for _, key := range wantLinks {
		if _, ok := got[key]; !ok {
			t.Fatalf("links = %v, want %q preserved", got, key)
		}
	}
}

// TestApplicationTokenPageProjection__omitsWriteSurfaceAndMarksRowsReadOnly
// covers KOSD-C-85, APPSTORE-C-86 and APPSTORE-TC-174/175 for Owner, both
// Members and Guest: the single page and the page collection carry no actions,
// entries, write links or writable rows while keeping readable values.
func TestApplicationTokenPageProjection__omitsWriteSurfaceAndMarksRowsReadOnly(t *testing.T) {
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	api := projectionAPI(now)
	server := openProjectionTokenServer(t, api)
	for _, username := range []string{"root", "alice", "bob", "visitor"} {
		t.Run(username, func(t *testing.T) {
			token := "token-" + username
			page := serviceTokenCall(t, server, token, "/api/v1/pages/app-center")
			assertNoForbiddenKeys(t, page)
			if actions, found := page["actions"]; found {
				list, ok := actions.([]any)
				if !ok || len(list) != 0 {
					t.Fatalf("actions = %v, want empty or omitted", actions)
				}
			}
			items := projectionItems(t, page)
			installed, found := items["installed"]
			if !found {
				t.Fatal("page carries no installed item")
			}
			if installed["rowWise"] != true {
				t.Fatalf("installed item = %v, want a row-wise item", installed)
			}
			if _, found := installed["entry"]; found {
				t.Fatalf("installed item entry = %v, want omitted", installed["entry"])
			}
			// The item value keeps both readable rows and drops every
			// unreadable link at the value level too.
			if values, ok := installed["value"].([]any); !ok || len(values) != 2 {
				t.Fatalf("installed item value = %v, want two rows", installed["value"])
			} else {
				first, _ := values[0].(map[string]any)
				second, _ := values[1].(map[string]any)
				assertWindowLinks(t, first, "apps", "shared", "Ready", []string{"logs", "page"})
				assertWindowLinks(t, second, "apps2", "shared", "Degraded", nil)
			}
			rows, ok := installed["rows"].([]any)
			if !ok || len(rows) != 2 {
				t.Fatalf("installed rows = %v, want two rows", installed["rows"])
			}
			for index, raw := range rows {
				row, _ := raw.(map[string]any)
				if _, found := row["entry"]; found {
					t.Fatalf("row %d entry = %v, want omitted", index, row["entry"])
				}
				if writable, ok := row["writable"].(bool); !ok || writable {
					t.Fatalf("row %d writable = %v, want false", index, row["writable"])
				}
				if row["reason"] != appTokenReadOnlyReason {
					t.Fatalf("row %d reason = %v, want %q", index, row["reason"], appTokenReadOnlyReason)
				}
				value, _ := row["value"].(map[string]any)
				if index == 0 {
					assertWindowLinks(t, value, "apps", "shared", "Ready", []string{"logs", "page"})
				} else {
					assertWindowLinks(t, value, "apps2", "shared", "Degraded", nil)
				}
			}
			entries, found := items["entries"]
			if !found {
				t.Fatal("page carries no entries item")
			}
			if _, found := entries["entry"]; found {
				t.Fatalf("entries item entry = %v, want omitted", entries["entry"])
			}

			collection := serviceTokenCall(t, server, token, "/api/v1/pages")
			assertNoForbiddenKeys(t, collection)
			listed, ok := collection["items"].([]any)
			if !ok || len(listed) != 1 {
				t.Fatalf("collection = %v, want one page", collection)
			}
			summary, _ := listed[0].(map[string]any)
			if actions, found := summary["actions"]; found {
				list, ok := actions.([]any)
				if !ok || len(list) != 0 {
					t.Fatalf("collection actions = %v, want empty or omitted", actions)
				}
			}
		})
	}
}

// TestConsoleSessionPageProjection__keepsRoleActionsAndRowWritability pins
// KOSD-C-53, KOSD-C-59 and APPSTORE-C-86's console half: Owner, the owning
// Member, a non-writing Member and Guest keep role actions, row entries, row
// reasons and every source link on both the single page and the collection.
func TestConsoleSessionPageProjection__keepsRoleActionsAndRowWritability(t *testing.T) {
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	api := projectionAPI(now)
	const noWrite = "当前会话没有该实例的写权限"
	cases := []struct {
		username       string
		session        identity.Session
		actions        int
		seesUninstall  bool
		sharedWritable bool
		sharedReason   string
		otherWritable  bool
		otherReason    string
	}{
		{username: "root", session: identity.Session{Username: "root", Role: write.RoleOwner},
			actions: 3, seesUninstall: true, sharedWritable: true, otherWritable: true},
		{username: "alice", session: identity.Session{Username: "alice", Role: write.RoleMember},
			actions: 2, sharedWritable: true, otherWritable: false, otherReason: "只拥有另一个实例"},
		{username: "bob", session: identity.Session{Username: "bob", Role: write.RoleMember},
			actions: 2, sharedWritable: false, sharedReason: noWrite, otherWritable: false, otherReason: noWrite},
		{username: "visitor", session: identity.Session{Username: "visitor", Role: write.RoleGuest},
			actions: 2, sharedWritable: false, sharedReason: noWrite, otherWritable: false, otherReason: noWrite},
	}
	for _, testCase := range cases {
		t.Run(testCase.username, func(t *testing.T) {
			page := serviceSessionCall(t, api, testCase.session, "/api/v1/pages/app-center")
			actions, ok := page["actions"].([]any)
			if !ok || len(actions) != testCase.actions {
				t.Fatalf("actions = %v, want %d", page["actions"], testCase.actions)
			}
			seesUninstall := false
			for _, raw := range actions {
				action, _ := raw.(map[string]any)
				if action["id"] == "uninstall" {
					seesUninstall = true
				}
				entry, _ := action["entry"].(map[string]any)
				if entry["path"] != "/api/v1/resources/Application" {
					t.Fatalf("action = %v, want the control-plane entry", action)
				}
			}
			if seesUninstall != testCase.seesUninstall {
				t.Fatalf("uninstall action present = %v, want %v", seesUninstall, testCase.seesUninstall)
			}
			items := projectionItems(t, page)
			installed := items["installed"]
			entries := items["entries"]
			if entry, ok := entries["entry"].(map[string]any); !ok || entry["method"] != http.MethodPost {
				t.Fatalf("entries item = %v, want its install entry", entries)
			}
			rows, ok := installed["rows"].([]any)
			if !ok || len(rows) != 2 {
				t.Fatalf("installed rows = %v, want two rows", installed["rows"])
			}
			for index, raw := range rows {
				row, _ := raw.(map[string]any)
				value, _ := row["value"].(map[string]any)
				links, _ := value["links"].(map[string]any)
				wantLinks := map[string]string{
					"rollbackPreflight":  "/api/v1/instances/",
					"uninstallPreflight": "/api/v1/instances/",
					"changes":            "/api/v1/instances/",
				}
				for key, prefix := range wantLinks {
					link, _ := links[key].(string)
					if !strings.HasPrefix(link, prefix) {
						t.Fatalf("row %d links = %v, want %q preserved for the console", index, links, key)
					}
				}
				writable := testCase.sharedWritable
				reason := testCase.sharedReason
				if index == 1 {
					writable = testCase.otherWritable
					reason = testCase.otherReason
				}
				if got, _ := row["writable"].(bool); got != writable {
					t.Fatalf("row %d writable = %v, want %v", index, row["writable"], writable)
				}
				if reason == "" {
					entry, ok := row["entry"].(map[string]any)
					if !ok || entry["path"] != "/api/v1/resources/Application" {
						t.Fatalf("writable row %d = %v, want the upgrade entry", index, row)
					}
					if _, found := row["reason"]; found {
						t.Fatalf("writable row %d carries reason %v", index, row["reason"])
					}
				} else {
					if _, found := row["entry"]; found {
						t.Fatalf("read-only row %d entry = %v, want omitted", index, row["entry"])
					}
					if row["reason"] != reason {
						t.Fatalf("read-only row %d reason = %v, want %q", index, row["reason"], reason)
					}
				}
			}

			collection := serviceSessionCall(t, api, testCase.session, "/api/v1/pages")
			listed, ok := collection["items"].([]any)
			if !ok || len(listed) != 1 {
				t.Fatalf("collection = %v, want one page", collection)
			}
			summary, _ := listed[0].(map[string]any)
			listActions, ok := summary["actions"].([]any)
			if !ok || len(listActions) != testCase.actions {
				t.Fatalf("collection actions = %v, want %d", summary["actions"], testCase.actions)
			}
		})
	}
}

// TestApplicationTokenValueProjection__keepsOnlyReadableLinks covers the link
// rule for nested values: a write or token-unreachable link is omitted, a
// declared read link stays, and a non-object value is left unchanged.
func TestApplicationTokenValueProjection__keepsOnlyReadableLinks(t *testing.T) {
	value := map[string]any{
		"name": "shared",
		"links": map[string]any{
			"changes":           "/api/v1/instances/apps/shared/changes",
			"rollbackPreflight": "/api/v1/instances/apps/shared/rollback-preflight",
			"write":             "/api/v1/action-requests",
			"absolute":          "https://evil.example.test/api/v1/logs/apps/shared",
			"logs":              "/api/v1/logs/apps/shared",
		},
		"nested": []any{
			map[string]any{"links": map[string]any{"page": "/api/v1/pages/app-center", "changes": "/api/v1/instances/apps/shared/changes"}},
		},
	}
	projected, ok := appTokenValue(value).(map[string]any)
	if !ok {
		t.Fatalf("projected value = %T, want a map", appTokenValue(value))
	}
	links, _ := projected["links"].(map[string]any)
	if len(links) != 1 || links["logs"] != "/api/v1/logs/apps/shared" {
		t.Fatalf("links = %v, want only the declared logs read", links)
	}
	nested := projected["nested"].([]any)[0].(map[string]any)["links"].(map[string]any)
	if len(nested) != 1 || nested["page"] != "/api/v1/pages/app-center" {
		t.Fatalf("nested links = %v, want only the declared page read", nested)
	}
	if got := appTokenValue("plain"); got != "plain" {
		t.Fatalf("plain value = %v, want unchanged", got)
	}
	withoutReads := appTokenValue(map[string]any{"links": map[string]any{"changes": "/api/v1/instances/apps/shared/changes"}}).(map[string]any)
	if _, found := withoutReads["links"]; found {
		t.Fatalf("links-only value = %v, want the links key omitted", withoutReads)
	}
}
