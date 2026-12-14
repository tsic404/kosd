package application_token_access

import (
	"context"
	"net/http"
	"sort"
	"testing"
	"time"

	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/kernel"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/pages/cluster"
	"github.com/tsic404/kosd/pkg/panel"
	"github.com/tsic404/kosd/pkg/write"
	"github.com/tsic404/kosd/tests/integration/harness"
)

// applicationPageReadings projects the applications and endpoints one page read
// may see through the same cluster visibility rule the shipped pages use. A
// read carrying an application token therefore projects the token's class
// grants and issue-time range on every class, not only on the account's current
// visibility (KOSD-C-85).
type applicationPageReadings struct {
	dynamic dynamic.Interface
}

// Read implements pages.Readings. The item chooses the class, so one page
// projects two classes and the application token's per-class decision is
// observable on each.
func (r applicationPageReadings) Read(ctx context.Context, session identity.Session, item extension.PageItem) (pages.Reading, *controlplane.Error) {
	kind := "Application"
	if item.ID == "endpoints" {
		kind = "Endpoint"
	}
	reader := &cluster.Reader{Dynamic: r.dynamic}
	objects, failure := reader.List(ctx, kind, harness.Namespace)
	if failure != nil {
		return pages.Reading{}, failure
	}
	names := make([]string, 0, len(objects))
	for _, object := range objects {
		visible, failure := reader.Visible(ctx, session, kind, object)
		if failure != nil {
			return pages.Reading{}, failure
		}
		if visible {
			names = append(names, harness.String(object, "metadata", "name"))
		}
	}
	sort.Strings(names)
	return pages.Reading{Value: names, ObservedAt: time.Now()}, nil
}

// pageItemNames reads the names one page item projects.
func pageItemNames(t *testing.T, body map[string]any, itemID string) []string {
	t.Helper()
	items, _ := body["items"].([]any)
	for _, raw := range items {
		item, _ := raw.(map[string]any)
		if harness.String(item, "id") != itemID {
			continue
		}
		values, _ := item["value"].([]any)
		names := make([]string, 0, len(values))
		for _, value := range values {
			name, _ := value.(string)
			names = append(names, name)
		}
		return names
	}
	t.Fatalf("page carries no %s item: %v", itemID, body)
	return nil
}

// TestApplicationTokenPageRead__stays_inside_the_issue_time_range is
// KOSD-C-85's read-projection rule at the production gate: an application token
// reads a declared page, the page renders for the token's account, and a row
// the account can read now but the token was not issued for stays hidden.
func TestApplicationTokenPageRead__stays_inside_the_issue_time_range(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallCRD(t, widgetsGroup, "v1", "Widget", "widgets", true)
	installation := cluster.InstallPackage(t, "widgets", declaration(), extension.MemoryArtifacts{})
	projection := kernel.NewProjection()
	projection.Publish(installation.Registry())
	application(t, cluster, "shop-app", "owner", "member")
	application(t, cluster, "theirs-app", "someone-else")
	cluster.Create(t, harness.EndpointIn(harness.Namespace, "shop-endpoint", harness.ManagedLabels(), map[string]any{
		"kind": string(v1beta1.EndpointKindHTTPHost), "targetApp": "shop-app", "host": "shop.test",
	}))

	server, _, _, accounts, _ := productionServer(t, cluster, projection, func(config *panel.Config) {
		config.Products = []panel.Product{{
			Identifier: extensionID,
			Readings:   applicationPageReadings{dynamic: cluster.Dynamic},
		}}
	})
	bootstrap, err := accounts.BootstrapOwner(context.Background(), "owner")
	if err != nil {
		t.Fatalf("prepare the first Owner: %v", err)
	}
	owner := signIn(t, server, "owner", bootstrap.OneTimePassword, "owner-password")
	status, body := call(t, server, http.MethodPost, "/api/v1/accounts", owner, map[string]any{
		"username": "member", "role": string(write.RoleMember),
	}, nil)
	if status != http.StatusCreated {
		t.Fatalf("create the member account = %d %v, want 201", status, body)
	}
	oneTime, _ := body["oneTimePassword"].(string)
	member := signIn(t, server, "member", oneTime, "member-password")

	status, window := call(t, server, http.MethodPost, "/api/v1/app-tokens", member, map[string]any{
		"application": "shop", "extension": extensionID, "windowId": "window-1", "origin": shopOrigin,
	}, nil)
	if status != http.StatusCreated {
		t.Fatalf("take the window token = %d %v, want 201", status, window)
	}
	token, _ := window["token"].(string)
	if token == "" {
		t.Fatalf("the window token response carries no token: %v", window)
	}

	// The session reads the page the account may see; the application token
	// reads the same page for the same account.
	status, sessionPage := call(t, server, http.MethodGet, "/api/v1/pages/applications", member, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("page read with the session = %d %v, want 200", status, sessionPage)
	}
	if got, want := pageItemNames(t, sessionPage, "visible"), []string{"shop-app"}; !equalStrings(got, want) {
		t.Fatalf("session page rows = %v, want %v", got, want)
	}
	status, tokenPage := call(t, server, http.MethodGet, "/api/v1/pages/applications", token, nil,
		map[string]string{"Origin": shopOrigin})
	if status != http.StatusOK {
		t.Fatalf("page read with the application token = %d %v, want 200", status, tokenPage)
	}
	if got, want := pageItemNames(t, tokenPage, "visible"), []string{"shop-app"}; !equalStrings(got, want) {
		t.Fatalf("application token page rows = %v, want %v", got, want)
	}
	// The page also projects a class the token was never issued for. The
	// session sees the endpoint; the application token does not, because its
	// issue-time grants cover only the Application class (KOSD-C-85).
	if got, want := pageItemNames(t, sessionPage, "endpoints"), []string{"shop-endpoint"}; !equalStrings(got, want) {
		t.Fatalf("session page endpoints = %v, want %v", got, want)
	}
	if got := pageItemNames(t, tokenPage, "endpoints"); len(got) != 0 {
		t.Fatalf("application token page endpoints = %v, want none outside its grants", got)
	}

	// A visibility the account gains after issuance does not widen the token:
	// the session sees the new row, the token keeps its issue-time range.
	application(t, cluster, "late-app", "member")
	status, sessionPage = call(t, server, http.MethodGet, "/api/v1/pages/applications", member, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("page read with the session after the new application = %d %v", status, sessionPage)
	}
	if got, want := pageItemNames(t, sessionPage, "visible"), []string{"late-app", "shop-app"}; !equalStrings(got, want) {
		t.Fatalf("session page rows = %v, want %v", got, want)
	}
	status, tokenPage = call(t, server, http.MethodGet, "/api/v1/pages/applications", token, nil,
		map[string]string{"Origin": shopOrigin})
	if status != http.StatusOK {
		t.Fatalf("page read with the application token after the new application = %d %v", status, tokenPage)
	}
	if got, want := pageItemNames(t, tokenPage, "visible"), []string{"shop-app"}; !equalStrings(got, want) {
		t.Fatalf("application token page rows = %v, want the issue-time range %v", got, want)
	}

	// A missing origin is not the declared entry origin, so the page read is
	// refused rather than rendered for the token (KOSD-C-87).
	status, body = call(t, server, http.MethodGet, "/api/v1/pages/applications", token, nil, nil)
	if status != http.StatusForbidden || harness.String(body, "error", "code") != "permission_denied" {
		t.Fatalf("page read without an origin = %d %v, want 403 permission_denied", status, body)
	}
	// A write method on the page surface is refused before the gate runs, so no
	// application token turns a page read into a write (KOSD-C-85, KOSD-C-89).
	status, body = call(t, server, http.MethodPost, "/api/v1/pages/applications", token, map[string]any{},
		map[string]string{"Origin": shopOrigin})
	if status != http.StatusMethodNotAllowed || harness.String(body, "error", "code") != "page_read_only" {
		t.Fatalf("write on the page surface = %d %v, want the page read-only refusal", status, body)
	}
}

// equalStrings reports whether two string slices carry the same order.
func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
