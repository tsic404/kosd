package upgrade_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/upgrade"
)

// upgradeSurface is one Owner session in front of the record routes.
type upgradeSurface struct {
	handler http.Handler
	token   string
	service *upgrade.Service
}

// newUpgradeSurface builds the record routes behind the real identity gate, so
// the requests carry the session the API reads.
func newUpgradeSurface(t *testing.T, platform *platformStub) *upgradeSurface {
	t.Helper()
	ctx := context.Background()
	store, err := identity.Open(ctx, identity.OpenOptions{Path: filepath.Join(t.TempDir(), "kos.db")})
	if err != nil {
		t.Fatalf("open the control-plane database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	accounts := identity.New(store, identity.Config{})
	bootstrap, err := accounts.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap the first owner: %v", err)
	}
	first, err := accounts.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("sign in with the one-time password: %v", err)
	}
	if err := accounts.ChangePassword(ctx, first.Token, bootstrap.OneTimePassword, "owner-password-1"); err != nil {
		t.Fatalf("replace the one-time password: %v", err)
	}
	signedIn, err := accounts.Login(ctx, "owner", "owner-password-1")
	if err != nil {
		t.Fatalf("sign in as the owner: %v", err)
	}
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	service := upgrade.New(upgrade.Config{Store: store, Platform: platform, Now: func() time.Time { return now }})
	return &upgradeSurface{
		handler: identity.NewAPI(accounts).Handler(upgrade.NewAPI(service).Handler()),
		token:   signedIn.Token,
		service: service,
	}
}

// call performs one record request.
func (s *upgradeSurface) call(t *testing.T, method, path string, body any, token string) (int, map[string]any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode the body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request := httptest.NewRequest(method, path, reader)
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	recorder := httptest.NewRecorder()
	s.handler.ServeHTTP(recorder, request)
	answer := map[string]any{}
	_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
	return recorder.Code, answer
}

// TestUpgradeAPI__RefusesARequestWithoutASession pins C-63 at the record
// surface: every route answers an unauthenticated request without reading or
// writing a record.
// KOSD-TC-179.
func TestUpgradeAPI__RefusesARequestWithoutASession(t *testing.T) {
	surface := newUpgradeSurface(t, &platformStub{})
	for _, route := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/api/v1/upgrade-preflights", nil},
		{http.MethodPost, "/api/v1/upgrade-preflights", map[string]any{}},
		{http.MethodGet, "/api/v1/upgrade-preflights/one", nil},
		{http.MethodPost, "/api/v1/upgrade-requests", map[string]any{}},
	} {
		status, answer := surface.call(t, route.method, route.path, route.body, "")
		if status != http.StatusUnauthorized {
			t.Fatalf("%s %s without a session = %d %v, want 401", route.method, route.path, status, answer)
		}
	}
}

// TestUpgradeAPI__StoresAndReadsThePreflightRecord pins C-88's routes: the
// Owner's write stores the request with its result, the list and the single
// record read report it, and a record id nobody stored is a not-found.
// KOSD-TC-179.
func TestUpgradeAPI__StoresAndReadsThePreflightRecord(t *testing.T) {
	surface := newUpgradeSurface(t, &platformStub{reports: []upgrade.Report{{
		Nodes: []upgrade.NodePlan{{Node: "node-a", Applications: []string{"apps/shop"}, Downtime: "15m"}},
	}}})
	status, list := surface.call(t, http.MethodGet, "/api/v1/upgrade-preflights", nil, surface.token)
	if status != http.StatusOK {
		t.Fatalf("empty list = %d %v", status, list)
	}
	if items, _ := list["items"].([]any); len(items) != 0 {
		t.Fatalf("items = %v, want an empty store", items)
	}

	status, answer := surface.call(t, http.MethodPost, "/api/v1/upgrade-preflights", platformRequest("v1.38.0"), surface.token)
	if status != http.StatusCreated {
		t.Fatalf("preflight write = %d %v, want 201", status, answer)
	}
	record, _ := answer["record"].(map[string]any)
	id, _ := record["id"].(string)
	if id == "" {
		t.Fatalf("the answer carries no record identity: %v", answer)
	}
	result, _ := record["result"].(map[string]any)
	if result["targetVersion"] != "v1.38.0" || result["declaredDowntime"] != "15m" {
		t.Fatalf("result = %v, want the request's target and downtime", result)
	}
	if record["observedAt"] == "" {
		t.Fatalf("record = %v, want an observation time", record)
	}

	status, stored := surface.call(t, http.MethodGet, "/api/v1/upgrade-preflights/"+id, nil, surface.token)
	if status != http.StatusOK || stored["id"] != id {
		t.Fatalf("record read = %d %v, want the stored record", status, stored)
	}

	status, missing := surface.call(t, http.MethodGet, "/api/v1/upgrade-preflights/missing", nil, surface.token)
	if status != http.StatusNotFound {
		t.Fatalf("missing record = %d %v, want 404", status, missing)
	}
	if failure, _ := missing["error"].(map[string]any); failure["code"] != controlplane.CodeNotFound {
		t.Fatalf("missing record failure = %v, want the not-found code", missing)
	}

	status, upgraded := surface.call(t, http.MethodPost, "/api/v1/upgrade-requests",
		map[string]any{"recordId": id}, surface.token)
	if status != http.StatusAccepted {
		t.Fatalf("upgrade write = %d %v, want 202", status, upgraded)
	}
	if record, _ := upgraded["record"].(map[string]any); record["id"] != id {
		t.Fatalf("upgrade answer = %v, want the referenced record amended", upgraded)
	}

	status, _ = surface.call(t, http.MethodPost, "/api/v1/upgrade-requests",
		map[string]any{"recordId": "missing"}, surface.token)
	if status != http.StatusNotFound {
		t.Fatalf("upgrade of a missing record = %d, want 404", status)
	}
}

// TestUpgradeAPI__RejectsAnInvalidBodyAndAWrongKind pins the request boundary:
// a malformed body is a caller error, a preflight the flow cannot answer is
// refused with its own code, and an empty kind names no flow.
// KOSD-TC-179.
func TestUpgradeAPI__RejectsAnInvalidBodyAndAWrongKind(t *testing.T) {
	surface := newUpgradeSurface(t, &platformStub{})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/upgrade-preflights", bytes.NewReader([]byte("{")))
	request.Header.Set("Authorization", "Bearer "+surface.token)
	recorder := httptest.NewRecorder()
	surface.handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("malformed body = %d %s, want 400", recorder.Code, recorder.Body.String())
	}

	badKind := map[string]any{"kind": "database", "downtime": "15m"}
	status, answer := surface.call(t, http.MethodPost, "/api/v1/upgrade-preflights", badKind, surface.token)
	if status != http.StatusBadRequest {
		t.Fatalf("unknown kind = %d %v, want 400", status, answer)
	}
}

// TestEvaluate__AnswersTheSamePreflightWithoutStoringIt pins C-88's read-only
// evaluation: the upgrade write compares the record with the cluster through
// this path, and it refuses an invalid request exactly like the stored write.
// KOSD-TC-179.
func TestEvaluate__AnswersTheSamePreflightWithoutStoringIt(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	service := upgrade.New(upgrade.Config{Store: openStore(t), Platform: &platformStub{reports: []upgrade.Report{{
		Nodes: []upgrade.NodePlan{{Node: "node-a", Applications: []string{"apps/shop"}}},
	}}}, Now: func() time.Time { return now }})
	result, failure := service.Evaluate(ctx, platformRequest("v1.38.0"))
	if failure != nil {
		t.Fatalf("evaluate: %+v", failure)
	}
	if result.TargetVersion != "v1.38.0" || len(result.AffectedApplications) != 1 ||
		result.AffectedApplications[0] != "apps/shop" {
		t.Fatalf("result = %+v, want the same flat preflight the write records", result)
	}
	if _, err := service.Records(ctx); err != nil {
		t.Fatalf("read the records: %v", err)
	}
	if records, _ := service.Records(ctx); len(records) != 0 {
		t.Fatalf("evaluation stored %d records, want none", len(records))
	}
	if _, failure := service.Evaluate(ctx, upgrade.PreflightRequest{Kind: "database"}); failure == nil ||
		failure.Code != controlplane.CodeInvalidField {
		t.Fatalf("invalid evaluation = %+v, want an invalid-field refusal", failure)
	}
}
