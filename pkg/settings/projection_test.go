package settings

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
)

// failingValues is a value store that cannot answer.
type failingValues struct{ err error }

// SettingValues implements Values.
func (f failingValues) SettingValues(context.Context, string, string) (map[string]string, error) {
	return nil, f.err
}

// SetSettingValue implements Values.
func (f failingValues) SetSettingValue(context.Context, string, string, string, string) error {
	return f.err
}

// nodeSetting is the node-scoped editable item the cases act on.
func nodeSetting() extension.Setting {
	return extension.Setting{ID: "node-agent-port", Scope: extension.SettingScopeNode, Writer: extension.SettingWriterUser, Editable: true}
}

// TestItems__NodeScopedItemReadsTheNamedNodesValue covers KOSD-TC-7 / KOSD-AC-3:
// a node-scoped item reports the value stored for the named node, its declared
// writer as the source, and an entry whose path carries the node placeholder.
func TestItems__NodeScopedItemReadsTheNamedNodesValue(t *testing.T) {
	values := &memoryValues{stored: map[string]string{
		extension.SettingScopeNode + "\x00node-a\x00node-agent-port": "8080",
	}}
	service := New(declarations{nodeSetting()}, values, Config{})

	items, failure := service.Items(context.Background(), session, "node-a")
	if failure != nil {
		t.Fatalf("items: %v", failure)
	}
	if len(items) != 1 {
		t.Fatalf("items = %+v, want the one declared item", items)
	}
	item := items[0]
	if item.Value != "8080" || item.Source != extension.SettingWriterUser {
		t.Fatalf("item = %+v, want the node's stored value with the user writer as source", item)
	}
	if item.Entry == nil || item.Entry.Method != http.MethodPut ||
		item.Entry.Path != "/api/v1/settings/node-agent-port?node={node}" {
		t.Fatalf("entry = %+v, want the node placeholder path", item.Entry)
	}
	if item.Reason != "" || !item.Editable {
		t.Fatalf("item = %+v, want an editable item without a reason", item)
	}
}

// TestItems__OmitANodeItemWithoutANodeAndReadTheCallersAccount covers KOSD-TC-7 /
// KOSD-AC-3: a list without a node covers the cluster and the caller's own
// account, never a node value resolved cluster-wide.
func TestItems__OmitANodeItemWithoutANodeAndReadTheCallersAccount(t *testing.T) {
	values := &memoryValues{stored: map[string]string{
		extension.SettingScopeUser + "\x00owner\x00theme": "dark",
		extension.SettingScopeCluster + "\x00\x00region":  "eu",
	}}
	service := New(declarations{
		nodeSetting(),
		{ID: "theme", Scope: extension.SettingScopeUser, Writer: extension.SettingWriterUser, Editable: true},
		{ID: "region", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Editable: true},
	}, values, Config{})

	items, failure := service.Items(context.Background(), session, "")
	if failure != nil {
		t.Fatalf("items: %v", failure)
	}
	if len(items) != 2 {
		t.Fatalf("items = %+v, want the cluster and account items only", items)
	}
	if theme := itemByID(t, items, "theme"); theme.Value != "dark" {
		t.Fatalf("theme = %+v, want the caller's own stored value", theme)
	}
	if region := itemByID(t, items, "region"); region.Value != "eu" {
		t.Fatalf("region = %+v, want the cluster value", region)
	}
}

// TestItems__ReportsAValueStoreFailureAsUnavailable covers C-61 with KOSD-TC-7:
// a value store that cannot answer is a retryable control-plane failure, not an
// empty projection.
func TestItems__ReportsAValueStoreFailureAsUnavailable(t *testing.T) {
	service := New(declarations{{ID: "region", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser}}, failingValues{err: errors.New("the database is down")}, Config{})

	_, failure := service.Items(context.Background(), session, "")
	if failure == nil {
		t.Fatal("a failing value store produced a projection")
	}
	if failure.Code != controlplane.CodeDatabaseUnavailable || !failure.Retryable || failure.Stage != controlplane.StageApply {
		t.Fatalf("failure = %+v, want the unavailable answer of C-61", failure)
	}
}

// TestSet__ReportsAValueStoreWriteFailureAsUnavailable covers C-61 with
// KOSD-TC-7: a write the store cannot persist is answered as a retryable
// failure and no value is projected.
func TestSet__ReportsAValueStoreWriteFailureAsUnavailable(t *testing.T) {
	service := New(declarations{{ID: "region", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Editable: true}},
		failingValues{err: errors.New("the database is down")}, Config{})

	_, failure := service.Set(context.Background(), session, "region", "", "eu")
	if failure == nil || failure.Code != controlplane.CodeDatabaseUnavailable || !failure.Retryable {
		t.Fatalf("write = %v, want the unavailable answer of C-61", failure)
	}
}

// TestComponentWithdrawal__RemovesTheItemAndKeepsItsStoredValue covers KOSD-TC-8
// / KOSD-AC-3: the item disappears with the component that declared it, its
// value survives the withdrawal and the item reads it again when the component
// returns.
func TestComponentWithdrawal__RemovesTheItemAndKeepsItsStoredValue(t *testing.T) {
	values := &memoryValues{stored: map[string]string{}}
	declared := declarations{{ID: "cluster-drain-timeout", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Editable: true}}
	service := New(declared, values, Config{})

	if _, failure := service.Set(context.Background(), session, "cluster-drain-timeout", "", "300"); failure != nil {
		t.Fatalf("write the item: %v", failure)
	}

	withdrawn := New(declarations{}, values, Config{})
	if items, failure := withdrawn.Items(context.Background(), session, ""); failure != nil || len(items) != 0 {
		t.Fatalf("items with the component withdrawn = %+v / %v, want none", items, failure)
	}
	if _, failure := withdrawn.Set(context.Background(), session, "cluster-drain-timeout", "", "600"); failure == nil ||
		failure.Code != controlplane.CodeNotFound {
		t.Fatalf("write with the component withdrawn = %v, want not found", failure)
	}

	returned := New(declared, values, Config{})
	items, failure := returned.Items(context.Background(), session, "")
	if failure != nil {
		t.Fatalf("items with the component returned: %v", failure)
	}
	if item := itemByID(t, items, "cluster-drain-timeout"); item.Value != "300" {
		t.Fatalf("item = %+v, want the value stored before the withdrawal", item)
	}
}

// TestReason__NamesTheDeclaredWriterOfAnImmutableItem covers KOSD-TC-7 /
// KOSD-AC-3: an item the user cannot modify carries a reason naming its writer,
// while the declaration's own reason wins when it gives one.
func TestReason__NamesTheDeclaredWriterOfAnImmutableItem(t *testing.T) {
	cases := []struct {
		setting extension.Setting
		want    string
	}{
		{extension.Setting{ID: "controller", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterController},
			"设置项由扩展控制器写入，用户不能修改"},
		{extension.Setting{ID: "kernel", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterKernel},
			"设置项由内核校验器写入，用户不能修改"},
		{extension.Setting{ID: "installed", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Reason: "该项由安装流程写入"},
			"该项由安装流程写入"},
		{extension.Setting{ID: "unknown", Scope: extension.SettingScopeCluster, Writer: "external"},
			"扩展声明该项不可修改"},
	}
	for _, test := range cases {
		if got := reasonOf(test.setting); got != test.want {
			t.Errorf("reasonOf(%q) = %q, want %q", test.setting.ID, got, test.want)
		}
	}
	if got := reasonOf(extension.Setting{ID: "editable", Writer: extension.SettingWriterUser, Editable: true}); got != "" {
		t.Errorf("an editable item carries reason %q", got)
	}
}

// TestClusterValue__ReadsOnlyTheStoredValueOfAClusterScopedItem covers KOSD-TC-7
// / KOSD-AC-3 with C-23 and C-72: a kernel consumer reads the stored cluster
// policy, an undeclared item has no effect, and another scope is an internal
// misuse rather than a value.
func TestClusterValue__ReadsOnlyTheStoredValueOfAClusterScopedItem(t *testing.T) {
	values := &memoryValues{stored: map[string]string{
		extension.SettingScopeCluster + "\x00\x00cluster-drain-timeout": "300",
	}}
	service := New(declarations{
		{ID: "cluster-drain-timeout", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Editable: true},
		nodeSetting(),
	}, values, Config{})

	value, declared, failure := service.ClusterValue(context.Background(), "cluster-drain-timeout")
	if failure != nil || !declared || value != "300" {
		t.Fatalf("cluster value = %q/%v/%v, want the stored 300", value, declared, failure)
	}
	if value, declared, failure := service.ClusterValue(context.Background(), "absent"); failure != nil || declared || value != "" {
		t.Fatalf("undeclared cluster value = %q/%v/%v, want no effect and no error", value, declared, failure)
	}
	if _, declared, failure := service.ClusterValue(context.Background(), nodeSetting().ID); failure == nil ||
		failure.Code != controlplane.CodeInternal || declared {
		t.Fatalf("node-scoped read = %v/%v, want the internal misuse refusal", declared, failure)
	}
}

// TestAPI__RejectsRequestsWithoutASession covers KOSD-TC-7 / KOSD-AC-3 with
// C-63: both settings routes refuse a request the identity middleware did not
// resolve.
func TestAPI__RejectsRequestsWithoutASession(t *testing.T) {
	service := New(declarations{{ID: "region", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Editable: true}},
		&memoryValues{stored: map[string]string{}}, Config{})
	handler := NewAPI(service).Handler()

	for _, request := range []*http.Request{
		httptest.NewRequest(http.MethodGet, "/api/v1/settings", nil),
		httptest.NewRequest(http.MethodPut, "/api/v1/settings/region", strings.NewReader(`{"value":"eu"}`)),
	} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s = %d, want %d", request.Method, request.URL.Path, recorder.Code, http.StatusUnauthorized)
		}
		var answer struct {
			Error controlplane.Error `json:"error"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
			t.Fatalf("decode the refusal: %v", err)
		}
		if answer.Error.Code != controlplane.CodeUnauthenticated {
			t.Fatalf("refusal = %+v, want %q", answer.Error, controlplane.CodeUnauthenticated)
		}
	}
}

// TestDecodeBody__RejectsBodiesTheCallerCanCorrect covers KOSD-TC-7's request
// shape: an empty, malformed, unknown or oversized body never reaches the store.
func TestDecodeBody__RejectsBodiesTheCallerCanCorrect(t *testing.T) {
	for name, body := range map[string]string{
		"empty":     "",
		"malformed": "{",
		"unknown":   `{"value":"eu","extra":1}`,
		"oversized": `{"value":"` + strings.Repeat("a", maxBodyBytes) + `"}`,
	} {
		var request struct {
			Value string `json:"value"`
		}
		failure := decodeBody(httptest.NewRequest(http.MethodPut, "/api/v1/settings/region", strings.NewReader(body)), &request)
		if failure == nil || failure.Code != controlplane.CodeInvalidRequest || !failure.RequiresUserAction {
			t.Fatalf("%s body = %v, want a correctable invalid request", name, failure)
		}
	}

	var request struct {
		Value string `json:"value"`
	}
	if failure := decodeBody(httptest.NewRequest(http.MethodPut, "/api/v1/settings/region", strings.NewReader(`{"value":"eu"}`)), &request); failure != nil {
		t.Fatalf("valid body: %v", failure)
	}
	if request.Value != "eu" {
		t.Fatalf("decoded value = %q, want eu", request.Value)
	}
}

// TestWriteJSON__WritesTheItemAsAJSONBody covers KOSD-TC-7's read shape: the
// projection is served as application/json with the item's own fields.
func TestWriteJSON__WritesTheItemAsAJSONBody(t *testing.T) {
	item := Item{ID: "region", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Source: extension.SettingWriterUser, Value: "eu"}
	recorder := httptest.NewRecorder()

	writeJSON(recorder, http.StatusOK, item)

	if recorder.Code != http.StatusOK || recorder.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("response = %d %q, want 200 application/json", recorder.Code, recorder.Header().Get("Content-Type"))
	}
	var decoded Item
	if err := json.Unmarshal(recorder.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode the body: %v", err)
	}
	if decoded.ID != item.ID || decoded.Value != item.Value || decoded.Source != item.Source {
		t.Fatalf("decoded item = %+v, want the projected item", decoded)
	}
}
