package controlplane_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/pkg/access"
	"github.com/tsic404/kosd/pkg/apptoken"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// desktopListSource serves the objects one desktop entry list read observes.
type desktopListSource struct {
	objects []controlplane.ObservedObject
}

func (s desktopListSource) List(_ context.Context, objectType controlplane.ObjectType, namespace string) ([]controlplane.ObservedObject, error) {
	if objectType.Kind != controlplane.DesktopEntryKind || namespace != "apps" {
		return nil, nil
	}
	return s.objects, nil
}

func (s desktopListSource) Get(context.Context, controlplane.ObjectType, string, string) (controlplane.ObservedObject, error) {
	return controlplane.ObservedObject{}, nil
}

// desktopListDeclarations is the desktop entry declaration the package ships:
// the class read scope admits every signed-in role over all namespaces, the
// user writer set names the Owner role, and DASH-C-84 narrows the page to the
// session's own entries (KOSD-C-18, DASH-C-84).
type desktopListDeclarations struct {
	reads []access.DeclaredRead
}

func (d desktopListDeclarations) DeclaredBy(group, kind string) (string, bool) {
	if group == controlplane.DesktopEntryGroup && kind == controlplane.DesktopEntryKind {
		return "kos-dashboard", true
	}
	return "", false
}

func (d desktopListDeclarations) ReadScopes(string) []access.DeclaredRead {
	return d.reads
}

func (d desktopListDeclarations) ObjectWriters(group, kind string) ([]write.Role, bool) {
	if group == controlplane.DesktopEntryGroup && kind == controlplane.DesktopEntryKind {
		return []write.Role{write.RoleOwner}, true
	}
	return nil, false
}

func (d desktopListDeclarations) AppInstall(string, string) (access.AppInstall, bool) {
	return access.AppInstall{}, false
}

func (d desktopListDeclarations) AppOrigin(string, string) (string, bool) { return "", false }

// desktopListKinds serves the desktop entry class.
type desktopListKinds struct{}

func (desktopListKinds) ObjectClass(group, kind string) (controlplane.ExtensionObjectClass, bool) {
	if group == controlplane.DesktopEntryGroup && kind == controlplane.DesktopEntryKind {
		return controlplane.ExtensionObjectClass{
			Versions: []string{"v1"}, Resource: "desktopentries", Namespaced: true,
		}, true
	}
	return controlplane.ExtensionObjectClass{}, false
}

// desktopEntryBody builds one stored desktop entry owned by owner.
func desktopEntryBody(name, owner, uid string) map[string]any {
	return map[string]any{
		"apiVersion": controlplane.DesktopEntryGroup + "/v1",
		"kind":       controlplane.DesktopEntryKind,
		"metadata":   map[string]any{"name": name, "namespace": "apps", "uid": uid},
		"spec":       map[string]any{"owner": owner, "title": name},
	}
}

// desktopListOwnership serves the confirmed DesktopEntry ownership records one
// list case reads (KOSD-C-139).
type desktopListOwnership struct {
	records []controlplane.AuditRecord
	err     error
}

func (o desktopListOwnership) OwnershipEvidence(_ context.Context, uid string) ([]controlplane.AuditRecord, error) {
	if o.err != nil {
		return nil, o.err
	}
	var matches []controlplane.AuditRecord
	for _, record := range o.records {
		if record.ObjectUID == uid {
			matches = append(matches, record)
		}
	}
	return matches, nil
}

// desktopOwnershipRecord builds one confirmed DesktopEntry ownership record.
func desktopOwnershipRecord(name, owner, accountID, uid string) controlplane.AuditRecord {
	return controlplane.AuditRecord{
		Actor:           owner,
		ActorAccountID:  accountID,
		Object:          controlplane.ObjectRef{Group: controlplane.DesktopEntryGroup, Kind: controlplane.DesktopEntryKind, Namespace: "apps", Name: name},
		ObjectUID:       uid,
		ObjectGroup:     controlplane.DesktopEntryGroup,
		ObjectResource:  controlplane.DesktopEntryEvidenceResource,
		ObjectNamespace: "apps",
		ObjectName:      name,
		Verb:            controlplane.DesktopEntryOwnerRecorded,
		Result:          controlplane.ResultAccepted,
	}
}

// desktopListServer builds the list surface over the real access policy and
// the desktop entry declaration above.
func desktopListServer(t *testing.T, readScope bool, session access.Session, ownership access.OwnershipEvidenceSource, objects ...controlplane.ObservedObject) *controlplane.Server {
	t.Helper()
	declarations := desktopListDeclarations{}
	if readScope {
		declarations.reads = []access.DeclaredRead{{
			Grants: []apptoken.Grant{{Group: controlplane.DesktopEntryGroup, Kind: controlplane.DesktopEntryKind}},
		}}
	}
	server, err := controlplane.New(controlplane.Config{
		Dynamic:    dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
		Source:     desktopListSource{objects: objects},
		Extensions: desktopListKinds{},
		Authorizer: policyAuthorizer{
			policy:  &access.Policy{Extensions: declarations, Ownership: ownership},
			session: session,
		},
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

// readDesktopEntries lists the desktop entry class as the session.
func readDesktopEntries(t *testing.T, server *controlplane.Server) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet,
		"/api/v1/resources/DesktopEntry?apiVersion=desktop.kos.tsic.top/v1&namespace=apps", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	return recorder
}

// desktopEntryNames decodes the list page into the names it returns.
func desktopEntryNames(t *testing.T, recorder *httptest.ResponseRecorder) []string {
	t.Helper()
	body := struct {
		Items []struct {
			Ref struct {
				Name string `json:"name"`
			} `json:"ref"`
		} `json:"items"`
	}{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode the desktop entry page %q: %v", recorder.Body, err)
	}
	names := make([]string, 0, len(body.Items))
	for _, item := range body.Items {
		names = append(names, item.Ref.Name)
	}
	return names
}

// TestDesktopEntryListRead__returnsTheSessionsOwnEntries covers KOSD-C-18 and
// DASH-C-84: the declared class read scope admits the collection read and the
// per-object rule narrows the page to the session's own entries, instead of
// hiding the whole class with not_found.
func TestDesktopEntryListRead__returnsTheSessionsOwnEntries(t *testing.T) {
	ownership := desktopListOwnership{records: []controlplane.AuditRecord{
		desktopOwnershipRecord("mine", "alice", "account-alice", "uid-mine"),
		desktopOwnershipRecord("theirs", "bob", "account-bob", "uid-theirs"),
	}}
	server := desktopListServer(t, true, access.Session{Username: "alice", AccountID: "account-alice", Role: write.RoleOwner}, ownership,
		controlplane.ObservedObject{Object: desktopEntryBody("mine", "alice", "uid-mine"), ObservedAt: time.Now()},
		controlplane.ObservedObject{Object: desktopEntryBody("theirs", "bob", "uid-theirs"), ObservedAt: time.Now()},
	)
	recorder := readDesktopEntries(t, server)
	if recorder.Code != http.StatusOK {
		t.Fatalf("list status = %d (%s), want 200 with the session's entries", recorder.Code, recorder.Body)
	}
	if names := desktopEntryNames(t, recorder); len(names) != 1 || names[0] != "mine" {
		t.Fatalf("listed entries = %v, want only the session's own entry", names)
	}
}

// TestDesktopEntryListRead__returnsAnEmptyPageWithNoObjects covers the real
// console condition: the class is declared and the namespace has zero entries,
// so the read returns 200 with an empty page.
func TestDesktopEntryListRead__returnsAnEmptyPageWithNoObjects(t *testing.T) {
	server := desktopListServer(t, true, access.Session{Username: "alice", AccountID: "account-alice", Role: write.RoleOwner}, desktopListOwnership{})
	recorder := readDesktopEntries(t, server)
	if recorder.Code != http.StatusOK {
		t.Fatalf("list status = %d (%s), want 200 with an empty page", recorder.Code, recorder.Body)
	}
	if names := desktopEntryNames(t, recorder); len(names) != 0 {
		t.Fatalf("listed entries = %v, want an empty page", names)
	}
}

// TestDesktopEntryListRead__hidesOtherAccountsAndNonOwnerSessions covers
// DASH-C-84's per-object narrowing once the class read is admitted: a Member
// holding no Owner role sees no entry, and no other account's entry leaks into
// an Owner's page.
func TestDesktopEntryListRead__hidesOtherAccountsAndNonOwnerSessions(t *testing.T) {
	entries := []controlplane.ObservedObject{
		{Object: desktopEntryBody("alice-entry", "alice", "uid-alice"), ObservedAt: time.Now()},
		{Object: desktopEntryBody("bob-entry", "bob", "uid-bob"), ObservedAt: time.Now()},
	}
	ownership := desktopListOwnership{records: []controlplane.AuditRecord{
		desktopOwnershipRecord("alice-entry", "alice", "account-alice", "uid-alice"),
		desktopOwnershipRecord("bob-entry", "bob", "account-bob", "uid-bob"),
	}}
	member := desktopListServer(t, true, access.Session{Username: "alice", AccountID: "account-alice", Role: write.RoleMember}, ownership, entries...)
	recorder := readDesktopEntries(t, member)
	if recorder.Code != http.StatusOK {
		t.Fatalf("member list status = %d (%s), want 200 with no entry", recorder.Code, recorder.Body)
	}
	if names := desktopEntryNames(t, recorder); len(names) != 0 {
		t.Fatalf("member listed entries = %v, want none", names)
	}

	owner := desktopListServer(t, true, access.Session{Username: "alice", AccountID: "account-alice", Role: write.RoleOwner}, ownership, entries...)
	recorder = readDesktopEntries(t, owner)
	if recorder.Code != http.StatusOK {
		t.Fatalf("owner list status = %d (%s), want 200", recorder.Code, recorder.Body)
	}
	if names := desktopEntryNames(t, recorder); len(names) != 1 || names[0] != "alice-entry" {
		t.Fatalf("owner listed entries = %v, want only alice-entry", names)
	}
}

// TestDesktopEntryListRead__keepsAClassWithoutReadScopeUnreadable covers
// KOSD-C-18's fail-closed read rule: a class the declaration grants no read
// scope stays unreadable for the session.
func TestDesktopEntryListRead__keepsAClassWithoutReadScopeUnreadable(t *testing.T) {
	server := desktopListServer(t, false, access.Session{Username: "alice", AccountID: "account-alice", Role: write.RoleOwner}, desktopListOwnership{},
		controlplane.ObservedObject{Object: desktopEntryBody("mine", "alice", "uid-mine"), ObservedAt: time.Now()},
	)
	recorder := readDesktopEntries(t, server)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("list status = %d (%s), want the hidden class answered as not_found", recorder.Code, recorder.Body)
	}
}

// TestDesktopEntryListRead__hidesEntriesWithoutVerifiableOwnership covers
// DASH-C-84 with KOSD-C-139: the list path filters each desktop entry by its
// confirmed ownership evidence, so missing, conflicting and other-account
// evidence keeps the entry out of the page.
func TestDesktopEntryListRead__hidesEntriesWithoutVerifiableOwnership(t *testing.T) {
	conflicting := desktopOwnershipRecord("conflicting", "alice", "account-alice", "uid-conflicting")
	ownership := desktopListOwnership{records: []controlplane.AuditRecord{
		desktopOwnershipRecord("verified", "alice", "account-alice", "uid-verified"),
		desktopOwnershipRecord("other-account", "alice", "account-other", "uid-other-account"),
		desktopOwnershipRecord("mismatched-name", "alice", "account-alice", "uid-mismatched-name"),
		conflicting, conflicting,
	}}
	ownership.records[2].ObjectName = "another-entry"
	server := desktopListServer(t, true, access.Session{Username: "alice", AccountID: "account-alice", Role: write.RoleOwner}, ownership,
		controlplane.ObservedObject{Object: desktopEntryBody("verified", "alice", "uid-verified"), ObservedAt: time.Now()},
		controlplane.ObservedObject{Object: desktopEntryBody("missing-evidence", "alice", "uid-missing"), ObservedAt: time.Now()},
		controlplane.ObservedObject{Object: desktopEntryBody("other-account", "alice", "uid-other-account"), ObservedAt: time.Now()},
		controlplane.ObservedObject{Object: desktopEntryBody("mismatched-name", "alice", "uid-mismatched-name"), ObservedAt: time.Now()},
		controlplane.ObservedObject{Object: desktopEntryBody("mismatched-uid", "alice", "uid-mismatched-uid"), ObservedAt: time.Now()},
		controlplane.ObservedObject{Object: desktopEntryBody("conflicting", "alice", "uid-conflicting"), ObservedAt: time.Now()},
	)
	recorder := readDesktopEntries(t, server)
	if recorder.Code != http.StatusOK {
		t.Fatalf("list status = %d (%s), want 200 with the verified entry", recorder.Code, recorder.Body)
	}
	if names := desktopEntryNames(t, recorder); len(names) != 1 || names[0] != "verified" {
		t.Fatalf("listed entries = %v, want only the verified entry", names)
	}
}
