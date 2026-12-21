package extension

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

func approvalTestClient(t *testing.T, ledger *approval.Ledger, diagnostics []approval.Diagnostic, objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	base := registrationConfigMaps()
	registration := base[0].(*unstructured.Unstructured).DeepCopy()
	data := map[string]any{
		controllerbackend.ControllerRuntimeConfigKey: "[]",
		approval.DiagnosticsKey:                      approval.DiagnosticsJSON(diagnostics),
	}
	if ledger != nil {
		ledgerData, err := approval.LedgerData(*ledger)
		if err != nil {
			t.Fatalf("ledger data: %v", err)
		}
		for key, value := range ledgerData {
			data[key] = value
		}
	}
	registration.Object["data"] = data
	seeded := append([]runtime.Object{registration, base[1]}, approvalTestClusterObjects()...)
	seeded = append(seeded, objects...)
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), controllerBackendListKinds, seeded...)
	// The installation identity carries no namespaces read grant (KOSD-C-115):
	// the test cluster refuses it too, so namespace evidence must come from
	// the dry-run Role admission path.
	client.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, "", errors.New("namespaces read is not granted"))
	})
	client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		options := metav1.CreateOptions{}
		if withOptions, ok := action.(interface {
			GetCreateOptions() metav1.CreateOptions
		}); ok {
			options = withOptions.GetCreateOptions()
		}
		if len(options.DryRun) == 0 {
			return false, nil, nil
		}
		object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		namespace := object.GetNamespace()
		if _, err := client.Tracker().Get(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, "", namespace); err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, namespace)
			}
			return true, nil, err
		}
		return true, object.DeepCopy(), nil
	})
	client.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if object.GetUID() == "" {
			object.SetUID(types.UID("sa-uid-" + object.GetName()))
		}
		return false, nil, nil
	})
	return client
}

// approvalTestClusterObjects seeds the served definition and the installation
// namespaces a real cluster carries so KOSD-C-126 verifies declared evidence
// instead of inferring it from the component phase.
func approvalTestClusterObjects() []runtime.Object {
	objects := []runtime.Object{
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
			"metadata": map[string]any{"name": "gadgets.widgets.example.test"},
			"spec": map[string]any{
				"group": "widgets.example.test", "scope": "Namespaced",
				"names":    map[string]any{"plural": "gadgets", "singular": "gadget", "kind": "Gadget", "listKind": "GadgetList"},
				"versions": []any{map[string]any{"name": "v1", "served": true, "storage": true}},
			},
			"status": map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": "True"}}},
		}},
	}
	for _, name := range []string{"kos-system", "team-a", "team-b"} {
		objects = append(objects, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": name},
		}})
	}
	return objects
}

func allowApprovalSARs(t *testing.T, client *dynamicfake.FakeDynamicClient, deny func(attributes map[string]any) bool, unanswered bool) {
	t.Helper()
	if unanswered {
		client.PrependReactor("create", "subjectaccessreviews", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, context.DeadlineExceeded
		})
		return
	}
	client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
		denied := deny != nil && deny(attributes)
		answer := review.DeepCopy()
		answer.Object["status"] = map[string]any{"allowed": !denied, "denied": denied}
		return true, answer, nil
	})
}

func approvalRegistrationData(t *testing.T, client *dynamicfake.FakeDynamicClient) map[string]string {
	t.Helper()
	object := storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, "kos-system", controllerbackend.ControllerRuntimeConfigMap)
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		t.Fatalf("registration data: %v", err)
	}
	return data
}

func decodedDiagnostics(t *testing.T, data map[string]string) []approval.Diagnostic {
	t.Helper()
	var diagnostics []approval.Diagnostic
	if err := json.Unmarshal([]byte(data[approval.DiagnosticsKey]), &diagnostics); err != nil {
		t.Fatalf("decode diagnostics: %v", err)
	}
	return diagnostics
}

func sharedApprovalDeclaration() Declaration {
	declaration := controllerClassDeclaration("example.classes")
	declaration.Contributions.Controllers[0].Runtime.SharedClassDelete = []SharedClassDelete{
		{Group: "widgets.example.test", Resource: "gadgets"},
	}
	return declaration
}

func approvalEntryFor(component, digest string) approval.Entry {
	return approval.Entry{
		Component: component, PackageDigest: digest, Controller: "widget",
		Group: "widgets.example.test", Resource: "gadgets", Namespace: "team-a",
	}
}

func approvalServiceAccount(name, uid string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ServiceAccount",
		"metadata": map[string]any{"name": name, "namespace": "kos-system", "uid": uid},
	}}
}

func TestReconcileControllerBackends__accepts_six_field_approval_and_persists_ledger(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	allowApprovalSARs(t, client, nil, false)

	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	data := approvalRegistrationData(t, client)
	if data[approval.RevisionKey] != "1" {
		t.Fatalf("lastAcceptedRevision = %q, want 1", data[approval.RevisionKey])
	}
	ledger, present, err := approval.ParseLedger(data)
	if err != nil || !present {
		t.Fatalf("parse ledger: %v present=%v", err, present)
	}
	if len(ledger.Entries) != 1 || ledger.Entries[0] != entry {
		t.Fatalf("ledger entries = %+v, want %+v", ledger.Entries, entry)
	}
	if ledger.States[entry.CanonicalKey()] != approval.StateActive {
		t.Fatalf("ledger state = %q, want active", ledger.States[entry.CanonicalKey()])
	}
	if len(ledger.Bindings) != 1 || !ledger.Bindings[0].Enabled || ledger.Bindings[0].Namespace != "team-a" {
		t.Fatalf("ledger bindings = %+v", ledger.Bindings)
	}
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
		t.Fatalf("diagnostics = %+v, want empty", diagnostics)
	}
	role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
	if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
		t.Fatalf("team-a role verbs = %v, want delete", verbs)
	}
	other := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "kos-system", "demo-classes-controller")
	if verbs := resourceVerbs(controllerbackend.Document{Object: other}, "gadgets"); contains(verbs, "delete") {
		t.Fatalf("kos-system role verbs = %v, want no delete", verbs)
	}
	registrations := registrations(t, client, "kos-system")
	if len(registrations) != 1 || registrations[0]["permissionsVerified"] != true {
		t.Fatalf("registrations = %+v, want verified backend", registrations)
	}
}

func TestReconcileControllerBackends__reports_first_rejected_entry_code(t *testing.T) {
	baseDeclaration := sharedApprovalDeclaration()
	cases := []struct {
		name        string
		declaration Declaration
		entry       func(digest string) approval.Entry
		noEntries   bool
		wantCode    string
	}{
		{name: "package mismatch", declaration: baseDeclaration, entry: func(digest string) approval.Entry {
			entry := approvalEntryFor("demo-classes", digest)
			entry.PackageDigest = "sha256:" + strings.Repeat("b", 64)
			return entry
		}, wantCode: approval.CodePackageMismatch},
		{name: "controller mismatch", declaration: baseDeclaration, entry: func(digest string) approval.Entry {
			entry := approvalEntryFor("demo-classes", digest)
			entry.Controller = "other"
			return entry
		}, wantCode: approval.CodeControllerMismatch},
		{name: "not declared", declaration: baseDeclaration, entry: func(digest string) approval.Entry {
			entry := approvalEntryFor("demo-classes", digest)
			entry.Group = "other.example.test"
			return entry
		}, wantCode: approval.CodeNotDeclared},
		{name: "class denied", declaration: func() Declaration {
			declaration := sharedApprovalDeclaration()
			for index := range declaration.Permissions {
				if declaration.Permissions[index].Contribution == "Gadget" {
					declaration.Permissions[index].ObjectWriters = RoleSet{}
				}
			}
			return declaration
		}(), entry: func(digest string) approval.Entry {
			return approvalEntryFor("demo-classes", digest)
		}, wantCode: approval.CodeClassDenied},
		{name: "namespace denied", declaration: baseDeclaration, entry: func(digest string) approval.Entry {
			entry := approvalEntryFor("demo-classes", digest)
			entry.Namespace = "team-b"
			return entry
		}, wantCode: approval.CodeNamespaceDenied},
		{name: "not served", declaration: baseDeclaration, entry: func(digest string) approval.Entry {
			return approvalEntryFor("demo-classes", digest)
		}, wantCode: approval.CodeNotServed},
		{name: "missing approval", declaration: baseDeclaration, noEntries: true, wantCode: approval.CodeMissing},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			artifacts := MemoryArtifacts{}
			component, digest := controllerBackendComponentFor(t, "demo-classes", test.declaration, artifacts)
			if test.name == "not served" {
				_ = unstructured.SetNestedField(component.Object, PhaseDisabled, "status", "phase")
			}
			var entries []approval.Entry
			if !test.noEntries {
				entries = []approval.Entry{test.entry(digest)}
			}
			options := controllerBackendOptions(artifacts)
			options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: entries}
			client := approvalTestClient(t, approval.InitialLedger(), nil, component)
			allowApprovalSARs(t, client, nil, false)
			if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			data := approvalRegistrationData(t, client)
			diagnostics := decodedDiagnostics(t, data)
			found := false
			for _, diagnostic := range diagnostics {
				if diagnostic.Code == test.wantCode {
					found = true
				}
			}
			if !found {
				t.Fatalf("diagnostics = %+v, want code %s", diagnostics, test.wantCode)
			}
			// None of the rejected entries may grant the delete verb.
			role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
				Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
			if err == nil {
				if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
					t.Fatalf("rejected approval granted delete: %v", verbs)
				}
			}
		})
	}
}

func TestReconcileControllerBackends__revision_gap_blocks_until_consecutive_revision_accepted(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	ledger := &approval.Ledger{
		LastAcceptedRevision: "1", Entries: []approval.Entry{entry},
		States: map[string]string{entry.CanonicalKey(): approval.StateActive},
		Bindings: []approval.Binding{{
			Entry: entry, Revision: "1", ComponentUID: "uid-demo-classes",
			PackageDigest: digest, Controller: "widget",
			ServiceAccount: "demo-classes-controller", ServiceAccountUID: "sa-uid-demo-classes-controller",
			Namespace: "team-a", Enabled: true,
		}},
	}
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "3", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, ledger, nil, component, approvalServiceAccount("demo-classes-controller", "sa-uid-demo-classes-controller"))
	allowApprovalSARs(t, client, nil, false)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("gap reconcile: %v", err)
	}
	data := approvalRegistrationData(t, client)
	if data[approval.RevisionKey] != "1" {
		t.Fatalf("ledger revision = %q, want unchanged 1", data[approval.RevisionKey])
	}
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) == 0 || diagnostics[0].Code != approval.CodeRevisionGap {
		t.Fatalf("gap diagnostics = %+v, want %s", diagnostics, approval.CodeRevisionGap)
	}
	role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
		Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
	if err == nil {
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
			t.Fatalf("gap applied delete: %v", verbs)
		}
	}
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{entry}}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("consecutive reconcile: %v", err)
	}
	data = approvalRegistrationData(t, client)
	if data[approval.RevisionKey] != "2" {
		t.Fatalf("accepted revision = %q, want 2", data[approval.RevisionKey])
	}
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
		t.Fatalf("cleared diagnostics = %+v, want empty", diagnostics)
	}
}

func TestReconcileControllerBackends__restart_rejects_expired_and_unverified_approvals(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	ledger := &approval.Ledger{
		LastAcceptedRevision: "2", Entries: []approval.Entry{entry},
		States:   map[string]string{entry.CanonicalKey(): approval.StateActive},
		Bindings: []approval.Binding{},
	}
	t.Run("retired entry expires", func(t *testing.T) {
		retired := *ledger
		retired.States = map[string]string{entry.CanonicalKey(): approval.StateRetired}
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, &retired, nil, component)
		allowApprovalSARs(t, client, nil, false)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client))
		if len(diagnostics) == 0 || diagnostics[0].Code != approval.CodeExpired {
			t.Fatalf("diagnostics = %+v, want expired", diagnostics)
		}
	})
	t.Run("same revision mismatched list is unverified", func(t *testing.T) {
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{}}
		client := approvalTestClient(t, ledger, nil, component)
		allowApprovalSARs(t, client, nil, false)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client))
		if len(diagnostics) == 0 || diagnostics[0].Code != approval.CodeUnverified {
			t.Fatalf("diagnostics = %+v, want unverified", diagnostics)
		}
	})
	t.Run("omitted startup argument expires accepted approval", func(t *testing.T) {
		options := controllerBackendOptions(artifacts)
		client := approvalTestClient(t, ledger, nil, component)
		allowApprovalSARs(t, client, nil, false)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client))
		if len(diagnostics) == 0 || diagnostics[0].Code != approval.CodeExpired {
			t.Fatalf("diagnostics = %+v, want expired", diagnostics)
		}
	})
}

func TestReconcileControllerBackends__shrinking_revision_retires_removed_entry(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	kept := approvalEntryFor("demo-classes", digest)
	removed := kept
	removed.Namespace = "team-b"
	options := controllerBackendOptions(artifacts)
	options.Applications = []string{"team-a", "team-b"}
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{kept, removed}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	model := installApprovalSARModel(t, client)

	// Establish the real old grants first: both namespaces must carry delete
	// and an enabled binding before the shrink is attempted.
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	for _, namespace := range []string{"team-a", "team-b"} {
		role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, namespace, "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("%s role verbs = %v, want the established delete grant", namespace, verbs)
		}
	}
	before := approvalBindingRecord(t, approvalRegistrationData(t, client))
	if !entryBindingEnabled(before, kept) || !entryBindingEnabled(before, removed) {
		t.Fatalf("initial bindings = %+v, want both entries bound and enabled", before.Bindings)
	}
	// Only the SARs asked from this mark on belong to the shrink round; the
	// first-round authorization SARs cannot satisfy the revocation assertion.
	mark := model.mark()

	// The new revision removes team-b. Revocation is only confirmed after the
	// Role no longer grants delete and the old account's delete SAR is denied.
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{kept}}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("shrinking reconcile: %v", err)
	}
	data := approvalRegistrationData(t, client)
	parsed := approvalBindingRecord(t, data)
	if parsed.LastAcceptedRevision != "2" || len(parsed.Entries) != 1 || parsed.Entries[0] != kept {
		t.Fatalf("ledger = %+v", parsed)
	}
	if parsed.States[kept.CanonicalKey()] != approval.StateActive {
		t.Fatalf("retained entry state = %q, want active", parsed.States[kept.CanonicalKey()])
	}
	if parsed.States[removed.CanonicalKey()] != approval.StateRetired {
		t.Fatalf("removed entry state = %q, want retired", parsed.States[removed.CanonicalKey()])
	}
	if !entryBindingEnabled(parsed, kept) {
		t.Fatalf("bindings = %+v, want the retained binding enabled", parsed.Bindings)
	}
	if entryBindingEnabled(parsed, removed) {
		t.Fatalf("bindings = %+v, want the removed binding disabled after confirmed revocation", parsed.Bindings)
	}
	retainedRole := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
	if verbs := resourceVerbs(controllerbackend.Document{Object: retainedRole}, "gadgets"); !contains(verbs, "delete") {
		t.Fatalf("retained team-a role verbs = %v, want delete", verbs)
	}
	retiredRole, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
		Namespace("team-b").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("read retired team-b role: %v", err)
	}
	if err == nil {
		if verbs := resourceVerbs(controllerbackend.Document{Object: retiredRole}, "gadgets"); contains(verbs, "delete") {
			t.Fatalf("retired team-b role still grants delete: %v", verbs)
		}
	}
	deleteSARs := map[string]askedSAR{}
	for _, sar := range model.askedSince(mark) {
		if sar.verb == "delete" && sar.resource == "gadgets" {
			deleteSARs[sar.namespace] = sar
		}
	}
	removedSAR, ok := deleteSARs["team-b"]
	if !ok {
		t.Fatalf("shrink-phase SARs = %+v, want a team-b delete question", model.askedSince(mark))
	}
	if removedSAR.user != "system:serviceaccount:kos-system:demo-classes-controller" ||
		removedSAR.group != "widgets.example.test" || !removedSAR.answered || removedSAR.allowed {
		t.Fatalf("team-b SAR = %+v, want the old account's delete confirmed denied", removedSAR)
	}
	keptSAR, ok := deleteSARs["team-a"]
	if !ok || !keptSAR.answered || !keptSAR.allowed {
		t.Fatalf("team-a SAR = %+v (found %v), want the retained scope still allowed", keptSAR, ok)
	}
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
		t.Fatalf("diagnostics = %+v, want empty after confirmed revocation", diagnostics)
	}
}

func TestReconcileControllerBackends__reports_delete_permission_denial_and_unanswered_evidence(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	t.Run("confirmed missing delete", func(t *testing.T) {
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		allowApprovalSARs(t, client, func(attributes map[string]any) bool {
			return text(attributes["resource"]) == "gadgets" && text(attributes["verb"]) == "delete"
		}, false)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionDenied {
			t.Fatalf("diagnostics = %+v, want %s", diagnostics, approval.CodePermissionDenied)
		}
		entries := registrations(t, client, "kos-system")
		if len(entries) != 1 || entries[0]["permissionsVerified"] != false || entries[0]["permissionsUnverifiable"] != false {
			t.Fatalf("registration = %+v, want confirmed denial", entries)
		}
	})
	t.Run("unanswered SAR", func(t *testing.T) {
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		allowApprovalSARs(t, client, nil, true)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionUnverified {
			t.Fatalf("diagnostics = %+v, want %s", diagnostics, approval.CodePermissionUnverified)
		}
		entries := registrations(t, client, "kos-system")
		if len(entries) != 1 || entries[0]["permissionsUnverifiable"] != true {
			t.Fatalf("registration = %+v, want unverifiable", entries)
		}
	})
}

func TestReconcileControllerBackends__retains_unobserved_backend_diagnostics_and_clears_recovery(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	wrongEntry := approvalEntryFor("demo-classes", "sha256:"+strings.Repeat("b", 64))
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{wrongEntry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	allowApprovalSARs(t, client, nil, false)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile with component: %v", err)
	}
	first := decodedDiagnostics(t, approvalRegistrationData(t, client))
	if len(first) != 1 || first[0].Code != approval.CodePackageMismatch {
		t.Fatalf("first diagnostics = %+v, want one package mismatch", first)
	}
	if first[0].ComponentUID != "uid-demo-classes" || first[0].ObservedPackageDigest != digest {
		t.Fatalf("observed diagnostic fields = %+v, want component UID and digest", first[0])
	}
	// The component is no longer observed: the rejection has no current backend
	// and must stay until the entry recovers or a new revision arrives.
	if err := client.Resource(systemComponentResource).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove component: %v", err)
	}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile without component: %v", err)
	}
	retained := decodedDiagnostics(t, approvalRegistrationData(t, client))
	if len(retained) != 1 || retained[0].Code != approval.CodePackageMismatch {
		t.Fatalf("retained diagnostics = %+v, want the package mismatch", retained)
	}
	// Reinstalling with the approved digest recovers the entry and clears the
	// rejection (KOSD-C-126).
	if _, err := client.Resource(systemComponentResource).Create(context.Background(), component, metav1.CreateOptions{}); err != nil {
		t.Fatalf("restore component: %v", err)
	}
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{approvalEntryFor("demo-classes", digest)}}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile with valid approval: %v", err)
	}
	if diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client)); len(diagnostics) != 0 {
		t.Fatalf("recovered diagnostics = %+v, want empty", diagnostics)
	}
}

func TestReconcileControllerBackends__leaves_unobserved_fields_empty_on_expiry(t *testing.T) {
	artifacts := MemoryArtifacts{}
	entry := approvalEntryFor("demo-classes", "sha256:"+strings.Repeat("c", 64))
	ledger := &approval.Ledger{
		LastAcceptedRevision: "1", Entries: []approval.Entry{entry},
		States:   map[string]string{entry.CanonicalKey(): approval.StateActive},
		Bindings: []approval.Binding{},
	}
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, ledger, nil)
	allowApprovalSARs(t, client, nil, false)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client))
	if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodeExpired {
		t.Fatalf("diagnostics = %+v, want one expired entry", diagnostics)
	}
	if diagnostics[0].ComponentUID != "" || diagnostics[0].ObservedPackageDigest != "" || diagnostics[0].ServiceAccount != "" {
		t.Fatalf("unobserved diagnostic = %+v, want empty UID, digest and ServiceAccount", diagnostics[0])
	}
}

func TestReconcileControllerBackends__unreadable_package_is_unverified_and_not_retired(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	delete(artifacts, "test://demo-classes")
	ledger := &approval.Ledger{
		LastAcceptedRevision: "1", Entries: []approval.Entry{entry},
		States:   map[string]string{entry.CanonicalKey(): approval.StateActive},
		Bindings: []approval.Binding{},
	}
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, ledger, nil, component)
	allowApprovalSARs(t, client, nil, false)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	data := approvalRegistrationData(t, client)
	diagnostics := decodedDiagnostics(t, data)
	if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionUnverified {
		t.Fatalf("diagnostics = %+v, want %s", diagnostics, approval.CodePermissionUnverified)
	}
	parsed, _, err := approval.ParseLedger(data)
	if err != nil {
		t.Fatalf("parse ledger: %v", err)
	}
	if parsed.States[entry.CanonicalKey()] != approval.StateActive {
		t.Fatalf("entry state = %q, want active retained while evidence is unreadable", parsed.States[entry.CanonicalKey()])
	}
}

// Keep imports used even if a helper is renamed during review.
var (
	_ = markers.AttributionOf
	_ = write.ManagedByValue
)
