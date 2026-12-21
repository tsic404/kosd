package extension

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

type askedSAR struct {
	namespace string
	group     string
	resource  string
	verb      string
	user      string
	allowed   bool
	answered  bool
}

// approvalSARModel answers SubjectAccessReviews from the Roles the test cluster
// currently carries, so an old account is allowed delete only while its Role
// still grants it. Tests can force an outcome to simulate an unconfirmed
// revocation or an unanswered review.
type approvalSARModel struct {
	mu            sync.Mutex
	delete        map[string]bool
	forceAllow    map[string]bool
	forceDeny     map[string]bool
	forceUnknown  map[string]bool
	denyNonDelete map[string]bool
	asked         []askedSAR
}

func installApprovalSARModel(t *testing.T, client interface {
	PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
}) *approvalSARModel {
	t.Helper()
	model := &approvalSARModel{
		delete: map[string]bool{}, forceAllow: map[string]bool{}, forceDeny: map[string]bool{},
		forceUnknown: map[string]bool{}, denyNonDelete: map[string]bool{},
	}
	client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		model.observeRole(action)
		return false, nil, nil
	})
	client.PrependReactor("update", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		model.observeRole(action)
		return false, nil, nil
	})
	client.PrependReactor("delete", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		model.observeRoleDelete(action)
		return false, nil, nil
	})
	client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
		user, _, _ := unstructured.NestedString(review.Object, "spec", "user")
		sar := askedSAR{
			namespace: text(attributes["namespace"]), group: text(attributes["group"]),
			resource: text(attributes["resource"]), verb: text(attributes["verb"]), user: user,
		}
		answer := review.DeepCopy()
		model.mu.Lock()
		unknown := model.forceUnknown[sar.namespace]
		allowed := true
		switch {
		case sar.verb == "delete" && sar.resource == "gadgets":
			if model.forceUnknown[sar.namespace] {
				unknown = true
			} else if model.forceDeny[sar.namespace] {
				allowed = false
			} else if model.forceAllow[sar.namespace] {
				allowed = true
			} else {
				allowed = model.delete[sar.namespace]
			}
		default:
			key := sar.resource + "|" + text(attributes["subresource"]) + "|" + sar.verb
			if model.denyNonDelete[key] {
				allowed = false
			}
		}
		if unknown {
			sar.answered = false
		} else {
			sar.answered = true
			sar.allowed = allowed
		}
		model.asked = append(model.asked, sar)
		model.mu.Unlock()
		if unknown {
			answer.Object["status"] = map[string]any{"allowed": false, "denied": false, "evaluationError": "unanswered"}
			return true, answer, nil
		}
		answer.Object["status"] = map[string]any{"allowed": allowed, "denied": !allowed}
		return true, answer, nil
	})
	return model
}

func (m *approvalSARModel) observeRole(action clienttesting.Action) {
	object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
	if object.GetName() == sharedDeleteNamespaceProbeRole {
		return
	}
	if action.GetVerb() == "update" {
		object = action.(clienttesting.UpdateAction).GetObject().(*unstructured.Unstructured)
	}
	hasDelete := false
	rules, _, _ := unstructured.NestedSlice(object.Object, "rules")
	for _, raw := range rules {
		rule, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if !stringSliceContains(rule["resources"], "gadgets") || !stringSliceContains(rule["verbs"], "delete") {
			continue
		}
		if stringSliceContains(rule["apiGroups"], "widgets.example.test") {
			hasDelete = true
		}
	}
	m.mu.Lock()
	m.delete[object.GetNamespace()] = hasDelete
	m.mu.Unlock()
}

func (m *approvalSARModel) observeRoleDelete(action clienttesting.Action) {
	deleteAction := action.(clienttesting.DeleteAction)
	m.mu.Lock()
	delete(m.delete, deleteAction.GetNamespace())
	m.mu.Unlock()
}

func createDryRun(action clienttesting.Action) []string {
	if withOptions, ok := action.(interface{ GetCreateOptions() metav1.CreateOptions }); ok {
		return withOptions.GetCreateOptions().DryRun
	}
	return nil
}

func stringSliceContains(value any, want string) bool {
	list, ok := value.([]any)
	if !ok {
		return false
	}
	for _, item := range list {
		if text(item) == want {
			return true
		}
	}
	return false
}

func (m *approvalSARModel) askedDelete(namespace, serviceAccount string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, sar := range m.asked {
		if sar.verb == "delete" && sar.resource == "gadgets" && sar.namespace == namespace &&
			strings.HasSuffix(sar.user, ":"+serviceAccount) {
			return true
		}
	}
	return false
}

func (m *approvalSARModel) askedSARs() []askedSAR {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]askedSAR(nil), m.asked...)
}

func (m *approvalSARModel) mark() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.asked)
}

func (m *approvalSARModel) askedSince(mark int) []askedSAR {
	m.mu.Lock()
	defer m.mu.Unlock()
	if mark > len(m.asked) {
		mark = len(m.asked)
	}
	return append([]askedSAR(nil), m.asked[mark:]...)
}

func (m *approvalSARModel) set(forceAllow, forceDeny, forceUnknown map[string]bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forceAllow = forceAllow
	m.forceDeny = forceDeny
	m.forceUnknown = forceUnknown
}

func approvalBindingRecord(t *testing.T, data map[string]string) *approval.Ledger {
	t.Helper()
	ledger, present, err := approval.ParseLedger(data)
	if err != nil || !present {
		t.Fatalf("parse ledger: present=%v err=%v", present, err)
	}
	return ledger
}

func registrationEntryOf(t *testing.T, registrations []map[string]any, component, controller string) map[string]any {
	t.Helper()
	for _, entry := range registrations {
		if entry["component"] == component && entry["controller"] == controller {
			return entry
		}
	}
	t.Fatalf("registrations %+v carry no entry for %s/%s", registrations, component, controller)
	return nil
}

// TestReconcileControllerBackends__persists_binding_before_applying_delete_grant
// pins KOSD-C-125/C-127: the enablement binding is written to the approval
// ledger before the Role that carries delete, and a restart of the same
// revision recovers the active grant from that binding.
func TestReconcileControllerBackends__persists_binding_before_applying_delete_grant(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)

	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	bindingWrite, roleWrite := -1, -1
	for index, action := range client.Actions() {
		switch action.GetResource().Resource {
		case "configmaps":
			if action.GetVerb() == "update" {
				object := action.(clienttesting.UpdateAction).GetObject().(*unstructured.Unstructured)
				data, _, _ := unstructured.NestedStringMap(object.Object, "data")
				if strings.Contains(data[approval.BindingsKey], entry.Component) && strings.Contains(data[approval.BindingsKey], entry.Namespace) {
					if bindingWrite < 0 {
						bindingWrite = index
					}
				}
			}
		case "roles":
			if action.GetVerb() != "create" && action.GetVerb() != "update" {
				continue
			}
			var object *unstructured.Unstructured
			if action.GetVerb() == "create" {
				object = action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
			} else {
				object = action.(clienttesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			}
			if object.GetNamespace() == "team-a" {
				if verbs := resourceVerbs(controllerbackend.Document{Object: object}, "gadgets"); contains(verbs, "delete") {
					if roleWrite < 0 {
						roleWrite = index
					}
				}
			}
		}
	}
	if bindingWrite < 0 || roleWrite < 0 {
		t.Fatalf("binding write index=%d role write index=%d, want both", bindingWrite, roleWrite)
	}
	if bindingWrite > roleWrite {
		t.Fatalf("binding was written at %d after the delete Role at %d", bindingWrite, roleWrite)
	}
	data := approvalRegistrationData(t, client)
	ledger := approvalBindingRecord(t, data)
	if ledger.States[entry.CanonicalKey()] != approval.StateActive || len(ledger.Bindings) != 1 || !ledger.Bindings[0].Enabled {
		t.Fatalf("ledger after round = %+v, want active entry with one enabled binding", ledger)
	}

	// Same enablement restart recovers the active grant from the stored
	// binding instead of treating the entry as new or dropping it.
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("restart reconcile: %v", err)
	}
	role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
	if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
		t.Fatalf("restart role verbs = %v, want delete", verbs)
	}
	data = approvalRegistrationData(t, client)
	ledger = approvalBindingRecord(t, data)
	if ledger.States[entry.CanonicalKey()] != approval.StateActive || len(ledger.Bindings) != 1 || !ledger.Bindings[0].Enabled {
		t.Fatalf("ledger after restart = %+v", ledger)
	}
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
		t.Fatalf("restart diagnostics = %+v, want empty", diagnostics)
	}
}

// TestReconcileControllerBackends__refuses_delete_grant_without_valid_binding
// pins KOSD-C-127: a missing, mismatched or unpersisted enablement binding
// never yields a delete grant.
func TestReconcileControllerBackends__refuses_delete_grant_without_valid_binding(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)

	t.Run("missing binding", func(t *testing.T) {
		ledger := &approval.Ledger{
			LastAcceptedRevision: "1", Entries: []approval.Entry{entry},
			States:   map[string]string{entry.CanonicalKey(): approval.StateActive},
			Bindings: []approval.Binding{},
		}
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, ledger, nil, component)
		installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
			Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
		if err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("missing binding still granted delete: %v", verbs)
			}
		}
		diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client))
		if len(diagnostics) == 0 || diagnostics[0].Code != approval.CodeUnverified {
			t.Fatalf("diagnostics = %+v, want %s", diagnostics, approval.CodeUnverified)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != true ||
			registration["permissionsProblem"] != approval.CodeUnverified {
			t.Fatalf("registration = %+v, want Unknown carrying %s for a missing binding", registration, approval.CodeUnverified)
		}
		ledgerAfter := approvalBindingRecord(t, approvalRegistrationData(t, client))
		if len(ledgerAfter.Bindings) != 0 {
			t.Fatalf("ledger bindings = %+v, want no binding recorded for a missing binding", ledgerAfter.Bindings)
		}

		// A later round must not invent the missing binding and start granting.
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("second reconcile: %v", err)
		}
		role, err = client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
			Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
		if err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("second round granted delete without a binding: %v", verbs)
			}
		}
		ledgerAfter = approvalBindingRecord(t, approvalRegistrationData(t, client))
		if len(ledgerAfter.Bindings) != 0 {
			t.Fatalf("ledger bindings after retry = %+v, want still none", ledgerAfter.Bindings)
		}
	})

	t.Run("component UID mismatch", func(t *testing.T) {
		binding := approval.Binding{
			Entry: entry, Revision: "1", ComponentUID: "uid-stale",
			PackageDigest: digest, Controller: "widget",
			ServiceAccount: "demo-classes-controller", ServiceAccountUID: "sa-uid-demo-classes-controller",
			Namespace: "team-a", Enabled: true,
		}
		ledger := &approval.Ledger{
			LastAcceptedRevision: "1", Entries: []approval.Entry{entry},
			States:   map[string]string{entry.CanonicalKey(): approval.StateActive},
			Bindings: []approval.Binding{binding},
		}
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, ledger, nil, component, approvalServiceAccount("demo-classes-controller", "sa-uid-demo-classes-controller"))
		installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
			Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
		if err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("UID-mismatched binding still granted delete: %v", verbs)
			}
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) == 0 || diagnostics[0].Code != approval.CodeExpired {
			t.Fatalf("diagnostics = %+v, want %s", diagnostics, approval.CodeExpired)
		}
		ledgerAfter := approvalBindingRecord(t, data)
		if ledgerAfter.States[entry.CanonicalKey()] != approval.StateRetired {
			t.Fatalf("state = %q, want retired so the mismatched enablement cannot auto-restore", ledgerAfter.States[entry.CanonicalKey()])
		}
	})

	t.Run("binding write failure", func(t *testing.T) {
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		client.PrependReactor("update", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("registration write refused"))
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err == nil {
			t.Fatal("a round whose binding write failed reported success")
		}
		role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
			Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
		if err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("binding write failure still granted delete: %v", verbs)
			}
		}
		data := approvalRegistrationData(t, client)
		if data[approval.RevisionKey] != "0" {
			t.Fatalf("ledger revision = %q, want unchanged 0", data[approval.RevisionKey])
		}
	})
}

// TestReconcileControllerBackends__blocks_replacement_until_revocation_confirmed
// pins KOSD-C-127: while the old account's delete is still allowed, the
// replacement is not enabled and stays ControllerStopUnconfirmed; once denied,
// the replacement proceeds.
func TestReconcileControllerBackends__blocks_replacement_until_revocation_confirmed(t *testing.T) {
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
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// Team-b's Role loses delete, but the SAR still reports the old account
	// allowed: revocation is unconfirmed and the replacement must wait.
	model.set(map[string]bool{"team-b": true}, nil, nil)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{kept}}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("unconfirmed reconcile: %v", err)
	}
	data := approvalRegistrationData(t, client)
	ledger := approvalBindingRecord(t, data)
	if ledger.LastAcceptedRevision != "2" {
		t.Fatalf("revision = %q, want 2", ledger.LastAcceptedRevision)
	}
	if ledger.States[removed.CanonicalKey()] != approval.StateRetired {
		t.Fatalf("removed state = %q, want retired", ledger.States[removed.CanonicalKey()])
	}
	if !removedBindingEnabled(ledger, removed) {
		t.Fatalf("bindings = %+v, want the unconfirmed old binding still enabled", ledger.Bindings)
	}
	if verbs := resourceVerbs(controllerbackend.Document{Object: storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-b", "demo-classes-controller")}, "gadgets"); contains(verbs, "delete") {
		t.Fatalf("unconfirmed revocation left team-b delete: %v", verbs)
	}
	entries := registrations(t, client, "kos-system")
	registration := registrationEntryOf(t, entries, "demo-classes", "widget")
	if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != true ||
		registration["permissionsProblem"] != ReasonControllerStopUnconfirmed {
		t.Fatalf("registration = %+v, want unconfirmed stop", registration)
	}

	// With the old account confirmed denied, the replacement completes and the
	// old binding is retired while the retained binding stays active.
	model.set(nil, nil, nil)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("confirmed reconcile: %v", err)
	}
	data = approvalRegistrationData(t, client)
	ledger = approvalBindingRecord(t, data)
	if removedBindingEnabled(ledger, removed) {
		t.Fatalf("bindings = %+v, want the revoked binding disabled", ledger.Bindings)
	}
	if !entryBindingEnabled(ledger, kept) {
		t.Fatalf("bindings = %+v, want the retained binding enabled", ledger.Bindings)
	}
	registration = registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
	if registration["permissionsVerified"] != true || registration["permissionsProblem"] != "" {
		t.Fatalf("registration = %+v, want verified after confirmed revocation", registration)
	}
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
		t.Fatalf("diagnostics = %+v, want empty", diagnostics)
	}
}

func entryBindingEnabled(ledger *approval.Ledger, entry approval.Entry) bool {
	for _, binding := range ledger.Bindings {
		if binding.Entry == entry {
			return binding.Enabled
		}
	}
	return false
}

func removedBindingEnabled(ledger *approval.Ledger, entry approval.Entry) bool {
	return entryBindingEnabled(ledger, entry)
}

// TestReconcileControllerBackends__stale_round_cannot_write_back pins
// KOSD-C-127: a round prepared from revision 1 cannot persist its ledger or
// reapply its delete grant after revision 2 was accepted.
func TestReconcileControllerBackends__stale_round_cannot_write_back(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	kept := approvalEntryFor("demo-classes", digest)
	removed := kept
	removed.Namespace = "team-b"
	options := controllerBackendOptions(artifacts)
	options.Applications = []string{"team-a", "team-b"}
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{kept, removed}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// Capture the old round's snapshot and prepared ledger before revision 2.
	staleSnapshot, err := readApprovalSnapshot(context.Background(), client, options.Namespace)
	if err != nil {
		t.Fatalf("read stale snapshot: %v", err)
	}
	staleBasis := approvalBasisOf(staleSnapshot)
	staleRound, err := prepareApprovalRound(context.Background(), client, options, staleSnapshot)
	if err != nil {
		t.Fatalf("prepare stale round: %v", err)
	}
	staleUpdates := staleRound.ledgerData()

	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{kept}}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("new revision reconcile: %v", err)
	}
	before := approvalRegistrationData(t, client)

	// The stale round cannot write its ledger back over revision 2.
	if _, err := persistApprovalData(context.Background(), client, options.Namespace, staleBasis, staleUpdates); err == nil ||
		!strings.Contains(err.Error(), "changed") {
		t.Fatalf("stale ledger persist error = %v, want basis conflict", err)
	}
	if err := requireApprovalBasis(context.Background(), client, options.Namespace, staleBasis); err == nil {
		t.Fatal("stale basis was accepted")
	}
	after := approvalRegistrationData(t, client)
	for _, key := range []string{approval.RevisionKey, approval.EntriesKey, approval.StatesKey, approval.BindingsKey} {
		if before[key] != after[key] {
			t.Fatalf("%s changed by stale persist: %q -> %q", key, before[key], after[key])
		}
	}

	// The stale round's delete Role cannot be applied back either: the guard
	// refuses before the write, so team-b keeps its narrowed Role.
	staleRole := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
		"metadata": map[string]any{"name": "demo-classes-controller", "namespace": "team-b"},
		"rules": []any{map[string]any{
			"apiGroups": []any{"widgets.example.test"},
			"resources": []any{"gadgets"},
			"verbs":     []any{"delete"},
		}},
	}}
	err = applyControllerBackendDocument(context.Background(), client, controllerbackend.Document{
		GVR:    schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"},
		Object: staleRole,
	}, func() error {
		return requireApprovalBasis(context.Background(), client, options.Namespace, staleBasis)
	})
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("stale Role apply error = %v, want basis conflict", err)
	}
	role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-b", "demo-classes-controller")
	if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
		t.Fatalf("stale round restored team-b delete: %v", verbs)
	}
	data := approvalRegistrationData(t, client)
	ledger := approvalBindingRecord(t, data)
	if ledger.LastAcceptedRevision != "2" || len(ledger.Entries) != 1 || ledger.Entries[0] != kept {
		t.Fatalf("ledger = %+v, want revision 2 with only the retained entry", ledger)
	}
	if ledger.States[removed.CanonicalKey()] != approval.StateRetired {
		t.Fatalf("removed state = %q, want retired", ledger.States[removed.CanonicalKey()])
	}
	if entryBindingEnabled(ledger, removed) {
		t.Fatalf("old binding was not revoked: %+v", ledger.Bindings)
	}
}

func packApprovalComponent(t *testing.T, name, uid, reference string, declaration Declaration, artifacts MemoryArtifacts) (*unstructured.Unstructured, string) {
	t.Helper()
	content, digest, err := Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack %s: %v", reference, err)
	}
	artifacts[reference] = content
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name": name, "uid": uid,
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec":   map[string]any{"package": map[string]any{"reference": reference, "digest": digest}},
		"status": map[string]any{"phase": PhaseReady},
	}}, digest
}

// TestReconcileControllerBackends__stops_old_enablement_before_replacement
// pins KOSD-C-111/C-127: replacing a package stops the old backend, confirms
// its delete revoked and its workload/credentials gone, and only then enables
// the replacement with fresh credentials. While the old workload is still
// present the replacement stays unconfirmed and unwritten.
func TestReconcileControllerBackends__stops_old_enablement_before_replacement(t *testing.T) {
	artifacts := MemoryArtifacts{}
	oldDeclaration := sharedApprovalDeclaration()
	oldComponent, oldDigest := packApprovalComponent(t, "demo-classes", "uid-old", "test://demo-v1", oldDeclaration, artifacts)
	oldEntry := approvalEntryFor("demo-classes", oldDigest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{oldEntry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, oldComponent)
	model := installApprovalSARModel(t, client)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	oldSecret := storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, "kos-system", "demo-classes-controller-client")
	oldSecretData, _, _ := unstructured.NestedStringMap(oldSecret.Object, "data")

	newDeclaration := sharedApprovalDeclaration()
	newDeclaration.Version = "2.0.0"
	newImage := "registry.example.test/widgets@sha256:" + strings.Repeat("c", 64)
	newDeclaration.Contributions.Controllers[0].Runtime.Image = newImage
	newComponent, newDigest := packApprovalComponent(t, "demo-classes", "uid-new", "test://demo-v2", newDeclaration, artifacts)
	newEntry := approvalEntryFor("demo-classes", newDigest)
	if err := client.Resource(systemComponentResource).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove old component: %v", err)
	}
	if _, err := client.Resource(systemComponentResource).Create(context.Background(), newComponent, metav1.CreateOptions{}); err != nil {
		t.Fatalf("install new component: %v", err)
	}

	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{newEntry}}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("unconfirmed replacement reconcile: %v", err)
	}
	data := approvalRegistrationData(t, client)
	ledger := approvalBindingRecord(t, data)
	if ledger.LastAcceptedRevision != "2" || len(ledger.Entries) != 1 || ledger.Entries[0] != newEntry {
		t.Fatalf("ledger = %+v, want revision 2 with the new entry", ledger)
	}
	if ledger.States[oldEntry.CanonicalKey()] != approval.StateRetired || ledger.States[newEntry.CanonicalKey()] != approval.StatePending {
		t.Fatalf("states = %+v, want old retired and replacement pending", ledger.States)
	}
	if !entryBindingEnabled(ledger, oldEntry) {
		t.Fatalf("bindings = %+v, want the unconfirmed old binding still enabled", ledger.Bindings)
	}
	if entryBindingEnabled(ledger, newEntry) {
		t.Fatalf("bindings = %+v, want no enabled binding before the old enablement stops", ledger.Bindings)
	}
	deployment := storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", "demo-classes-controller")
	containers, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if got := text(containers[0].(map[string]any)["image"]); got != oldDeclaration.Contributions.Controllers[0].Runtime.Image {
		t.Fatalf("deployment image = %q, want the old image while replacement is unconfirmed", got)
	}
	if replicas, _, _ := unstructured.NestedInt64(deployment.Object, "spec", "replicas"); replicas != 0 {
		t.Fatalf("old deployment replicas = %d, want 0 while waiting for termination confirmation", replicas)
	}
	for _, registration := range registrations(t, client, "kos-system") {
		if registration["permissionsVerified"] == true {
			t.Fatalf("registration = %+v, want no verified replacement while unconfirmed", registration)
		}
		if registration["permissionsProblem"] != ReasonControllerStopUnconfirmed {
			t.Fatalf("registration = %+v, want %s while unconfirmed", registration, ReasonControllerStopUnconfirmed)
		}
	}
	if role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
		Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err == nil {
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
			t.Fatalf("unconfirmed replacement left a delete grant: %v", verbs)
		}
	}

	// The deployment controller observes the scale to zero; only then is the
	// old workload confirmed terminated and the replacement enabled with a
	// fresh credential.
	deployments := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace("kos-system")
	stopped := deployment.DeepCopy()
	stopped.Object["metadata"].(map[string]any)["generation"] = int64(1)
	stopped.Object["status"] = map[string]any{
		"observedGeneration": int64(1), "replicas": int64(0),
		"readyReplicas": int64(0), "availableReplicas": int64(0),
		"terminatingReplicas": int64(0),
	}
	if _, err := deployments.Update(context.Background(), stopped, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("mark the old workload stopped: %v", err)
	}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("confirmed replacement reconcile: %v", err)
	}
	data = approvalRegistrationData(t, client)
	ledger = approvalBindingRecord(t, data)
	if ledger.States[newEntry.CanonicalKey()] != approval.StateActive {
		t.Fatalf("new entry state = %q, want active", ledger.States[newEntry.CanonicalKey()])
	}
	if entryBindingEnabled(ledger, oldEntry) || !entryBindingEnabled(ledger, newEntry) {
		t.Fatalf("bindings = %+v, want old disabled and new enabled", ledger.Bindings)
	}
	replacementAccount := ""
	for _, binding := range ledger.Bindings {
		if binding.Entry == newEntry && binding.Enabled {
			replacementAccount = binding.ServiceAccount
		}
	}
	if replacementAccount == "" || replacementAccount == "demo-classes-controller" {
		t.Fatalf("replacement account = %q, want a fresh account name so the old RoleBinding cannot reach it", replacementAccount)
	}
	for _, old := range []struct {
		gvr       schema.GroupVersionResource
		namespace string
		name      string
	}{
		{schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", "demo-classes-controller"},
		{schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, "kos-system", "demo-classes-controller-client"},
		{schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller"},
		{schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}, "team-a", "demo-classes-controller"},
	} {
		if !missingObject(t, client, old.gvr, old.namespace, old.name) {
			t.Fatalf("old enablement object %s %s/%s survived the confirmed replacement", old.gvr.Resource, old.namespace, old.name)
		}
	}
	replacement := storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", replacementAccount)
	containers, _, _ = unstructured.NestedSlice(replacement.Object, "spec", "template", "spec", "containers")
	if got := text(containers[0].(map[string]any)["image"]); got != newImage {
		t.Fatalf("replacement image = %q, want %q", got, newImage)
	}
	role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", replacementAccount)
	if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
		t.Fatalf("replacement role verbs = %v, want delete", verbs)
	}
	roleBinding := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}, "team-a", replacementAccount)
	subjects, _, _ := unstructured.NestedSlice(roleBinding.Object, "subjects")
	if len(subjects) != 1 || text(subjects[0].(map[string]any)["name"]) != replacementAccount {
		t.Fatalf("replacement RoleBinding subjects = %v, want only the fresh account", subjects)
	}
	newSecret := storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, "kos-system", replacementAccount+"-client")
	newSecretData, _, _ := unstructured.NestedStringMap(newSecret.Object, "data")
	if newSecretData[controllerbackend.CredentialClientCertKey] == oldSecretData[controllerbackend.CredentialClientCertKey] {
		t.Fatal("replacement reused the old enablement certificate")
	}
	registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
	if registration["permissionsVerified"] != true {
		t.Fatalf("replacement registration = %+v, want verified", registration)
	}
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
		t.Fatalf("diagnostics = %+v, want empty", diagnostics)
	}
	_ = model
}

// TestReconcileControllerBackends__removed_workload_without_confirmed_stop_blocks_replacement
// pins KOSD-C-111: a Deployment object that is already removed does not prove
// its in-flight rounds ended; the replacement stays blocked until termination
// is confirmed.
func TestReconcileControllerBackends__removed_workload_without_confirmed_stop_blocks_replacement(t *testing.T) {
	artifacts := MemoryArtifacts{}
	oldDeclaration := sharedApprovalDeclaration()
	oldComponent, oldDigest := packApprovalComponent(t, "demo-classes", "uid-old", "test://demo-v1", oldDeclaration, artifacts)
	oldEntry := approvalEntryFor("demo-classes", oldDigest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{oldEntry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, oldComponent)
	installApprovalSARModel(t, client)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	newDeclaration := sharedApprovalDeclaration()
	newDeclaration.Version = "2.0.0"
	newDeclaration.Contributions.Controllers[0].Runtime.Image = "registry.example.test/widgets@sha256:" + strings.Repeat("d", 64)
	newComponent, newDigest := packApprovalComponent(t, "demo-classes", "uid-new", "test://demo-v2", newDeclaration, artifacts)
	newEntry := approvalEntryFor("demo-classes", newDigest)
	if err := client.Resource(systemComponentResource).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove old component: %v", err)
	}
	if _, err := client.Resource(systemComponentResource).Create(context.Background(), newComponent, metav1.CreateOptions{}); err != nil {
		t.Fatalf("install new component: %v", err)
	}
	// The old Deployment object disappears before an observed termination.
	if err := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
		Namespace("kos-system").Delete(context.Background(), "demo-classes-controller", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove old deployment: %v", err)
	}
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{newEntry}}
	for round := 0; round < 2; round++ {
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("replacement round %d: %v", round, err)
		}
		data := approvalRegistrationData(t, client)
		ledger := approvalBindingRecord(t, data)
		if ledger.LastAcceptedRevision != "2" || len(ledger.Entries) != 1 || ledger.Entries[0] != newEntry {
			t.Fatalf("round %d ledger = %+v, want revision 2 with the new entry", round, ledger)
		}
		if ledger.States[oldEntry.CanonicalKey()] != approval.StateRetired || ledger.States[newEntry.CanonicalKey()] != approval.StatePending {
			t.Fatalf("round %d states = %+v, want old retired and replacement pending", round, ledger.States)
		}
		if !entryBindingEnabled(ledger, oldEntry) || entryBindingEnabled(ledger, newEntry) {
			t.Fatalf("round %d bindings = %+v, want the unconfirmed old binding enabled and no new binding", round, ledger.Bindings)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] == true || registration["permissionsUnverifiable"] != true ||
			registration["permissionsProblem"] != ReasonControllerStopUnconfirmed {
			t.Fatalf("round %d registration = %+v, want %s", round, registration, ReasonControllerStopUnconfirmed)
		}
		if _, err := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
			Namespace("kos-system").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err == nil {
			t.Fatalf("round %d enabled a replacement deployment before the old stop was confirmed", round)
		}
		if role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
			Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("round %d left a delete grant: %v", round, verbs)
			}
		}
	}
}

func sharedDeleteBothDeclaration() Declaration {
	declaration := controllerClassDeclaration("example.classes")
	declaration.Contributions.Controllers[0].Runtime.SharedClassDelete = []SharedClassDelete{
		{Group: "widgets.example.test", Resource: "gadgets"},
		{Group: "widgets.example.test", Resource: "notes"},
	}
	return declaration
}

// TestReconcileControllerBackends__uses_served_definition_and_namespace_evidence
// pins KOSD-C-126's served-definition and namespace rules: a confirmed
// unserved definition, unreadable evidence, or a vanished namespace rejects
// only the affected entry while a valid entry still receives its grant.
func TestReconcileControllerBackends__uses_served_definition_and_namespace_evidence(t *testing.T) {
	t.Run("definition not served", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedDeleteBothDeclaration(), artifacts)
		good := approvalEntryFor("demo-classes", digest)
		bad := good
		bad.Resource = "notes"
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{good, bad}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodeNotServed ||
			diagnostics[0].Resource != "notes" || diagnostics[0].Namespace != "team-a" {
			t.Fatalf("diagnostics = %+v, want one %s for notes", diagnostics, approval.CodeNotServed)
		}
		ledger := approvalBindingRecord(t, data)
		if ledger.States[good.CanonicalKey()] != approval.StateActive {
			t.Fatalf("valid entry state = %q, want active", ledger.States[good.CanonicalKey()])
		}
		role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("gadgets verbs = %v, want delete for the valid entry", verbs)
		}
	})

	t.Run("definition evidence unreadable", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedDeleteBothDeclaration(), artifacts)
		good := approvalEntryFor("demo-classes", digest)
		bad := good
		bad.Resource = "notes"
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{good, bad}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		client.PrependReactor("get", "customresourcedefinitions", func(action clienttesting.Action) (bool, runtime.Object, error) {
			if action.(clienttesting.GetAction).GetName() == "notes.widgets.example.test" {
				return true, nil, apierrors.NewInternalError(errors.New("definition read failed"))
			}
			return false, nil, nil
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionUnverified ||
			diagnostics[0].Resource != "notes" {
			t.Fatalf("diagnostics = %+v, want one %s for notes", diagnostics, approval.CodePermissionUnverified)
		}
		role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("gadgets verbs = %v, want delete for the valid entry", verbs)
		}
	})

	t.Run("namespace disappeared", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedDeleteBothDeclaration(), artifacts)
		good := approvalEntryFor("demo-classes", digest)
		bad := good
		bad.Namespace = "team-b"
		options := controllerBackendOptions(artifacts)
		options.Applications = []string{"team-a", "team-b"}
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{good, bad}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		if err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}).
			Delete(context.Background(), "team-b", metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete team-b namespace: %v", err)
		}
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodeNamespaceDenied ||
			diagnostics[0].Namespace != "team-b" {
			t.Fatalf("diagnostics = %+v, want one %s for team-b", diagnostics, approval.CodeNamespaceDenied)
		}
		roleA := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: roleA}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("team-a verbs = %v, want delete", verbs)
		}
		if roleB, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
			Namespace("team-b").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: roleB}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("vanished namespace still received delete: %v", verbs)
			}
		}
	})
}

// TestReconcileControllerBackends__verifies_each_delete_entry_separately pins
// KOSD-C-126: each approval entry has its own delete SAR and diagnostic, a
// confirmed denial wins readiness while unknown diagnostics survive, non-delete
// failures never appear as delete diagnostics, and omitted approvals with a
// revision 0 ledger record the missing request.
func TestReconcileControllerBackends__verifies_each_delete_entry_separately(t *testing.T) {
	t.Run("per entry deny", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		allowed := approvalEntryFor("demo-classes", digest)
		denied := allowed
		denied.Namespace = "team-b"
		options := controllerBackendOptions(artifacts)
		options.Applications = []string{"team-a", "team-b"}
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{allowed, denied}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		model := installApprovalSARModel(t, client)
		model.set(nil, map[string]bool{"team-b": true}, nil)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionDenied ||
			diagnostics[0].Namespace != "team-b" || diagnostics[0].Component != "demo-classes" ||
			diagnostics[0].Controller != "widget" || diagnostics[0].Group != "widgets.example.test" ||
			diagnostics[0].Resource != "gadgets" || diagnostics[0].ServiceAccount != "demo-classes-controller" ||
			diagnostics[0].Verb != "delete" || diagnostics[0].ComponentUID != "uid-demo-classes" {
			t.Fatalf("diagnostics = %+v, want one entry-specific delete denial", diagnostics)
		}
		ledger := approvalBindingRecord(t, data)
		if ledger.States[allowed.CanonicalKey()] != approval.StateActive ||
			ledger.States[denied.CanonicalKey()] != approval.StatePending {
			t.Fatalf("states = %+v, want allowed active and denied pending", ledger.States)
		}
		var deleteSARs []askedSAR
		for _, sar := range model.askedSARs() {
			if sar.verb == "delete" && sar.resource == "gadgets" {
				deleteSARs = append(deleteSARs, sar)
			}
		}
		if len(deleteSARs) != 2 {
			t.Fatalf("delete SARs = %+v, want exactly two per-entry questions", deleteSARs)
		}
		seen := map[string]bool{}
		for _, sar := range deleteSARs {
			if sar.user != "system:serviceaccount:kos-system:demo-classes-controller" ||
				sar.group != "widgets.example.test" {
				t.Fatalf("SAR = %+v, want the backend account and exact group", sar)
			}
			seen[sar.namespace] = true
		}
		if !seen["team-a"] || !seen["team-b"] {
			t.Fatalf("delete SAR namespaces = %v, want team-a and team-b", seen)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != false ||
			registration["permissionsProblem"] != approval.CodePermissionDenied {
			t.Fatalf("registration = %+v, want confirmed delete denial", registration)
		}
		role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("allowed entry role verbs = %v, want delete", verbs)
		}
	})

	t.Run("confirmed deny wins and keeps unknown diagnostic", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		denied := approvalEntryFor("demo-classes", digest)
		unknown := denied
		unknown.Namespace = "team-b"
		options := controllerBackendOptions(artifacts)
		options.Applications = []string{"team-a", "team-b"}
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{denied, unknown}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		model := installApprovalSARModel(t, client)
		model.set(nil, map[string]bool{"team-a": true}, map[string]bool{"team-b": true})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		codes := map[string]int{}
		for _, diagnostic := range decodedDiagnostics(t, data) {
			codes[diagnostic.Code]++
		}
		if codes[approval.CodePermissionDenied] != 1 || codes[approval.CodePermissionUnverified] != 1 {
			t.Fatalf("diagnostic codes = %v, want one confirmed denial and one unknown", codes)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != false ||
			registration["permissionsProblem"] != approval.CodePermissionDenied {
			t.Fatalf("registration = %+v, want confirmed denial reported ahead of unknown", registration)
		}
	})

	t.Run("non-delete failure is not delete diagnostic", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		entry := approvalEntryFor("demo-classes", digest)
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		model := installApprovalSARModel(t, client)
		model.mu.Lock()
		model.denyNonDelete["gadgets|status|patch"] = true
		model.mu.Unlock()
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
			t.Fatalf("diagnostics = %+v, want no delete diagnostic for a status failure", diagnostics)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != false {
			t.Fatalf("registration = %+v, want unready from the non-delete failure", registration)
		}
		problem, _ := registration["permissionsProblem"].(string)
		if !strings.Contains(problem, "status") || !strings.Contains(problem, "patch") {
			t.Fatalf("permissionsProblem = %q, want the status patch failure", problem)
		}
		if !model.askedDelete("team-a", "demo-classes-controller") {
			t.Fatal("delete permission was not verified independently of the status failure")
		}
	})

	t.Run("omitted approval on revision zero records missing", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, _ := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = nil
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		model := installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodeMissing ||
			diagnostics[0].Revision != "0" || diagnostics[0].Component != "demo-classes" ||
			diagnostics[0].Controller != "widget" || diagnostics[0].Group != "widgets.example.test" ||
			diagnostics[0].Resource != "gadgets" || diagnostics[0].ServiceAccount != "demo-classes-controller" {
			t.Fatalf("diagnostics = %+v, want one missing approval request", diagnostics)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != false ||
			registration["permissionsProblem"] != approval.CodeMissing {
			t.Fatalf("registration = %+v, want confirmed missing approval", registration)
		}
		role, err := client.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}).
			Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
		if err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("omitted approval granted delete: %v", verbs)
			}
		}
		if data[approval.RevisionKey] != "0" || data[approval.EntriesKey] != "[]" {
			t.Fatalf("ledger = revision %q entries %q, want revision 0 empty", data[approval.RevisionKey], data[approval.EntriesKey])
		}
		for _, sar := range model.askedSARs() {
			if sar.verb == "delete" && sar.resource == "gadgets" {
				t.Fatalf("no delete SAR should be asked without an approval: %+v", sar)
			}
		}
	})

	t.Run("only delete unanswered", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		entry := approvalEntryFor("demo-classes", digest)
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		model := installApprovalSARModel(t, client)
		model.set(nil, nil, map[string]bool{"team-a": true})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionUnverified {
			t.Fatalf("diagnostics = %+v, want only %s", diagnostics, approval.CodePermissionUnverified)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != true {
			t.Fatalf("registration = %+v, want unknown because only delete is unanswered", registration)
		}
	})
}

// TestReconcileControllerBackends__reports_first_failure_in_fixed_order pins
// KOSD-C-126's per-entry order with entries that violate several rules at
// once, so a wrong order cannot pass by matching a single-fault fixture.
func TestReconcileControllerBackends__reports_first_failure_in_fixed_order(t *testing.T) {
	declaration := sharedApprovalDeclaration()
	cases := []struct {
		name   string
		entry  func() approval.Entry
		extra  []approval.Entry
		mutate func(client interface {
			PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
		})
		want string
	}{
		{
			name: "digest before namespace",
			entry: func() approval.Entry {
				entry := approvalEntryFor("demo-classes", "sha256:"+strings.Repeat("b", 64))
				entry.Namespace = "elsewhere"
				return entry
			},
			want: approval.CodePackageMismatch,
		},
		{
			name: "controller before namespace",
			entry: func() approval.Entry {
				entry := approvalEntryFor("demo-classes", "")
				entry.Controller = "other"
				entry.Namespace = "elsewhere"
				return entry
			},
			extra: []approval.Entry{approvalEntryFor("demo-classes", "")},
			want:  approval.CodeControllerMismatch,
		},
		{
			name: "declaration before namespace",
			entry: func() approval.Entry {
				entry := approvalEntryFor("demo-classes", "")
				entry.Group = "other.example.test"
				entry.Namespace = "elsewhere"
				return entry
			},
			extra: []approval.Entry{approvalEntryFor("demo-classes", "")},
			want:  approval.CodeNotDeclared,
		},
		{
			name: "served before class scope and namespace",
			entry: func() approval.Entry {
				entry := approvalEntryFor("demo-classes", "")
				entry.Namespace = "elsewhere"
				return entry
			},
			mutate: func(client interface {
				PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
			}) {
				client.PrependReactor("get", "customresourcedefinitions", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "apiextensions.k8s.io", Resource: "customresourcedefinitions"}, "gadgets.widgets.example.test")
				})
			},
			want: approval.CodeNotServed,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			artifacts := MemoryArtifacts{}
			component, digest := controllerBackendComponentFor(t, "demo-classes", declaration, artifacts)
			entry := test.entry()
			if entry.PackageDigest == "" {
				entry.PackageDigest = digest
			}
			entries := []approval.Entry{entry}
			for _, extra := range test.extra {
				if extra.PackageDigest == "" {
					extra.PackageDigest = digest
				}
				entries = append(entries, extra)
			}
			options := controllerBackendOptions(artifacts)
			options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: entries}
			client := approvalTestClient(t, approval.InitialLedger(), nil, component)
			installApprovalSARModel(t, client)
			if test.mutate != nil {
				test.mutate(client)
			}
			if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client))
			if len(diagnostics) != 1 || diagnostics[0].Code != test.want {
				t.Fatalf("diagnostics = %+v, want exactly one %s", diagnostics, test.want)
			}
		})
	}
}

// TestReconcileControllerBackends__probes_namespace_with_dry_run_role pins
// KOSD-C-115/C-125/C-126: the installation identity has no namespaces read
// grant, so namespace evidence comes from a dry-run Role create. The probe
// persists nothing, and a probe the API server cannot answer rejects only the
// affected entry with SharedDeletePermissionUnverified.
func TestReconcileControllerBackends__probes_namespace_with_dry_run_role(t *testing.T) {
	rolesGVR := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}

	t.Run("existing namespace uses a dry-run role and never reads namespaces", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		entry := approvalEntryFor("demo-classes", digest)
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		probeSeen := false
		for _, action := range client.Actions() {
			if action.GetResource().Resource == "namespaces" {
				t.Fatalf("the round asked the API server for namespaces: %+v", action)
			}
			if action.GetResource().Resource != "roles" || action.GetVerb() != "create" {
				continue
			}
			create := action.(clienttesting.CreateAction)
			object := create.GetObject().(*unstructured.Unstructured)
			if object.GetName() != sharedDeleteNamespaceProbeRole || object.GetNamespace() != "team-a" {
				continue
			}
			if dryRun := createDryRun(action); len(dryRun) != 1 || dryRun[0] != metav1.DryRunAll {
				t.Fatalf("probe dry-run = %v, want DryRunAll", dryRun)
			}
			probeSeen = true
		}
		if !probeSeen {
			t.Fatal("the round never probed the namespace through a dry-run Role")
		}
		if _, err := client.Resource(rolesGVR).Namespace("team-a").Get(context.Background(), sharedDeleteNamespaceProbeRole, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("the dry-run probe Role persisted (err %v)", err)
		}
		role := storedObject(t, client, rolesGVR, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("granted role verbs = %v, want delete after a successful probe", verbs)
		}
	})

	t.Run("unreadable namespace probe rejects only that entry", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		good := approvalEntryFor("demo-classes", digest)
		bad := good
		bad.Namespace = "team-b"
		options := controllerBackendOptions(artifacts)
		options.Applications = []string{"team-a", "team-b"}
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{good, bad}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
			create, ok := action.(clienttesting.CreateAction)
			if !ok {
				return false, nil, nil
			}
			object := create.GetObject().(*unstructured.Unstructured)
			if object.GetName() == sharedDeleteNamespaceProbeRole && object.GetNamespace() == "team-b" &&
				len(createDryRun(action)) > 0 {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "roles"}, object.GetName(), errors.New("probe forbidden"))
			}
			return false, nil, nil
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodePermissionUnverified ||
			diagnostics[0].Namespace != "team-b" || diagnostics[0].Resource != "gadgets" {
			t.Fatalf("diagnostics = %+v, want one %s for team-b", diagnostics, approval.CodePermissionUnverified)
		}
		ledger := approvalBindingRecord(t, data)
		if ledger.States[good.CanonicalKey()] != approval.StateActive {
			t.Fatalf("valid entry state = %q, want active", ledger.States[good.CanonicalKey()])
		}
		roleA := storedObject(t, client, rolesGVR, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: roleA}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("team-a verbs = %v, want delete for the valid entry", verbs)
		}
		if roleB, err := client.Resource(rolesGVR).Namespace("team-b").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: roleB}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("unreadable probe still granted delete: %v", verbs)
			}
		}
	})
}

// TestReconcileControllerBackends__binds_enablement_to_the_exact_service_account
// pins KOSD-C-125/C-127: a binding names the live account UID, so a same-name
// account recreated under a new UID does not inherit the old enablement, while
// an unreadable account keeps the entry unknown without granting delete or
// tearing down the live enablement.
func TestReconcileControllerBackends__binds_enablement_to_the_exact_service_account(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	rolesGVR := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
	accountsGVR := schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}
	deploymentsGVR := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

	setup := func(t *testing.T) (*dynamicfake.FakeDynamicClient, ControllerBackendOptions) {
		t.Helper()
		options := controllerBackendOptions(artifacts)
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}
		ledger := approvalBindingRecord(t, approvalRegistrationData(t, client))
		if len(ledger.Bindings) != 1 || ledger.Bindings[0].ServiceAccountUID != "sa-uid-demo-classes-controller" {
			t.Fatalf("binding = %+v, want the live account UID", ledger.Bindings)
		}
		return client, options
	}

	t.Run("restart of the same account keeps the grant", func(t *testing.T) {
		client, options := setup(t)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("restart reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		ledger := approvalBindingRecord(t, data)
		if ledger.States[entry.CanonicalKey()] != approval.StateActive {
			t.Fatalf("state = %q, want active after restart of the same account", ledger.States[entry.CanonicalKey()])
		}
		role := storedObject(t, client, rolesGVR, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("restart role verbs = %v, want delete", verbs)
		}
		if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
			t.Fatalf("restart diagnostics = %+v, want empty", diagnostics)
		}
	})

	t.Run("same-name recreated account does not inherit the grant", func(t *testing.T) {
		client, options := setup(t)
		accounts := client.Resource(accountsGVR).Namespace("kos-system")
		if err := accounts.Delete(context.Background(), "demo-classes-controller", metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete old account: %v", err)
		}
		if _, err := accounts.Create(context.Background(), approvalServiceAccount("demo-classes-controller", "sa-uid-recreated"), metav1.CreateOptions{}); err != nil {
			t.Fatalf("create recreated account: %v", err)
		}
		for round := 0; round < 2; round++ {
			if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
				t.Fatalf("reconcile %d: %v", round, err)
			}
			data := approvalRegistrationData(t, client)
			ledger := approvalBindingRecord(t, data)
			if ledger.States[entry.CanonicalKey()] != approval.StateRetired {
				t.Fatalf("round %d state = %q, want retired for the replaced account", round, ledger.States[entry.CanonicalKey()])
			}
			expired := false
			for _, diagnostic := range decodedDiagnostics(t, data) {
				if diagnostic.Code == approval.CodeExpired {
					expired = true
				}
			}
			if !expired {
				t.Fatalf("round %d diagnostics = %+v, want %s", round, decodedDiagnostics(t, data), approval.CodeExpired)
			}
			role, err := client.Resource(rolesGVR).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				t.Fatalf("round %d read role: %v", round, err)
			}
			if err == nil {
				if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
					t.Fatalf("round %d recreated account inherited delete: %v", round, verbs)
				}
			}
		}
	})

	t.Run("unreadable account evidence keeps the entry unknown without tearing down the live enablement", func(t *testing.T) {
		client, options := setup(t)
		// An account whose identity cannot be established (here, no UID) is
		// not a matching enablement; the round must not grant delete, retire
		// the live binding or stop the workload on that evidence.
		if err := client.Tracker().Delete(accountsGVR, "kos-system", "demo-classes-controller"); err != nil {
			t.Fatalf("delete account for identity test: %v", err)
		}
		if err := client.Tracker().Create(accountsGVR, approvalServiceAccount("demo-classes-controller", ""), "kos-system"); err != nil {
			t.Fatalf("seed account without UID: %v", err)
		}
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("unreadable reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		diagnostics := decodedDiagnostics(t, data)
		if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodeUnverified {
			t.Fatalf("diagnostics = %+v, want one %s", diagnostics, approval.CodeUnverified)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != true ||
			registration["permissionsProblem"] != approval.CodeUnverified {
			t.Fatalf("registration = %+v, want Unknown carrying %s", registration, approval.CodeUnverified)
		}
		ledger := approvalBindingRecord(t, data)
		if ledger.States[entry.CanonicalKey()] != approval.StateActive || !entryBindingEnabled(ledger, entry) {
			t.Fatalf("ledger = %+v, want the live enablement kept active and bound", ledger)
		}
		if role, err := client.Resource(rolesGVR).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err == nil {
			if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
				t.Fatalf("unreadable evidence still granted delete: %v", verbs)
			}
		}
		deployment := storedObject(t, client, deploymentsGVR, "kos-system", "demo-classes-controller")
		if replicas, _, _ := unstructured.NestedInt64(deployment.Object, "spec", "replicas"); replicas != 1 {
			t.Fatalf("deployment replicas = %d, want the live enablement left running", replicas)
		}

		// Once the identity is readable again the same enablement resumes
		// without a new approval revision.
		if err := client.Tracker().Update(accountsGVR, approvalServiceAccount("demo-classes-controller", "sa-uid-demo-classes-controller"), "kos-system"); err != nil {
			t.Fatalf("restore account UID: %v", err)
		}
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("recovered reconcile: %v", err)
		}
		data = approvalRegistrationData(t, client)
		if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
			t.Fatalf("recovered diagnostics = %+v, want empty", diagnostics)
		}
		role := storedObject(t, client, rolesGVR, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
			t.Fatalf("recovered role verbs = %v, want delete", verbs)
		}
	})
}

// TestReconcileControllerBackends__base_permission_unanswered_is_not_shared_delete_problem
// pins KOSD-C-126: an unanswered base permission is Unknown readiness without
// any shared-delete diagnostic or problem code; only the delete question maps
// to the shared-delete codes.
func TestReconcileControllerBackends__base_permission_unanswered_is_not_shared_delete_problem(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	model := installApprovalSARModel(t, client)
	client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, runtime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
		if text(attributes["verb"]) == "delete" {
			return false, nil, nil
		}
		answer := review.DeepCopy()
		answer.Object["status"] = map[string]any{"allowed": false, "denied": false, "evaluationError": "unanswered"}
		return true, answer, nil
	})
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	data := approvalRegistrationData(t, client)
	if diagnostics := decodedDiagnostics(t, data); len(diagnostics) != 0 {
		t.Fatalf("diagnostics = %+v, want no shared-delete diagnostic for a base permission failure", diagnostics)
	}
	registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
	if registration["permissionsVerified"] != false || registration["permissionsUnverifiable"] != true ||
		registration["permissionsProblem"] != "" {
		t.Fatalf("registration = %+v, want Unknown with no shared-delete problem code", registration)
	}
	if !model.askedDelete("team-a", "demo-classes-controller") {
		t.Fatal("delete permission was not verified independently of the unanswered base permission")
	}
	ledger := approvalBindingRecord(t, data)
	if ledger.States[entry.CanonicalKey()] != approval.StateActive {
		t.Fatalf("entry state = %q, want active after the delete question was answered", ledger.States[entry.CanonicalKey()])
	}
	role := storedObject(t, client, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "team-a", "demo-classes-controller")
	if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); !contains(verbs, "delete") {
		t.Fatalf("role verbs = %v, want delete", verbs)
	}
}

// TestApplyControllerBackendDocument__undoes_write_when_the_basis_changes_after_write
// pins KOSD-C-127: the guard runs again after the write, so a revision accepted
// while the object was being written withdraws the created grant or restores
// the replaced object instead of leaving the stale authorization behind.
func TestApplyControllerBackendDocument__undoes_write_when_the_basis_changes_after_write(t *testing.T) {
	rolesGVR := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
	roleDocument := func(verbs ...string) controllerbackend.Document {
		raw := make([]any, 0, len(verbs))
		for _, verb := range verbs {
			raw = append(raw, verb)
		}
		return controllerbackend.Document{
			GVR: rolesGVR,
			Object: &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
				"metadata": map[string]any{"name": "demo-classes-controller", "namespace": "team-a"},
				"rules": []any{map[string]any{
					"apiGroups": []any{"widgets.example.test"},
					"resources": []any{"gadgets"},
					"verbs":     raw,
				}},
			}},
		}
	}
	conflict := func() error { return errors.New("the run registration changed after this round was prepared") }

	t.Run("create is deleted", func(t *testing.T) {
		client := approvalTestClient(t, approval.InitialLedger(), nil)
		calls := 0
		guard := func() error {
			calls++
			if calls == 1 {
				return nil
			}
			return conflict()
		}
		err := applyControllerBackendDocument(context.Background(), client, roleDocument("delete"), guard)
		if err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("apply error = %v, want the basis conflict", err)
		}
		if calls != 2 {
			t.Fatalf("guard calls = %d, want a pre-write and post-write check", calls)
		}
		if !missingObject(t, client, rolesGVR, "team-a", "demo-classes-controller") {
			t.Fatal("the stale round's created Role survived the failed post-write guard")
		}
	})

	t.Run("update restores the previous object", func(t *testing.T) {
		client := approvalTestClient(t, approval.InitialLedger(), nil)
		existing := roleDocument("get").Object
		if _, err := client.Resource(rolesGVR).Namespace("team-a").Create(context.Background(), existing, metav1.CreateOptions{}); err != nil {
			t.Fatalf("seed role: %v", err)
		}
		calls := 0
		guard := func() error {
			calls++
			if calls == 1 {
				return nil
			}
			return conflict()
		}
		err := applyControllerBackendDocument(context.Background(), client, roleDocument("delete"), guard)
		if err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("apply error = %v, want the basis conflict", err)
		}
		if calls != 2 {
			t.Fatalf("guard calls = %d, want a pre-write and post-write check", calls)
		}
		role := storedObject(t, client, rolesGVR, "team-a", "demo-classes-controller")
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
			t.Fatalf("the stale round's updated Role kept delete after the failed post-write guard: %v", verbs)
		}
	})
}

// TestReconcileControllerBackends__stale_round_cannot_leave_a_grant_after_a_new_revision_is_accepted
// pins KOSD-C-127 through the whole round: a new revision accepted while the
// old round is writing its delete Role makes the post-write guard fail and the
// write is withdrawn, so the old authorization never remains after the switch.
func TestReconcileControllerBackends__stale_round_cannot_leave_a_grant_after_a_new_revision_is_accepted(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)
	rolesGVR := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
	configMapsGVR := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	raced := false
	client.PrependReactor("update", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		update, ok := action.(clienttesting.UpdateAction)
		if !ok {
			return false, nil, nil
		}
		object := update.GetObject().(*unstructured.Unstructured)
		if object.GetNamespace() != "team-a" ||
			!contains(resourceVerbs(controllerbackend.Document{Object: object}, "gadgets"), "delete") {
			return false, nil, nil
		}
		// The new revision is accepted between the old round's last guard and
		// the update that would activate its delete grant.
		stored, err := client.Tracker().Get(configMapsGVR, "kos-system", controllerbackend.ControllerRuntimeConfigMap)
		if err != nil {
			return true, nil, err
		}
		updated := stored.DeepCopyObject().(*unstructured.Unstructured)
		data, _, _ := unstructured.NestedStringMap(updated.Object, "data")
		data[approval.RevisionKey] = "2"
		data[approval.EntriesKey] = "[]"
		data[approval.StatesKey] = "{}"
		data[approval.BindingsKey] = "[]"
		if err := unstructured.SetNestedStringMap(updated.Object, data, "data"); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Update(configMapsGVR, updated, "kos-system"); err != nil {
			return true, nil, err
		}
		raced = true
		return false, nil, nil
	})
	err := ReconcileControllerBackends(context.Background(), client, options)
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("reconcile error = %v, want the basis conflict", err)
	}
	if !raced {
		t.Fatal("the round never reached the delete Role activation write")
	}
	role, err := client.Resource(rolesGVR).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("read role after the race: %v", err)
	}
	if err == nil {
		if verbs := resourceVerbs(controllerbackend.Document{Object: role}, "gadgets"); contains(verbs, "delete") {
			t.Fatalf("stale round left a delete grant after the new revision was accepted: %v", verbs)
		}
	}
	registration := storedObject(t, client, configMapsGVR, "kos-system", controllerbackend.ControllerRuntimeConfigMap)
	data, _, _ := unstructured.NestedStringMap(registration.Object, "data")
	if data[approval.RevisionKey] != "2" || data[approval.EntriesKey] != "[]" {
		t.Fatalf("ledger = revision %q entries %q, want the newly accepted revision 2 untouched by the undo", data[approval.RevisionKey], data[approval.EntriesKey])
	}
}
