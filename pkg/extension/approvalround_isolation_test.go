package extension

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
)

var (
	rolesGVRTest        = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
	roleBindingsGVRTest = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}
	accountsGVRTest     = schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}
)

func storedAccountCanDelete(t *testing.T, client *dynamicfake.FakeDynamicClient, namespace, account, resource string) bool {
	t.Helper()
	role, err := client.Resource(rolesGVRTest).Namespace(namespace).Get(context.Background(), account, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatalf("read role %s/%s: %v", namespace, account, err)
	}
	if !contains(resourceVerbs(controllerbackend.Document{Object: role}, resource), "delete") {
		return false
	}
	binding, err := client.Resource(roleBindingsGVRTest).Namespace(namespace).Get(context.Background(), account, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatalf("read rolebinding %s/%s: %v", namespace, account, err)
	}
	subjects, _, _ := unstructured.NestedSlice(binding.Object, "subjects")
	for _, raw := range subjects {
		subject, _ := raw.(map[string]any)
		if text(subject["kind"]) == "ServiceAccount" && text(subject["name"]) == account {
			return true
		}
	}
	return false
}

type roleWriteGate struct {
	mu      sync.Mutex
	reached bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
	err     error
	match   func(gvr schema.GroupVersionResource, namespace string, object *unstructured.Unstructured, create bool) bool
	after   func(object *unstructured.Unstructured, err error)
}

func newRoleWriteGate(err error) *roleWriteGate {
	return &roleWriteGate{entered: make(chan struct{}), release: make(chan struct{}), err: err}
}

func (g *roleWriteGate) beforeRoleWrite(gvr schema.GroupVersionResource, namespace string, object *unstructured.Unstructured, create bool) error {
	if g.match != nil {
		if !g.match(gvr, namespace, object, create) {
			return nil
		}
	} else if gvr != rolesGVRTest || namespace != "team-a" {
		return nil
	}
	g.once.Do(func() {
		g.mu.Lock()
		g.reached = true
		g.mu.Unlock()
		close(g.entered)
		<-g.release
	})
	return g.err
}

func (g *roleWriteGate) afterWrite(object *unstructured.Unstructured, err error) {
	if g.after != nil {
		g.after(object, err)
	}
}

type gatedDynamic struct {
	base dynamic.Interface
	gate *roleWriteGate
}

func (g *gatedDynamic) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &gatedNamespaceable{
		NamespaceableResourceInterface: g.base.Resource(resource),
		gate:                           g.gate,
		gvr:                            resource,
	}
}

type gatedNamespaceable struct {
	dynamic.NamespaceableResourceInterface
	gate *roleWriteGate
	gvr  schema.GroupVersionResource
}

func (g *gatedNamespaceable) Namespace(namespace string) dynamic.ResourceInterface {
	return &gatedResource{
		ResourceInterface: g.NamespaceableResourceInterface.Namespace(namespace),
		gate:              g.gate,
		gvr:               g.gvr,
		namespace:         namespace,
	}
}

type gatedResource struct {
	dynamic.ResourceInterface
	gate      *roleWriteGate
	gvr       schema.GroupVersionResource
	namespace string
}

func (g *gatedResource) Create(ctx context.Context, object *unstructured.Unstructured, options metav1.CreateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if len(options.DryRun) > 0 {
		return g.ResourceInterface.Create(ctx, object, options, subresources...)
	}
	if err := g.gate.beforeRoleWrite(g.gvr, g.namespace, object, true); err != nil {
		return nil, err
	}
	written, err := g.ResourceInterface.Create(ctx, object, options, subresources...)
	g.gate.afterWrite(object, err)
	return written, err
}

func (g *gatedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if err := g.gate.beforeRoleWrite(g.gvr, g.namespace, object, false); err != nil {
		return nil, err
	}
	written, err := g.ResourceInterface.Update(ctx, object, options, subresources...)
	g.gate.afterWrite(object, err)
	return written, err
}

func TestReconcileControllerBackends__write_fence_serializes_revisions(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	rev1 := controllerBackendOptions(artifacts)
	rev1.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}

	t.Run("a new revision is not accepted while an old round holds the write fence", func(t *testing.T) {
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		gate := newRoleWriteGate(nil)
		gated := &gatedDynamic{base: client, gate: gate}
		oldResult := make(chan error, 1)
		go func() {
			oldResult <- ReconcileControllerBackends(context.Background(), gated, rev1)
		}()
		select {
		case <-gate.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the old round never reached its authorization write")
		}
		gate.mu.Lock()
		reached := gate.reached
		gate.mu.Unlock()
		if !reached {
			t.Fatal("the role write gate did not observe the old round")
		}
		data := approvalRegistrationData(t, client)
		if data[approvalFenceKey] == "" {
			t.Fatal("the old round wrote an authorization object without holding the registration write fence")
		}
		if data[approval.RevisionKey] != "1" {
			t.Fatalf("ledger revision while paused = %q, want 1", data[approval.RevisionKey])
		}

		rev2 := controllerBackendOptions(artifacts)
		rev2.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{}}
		err := ReconcileControllerBackends(context.Background(), client, rev2)
		if err == nil || !strings.Contains(err.Error(), "another approval round is applying authorization") {
			t.Fatalf("new revision reconcile = %v, want refusal while the old round holds the fence", err)
		}
		during := approvalRegistrationData(t, client)
		if during[approval.RevisionKey] != "1" {
			t.Fatalf("new revision was accepted while the old round was writing: revision %q", during[approval.RevisionKey])
		}
		if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("the new round wrote a grant while the old round held the fence")
		}

		close(gate.release)
		select {
		case err := <-oldResult:
			if err != nil {
				t.Fatalf("old round failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("old round did not finish after releasing the write")
		}
		if !storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("the old revision did not finish its own grant before the fence was released")
		}
		if err := ReconcileControllerBackends(context.Background(), client, rev2); err != nil {
			t.Fatalf("new revision after release: %v", err)
		}
		data = approvalRegistrationData(t, client)
		if data[approval.RevisionKey] != "2" {
			t.Fatalf("accepted revision = %q, want 2 after the old round finished", data[approval.RevisionKey])
		}
		if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("the old grant survived after revision 2 became effective")
		}
	})

	t.Run("a stale round cannot acquire the fence after a newer revision is accepted", func(t *testing.T) {
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, rev1); err != nil {
			t.Fatalf("initial round: %v", err)
		}
		snapshot, err := readApprovalSnapshot(context.Background(), client, rev1.Namespace)
		if err != nil {
			t.Fatalf("read snapshot: %v", err)
		}
		staleBasis := approvalBasisOf(snapshot)
		staleRound, err := prepareApprovalRound(context.Background(), client, rev1, snapshot)
		if err != nil {
			t.Fatalf("prepare stale round: %v", err)
		}
		rev2 := controllerBackendOptions(artifacts)
		rev2.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{}}
		if err := ReconcileControllerBackends(context.Background(), client, rev2); err != nil {
			t.Fatalf("new revision: %v", err)
		}
		if err := staleRound.ensureWriteFence(&staleBasis); err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("stale fence acquisition = %v, want basis conflict", err)
		}
		if staleRound.fence != "" {
			t.Fatal("stale round recorded a fence token")
		}
		staleRole := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
			"metadata": map[string]any{"name": "demo-classes-controller", "namespace": "team-a"},
			"rules": []any{map[string]any{
				"apiGroups": []any{"widgets.example.test"},
				"resources": []any{"gadgets"},
				"verbs":     []any{"delete"},
			}},
		}}
		err = applyControllerBackendDocument(context.Background(), client, controllerbackend.Document{GVR: rolesGVRTest, Object: staleRole}, func() error {
			if err := staleRound.ensureWriteFence(&staleBasis); err != nil {
				return err
			}
			return requireApprovalBasis(context.Background(), client, rev1.Namespace, staleBasis)
		})
		if err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("stale Role apply = %v, want basis conflict", err)
		}
		if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("stale round re-applied its grant after revision 2 was accepted")
		}
	})

	t.Run("a blocked authorization write releases the fence without leaving a grant", func(t *testing.T) {
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		gate := newRoleWriteGate(errors.New("authorization write refused"))
		gated := &gatedDynamic{base: client, gate: gate}
		done := make(chan error, 1)
		go func() { done <- ReconcileControllerBackends(context.Background(), gated, rev1) }()
		select {
		case <-gate.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the blocked round never reached its authorization write")
		}
		close(gate.release)
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "authorization write refused") {
				t.Fatalf("blocked round = %v, want the injected write failure", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("blocked round did not return")
		}
		data := approvalRegistrationData(t, client)
		if data[approvalFenceKey] != "" {
			t.Fatalf("write fence survived a failed round: %q", data[approvalFenceKey])
		}
		if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("a grant exists after the authorization write was refused")
		}
		rev2 := controllerBackendOptions(artifacts)
		rev2.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{}}
		if err := ReconcileControllerBackends(context.Background(), client, rev1); err != nil {
			t.Fatalf("same-revision retry: %v", err)
		}
		if err := ReconcileControllerBackends(context.Background(), client, rev2); err != nil {
			t.Fatalf("new revision after failed write: %v", err)
		}
		if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("the failed round's grant appeared after a newer revision was accepted")
		}
	})
}

func TestReconcileControllerBackends__same_name_rebuild_retires_entry_and_keeps_stop_unconfirmed(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	if !storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Fatal("the initial live account has no delete grant")
	}

	accounts := client.Resource(accountsGVRTest).Namespace("kos-system")
	if err := accounts.Delete(context.Background(), "demo-classes-controller", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete old account: %v", err)
	}
	recreated := approvalServiceAccount("demo-classes-controller", "sa-uid-recreated")
	if _, err := accounts.Create(context.Background(), recreated, metav1.CreateOptions{}); err != nil {
		t.Fatalf("recreate account with the old name: %v", err)
	}
	// Before formal reconciliation the old RoleBinding still matches the
	// account name, so the same username is allowed in the residual window
	// (KOSD-C-127, design 2d59688). That is not a kosd failure.
	if !sameUsernameDeleteSAR(t, client, "demo-classes-controller", "team-a") {
		t.Fatal("the rebuilt account did not observe the name-matched RBAC window before revocation")
	}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("unconfirmed-stop reconcile: %v", err)
	}

	if _, err := client.Resource(roleBindingsGVRTest).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("old RoleBinding read = %v, want NotFound after formal revocation", err)
	}
	if sameUsernameDeleteSAR(t, client, "demo-classes-controller", "team-a") {
		t.Fatal("the same-username SAR still allowed delete after the RoleBinding was revoked")
	}
	deployment := storedObject(t, client,
		schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
		"kos-system", "demo-classes-controller")
	if replicas, _, _ := unstructured.NestedInt64(deployment.Object, "spec", "replicas"); replicas != 0 {
		t.Fatalf("retiring deployment replicas = %d, want 0 while waiting for termination confirmation", replicas)
	}
	kept, err := accounts.Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("recreated same-name account was removed: %v", err)
	}
	if string(kept.GetUID()) != "sa-uid-recreated" {
		t.Fatalf("recreated same-name account UID = %q, want the rebuilt UID preserved", kept.GetUID())
	}
	data := approvalRegistrationData(t, client)
	ledger := approvalBindingRecord(t, data)
	if ledger.States[entry.CanonicalKey()] != approval.StateRetired {
		t.Fatalf("entry state = %q, want retired after the account UID changed", ledger.States[entry.CanonicalKey()])
	}
	if !entryBindingEnabled(ledger, entry) {
		t.Fatalf("bindings = %+v, want the old binding retained until revocation is confirmed", ledger.Bindings)
	}
	registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
	if registration["permissionsVerified"] == true || registration["permissionsProblem"] != ReasonControllerStopUnconfirmed {
		t.Fatalf("registration = %+v, want %s while stop is unconfirmed", registration, ReasonControllerStopUnconfirmed)
	}
}

func TestReconcileControllerBackends__same_round_revocation_enables_added_scope(t *testing.T) {
	confirmed := func(t *testing.T, oldDeleteAllowed bool) {
		artifacts := MemoryArtifacts{}
		component, digest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
		kept := approvalEntryFor("demo-classes", digest)
		removed := kept
		removed.Namespace = "team-b"
		added := kept
		added.Namespace = "team-c"
		options := controllerBackendOptions(artifacts)
		options.Applications = []string{"team-a", "team-b", "team-c"}
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{kept, removed}}
		teamC := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "team-c"},
		}}
		client := approvalTestClient(t, approval.InitialLedger(), nil, component, teamC)
		model := installApprovalSARModel(t, client)
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}
		if oldDeleteAllowed {
			model.set(map[string]bool{"team-b": true}, nil, nil)
		}
		options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{kept, added}}
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("shrink-and-add reconcile: %v", err)
		}
		data := approvalRegistrationData(t, client)
		ledger := approvalBindingRecord(t, data)
		if ledger.LastAcceptedRevision != "2" || len(ledger.Entries) != 2 {
			t.Fatalf("ledger = %+v, want revision 2 with two entries", ledger)
		}
		if ledger.States[kept.CanonicalKey()] != approval.StateActive ||
			ledger.States[removed.CanonicalKey()] != approval.StateRetired {
			t.Fatalf("states = %+v, want kept active and removed retired", ledger.States)
		}
		if !oldDeleteAllowed && entryBindingEnabled(ledger, removed) {
			t.Fatalf("bindings = %+v, want removed binding disabled after confirmed revocation", ledger.Bindings)
		}
		if oldDeleteAllowed && !entryBindingEnabled(ledger, removed) {
			t.Fatalf("bindings = %+v, want removed binding enabled while revocation is unconfirmed", ledger.Bindings)
		}
		if storedAccountCanDelete(t, client, "team-b", "demo-classes-controller", "gadgets") {
			t.Fatalf("removed team-b scope still has delete (oldDeleteAllowed=%v)", oldDeleteAllowed)
		}
		teamA := storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")
		verbs := resourceVerbs(controllerbackend.Document{Object: teamA}, "gadgets")
		if !contains(verbs, "delete") {
			t.Fatalf("kept team-a gadgets verbs = %v, want delete", verbs)
		}
		if oldDeleteAllowed {
			if storedAccountCanDelete(t, client, "team-c", "demo-classes-controller", "gadgets") {
				t.Fatal("unconfirmed revocation enabled the added team-c scope")
			}
			if ledger.States[added.CanonicalKey()] == approval.StateActive || entryBindingEnabled(ledger, added) {
				t.Fatalf("added entry became active while revocation was unconfirmed: state=%q bindings=%+v",
					ledger.States[added.CanonicalKey()], ledger.Bindings)
			}
			return
		}
		if !storedAccountCanDelete(t, client, "team-c", "demo-classes-controller", "gadgets") {
			t.Fatal("confirmed revocation did not enable the added team-c scope")
		}
		if ledger.States[added.CanonicalKey()] != approval.StateActive || !entryBindingEnabled(ledger, added) {
			t.Fatalf("added entry state = %q bindings = %+v, want active and enabled", ledger.States[added.CanonicalKey()], ledger.Bindings)
		}
	}
	t.Run("confirmed revocation enables the added scope in the same round", func(t *testing.T) {
		confirmed(t, false)
	})
	t.Run("unconfirmed revocation keeps the added scope pending", func(t *testing.T) {
		confirmed(t, true)
	})
}

func TestReconcileControllerBackends__bad_namespace_does_not_block_another_backend(t *testing.T) {
	artifacts := MemoryArtifacts{}
	badComponent, badDigest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
	goodComponent, goodDigest := controllerBackendComponentFor(t, "other-classes", sharedApprovalDeclaration(), artifacts)
	badEntry := approvalEntryFor("demo-classes", badDigest)
	badEntry.Namespace = "team-b"
	goodEntry := approvalEntryFor("other-classes", goodDigest)
	options := controllerBackendOptions(artifacts)
	options.Applications = []string{"team-a", "team-b"}
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{badEntry, goodEntry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, badComponent, goodComponent)
	if err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}).
		Delete(context.Background(), "team-b", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete team-b namespace: %v", err)
	}
	model := installApprovalSARModel(t, client)
	client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if len(createDryRun(action)) > 0 {
			return false, nil, nil
		}
		if object.GetNamespace() == "team-b" {
			return true, nil, apierrors.NewInternalError(errors.New("role apply into a vanished namespace"))
		}
		return false, nil, nil
	})
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("reconcile = %v, want the valid backend to complete despite the bad namespace", err)
	}
	data := approvalRegistrationData(t, client)
	diagnostics := decodedDiagnostics(t, data)
	if len(diagnostics) != 1 || diagnostics[0].Code != approval.CodeNamespaceDenied || diagnostics[0].Namespace != "team-b" {
		t.Fatalf("diagnostics = %+v, want one %s for team-b", diagnostics, approval.CodeNamespaceDenied)
	}
	if !storedAccountCanDelete(t, client, "team-a", "other-classes-controller", "gadgets") {
		t.Fatal("the previously unapproved valid backend received no delete grant")
	}
	if !model.askedDelete("team-a", "other-classes-controller") {
		t.Fatal("the valid backend's delete permission was not verified by SubjectAccessReview")
	}
	registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "other-classes", "widget")
	if registration["permissionsVerified"] != true {
		t.Fatalf("valid backend registration = %+v, want verified", registration)
	}
	ledger := approvalBindingRecord(t, data)
	if ledger.States[goodEntry.CanonicalKey()] != approval.StateActive {
		t.Fatalf("valid entry state = %q, want active", ledger.States[goodEntry.CanonicalKey()])
	}
	if storedAccountCanDelete(t, client, "team-b", "demo-classes-controller", "gadgets") {
		t.Fatal("the vanished namespace received a delete grant")
	}
}

func TestReconcileControllerBackends__stop_confirmation_uses_real_api_zero_representation(t *testing.T) {
	prepare := func(t *testing.T) (*dynamicfake.FakeDynamicClient, ControllerBackendOptions, approval.Entry, dynamic.ResourceInterface) {
		t.Helper()
		artifacts := MemoryArtifacts{}
		oldComponent, oldDigest := controllerBackendComponentFor(t, "demo-classes", sharedApprovalDeclaration(), artifacts)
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
		newDeclaration.Contributions.Controllers[0].Runtime.Image = "registry.example.test/widgets@sha256:" + strings.Repeat("e", 64)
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
			t.Fatalf("scale-down reconcile: %v", err)
		}
		deployments := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace("kos-system")
		return client, options, newEntry, deployments
	}
	applyStatus := func(t *testing.T, deployments dynamic.ResourceInterface, status map[string]any) {
		t.Helper()
		deployment, err := deployments.Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read retiring deployment: %v", err)
		}
		if status == nil {
			return
		}
		updated := deployment.DeepCopy()
		updated.Object["metadata"].(map[string]any)["generation"] = int64(1)
		updated.Object["status"] = status
		if _, err := deployments.Update(context.Background(), updated, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("store deployment status: %v", err)
		}
	}
	assertUnconfirmed := func(t *testing.T, client *dynamicfake.FakeDynamicClient, newEntry approval.Entry) {
		t.Helper()
		data := approvalRegistrationData(t, client)
		ledger := approvalBindingRecord(t, data)
		if ledger.States[newEntry.CanonicalKey()] != approval.StatePending || entryBindingEnabled(ledger, newEntry) {
			t.Fatalf("replacement enabled without termination evidence: state=%q bindings=%+v",
				ledger.States[newEntry.CanonicalKey()], ledger.Bindings)
		}
		registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
		if registration["permissionsVerified"] == true || registration["permissionsProblem"] != ReasonControllerStopUnconfirmed {
			t.Fatalf("registration = %+v, want %s while stop is unconfirmed", registration, ReasonControllerStopUnconfirmed)
		}
		deployments := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace("kos-system")
		if existing, err := deployments.Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err != nil || existing == nil {
			t.Fatalf("retiring deployment disappeared before termination confirmation: %v", err)
		}
	}
	assertConfirmed := func(t *testing.T, client *dynamicfake.FakeDynamicClient, newEntry approval.Entry) {
		t.Helper()
		data := approvalRegistrationData(t, client)
		ledger := approvalBindingRecord(t, data)
		if ledger.States[newEntry.CanonicalKey()] != approval.StateActive || !entryBindingEnabled(ledger, newEntry) {
			t.Fatalf("replacement did not enable after confirmed stop: state=%q bindings=%+v",
				ledger.States[newEntry.CanonicalKey()], ledger.Bindings)
		}
	}
	t.Run("positive terminating replicas is not a stop", func(t *testing.T) {
		client, options, newEntry, deployments := prepare(t)
		applyStatus(t, deployments, map[string]any{"observedGeneration": int64(1), "terminatingReplicas": int64(1)})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("terminating reconcile: %v", err)
		}
		assertUnconfirmed(t, client, newEntry)
	})
	t.Run("missing terminating evidence is not zero", func(t *testing.T) {
		client, options, newEntry, deployments := prepare(t)
		applyStatus(t, deployments, map[string]any{"observedGeneration": int64(1)})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("missing-evidence reconcile: %v", err)
		}
		assertUnconfirmed(t, client, newEntry)
	})
	t.Run("explicit zero replicas and terminating count confirm the stop", func(t *testing.T) {
		client, options, newEntry, deployments := prepare(t)
		applyStatus(t, deployments, map[string]any{
			"observedGeneration": int64(1), "replicas": int64(0), "terminatingReplicas": int64(0),
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("explicit-zero stop reconcile: %v", err)
		}
		assertConfirmed(t, client, newEntry)
	})
	t.Run("ordinary omitted zero replicas with explicit zero terminating count confirms the stop", func(t *testing.T) {
		client, options, newEntry, deployments := prepare(t)
		applyStatus(t, deployments, map[string]any{
			"observedGeneration": int64(1), "terminatingReplicas": int64(0),
		})
		if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
			t.Fatalf("omitted-zero stop reconcile: %v", err)
		}
		assertConfirmed(t, client, newEntry)
	})
}

func TestApplyControllerBackendDocument__late_undo_keeps_a_newer_round_object(t *testing.T) {
	client := approvalTestClient(t, approval.InitialLedger(), nil)
	original := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
		"metadata": map[string]any{"name": "demo-classes-controller", "namespace": "team-a", "resourceVersion": "old"},
		"rules": []any{map[string]any{
			"apiGroups": []any{"widgets.example.test"},
			"resources": []any{"gadgets"},
			"verbs":     []any{"get"},
		}},
	}}
	if _, err := client.Resource(rolesGVRTest).Namespace("team-a").Create(context.Background(), original, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed role: %v", err)
	}
	replacement := original.DeepCopy()
	replacement.SetResourceVersion("old")
	replacement.Object["rules"] = []any{map[string]any{
		"apiGroups": []any{"widgets.example.test"},
		"resources": []any{"gadgets"},
		"verbs":     []any{"delete"},
	}}
	replacement.SetAnnotations(map[string]string{"round": "old"})
	calls := 0
	guard := func() error {
		calls++
		if calls == 1 {
			return nil
		}
		current, err := client.Resource(rolesGVRTest).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
		if err != nil {
			return err
		}
		newer := current.DeepCopy()
		newer.SetResourceVersion("newer-round")
		newer.SetAnnotations(map[string]string{"round": "newer"})
		newer.Object["rules"] = []any{map[string]any{
			"apiGroups": []any{"widgets.example.test"},
			"resources": []any{"gadgets"},
			"verbs":     []any{"get"},
		}}
		if _, err := client.Resource(rolesGVRTest).Namespace("team-a").Update(context.Background(), newer, metav1.UpdateOptions{}); err != nil {
			return err
		}
		return errors.New("the run registration changed after this round was prepared")
	}
	err := applyControllerBackendDocument(context.Background(), client, controllerbackend.Document{
		GVR: rolesGVRTest, Object: replacement,
	}, guard)
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("apply = %v, want basis conflict", err)
	}
	current := storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")
	if current.GetAnnotations()["round"] != "newer" || contains(resourceVerbs(controllerbackend.Document{Object: current}, "gadgets"), "delete") {
		t.Fatalf("late undo rewrote the newer round's object: annotations=%v rules=%v",
			current.GetAnnotations(), current.Object["rules"])
	}
}
