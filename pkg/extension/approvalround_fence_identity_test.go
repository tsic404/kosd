package extension

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
)

type approvalTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *approvalTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *approvalTestClock) Advance(elapsed time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(elapsed)
}

// trackerAccountCanDelete evaluates the effective RBAC objects stored in the
// fake tracker: the Role must allow delete and a RoleBinding must bind the
// account name as its ServiceAccount subject (KOSD-C-127).
func trackerAccountCanDelete(client *dynamicfake.FakeDynamicClient, namespace, account, resource string) bool {
	rawRole, err := client.Tracker().Get(rolesGVRTest, namespace, account)
	if err != nil {
		return false
	}
	role, ok := rawRole.(*unstructured.Unstructured)
	if !ok || !contains(resourceVerbs(controllerbackend.Document{Object: role}, resource), "delete") {
		return false
	}
	rawBinding, err := client.Tracker().Get(roleBindingsGVRTest, namespace, account)
	if err != nil {
		return false
	}
	binding, ok := rawBinding.(*unstructured.Unstructured)
	if !ok {
		return false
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

func updateApprovalLedgerData(t *testing.T, client *dynamicfake.FakeDynamicClient, namespace string, mutate func(*approval.Ledger)) {
	t.Helper()
	object := storedObject(t, client, schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, namespace, controllerbackend.ControllerRuntimeConfigMap)
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		t.Fatalf("read run registration data: %v", err)
	}
	ledger := approvalBindingRecord(t, data)
	mutate(ledger)
	encoded, err := approval.LedgerData(*ledger)
	if err != nil {
		t.Fatalf("encode ledger: %v", err)
	}
	for key, value := range encoded {
		data[key] = value
	}
	if err := unstructured.SetNestedStringMap(object.Object, data, "data"); err != nil {
		t.Fatalf("encode run registration: %v", err)
	}
	if _, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(namespace).Update(context.Background(), object, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("write run registration: %v", err)
	}
}

// rbacOptimisticServer models the API server's resourceVersion precondition
// for RBAC writes in the fake tracker: creates and updates advance the stored
// version, and an update carrying a stale version is refused as a conflict.
type rbacOptimisticServer struct {
	mu     sync.Mutex
	serial int64
	client *dynamicfake.FakeDynamicClient
}

func installRBACOptimisticServer(client *dynamicfake.FakeDynamicClient) *rbacOptimisticServer {
	server := &rbacOptimisticServer{client: client}
	for _, resource := range []string{"roles", "rolebindings", "clusterroles", "clusterrolebindings"} {
		client.PrependReactor("create", resource, server.create)
		client.PrependReactor("update", resource, server.update)
	}
	return server
}

func (s *rbacOptimisticServer) nextVersion() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.serial++
	return strconv.FormatInt(s.serial, 10)
}

func (s *rbacOptimisticServer) current(gvr schema.GroupVersionResource, namespace, name string) (*unstructured.Unstructured, error) {
	raw, err := s.client.Tracker().Get(gvr, namespace, name)
	if apierrors.IsNotFound(err) {
		return nil, apierrors.NewNotFound(gvr.GroupResource(), name)
	}
	if err != nil {
		return nil, err
	}
	object, ok := raw.(*unstructured.Unstructured)
	if !ok {
		return nil, fmt.Errorf("%s %s is not an unstructured object", gvr.Resource, name)
	}
	return object, nil
}

func (s *rbacOptimisticServer) create(action clienttesting.Action) (bool, runtime.Object, error) {
	if len(createDryRun(action)) > 0 {
		return false, nil, nil
	}
	object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
	if object.GetUID() == "" {
		object.SetUID(types.UID("rbac-uid-" + s.nextVersion()))
	}
	object.SetResourceVersion(s.nextVersion())
	return false, nil, nil
}

func (s *rbacOptimisticServer) update(action clienttesting.Action) (bool, runtime.Object, error) {
	update := action.(clienttesting.UpdateAction)
	object := update.GetObject().(*unstructured.Unstructured)
	gvr := update.GetResource()
	current, err := s.current(gvr, update.GetNamespace(), object.GetName())
	if err != nil {
		return true, nil, err
	}
	if version := object.GetResourceVersion(); version != "" && current.GetResourceVersion() != "" && version != current.GetResourceVersion() {
		return true, nil, apierrors.NewConflict(gvr.GroupResource(), object.GetName(), errors.New("the object has been modified"))
	}
	if uid := current.GetUID(); uid != "" {
		object.SetUID(uid)
	}
	object.SetResourceVersion(s.nextVersion())
	return false, nil, nil
}

func carriesDeleteGrant(object *unstructured.Unstructured) bool {
	return contains(resourceVerbs(controllerbackend.Document{Object: object}, "gadgets"), "delete")
}

func trackerRoleHasDelete(client *dynamicfake.FakeDynamicClient, namespace, name string) bool {
	raw, err := client.Tracker().Get(rolesGVRTest, namespace, name)
	if err != nil {
		return false
	}
	role, ok := raw.(*unstructured.Unstructured)
	if !ok {
		return false
	}
	return carriesDeleteGrant(role)
}

func sameUsernameDeleteSAR(t *testing.T, client *dynamicfake.FakeDynamicClient, username, namespace string) bool {
	t.Helper()
	allowed, answered := permissionIn(context.Background(), client, controllerbackend.Backend{
		Namespace: "kos-system", ServiceAccount: username,
	}, controllerbackend.Class{Group: "widgets.example.test", Resource: "gadgets", Namespaced: true}, "", "delete", namespace)
	if !answered {
		t.Fatal("the same-username delete SubjectAccessReview was not answered")
	}
	return allowed
}

// acceptancePausedDynamic lets a reconcile run until its revision update has
// been persisted, then hands control back to the test before the round
// continues with revocation. The pause happens after the fake server returns,
// so the server lock is not held while the test waits.
type acceptancePausedDynamic struct {
	dynamic.Interface
	gvr         schema.GroupVersionResource
	name        string
	revision    string
	afterAccept func()
	release     <-chan struct{}
	triggered   sync.Once
}

func (d *acceptancePausedDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &acceptancePausedNamespaceable{
		NamespaceableResourceInterface: d.Interface.Resource(gvr),
		parent:                         d,
		gvr:                            gvr,
	}
}

type acceptancePausedNamespaceable struct {
	dynamic.NamespaceableResourceInterface
	parent *acceptancePausedDynamic
	gvr    schema.GroupVersionResource
}

func (n *acceptancePausedNamespaceable) Namespace(namespace string) dynamic.ResourceInterface {
	return &acceptancePausedResource{
		ResourceInterface: n.NamespaceableResourceInterface.Namespace(namespace),
		parent:            n.parent,
		gvr:               n.gvr,
	}
}

type acceptancePausedResource struct {
	dynamic.ResourceInterface
	parent *acceptancePausedDynamic
	gvr    schema.GroupVersionResource
}

func (r *acceptancePausedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	written, err := r.ResourceInterface.Update(ctx, object, options, subresources...)
	if err == nil && r.gvr == r.parent.gvr && object.GetName() == r.parent.name {
		data, _, _ := unstructured.NestedStringMap(object.Object, "data")
		if data[approval.RevisionKey] == r.parent.revision {
			r.parent.triggered.Do(func() {
				r.parent.afterAccept()
				<-r.parent.release
			})
		}
	}
	return written, err
}

func TestReconcileControllerBackends__expired_fence_holder_cannot_write_after_takeover(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}
	rev1 := controllerBackendOptions(artifacts)
	rev1.Now = clock.Now
	rev1.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	rev2 := controllerBackendOptions(artifacts)
	rev2.Now = clock.Now
	rev2.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{}}

	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)
	installRBACOptimisticServer(client)
	gate := newRoleWriteGate(nil)
	gate.match = func(gvr schema.GroupVersionResource, namespace string, object *unstructured.Unstructured, create bool) bool {
		return gvr == rolesGVRTest && namespace == "team-a" &&
			object.GetName() == "demo-classes-controller" && carriesDeleteGrant(object)
	}
	var commitErr error
	var grantVisibleAfterCommit bool
	var observedCommit sync.Once
	gate.after = func(object *unstructured.Unstructured, err error) {
		if object.GetNamespace() != "team-a" || object.GetName() != "demo-classes-controller" || !carriesDeleteGrant(object) {
			return
		}
		observedCommit.Do(func() {
			commitErr = err
			grantVisibleAfterCommit = trackerRoleHasDelete(client, "team-a", "demo-classes-controller")
		})
	}
	gated := &gatedDynamic{base: client, gate: gate}
	oldResult := make(chan error, 1)
	go func() { oldResult <- ReconcileControllerBackends(context.Background(), gated, rev1) }()
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the old round never reached its authorization commit")
	}
	oldFence := approvalRegistrationData(t, client)[approvalFenceKey]
	if oldFence == "" {
		t.Fatal("the old round wrote an authorization object without holding the registration write fence")
	}

	clock.Advance(approvalFenceLease + time.Second)
	if err := ReconcileControllerBackends(context.Background(), client, rev2); err != nil {
		t.Fatalf("expired-fence takeover: %v", err)
	}
	if revision := approvalRegistrationData(t, client)[approval.RevisionKey]; revision != "2" {
		t.Fatalf("accepted revision after takeover = %q, want 2", revision)
	}
	if !missingObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller") {
		t.Fatal("the takeover did not remove the stale round's inert placeholder before its commit")
	}

	close(gate.release)
	var oldErr error
	select {
	case oldErr = <-oldResult:
	case <-time.After(5 * time.Second):
		t.Fatal("the expired fence holder did not return after releasing its blocked write")
	}
	if commitErr == nil || !(apierrors.IsConflict(commitErr) || apierrors.IsNotFound(commitErr)) {
		t.Fatalf("stale authorization commit returned %v, want the API-server rejection", commitErr)
	}
	if grantVisibleAfterCommit {
		t.Fatal("the expired fence holder committed its delete grant after the new revision was accepted")
	}
	if oldErr == nil || !(apierrors.IsConflict(oldErr) || apierrors.IsNotFound(oldErr)) {
		t.Fatalf("expired fence holder commit = %v, want the API-server conflict or not-found rejection", oldErr)
	}
	if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Fatal("the expired fence holder left a delete grant after the new revision was accepted")
	}
	if fence := approvalRegistrationData(t, client)[approvalFenceKey]; fence != "" {
		t.Fatalf("the expired fence holder left its fence behind: %q", fence)
	}
	if revision := approvalRegistrationData(t, client)[approval.RevisionKey]; revision != "2" {
		t.Fatalf("accepted revision after late release = %q, want 2", revision)
	}
}

func TestReconcileControllerBackends__stale_round_cannot_reapply_a_reverted_grant(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
	teamA := approvalEntryFor("demo-classes", digest)
	teamB := teamA
	teamB.Namespace = "team-b"
	clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}

	options := controllerBackendOptions(artifacts)
	options.Applications = []string{"team-a", "team-b"}
	options.Now = clock.Now
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)
	installRBACOptimisticServer(client)

	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{teamB}}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Fatal("the initial team-a Role already grants delete")
	}
	initial := storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")

	rev2 := options
	rev2.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{teamA, teamB}}
	gate := newRoleWriteGate(nil)
	gate.match = func(gvr schema.GroupVersionResource, namespace string, object *unstructured.Unstructured, create bool) bool {
		return gvr == rolesGVRTest && namespace == "team-a" &&
			object.GetName() == "demo-classes-controller" && carriesDeleteGrant(object)
	}
	var commitErr error
	var grantVisibleAfterCommit bool
	var observedCommit sync.Once
	gate.after = func(object *unstructured.Unstructured, err error) {
		if object.GetNamespace() != "team-a" || object.GetName() != "demo-classes-controller" || !carriesDeleteGrant(object) {
			return
		}
		observedCommit.Do(func() {
			commitErr = err
			grantVisibleAfterCommit = trackerRoleHasDelete(client, "team-a", "demo-classes-controller")
		})
	}
	gated := &gatedDynamic{base: client, gate: gate}
	oldResult := make(chan error, 1)
	go func() { oldResult <- ReconcileControllerBackends(context.Background(), gated, rev2) }()
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the adding round never reached its team-a delete commit")
	}
	if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Fatal("the team-a delete grant became effective before its commit write")
	}

	clock.Advance(approvalFenceLease + time.Second)
	rev3 := options
	rev3.SharedClassDeleteApprovals = &approval.Input{Revision: "3", Entries: []approval.Entry{teamB}}
	if err := ReconcileControllerBackends(context.Background(), client, rev3); err != nil {
		t.Fatalf("reverting takeover: %v", err)
	}
	data := approvalRegistrationData(t, client)
	if data[approval.RevisionKey] != "3" {
		t.Fatalf("accepted revision after takeover = %q, want 3", data[approval.RevisionKey])
	}
	if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Fatal("revision 3 kept a team-a delete grant")
	}
	rewritten := storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")
	if rewritten.GetResourceVersion() == initial.GetResourceVersion() {
		t.Fatalf("revision 3 did not rewrite the team-a Role: resourceVersion stayed %q", initial.GetResourceVersion())
	}
	if revision := rewritten.GetAnnotations()[approvalGrantRevisionAnnotation]; revision != "3" {
		t.Fatalf("team-a Role approval revision = %q, want 3", revision)
	}
	takenOver := rewritten.GetResourceVersion()

	close(gate.release)
	var oldErr error
	select {
	case oldErr = <-oldResult:
	case <-time.After(5 * time.Second):
		t.Fatal("the adding round did not return after its commit was released")
	}
	if commitErr == nil || !(apierrors.IsConflict(commitErr) || apierrors.IsNotFound(commitErr)) {
		t.Fatalf("stale team-a commit returned %v, want the API-server conflict", commitErr)
	}
	if grantVisibleAfterCommit {
		t.Fatal("the stale round re-applied the team-a delete grant after revision 3 was accepted")
	}
	if oldErr == nil || !(apierrors.IsConflict(oldErr) || apierrors.IsNotFound(oldErr)) {
		t.Fatalf("stale team-a commit = %v, want the API-server conflict", oldErr)
	}
	if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Fatal("the stale round re-applied the team-a delete grant after revision 3 was accepted")
	}
	after := storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")
	if after.GetResourceVersion() != takenOver {
		t.Fatalf("late team-a commit changed the new revision's Role: resourceVersion %q -> %q", takenOver, after.GetResourceVersion())
	}
	if revision := approvalRegistrationData(t, client)[approval.RevisionKey]; revision != "3" {
		t.Fatalf("revision after late commit = %q, want 3", revision)
	}
}

// runStaleCommitAfterAcceptanceProbe pauses an old round after its last guard
// and before its delete-grant Update, then takes over with a newer revision.
// The takeover is paused right after it persists lastAcceptedRevision, before
// it revokes or rewrites the old target. Releasing the old write then shows
// whether the API server refused the commit that had already passed its last
// guard (KOSD-C-127).
func runStaleCommitAfterAcceptanceProbe(t *testing.T, client *dynamicfake.FakeDynamicClient, clock *approvalTestClock, oldOptions, takeover ControllerBackendOptions, gate *roleWriteGate, newRevision string) {
	t.Helper()
	var commitErr error
	var grantVisibleAfterCommit bool
	var observedCommit sync.Once
	gate.after = func(object *unstructured.Unstructured, err error) {
		if object.GetNamespace() != "team-a" || object.GetName() != "demo-classes-controller" || !carriesDeleteGrant(object) {
			return
		}
		observedCommit.Do(func() {
			commitErr = err
			grantVisibleAfterCommit = trackerRoleHasDelete(client, "team-a", "demo-classes-controller")
		})
	}
	gated := &gatedDynamic{base: client, gate: gate}
	oldResult := make(chan error, 1)
	go func() { oldResult <- ReconcileControllerBackends(context.Background(), gated, oldOptions) }()
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the old round never reached its authorization commit")
	}
	if approvalRegistrationData(t, client)[approvalFenceKey] == "" {
		t.Fatal("the old round reached its authorization commit without holding the registration write fence")
	}

	acceptedCh := make(chan struct{})
	releaseAcceptance := make(chan struct{})
	takeoverClient := &acceptancePausedDynamic{
		Interface: client,
		gvr:       schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
		name:      controllerbackend.ControllerRuntimeConfigMap,
		revision:  newRevision,
		afterAccept: func() {
			close(acceptedCh)
		},
		release: releaseAcceptance,
	}

	clock.Advance(approvalFenceLease + time.Second)
	takeoverResult := make(chan error, 1)
	go func() { takeoverResult <- ReconcileControllerBackends(context.Background(), takeoverClient, takeover) }()
	select {
	case <-acceptedCh:
	case <-time.After(5 * time.Second):
		close(releaseAcceptance)
		t.Fatal("the takeover never accepted the new revision")
	}

	close(gate.release)
	var oldErr error
	select {
	case oldErr = <-oldResult:
	case <-time.After(5 * time.Second):
		t.Fatal("the old round did not return after its blocked write was released")
	}
	close(releaseAcceptance)
	var takeoverErr error
	select {
	case takeoverErr = <-takeoverResult:
	case <-time.After(5 * time.Second):
		t.Fatal("the takeover did not finish")
	}

	if commitErr == nil {
		t.Errorf("the stale authorization commit returned nil after the new revision was accepted")
	} else if !apierrors.IsConflict(commitErr) && !apierrors.IsNotFound(commitErr) {
		t.Errorf("stale authorization commit returned %v, want the API-server conflict or not-found rejection", commitErr)
	}
	if grantVisibleAfterCommit {
		t.Errorf("the stale authorization grant became visible after the new revision was accepted")
	}
	if oldErr == nil || (!apierrors.IsConflict(oldErr) && !apierrors.IsNotFound(oldErr)) {
		t.Errorf("stale round result = %v, want the API-server conflict or not-found rejection", oldErr)
	}
	if takeoverErr != nil {
		t.Fatalf("takeover reconcile: %v", takeoverErr)
	}
	if revision := approvalRegistrationData(t, client)[approval.RevisionKey]; revision != newRevision {
		t.Errorf("accepted revision after takeover = %q, want %s", revision, newRevision)
	}
	if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Errorf("a delete grant remained after the takeover completed")
	}
}

func TestReconcileControllerBackends__stale_commit_after_revision_acceptance_is_refused(t *testing.T) {
	t.Run("existing authorization target update", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
		teamA := approvalEntryFor("demo-classes", digest)
		teamB := teamA
		teamB.Namespace = "team-b"
		clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}
		options := controllerBackendOptions(artifacts)
		options.Applications = []string{"team-a", "team-b"}
		options.Now = clock.Now
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		installRBACOptimisticServer(client)

		rev1 := options
		rev1.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{teamB}}
		if err := ReconcileControllerBackends(context.Background(), client, rev1); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}
		if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("the initial team-a role already grants delete")
		}

		gate := newRoleWriteGate(nil)
		gate.match = func(gvr schema.GroupVersionResource, namespace string, object *unstructured.Unstructured, create bool) bool {
			return gvr == rolesGVRTest && namespace == "team-a" &&
				object.GetName() == "demo-classes-controller" && carriesDeleteGrant(object)
		}
		oldOptions := options
		oldOptions.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{teamA, teamB}}
		takeover := options
		takeover.SharedClassDeleteApprovals = &approval.Input{Revision: "3", Entries: []approval.Entry{teamB}}
		runStaleCommitAfterAcceptanceProbe(t, client, clock, oldOptions, takeover, gate, "3")
	})

	t.Run("inert placeholder activation", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
		entry := approvalEntryFor("demo-classes", digest)
		clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}
		options := controllerBackendOptions(artifacts)
		options.Now = clock.Now
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		installRBACOptimisticServer(client)

		gate := newRoleWriteGate(nil)
		gate.match = func(gvr schema.GroupVersionResource, namespace string, object *unstructured.Unstructured, create bool) bool {
			return gvr == rolesGVRTest && namespace == "team-a" &&
				object.GetName() == "demo-classes-controller" && carriesDeleteGrant(object)
		}
		oldOptions := options
		oldOptions.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
		takeover := options
		takeover.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{}}
		runStaleCommitAfterAcceptanceProbe(t, client, clock, oldOptions, takeover, gate, "2")
	})

	t.Run("retry after a failed acceptance pre-write still advances the target", func(t *testing.T) {
		artifacts := MemoryArtifacts{}
		component, digest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
		teamA := approvalEntryFor("demo-classes", digest)
		teamB := teamA
		teamB.Namespace = "team-b"
		clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}
		options := controllerBackendOptions(artifacts)
		options.Applications = []string{"team-a", "team-b"}
		options.Now = clock.Now
		client := approvalTestClient(t, approval.InitialLedger(), nil, component)
		installApprovalSARModel(t, client)
		installRBACOptimisticServer(client)

		rev1 := options
		rev1.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{teamA, teamB}}
		if err := ReconcileControllerBackends(context.Background(), client, rev1); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}
		if !storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Fatal("the initial team-a role has no delete grant")
		}

		// A revision 2 attempt stamps the target before its ledger write fails,
		// so the target carries revision 2 while the ledger stays at 1.
		rev2 := options
		rev2.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{teamB}}
		failedPersist := false
		client.PrependReactor("update", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
			object := action.(clienttesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			if object.GetName() != controllerbackend.ControllerRuntimeConfigMap {
				return false, nil, nil
			}
			data, _, err := unstructured.NestedStringMap(object.Object, "data")
			if err != nil || data[approval.RevisionKey] != "2" || failedPersist {
				return false, nil, nil
			}
			failedPersist = true
			return true, nil, errors.New("simulated ledger write failure")
		})
		if err := ReconcileControllerBackends(context.Background(), client, rev2); err == nil {
			t.Fatal("revision 2 reconcile succeeded despite the simulated ledger write failure")
		}
		if !failedPersist {
			t.Fatal("revision 2 never attempted to persist the ledger")
		}
		afterFailed := approvalRegistrationData(t, client)
		if afterFailed[approval.RevisionKey] != "1" {
			t.Fatalf("revision after the failed attempt = %q, want 1", afterFailed[approval.RevisionKey])
		}
		if afterFailed[approvalFenceKey] != "" {
			t.Fatalf("the failed attempt left its write fence behind: %q", afterFailed[approvalFenceKey])
		}
		stamped := storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")
		if revision := stamped.GetAnnotations()[approvalGrantRevisionAnnotation]; revision != "2" {
			t.Fatalf("team-a Role approval revision after the failed pre-write = %q, want 2", revision)
		}
		stampedVersion := stamped.GetResourceVersion()

		// The old revision 1 round passed its last guard before the retry
		// accepts revision 2; it holds the target's version from the failed
		// pre-write.
		gate := newRoleWriteGate(nil)
		gate.match = func(gvr schema.GroupVersionResource, namespace string, object *unstructured.Unstructured, create bool) bool {
			return gvr == rolesGVRTest && namespace == "team-a" &&
				object.GetName() == "demo-classes-controller" && carriesDeleteGrant(object)
		}
		var commitErr error
		var committedRole *unstructured.Unstructured
		var observedCommit sync.Once
		gate.after = func(object *unstructured.Unstructured, err error) {
			if object.GetNamespace() != "team-a" || object.GetName() != "demo-classes-controller" || !carriesDeleteGrant(object) {
				return
			}
			observedCommit.Do(func() {
				commitErr = err
				committedRole = storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")
			})
		}
		gated := &gatedDynamic{base: client, gate: gate}
		oldResult := make(chan error, 1)
		go func() { oldResult <- ReconcileControllerBackends(context.Background(), gated, rev1) }()
		select {
		case <-gate.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the old revision 1 round never reached its authorization commit")
		}
		if approvalRegistrationData(t, client)[approvalFenceKey] == "" {
			t.Fatal("the old revision 1 round reached its authorization commit without holding the registration write fence")
		}

		acceptedCh := make(chan struct{})
		releaseAcceptance := make(chan struct{})
		retryClient := &acceptancePausedDynamic{
			Interface: client,
			gvr:       schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
			name:      controllerbackend.ControllerRuntimeConfigMap,
			revision:  "2",
			afterAccept: func() {
				close(acceptedCh)
			},
			release: releaseAcceptance,
		}
		clock.Advance(approvalFenceLease + time.Second)
		retryResult := make(chan error, 1)
		go func() { retryResult <- ReconcileControllerBackends(context.Background(), retryClient, rev2) }()
		select {
		case <-acceptedCh:
		case <-time.After(5 * time.Second):
			close(releaseAcceptance)
			t.Fatal("the revision 2 retry never accepted the new revision")
		}
		takenOver := storedObject(t, client, rolesGVRTest, "team-a", "demo-classes-controller")
		if takenOver.GetResourceVersion() == stampedVersion {
			t.Errorf("the retry accepted revision 2 without advancing the team-a Role resourceVersion %q", stampedVersion)
		}
		takenOverVersion := takenOver.GetResourceVersion()

		close(gate.release)
		var oldErr error
		select {
		case oldErr = <-oldResult:
		case <-time.After(5 * time.Second):
			close(releaseAcceptance)
			t.Fatal("the old revision 1 round did not return after its blocked write was released")
		}
		close(releaseAcceptance)
		var retryErr error
		select {
		case retryErr = <-retryResult:
		case <-time.After(5 * time.Second):
			t.Fatal("the revision 2 retry did not finish")
		}

		if commitErr == nil {
			t.Errorf("the old revision 1 commit succeeded after the retry accepted revision 2")
		} else if !apierrors.IsConflict(commitErr) && !apierrors.IsNotFound(commitErr) {
			t.Errorf("old revision 1 commit returned %v, want the API-server conflict or not-found rejection", commitErr)
		}
		if committedRole == nil {
			t.Fatalf("the old revision 1 commit was not observed")
		}
		if revision := committedRole.GetAnnotations()[approvalGrantRevisionAnnotation]; revision != "2" {
			t.Errorf("team-a Role approval revision after the stale commit = %q, want 2", revision)
		}
		if committedRole.GetResourceVersion() != takenOverVersion {
			t.Errorf("the stale commit changed the team-a Role resourceVersion %q -> %q", takenOverVersion, committedRole.GetResourceVersion())
		}
		if oldErr == nil || (!apierrors.IsConflict(oldErr) && !apierrors.IsNotFound(oldErr)) {
			t.Errorf("old revision 1 round result = %v, want the API-server conflict or not-found rejection", oldErr)
		}
		if retryErr != nil {
			t.Fatalf("revision 2 retry reconcile: %v", retryErr)
		}
		if revision := approvalRegistrationData(t, client)[approval.RevisionKey]; revision != "2" {
			t.Errorf("accepted revision after the retry = %q, want 2", revision)
		}
		if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
			t.Errorf("the stale revision 1 grant remained after the retry completed")
		}
	})
}

func TestReconcileControllerBackends__holder_crossing_the_lease_cannot_keep_writing(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}
	options := controllerBackendOptions(artifacts)
	options.Now = clock.Now
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)
	snapshot, err := readApprovalSnapshot(context.Background(), client, options.Namespace)
	if err != nil {
		t.Fatalf("read registration: %v", err)
	}
	basis := approvalBasisOf(snapshot)
	round, err := prepareApprovalRound(context.Background(), client, options, snapshot)
	if err != nil {
		t.Fatalf("prepare round: %v", err)
	}
	if err := round.ensureWriteFence(&basis); err != nil {
		t.Fatalf("acquire write fence: %v", err)
	}
	if fence := approvalRegistrationData(t, client)[approvalFenceKey]; fence == "" {
		t.Fatal("acquiring the write fence recorded no token")
	}

	clock.Advance(approvalFenceLease + time.Second)
	role := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
		"metadata": map[string]any{
			"name": "demo-classes-controller", "namespace": "team-a",
			"labels": map[string]any{controllerbackend.ControllerBackendLabel: "true", controllerbackend.InstallLabel: "install-1"},
		},
		"rules": []any{map[string]any{
			"apiGroups": []any{"widgets.example.test"}, "resources": []any{"gadgets"}, "verbs": []any{"delete"},
		}},
	}}
	guard := func() error {
		if err := round.ensureWriteFence(&basis); err != nil {
			return err
		}
		return requireApprovalBasis(context.Background(), client, options.Namespace, basis)
	}
	err = applyControllerBackendDocument(context.Background(), client, controllerbackend.Document{GVR: rolesGVRTest, Object: role}, guard)
	if err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("write after the fence lease expired = %v, want refusal on the expired lease", err)
	}
	if _, readErr := client.Resource(rolesGVRTest).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); !apierrors.IsNotFound(readErr) {
		t.Fatalf("role after expired-lease write = %v, want NotFound", readErr)
	}
}

func TestReconcileControllerBackends__fence_clear_contention_keeps_the_new_holder(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, _ := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
	clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}
	options := controllerBackendOptions(artifacts)
	options.Now = clock.Now
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	installApprovalSARModel(t, client)

	// Seed an abandoned fence from a crashed earlier round.
	snapshot, err := readApprovalSnapshot(context.Background(), client, options.Namespace)
	if err != nil {
		t.Fatalf("read registration: %v", err)
	}
	abandoned := "1@" + strconv.FormatInt(clock.Now().UnixNano()-int64(approvalFenceLease+time.Second), 10)
	if _, err := persistApprovalData(context.Background(), client, options.Namespace, approvalBasisOf(snapshot),
		map[string]string{approvalFenceKey: abandoned}); err != nil {
		t.Fatalf("seed abandoned fence: %v", err)
	}
	contender := "2@" + strconv.FormatInt(clock.Now().UnixNano(), 10)
	updates := 0
	client.PrependReactor("update", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
		object := action.(clienttesting.UpdateAction).GetObject().(*unstructured.Unstructured)
		if object.GetName() != controllerbackend.ControllerRuntimeConfigMap {
			return false, nil, nil
		}
		updates++
		if updates != 1 {
			return false, nil, nil
		}
		data, _, err := unstructured.NestedStringMap(object.Object, "data")
		if err != nil {
			return true, nil, err
		}
		data[approvalFenceKey] = contender
		if err := unstructured.SetNestedStringMap(object.Object, data, "data"); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	})

	err = ReconcileControllerBackends(context.Background(), client, options)
	if err == nil || !strings.Contains(err.Error(), "another approval round is applying authorization") {
		t.Fatalf("reconcile after expired-fence clear = %v, want refusal when a contender holds the fence", err)
	}
	data := approvalRegistrationData(t, client)
	if data[approvalFenceKey] != contender {
		t.Fatalf("registration fence = %q, want the contender token %q", data[approvalFenceKey], contender)
	}
	if data[approval.RevisionKey] != "0" {
		t.Fatalf("revision = %q, want revision 0 unchanged while the contender holds the fence", data[approval.RevisionKey])
	}
}

func TestClearApprovalFence__rejects_a_changed_holder(t *testing.T) {
	client := approvalTestClient(t, approval.InitialLedger(), nil)
	clock := &approvalTestClock{now: time.Unix(1_700_000_000, 0)}
	snapshot, err := readApprovalSnapshot(context.Background(), client, "kos-system")
	if err != nil {
		t.Fatalf("read registration: %v", err)
	}
	live := "2@" + strconv.FormatInt(clock.Now().UnixNano(), 10)
	if _, err := persistApprovalData(context.Background(), client, "kos-system", approvalBasisOf(snapshot),
		map[string]string{approvalFenceKey: live}); err != nil {
		t.Fatalf("seed live fence: %v", err)
	}
	err = clearApprovalFence(context.Background(), client, "kos-system", "1@0")
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("clear changed fence = %v, want refusal", err)
	}
	if fence := approvalRegistrationData(t, client)[approvalFenceKey]; fence != live {
		t.Fatalf("live fence = %q, want %q preserved", fence, live)
	}
}

func TestRevokeControllerBackendObject__late_delete_requires_the_read_uid_and_resource_version(t *testing.T) {
	client := approvalTestClient(t, approval.InitialLedger(), nil)
	old := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
		"metadata": map[string]any{
			"name": "demo-classes-controller", "namespace": "team-a",
			"uid": "old-uid", "resourceVersion": "old-rv",
			"labels": map[string]any{
				controllerbackend.ControllerBackendLabel: "true",
				controllerbackend.InstallLabel:           "install-1",
			},
		},
		"rules": []any{map[string]any{
			"apiGroups": []any{"widgets.example.test"}, "resources": []any{"gadgets"}, "verbs": []any{"delete"},
		}},
	}}
	if err := client.Tracker().Create(rolesGVRTest, old, "team-a"); err != nil {
		t.Fatalf("seed old role: %v", err)
	}
	replacement := old.DeepCopy()
	replacement.SetUID("new-uid")
	replacement.SetResourceVersion("new-rv")
	var observed *metav1.Preconditions
	client.PrependReactor("delete", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		deleteAction := action.(clienttesting.DeleteAction)
		options := deleteAction.GetDeleteOptions()
		if options.Preconditions != nil {
			copied := *options.Preconditions
			observed = &copied
		}
		// A newer round replaced the object between the read and the delete.
		if err := client.Tracker().Delete(rolesGVRTest, "team-a", "demo-classes-controller"); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Create(rolesGVRTest, replacement.DeepCopy(), "team-a"); err != nil {
			return true, nil, err
		}
		if options.Preconditions == nil {
			// Without preconditions the server would delete the replacement.
			if err := client.Tracker().Delete(rolesGVRTest, "team-a", "demo-classes-controller"); err != nil {
				return true, nil, err
			}
			return true, nil, nil
		}
		current, err := client.Tracker().Get(rolesGVRTest, "team-a", "demo-classes-controller")
		if err != nil {
			return true, nil, err
		}
		currentMeta := current.(metav1.Object)
		if options.Preconditions.UID == nil || string(*options.Preconditions.UID) != string(currentMeta.GetUID()) ||
			options.Preconditions.ResourceVersion == nil || *options.Preconditions.ResourceVersion != currentMeta.GetResourceVersion() {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "roles"}, "demo-classes-controller", errors.New("precondition failed"))
		}
		return false, nil, nil
	})

	err := revokeControllerBackendObject(context.Background(), client, "install-1", objectKey{resource: "roles", namespace: "team-a", name: "demo-classes-controller"}, nil)
	if err == nil {
		t.Fatal("late revocation = nil, want the API precondition failure")
	}
	if observed == nil || observed.UID == nil || string(*observed.UID) != "old-uid" ||
		observed.ResourceVersion == nil || *observed.ResourceVersion != "old-rv" {
		t.Fatalf("delete preconditions = %+v, want UID old-uid and resourceVersion old-rv", observed)
	}
	current, err := client.Tracker().Get(rolesGVRTest, "team-a", "demo-classes-controller")
	if err != nil {
		t.Fatalf("read role after late revocation: %v", err)
	}
	meta := current.(metav1.Object)
	if string(meta.GetUID()) != "new-uid" || meta.GetResourceVersion() != "new-rv" {
		t.Fatalf("late revocation changed the newer role: uid=%q resourceVersion=%q", meta.GetUID(), meta.GetResourceVersion())
	}
}

func TestUndoControllerBackendWrite__late_create_undo_requires_the_written_uid_and_resource_version(t *testing.T) {
	client := approvalTestClient(t, approval.InitialLedger(), nil)
	written := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
		"metadata": map[string]any{
			"name": "demo-classes-controller", "namespace": "team-a",
			"uid": "written-uid", "resourceVersion": "written-rv",
			"annotations": map[string]any{"round": "old"},
		},
	}}
	if err := client.Tracker().Create(rolesGVRTest, written.DeepCopy(), "team-a"); err != nil {
		t.Fatalf("seed written role: %v", err)
	}
	replacement := written.DeepCopy()
	replaceMeta := replacement.Object["metadata"].(map[string]any)
	replaceMeta["uid"] = "newer-uid"
	replaceMeta["resourceVersion"] = "newer-rv"
	replaceMeta["annotations"] = map[string]any{"round": "newer"}
	var observed *metav1.Preconditions
	client.PrependReactor("delete", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
		deleteAction := action.(clienttesting.DeleteAction)
		options := deleteAction.GetDeleteOptions()
		if options.Preconditions != nil {
			copied := *options.Preconditions
			observed = &copied
		}
		if err := client.Tracker().Delete(rolesGVRTest, "team-a", "demo-classes-controller"); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Create(rolesGVRTest, replacement.DeepCopy(), "team-a"); err != nil {
			return true, nil, err
		}
		if options.Preconditions == nil {
			if err := client.Tracker().Delete(rolesGVRTest, "team-a", "demo-classes-controller"); err != nil {
				return true, nil, err
			}
			return true, nil, nil
		}
		current, err := client.Tracker().Get(rolesGVRTest, "team-a", "demo-classes-controller")
		if err != nil {
			return true, nil, err
		}
		currentMeta := current.(metav1.Object)
		if options.Preconditions.UID == nil || string(*options.Preconditions.UID) != string(currentMeta.GetUID()) ||
			options.Preconditions.ResourceVersion == nil || *options.Preconditions.ResourceVersion != currentMeta.GetResourceVersion() {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "roles"}, "demo-classes-controller", errors.New("precondition failed"))
		}
		return false, nil, nil
	})

	undoControllerBackendWrite(context.Background(), client, rolesGVRTest, "team-a", "demo-classes-controller", nil, written)
	if observed == nil || observed.UID == nil || string(*observed.UID) != "written-uid" ||
		observed.ResourceVersion == nil || *observed.ResourceVersion != "written-rv" {
		t.Fatalf("undo delete preconditions = %+v, want UID written-uid and resourceVersion written-rv", observed)
	}
	current, err := client.Tracker().Get(rolesGVRTest, "team-a", "demo-classes-controller")
	if err != nil {
		t.Fatalf("read role after late create undo: %v", err)
	}
	meta := current.(metav1.Object)
	if string(meta.GetUID()) != "newer-uid" || meta.GetResourceVersion() != "newer-rv" {
		t.Fatalf("late create undo changed the newer role: uid=%q resourceVersion=%q", meta.GetUID(), meta.GetResourceVersion())
	}
}

func TestReconcileControllerBackends__replacement_identity_does_not_inherit_old_grants(t *testing.T) {
	type replacement struct {
		name        string
		declaration func() Declaration
		controller  string
		reference   string
	}
	cases := []replacement{
		{
			name: "package replacement",
			declaration: func() Declaration {
				declaration := sharedApprovalDeclaration()
				declaration.Version = "2.0.0"
				return declaration
			},
			controller: "widget",
			reference:  "test://demo-v2",
		},
		{
			name: "controller ID change",
			declaration: func() Declaration {
				declaration := sharedApprovalDeclaration()
				declaration.Version = "2.0.0"
				declaration.Contributions.Controllers[0].ID = "gadget"
				return declaration
			},
			controller: "gadget",
			reference:  "test://demo-gadget",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			artifacts := MemoryArtifacts{}
			oldComponent, oldDigest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
			oldEntry := approvalEntryFor("demo-classes", oldDigest)
			options := controllerBackendOptions(artifacts)
			options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{oldEntry}}
			client := approvalTestClient(t, approval.InitialLedger(), nil, oldComponent)
			model := installApprovalSARModel(t, client)
			if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
				t.Fatalf("initial reconcile: %v", err)
			}
			if !storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
				t.Fatal("the initial enablement has no delete grant")
			}

			newComponent, newDigest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", tc.reference, tc.declaration(), artifacts)
			if err := client.Resource(systemComponentResource).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
				t.Fatalf("remove old component: %v", err)
			}
			if _, err := client.Resource(systemComponentResource).Create(context.Background(), newComponent, metav1.CreateOptions{}); err != nil {
				t.Fatalf("install replacement component: %v", err)
			}
			newEntry := approvalEntryFor("demo-classes", newDigest)
			newEntry.Controller = tc.controller
			options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{newEntry}}
			if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
				t.Fatalf("scale-down reconcile: %v", err)
			}
			if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
				t.Fatal("the old delete grant survived the replacement scale-down")
			}
			ledger := approvalBindingRecord(t, approvalRegistrationData(t, client))
			if ledger.States[newEntry.CanonicalKey()] != approval.StatePending || entryBindingEnabled(ledger, newEntry) {
				t.Fatalf("replacement state = %q bindings = %+v, want pending before stop confirmation", ledger.States[newEntry.CanonicalKey()], ledger.Bindings)
			}

			deployments := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace("kos-system")
			stopped := storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", "demo-classes-controller")
			stopped.Object["metadata"].(map[string]any)["generation"] = int64(1)
			stopped.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(0), "terminatingReplicas": int64(0)}
			if _, err := deployments.Update(context.Background(), stopped, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("confirm old workload stop: %v", err)
			}
			if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
				t.Fatalf("confirmed-stop reconcile: %v", err)
			}
			ledger = approvalBindingRecord(t, approvalRegistrationData(t, client))
			if ledger.States[newEntry.CanonicalKey()] != approval.StateActive || !entryBindingEnabled(ledger, newEntry) {
				t.Fatalf("replacement state = %q bindings = %+v, want active after stop confirmation", ledger.States[newEntry.CanonicalKey()], ledger.Bindings)
			}
			newAccount := ""
			for _, binding := range ledger.Bindings {
				if binding.Entry == newEntry && binding.Enabled {
					newAccount = binding.ServiceAccount
				}
			}
			if newAccount == "" || newAccount == "demo-classes-controller" {
				t.Fatalf("replacement service account = %q, want a fresh account that cannot match an old RoleBinding", newAccount)
			}
			if storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
				t.Fatal("the old fixed account still has an effective delete grant")
			}
			if !storedAccountCanDelete(t, client, "team-a", newAccount, "gadgets") {
				t.Fatalf("the replacement account %q has no effective delete grant", newAccount)
			}
			if !model.askedDelete("team-a", newAccount) {
				t.Fatalf("the replacement account %q was not verified by SubjectAccessReview", newAccount)
			}
			registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", tc.controller)
			if registration["permissionsVerified"] != true {
				t.Fatalf("replacement registration = %+v, want verified", registration)
			}
			binding := storedObject(t, client, roleBindingsGVRTest, "team-a", newAccount)
			subjects, _, _ := unstructured.NestedSlice(binding.Object, "subjects")
			if len(subjects) != 1 {
				t.Fatalf("replacement RoleBinding subjects = %v, want only %s", subjects, newAccount)
			}
			subject, _ := subjects[0].(map[string]any)
			if text(subject["name"]) != newAccount {
				t.Fatalf("replacement RoleBinding subject = %v, want %s", subject, newAccount)
			}
		})
	}
}

func TestPrepareApprovalRound__replacement_does_not_reuse_a_name_with_a_live_role_binding(t *testing.T) {
	cases := []struct {
		name        string
		declaration func() Declaration
		controller  string
		reference   string
	}{
		{
			name: "package change",
			declaration: func() Declaration {
				declaration := sharedApprovalDeclaration()
				declaration.Version = "2.0.0"
				return declaration
			},
			controller: "widget",
			reference:  "test://demo-v2",
		},
		{
			name: "controller ID change",
			declaration: func() Declaration {
				declaration := sharedApprovalDeclaration()
				declaration.Version = "2.0.0"
				declaration.Contributions.Controllers[0].ID = "gadget"
				return declaration
			},
			controller: "gadget",
			reference:  "test://demo-gadget",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			artifacts := MemoryArtifacts{}
			oldComponent, oldDigest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
			oldEntry := approvalEntryFor("demo-classes", oldDigest)
			options := controllerBackendOptions(artifacts)
			options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{oldEntry}}
			client := approvalTestClient(t, approval.InitialLedger(), nil, oldComponent)
			installApprovalSARModel(t, client)
			if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
				t.Fatalf("initial reconcile: %v", err)
			}
			if !trackerAccountCanDelete(client, "team-a", "demo-classes-controller", "gadgets") {
				t.Fatal("the old RoleBinding does not grant delete before the replacement")
			}
			// The old account is gone, but its RoleBinding still carries the
			// reusable name a replacement might fall back to (KOSD-C-127).
			if err := client.Resource(accountsGVRTest).Namespace("kos-system").Delete(context.Background(), "demo-classes-controller", metav1.DeleteOptions{}); err != nil {
				t.Fatalf("delete old account: %v", err)
			}
			updateApprovalLedgerData(t, client, "kos-system", func(ledger *approval.Ledger) {
				ledger.States[oldEntry.CanonicalKey()] = approval.StateRetired
				for index := range ledger.Bindings {
					ledger.Bindings[index].Enabled = false
				}
			})

			newComponent, newDigest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", tc.reference, tc.declaration(), artifacts)
			if err := client.Resource(systemComponentResource).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
				t.Fatalf("remove old component: %v", err)
			}
			if _, err := client.Resource(systemComponentResource).Create(context.Background(), newComponent, metav1.CreateOptions{}); err != nil {
				t.Fatalf("install replacement component: %v", err)
			}
			newEntry := approvalEntryFor("demo-classes", newDigest)
			newEntry.Controller = tc.controller
			options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{newEntry}}
			snapshot, err := readApprovalSnapshot(context.Background(), client, options.Namespace)
			if err != nil {
				t.Fatalf("read snapshot: %v", err)
			}
			round, err := prepareApprovalRound(context.Background(), client, options, snapshot)
			if err != nil {
				t.Fatalf("prepare replacement round: %v", err)
			}
			if len(round.grants) != 1 {
				t.Fatalf("prepared grants = %+v, want one replacement grant", round.grants)
			}
			chosen := round.grants[0].ServiceAccount
			if chosen == "" || chosen == "demo-classes-controller" {
				t.Fatalf("replacement account = %q, want a name with no existing RoleBinding", chosen)
			}
			if trackerAccountCanDelete(client, "team-a", chosen, "gadgets") {
				t.Fatalf("replacement account %q inherited an effective delete grant from an old RoleBinding", chosen)
			}
			if !trackerAccountCanDelete(client, "team-a", "demo-classes-controller", "gadgets") {
				t.Fatal("the old name should still match its leftover RoleBinding for this check to be meaningful")
			}
			binding, ok := round.bindingFor(newEntry.CanonicalKey())
			if !ok || binding.ServiceAccount != chosen || !binding.Enabled {
				t.Fatalf("recorded binding = %+v ok=%v, want enabled %s", binding, ok, chosen)
			}
		})
	}
}

// TestReconcileControllerBackends__same_name_rebuild_blocks_replacement_until_revocation_confirmed
// pins the same-name rebuild boundary of KOSD-C-127 (design 2d59688): native
// RBAC matches the account by name, so a same-name replacement UID inherits
// the old delete while the old binding is still effective. That residual
// window is not a kosd failure; what the round must never do is register or
// enable a replacement while the old revocation is unconfirmed. Only after
// the old binding is revoked, the same-username SAR is denied and C-111 stop
// is confirmed may the replacement become ready.
func TestReconcileControllerBackends__same_name_rebuild_blocks_replacement_until_revocation_confirmed(t *testing.T) {
	artifacts := MemoryArtifacts{}
	oldDeclaration := sharedApprovalDeclaration()
	oldComponent, oldDigest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", oldDeclaration, artifacts)
	oldEntry := approvalEntryFor("demo-classes", oldDigest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{oldEntry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, oldComponent)
	model := installApprovalSARModel(t, client)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	if !storedAccountCanDelete(t, client, "team-a", "demo-classes-controller", "gadgets") {
		t.Fatal("the initial account has no delete grant")
	}
	initialLedger := approvalBindingRecord(t, approvalRegistrationData(t, client))
	if len(initialLedger.Bindings) != 1 || initialLedger.Bindings[0].ServiceAccountUID == "" {
		t.Fatalf("initial bindings = %+v, want one binding carrying the old account UID", initialLedger.Bindings)
	}
	oldUID := initialLedger.Bindings[0].ServiceAccountUID

	accounts := client.Resource(accountsGVRTest).Namespace("kos-system")
	if err := accounts.Delete(context.Background(), "demo-classes-controller", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete old account: %v", err)
	}
	if _, err := accounts.Create(context.Background(), approvalServiceAccount("demo-classes-controller", "sa-uid-recreated"), metav1.CreateOptions{}); err != nil {
		t.Fatalf("recreate same-name account: %v", err)
	}

	// A replacement enablement whose inputs, declaration and approval are all
	// valid, with only the old enablement's revocation still unconfirmed.
	newDeclaration := sharedApprovalDeclaration()
	newDeclaration.Version = "2.0.0"
	newImage := "registry.example.test/widgets@sha256:" + strings.Repeat("b", 64)
	newDeclaration.Contributions.Controllers[0].Runtime.Image = newImage
	newComponent, newDigest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v2", newDeclaration, artifacts)
	newEntry := approvalEntryFor("demo-classes", newDigest)
	if err := client.Resource(systemComponentResource).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove old component: %v", err)
	}
	if _, err := client.Resource(systemComponentResource).Create(context.Background(), newComponent, metav1.CreateOptions{}); err != nil {
		t.Fatalf("install replacement component: %v", err)
	}

	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{newEntry}}
	acceptedCh := make(chan struct{})
	releaseAcceptance := make(chan struct{})
	windowClient := &acceptancePausedDynamic{
		Interface: client,
		gvr:       schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
		name:      controllerbackend.ControllerRuntimeConfigMap,
		revision:  "2",
		afterAccept: func() {
			close(acceptedCh)
		},
		release: releaseAcceptance,
	}
	reconcileResult := make(chan error, 1)
	go func() {
		reconcileResult <- ReconcileControllerBackends(context.Background(), windowClient, options)
	}()
	select {
	case <-acceptedCh:
	case <-time.After(5 * time.Second):
		close(releaseAcceptance)
		t.Fatal("the replacement round never accepted revision 2")
	}
	// The formal replacement attempt has accepted revision 2 but has not yet
	// revoked the old enablement: the old RoleBinding is still effective and
	// the same-username SAR still allows delete (the residual name-matched
	// RBAC window of design 2d59688). At this point the replacement must not
	// have an account, binding, workload or readiness, and the old enablement
	// must not be marked stopped.
	windowDeployments := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace("kos-system")
	windowProblems := make([]string, 0, 4)
	windowFail := func(format string, args ...any) {
		windowProblems = append(windowProblems, fmt.Sprintf(format, args...))
	}
	if _, err := client.Resource(roleBindingsGVRTest).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err != nil {
		windowFail("old RoleBinding inside the replacement window = %v, want it still effective", err)
	}
	if !trackerAccountCanDelete(client, "team-a", "demo-classes-controller", "gadgets") {
		windowFail("the old RoleBinding no longer grants delete inside the replacement window")
	}
	if allowed, answered := permissionIn(context.Background(), client, controllerbackend.Backend{
		Namespace: "kos-system", ServiceAccount: "demo-classes-controller",
	}, controllerbackend.Class{Group: "widgets.example.test", Resource: "gadgets", Namespaced: true}, "", "delete", "team-a"); !answered || !allowed {
		windowFail("same-username delete SAR inside the replacement window = allowed:%v answered:%v, want the residual name-matched allow", allowed, answered)
	}
	windowLedger := approvalBindingRecord(t, approvalRegistrationData(t, client))
	if windowLedger.States[oldEntry.CanonicalKey()] != approval.StateRetired || windowLedger.States[newEntry.CanonicalKey()] != approval.StatePending {
		windowFail("ledger states inside the replacement window = %+v, want the old entry retired and the replacement pending", windowLedger.States)
	}
	if !entryBindingEnabled(windowLedger, oldEntry) || len(windowLedger.Bindings) != 1 || windowLedger.Bindings[0].ServiceAccountUID != oldUID {
		windowFail("ledger bindings inside the replacement window = %+v, want only the enabled old binding with UID %q", windowLedger.Bindings, oldUID)
	}
	for _, binding := range windowLedger.Bindings {
		if binding.Entry == newEntry {
			windowFail("the replacement registered a binding inside the revocation window: %+v", binding)
		}
		if binding.Entry == oldEntry && binding.StopConfirmed {
			windowFail("the old enablement was marked stop-confirmed inside the revocation window: %+v", binding)
		}
	}
	windowSAs, err := accounts.List(context.Background(), metav1.ListOptions{})
	if err != nil {
		windowFail("list service accounts inside the replacement window: %v", err)
	}
	for _, account := range windowSAs.Items {
		if account.GetName() != "demo-classes-controller" {
			windowFail("the replacement registered a new service account %q inside the revocation window", account.GetName())
		}
	}
	windowDeploymentItems, err := windowDeployments.List(context.Background(), metav1.ListOptions{})
	if err != nil {
		windowFail("list deployments inside the replacement window: %v", err)
	}
	for _, deployment := range windowDeploymentItems.Items {
		containers, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
		if len(containers) == 0 {
			continue
		}
		image := text(containers[0].(map[string]any)["image"])
		if deployment.GetName() != "demo-classes-controller" || image == newImage {
			windowFail("the replacement rendered deployment %q with image %q inside the revocation window", deployment.GetName(), image)
		}
	}
	windowOldDeployment := storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", "demo-classes-controller")
	if replicas, _, _ := unstructured.NestedInt64(windowOldDeployment.Object, "spec", "replicas"); replicas != 1 {
		windowFail("old deployment replicas inside the replacement window = %d, want 1 (not stopped yet)", replicas)
	}

	close(releaseAcceptance)
	if err := <-reconcileResult; err != nil {
		t.Fatalf("window replacement reconcile: %v", err)
	}
	if len(windowProblems) > 0 {
		t.Fatalf("replacement window: %s", strings.Join(windowProblems, "; "))
	}

	data := approvalRegistrationData(t, client)
	ledger := approvalBindingRecord(t, data)
	if ledger.States[oldEntry.CanonicalKey()] != approval.StateRetired || ledger.States[newEntry.CanonicalKey()] != approval.StatePending {
		t.Fatalf("states = %+v, want the old entry retired and the replacement pending", ledger.States)
	}
	if !entryBindingEnabled(ledger, oldEntry) {
		t.Fatalf("bindings = %+v, want the old binding enabled while the stop is unconfirmed", ledger.Bindings)
	}
	for _, binding := range ledger.Bindings {
		if binding.Entry == newEntry {
			t.Fatalf("the replacement registered a binding during the revocation window: %+v", binding)
		}
	}
	if ledger.Bindings[0].ServiceAccountUID != oldUID {
		t.Fatalf("binding UID = %q, want the old enablement UID %q retained", ledger.Bindings[0].ServiceAccountUID, oldUID)
	}
	sas, err := accounts.List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list service accounts: %v", err)
	}
	for _, account := range sas.Items {
		if account.GetName() != "demo-classes-controller" {
			t.Fatalf("the replacement registered a new service account %q during the revocation window", account.GetName())
		}
	}
	if _, err := accounts.Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err != nil {
		t.Fatalf("recreated same-name account was removed: %v", err)
	}
	registration := registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
	if registration["permissionsVerified"] == true || registration["permissionsProblem"] != ReasonControllerStopUnconfirmed {
		t.Fatalf("registration = %+v, want %s while the stop is unconfirmed", registration, ReasonControllerStopUnconfirmed)
	}
	// The formal reconcile revoked the old binding and the same-username SAR
	// is now denied, yet the replacement still must not be ready until C-111
	// stop confirmation is observed.
	if _, err := client.Resource(roleBindingsGVRTest).Namespace("team-a").Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("old RoleBinding read = %v, want NotFound after formal revocation", err)
	}
	if sameUsernameDeleteSAR(t, client, "demo-classes-controller", "team-a") {
		t.Fatal("the same-username SAR still allowed delete after formal revocation")
	}
	deployments := client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace("kos-system")
	deployment := storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", "demo-classes-controller")
	if replicas, _, _ := unstructured.NestedInt64(deployment.Object, "spec", "replicas"); replicas != 0 {
		t.Fatalf("retiring deployment replicas = %d, want 0 while waiting for termination confirmation", replicas)
	}
	containers, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if got := text(containers[0].(map[string]any)["image"]); got != oldDeclaration.Contributions.Controllers[0].Runtime.Image {
		t.Fatalf("deployment image = %q, want the old image while the replacement is blocked", got)
	}

	// C-111 stop confirmation: the controller reports the current generation
	// with no replicas and no terminating pods.
	stopped := deployment.DeepCopy()
	stopped.Object["metadata"].(map[string]any)["generation"] = int64(1)
	stopped.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(0), "terminatingReplicas": int64(0)}
	if _, err := deployments.Update(context.Background(), stopped, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("confirm old workload stop: %v", err)
	}
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("confirmed replacement reconcile: %v", err)
	}

	data = approvalRegistrationData(t, client)
	ledger = approvalBindingRecord(t, data)
	if entryBindingEnabled(ledger, oldEntry) {
		t.Fatalf("bindings = %+v, want the old binding disabled after confirmed revocation", ledger.Bindings)
	}
	if ledger.States[newEntry.CanonicalKey()] != approval.StateActive || !entryBindingEnabled(ledger, newEntry) {
		t.Fatalf("states = %+v bindings = %+v, want the replacement active after confirmed revocation and stop", ledger.States, ledger.Bindings)
	}
	newAccount := ""
	for _, binding := range ledger.Bindings {
		if binding.Entry == newEntry && binding.Enabled {
			newAccount = binding.ServiceAccount
		}
	}
	if newAccount == "" || newAccount == "demo-classes-controller" {
		t.Fatalf("replacement service account = %q, want a fresh account", newAccount)
	}
	if !trackerAccountCanDelete(client, "team-a", newAccount, "gadgets") {
		t.Fatalf("the replacement account %q has no effective delete grant", newAccount)
	}
	if !model.askedDelete("team-a", newAccount) {
		t.Fatalf("the replacement account %q was not verified by SubjectAccessReview", newAccount)
	}
	registration = registrationEntryOf(t, registrations(t, client, "kos-system"), "demo-classes", "widget")
	if registration["permissionsVerified"] != true || registration["permissionsProblem"] != "" {
		t.Fatalf("registration = %+v, want the replacement verified after revocation and stop confirmation", registration)
	}
	if _, err := deployments.Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("old deployment read = %v, want NotFound after confirmed stop", err)
	}
	replacement := storedObject(t, client, schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "kos-system", newAccount)
	containers, _, _ = unstructured.NestedSlice(replacement.Object, "spec", "template", "spec", "containers")
	if got := text(containers[0].(map[string]any)["image"]); got != newImage {
		t.Fatalf("replacement deployment image = %q, want %q", got, newImage)
	}
}

func TestReconcileControllerBackends__same_uid_restart_keeps_its_binding_and_effective_delete(t *testing.T) {
	artifacts := MemoryArtifacts{}
	component, digest := packApprovalComponent(t, "demo-classes", "uid-demo-classes", "test://demo-v1", sharedApprovalDeclaration(), artifacts)
	entry := approvalEntryFor("demo-classes", digest)
	options := controllerBackendOptions(artifacts)
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "1", Entries: []approval.Entry{entry}}
	client := approvalTestClient(t, approval.InitialLedger(), nil, component)
	model := installApprovalSARModel(t, client)
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	initialLedger := approvalBindingRecord(t, approvalRegistrationData(t, client))
	if len(initialLedger.Bindings) != 1 {
		t.Fatalf("initial bindings = %+v, want one", initialLedger.Bindings)
	}
	initialBinding := initialLedger.Bindings[0]
	mark := model.mark()
	if err := ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("restart reconcile: %v", err)
	}
	restarted := approvalBindingRecord(t, approvalRegistrationData(t, client))
	if restarted.States[entry.CanonicalKey()] != approval.StateActive || len(restarted.Bindings) != 1 ||
		restarted.Bindings[0].ServiceAccount != initialBinding.ServiceAccount ||
		restarted.Bindings[0].ServiceAccountUID != initialBinding.ServiceAccountUID ||
		!restarted.Bindings[0].Enabled {
		t.Fatalf("restart ledger = %+v, want the same active binding and account UID", restarted)
	}
	if !trackerAccountCanDelete(client, "team-a", initialBinding.ServiceAccount, "gadgets") {
		t.Fatalf("restart lost the effective delete grant for %q", initialBinding.ServiceAccount)
	}
	if !model.askedDelete("team-a", initialBinding.ServiceAccount) || model.mark() == mark {
		t.Fatalf("restart did not verify the same account's delete permission after the checkpoint")
	}
	if diagnostics := decodedDiagnostics(t, approvalRegistrationData(t, client)); len(diagnostics) != 0 {
		t.Fatalf("restart diagnostics = %+v, want empty", diagnostics)
	}
}
