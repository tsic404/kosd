package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

var (
	kernelRoleBindingsGVR     = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}
	kernelDeploymentsGVR      = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	kernelSystemComponentsGVR = schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents",
	}
)

// kernelApprovalSARModel answers SubjectAccessReviews from the Roles the fake
// cluster currently carries, so a revoked Role immediately denies delete while
// non-delete grants stay allowed.
type kernelApprovalSARModel struct {
	mu     sync.Mutex
	delete map[string]bool
}

func installKernelApprovalSARModel(t *testing.T, client *dynamicfake.FakeDynamicClient) *kernelApprovalSARModel {
	t.Helper()
	model := &kernelApprovalSARModel{delete: map[string]bool{}}
	observe := func(action clienttesting.Action) (bool, k8sruntime.Object, error) {
		var object *unstructured.Unstructured
		switch typed := action.(type) {
		case clienttesting.CreateAction:
			object = typed.GetObject().(*unstructured.Unstructured)
		case clienttesting.UpdateAction:
			object = typed.GetObject().(*unstructured.Unstructured)
		default:
			return false, nil, nil
		}
		if object.GetName() == "kos-shared-delete-approval-probe" {
			return false, nil, nil
		}
		hasDelete := false
		rules, _, _ := unstructured.NestedSlice(object.Object, "rules")
		for _, raw := range rules {
			rule, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if kernelStringSliceContains(rule["resources"], "gadgets") &&
				kernelStringSliceContains(rule["verbs"], "delete") &&
				kernelStringSliceContains(rule["apiGroups"], "widgets.example.test") {
				hasDelete = true
			}
		}
		model.mu.Lock()
		model.delete[object.GetNamespace()] = hasDelete
		model.mu.Unlock()
		return false, nil, nil
	}
	client.PrependReactor("create", "roles", observe)
	client.PrependReactor("update", "roles", observe)
	client.PrependReactor("delete", "roles", func(action clienttesting.Action) (bool, k8sruntime.Object, error) {
		deleteAction := action.(clienttesting.DeleteAction)
		model.mu.Lock()
		delete(model.delete, deleteAction.GetNamespace())
		model.mu.Unlock()
		return false, nil, nil
	})
	client.PrependReactor("create", "subjectaccessreviews", func(action clienttesting.Action) (bool, k8sruntime.Object, error) {
		review := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		attributes, _, _ := unstructured.NestedMap(review.Object, "spec", "resourceAttributes")
		resource := kernelText(attributes["resource"])
		verb := kernelText(attributes["verb"])
		namespace := kernelText(attributes["namespace"])
		allowed := true
		if verb == "delete" && resource == "gadgets" {
			model.mu.Lock()
			allowed = model.delete[namespace]
			model.mu.Unlock()
		}
		answer := review.DeepCopy()
		answer.Object["status"] = map[string]any{"allowed": allowed, "denied": !allowed}
		return true, answer, nil
	})
	return model
}

func kernelStringSliceContains(value any, want string) bool {
	list, ok := value.([]any)
	if !ok {
		return false
	}
	for _, item := range list {
		if kernelText(item) == want {
			return true
		}
	}
	return false
}

func kernelText(value any) string {
	text, _ := value.(string)
	return text
}

// kernelApprovalCluster builds the fake cluster the shared-class approval
// round reads and writes, including the initial revision 0 ledger.
func kernelApprovalCluster(t *testing.T, objects ...k8sruntime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	listKinds := map[schema.GroupVersionResource]string{
		{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: "systemcomponents"}: "SystemComponentList",
		{Group: "apps", Version: "v1", Resource: "deployments"}:                                 "DeploymentList",
		{Version: "v1", Resource: "services"}:                                                   "ServiceList",
		{Version: "v1", Resource: "serviceaccounts"}:                                            "ServiceAccountList",
		{Version: "v1", Resource: "secrets"}:                                                    "SecretList",
		{Version: "v1", Resource: "configmaps"}:                                                 "ConfigMapList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:                  "RoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:           "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:           "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}:    "ClusterRoleBindingList",
		{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}:   "CustomResourceDefinitionList",
		{Version: "v1", Resource: "namespaces"}:                                                 "NamespaceList",
	}
	backendLabels := map[string]any{
		markers.ManagedBy:                        write.ManagedByValue,
		controllerbackend.ControllerBackendLabel: "true",
	}
	ledgerData, err := approval.LedgerData(*approval.InitialLedger())
	if err != nil {
		t.Fatalf("initial ledger data: %v", err)
	}
	runtimeData := map[string]any{
		controllerbackend.ControllerRuntimeConfigKey: "[]",
		approval.DiagnosticsKey:                      "[]",
	}
	for key, value := range ledgerData {
		runtimeData[key] = value
	}
	seeded := []k8sruntime.Object{
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": controllerbackend.ControllerRuntimeConfigMap, "namespace": api.SystemNamespace, "labels": backendLabels},
			"data":     runtimeData,
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": controllerbackend.CredentialBindingConfigMap, "namespace": api.SystemNamespace, "labels": backendLabels},
			"data":     map[string]any{controllerbackend.CredentialBindingConfigKey: "[]"},
		}},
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
		seeded = append(seeded, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": name},
		}})
	}
	seeded = append(seeded, objects...)
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, seeded...)
	client.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, "", errors.New("namespaces read is not granted"))
	})
	client.PrependReactor("create", "roles", func(action clienttesting.Action) (bool, k8sruntime.Object, error) {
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
	client.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, k8sruntime.Object, error) {
		object := action.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		if object.GetUID() == "" {
			object.SetUID(types.UID("sa-uid-" + object.GetName()))
		}
		return false, nil, nil
	})
	return client
}

func kernelRegistrationData(t *testing.T, client *dynamicfake.FakeDynamicClient) map[string]string {
	t.Helper()
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(api.SystemNamespace).
		Get(context.Background(), controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the run registration: %v", err)
	}
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		t.Fatalf("decode the run registration data: %v", err)
	}
	return data
}

func kernelRegistrationEntry(t *testing.T, client *dynamicfake.FakeDynamicClient, component, controller string) map[string]any {
	t.Helper()
	encoded := kernelRegistrationData(t, client)[controllerbackend.ControllerRuntimeConfigKey]
	var entries []map[string]any
	if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
		t.Fatalf("decode the registration entries: %v", err)
	}
	for _, entry := range entries {
		if entry["component"] == component && entry["controller"] == controller {
			return entry
		}
	}
	t.Fatalf("registration entries %+v carry no entry for %s/%s", entries, component, controller)
	return nil
}

// kernelManagerFor reads the run registration the dynamic cluster currently
// carries, points its backends at the test server, and returns the kernel
// manager over that same registration.
func kernelManagerFor(t *testing.T, client *dynamicfake.FakeDynamicClient, serverURL string, pki runtimePKI) *RuntimeManager {
	t.Helper()
	data := kernelRegistrationData(t, client)
	copied := map[string]string{}
	for key, value := range data {
		copied[key] = value
	}
	copied[ControllerRuntimeConfigKey] = retargetRegistration(t, data[controllerbackend.ControllerRuntimeConfigKey], serverURL, pki.caPEM)
	kube := k8sfake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeConfigMap, Namespace: api.SystemNamespace},
		Data:       copied,
	}, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: api.SystemNamespace},
		Data:       map[string][]byte{"tls.crt": pki.clientCert, "tls.key": pki.clientKey},
	})
	manager := runtimeManager(kube, nil, false, nil)
	manager.Refresh(context.Background())
	return manager
}

// kernelConditionFor returns the kernel's ControllerReady condition for result
// over the run registration the dynamic cluster currently carries.
func kernelConditionFor(t *testing.T, client *dynamicfake.FakeDynamicClient, serverURL string, pki runtimePKI, result extension.ComponentResult) *metav1.Condition {
	t.Helper()
	return kernelManagerFor(t, client, serverURL, pki).ControllerReady(context.Background(), result)
}

func kernelDeleteSAR(t *testing.T, client *dynamicfake.FakeDynamicClient, namespace, username string) bool {
	t.Helper()
	review := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "authorization.k8s.io/v1", "kind": "SubjectAccessReview",
		"spec": map[string]any{
			"user": "system:serviceaccount:" + api.SystemNamespace + ":" + username,
			"resourceAttributes": map[string]any{
				"group": "widgets.example.test", "resource": "gadgets", "verb": "delete", "namespace": namespace,
			},
		},
	}}
	created, err := client.Resource(schema.GroupVersionResource{
		Group: "authorization.k8s.io", Version: "v1", Resource: "subjectaccessreviews",
	}).Create(context.Background(), review, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create SubjectAccessReview: %v", err)
	}
	allowed, found, err := unstructured.NestedBool(created.Object, "status", "allowed")
	if err != nil || !found {
		t.Fatalf("SubjectAccessReview status = %v (found=%v err=%v)", created.Object["status"], found, err)
	}
	return allowed
}

// kernelAcceptancePausedDynamic pauses a reconcile round after its revision
// update is persisted, before the round proceeds to revocation.
type kernelAcceptancePausedDynamic struct {
	dynamic.Interface
	gvr         schema.GroupVersionResource
	name        string
	revision    string
	afterAccept func()
	release     <-chan struct{}
	triggered   sync.Once
}

func (d *kernelAcceptancePausedDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &kernelAcceptancePausedNamespaceable{
		NamespaceableResourceInterface: d.Interface.Resource(gvr),
		parent:                         d,
		gvr:                            gvr,
	}
}

type kernelAcceptancePausedNamespaceable struct {
	dynamic.NamespaceableResourceInterface
	parent *kernelAcceptancePausedDynamic
	gvr    schema.GroupVersionResource
}

func (n *kernelAcceptancePausedNamespaceable) Namespace(namespace string) dynamic.ResourceInterface {
	return &kernelAcceptancePausedResource{
		ResourceInterface: n.NamespaceableResourceInterface.Namespace(namespace),
		parent:            n.parent,
		gvr:               n.gvr,
	}
}

type kernelAcceptancePausedResource struct {
	dynamic.ResourceInterface
	parent *kernelAcceptancePausedDynamic
	gvr    schema.GroupVersionResource
}

func (r *kernelAcceptancePausedResource) Update(ctx context.Context, object *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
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

// TestControllerReady__replacement_window_does_not_reuse_old_enablement_evidence
// pins KOSD-C-110, KOSD-C-116 and KOSD-C-127 against TC-209's same-name rebuild
// window: after revision 2 is accepted but before the old enablement's delete
// is revoked, the old registration still carries a fresh Ready probe and
// PermissionsVerified. The replacement component must not report
// ControllerReady=True from that old evidence; only after the old RoleBinding
// is revoked, the same-username SAR is denied and C-111 stop is confirmed may
// the replacement become ready.
func TestControllerReady__replacement_window_does_not_reuse_old_enablement_evidence(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)

	artifacts := extension.MemoryArtifacts{}
	oldComponent, oldDigest := permissionPathComponentObject(t, artifacts)
	oldEntry := approval.Entry{
		Component: "demo-classes", PackageDigest: oldDigest, Controller: "gadget",
		Group: "widgets.example.test", Resource: "gadgets", Namespace: "team-a",
	}
	options := extension.ControllerBackendOptions{
		Namespace:                  api.SystemNamespace,
		Install:                    "install-1",
		Applications:               []string{"team-a"},
		Artifacts:                  artifacts,
		SharedClassDeleteApprovals: &approval.Input{Revision: "1", Entries: []approval.Entry{oldEntry}},
	}
	client := kernelApprovalCluster(t, oldComponent)
	installKernelApprovalSARModel(t, client)

	if err := extension.ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	oldRegistration := kernelRegistrationEntry(t, client, "demo-classes", "gadget")
	if oldRegistration["packageDigest"] != oldDigest || oldRegistration["serviceAccount"] != "demo-classes-controller" ||
		oldRegistration["permissionsVerified"] != true {
		t.Fatalf("initial registration = %+v, want the old package, fixed account and verified permissions", oldRegistration)
	}
	oldDeployment, err := client.Resource(kernelDeploymentsGVR).Namespace(api.SystemNamespace).
		Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the initial deployment: %v", err)
	}
	if replicas, _, _ := unstructured.NestedInt64(oldDeployment.Object, "spec", "replicas"); replicas != 1 {
		t.Fatalf("initial deployment replicas = %d, want 1", replicas)
	}
	oldResult := permissionPathComponent()
	oldResult.Digest = oldDigest
	if condition := kernelConditionFor(t, client, server.URL, pki, oldResult); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("initial ControllerReady = %+v, want True for the old enablement", condition)
	}

	newDeclaration := permissionPathDeclaration()
	newDeclaration.Version = "2.0.0"
	newImage := "registry.example.test/gadgets@sha256:" + strings.Repeat("b", 64)
	newDeclaration.Contributions.Controllers[0].Runtime.Image = newImage
	content, newDigest, err := extension.Pack(newDeclaration, nil)
	if err != nil {
		t.Fatalf("pack the replacement declaration: %v", err)
	}
	artifacts["test://demo-classes-v2"] = content
	newComponent := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name": "demo-classes", "uid": "uid-demo-classes",
			"labels": map[string]any{markers.ManagedBy: write.ManagedByValue},
		},
		"spec":   map[string]any{"package": map[string]any{"reference": "test://demo-classes-v2", "digest": newDigest}},
		"status": map[string]any{"phase": extension.PhaseReady},
	}}
	if err := client.Resource(kernelSystemComponentsGVR).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove the old component: %v", err)
	}
	if _, err := client.Resource(kernelSystemComponentsGVR).Create(context.Background(), newComponent, metav1.CreateOptions{}); err != nil {
		t.Fatalf("install the replacement component: %v", err)
	}
	newEntry := approval.Entry{
		Component: "demo-classes", PackageDigest: newDigest, Controller: "gadget",
		Group: "widgets.example.test", Resource: "gadgets", Namespace: "team-a",
	}
	options.SharedClassDeleteApprovals = &approval.Input{Revision: "2", Entries: []approval.Entry{newEntry}}

	acceptedCh := make(chan struct{})
	releaseAcceptance := make(chan struct{})
	windowClient := &kernelAcceptancePausedDynamic{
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
		reconcileResult <- extension.ReconcileControllerBackends(context.Background(), windowClient, options)
	}()
	select {
	case <-acceptedCh:
	case <-time.After(5 * time.Second):
		close(releaseAcceptance)
		t.Fatal("the replacement round never accepted revision 2")
	}

	// Revision 2 is accepted, but revocation has not begun. The old
	// registration, endpoint, permissions and Deployment are still effective,
	// and the old RoleBinding still matches the same account name.
	windowRegistration := kernelRegistrationEntry(t, client, "demo-classes", "gadget")
	if windowRegistration["packageDigest"] != oldDigest || windowRegistration["serviceAccount"] != "demo-classes-controller" ||
		windowRegistration["permissionsVerified"] != true {
		t.Fatalf("registration inside the replacement window = %+v, want the old enablement's evidence still in place", windowRegistration)
	}
	windowDeployment, err := client.Resource(kernelDeploymentsGVR).Namespace(api.SystemNamespace).
		Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the old deployment inside the replacement window: %v", err)
	}
	if replicas, _, _ := unstructured.NestedInt64(windowDeployment.Object, "spec", "replicas"); replicas != 1 {
		t.Fatalf("old deployment replicas inside the replacement window = %d, want 1", replicas)
	}
	if _, err := client.Resource(kernelRoleBindingsGVR).Namespace("team-a").
		Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); err != nil {
		t.Fatalf("old RoleBinding inside the replacement window = %v, want it still effective", err)
	}
	if !kernelDeleteSAR(t, client, "team-a", "demo-classes-controller") {
		t.Fatal("same-username delete SAR inside the replacement window was denied, want the residual name-matched allow")
	}
	windowData := kernelRegistrationData(t, client)
	windowLedger, present, err := approval.ParseLedger(windowData)
	if err != nil || !present {
		t.Fatalf("parse ledger inside the replacement window: present=%v err=%v", present, err)
	}
	if windowLedger.LastAcceptedRevision != "2" ||
		windowLedger.States[oldEntry.CanonicalKey()] != approval.StateRetired ||
		windowLedger.States[newEntry.CanonicalKey()] != approval.StatePending {
		t.Fatalf("ledger inside the replacement window = revision %q states %+v, want revision 2 with old retired and replacement pending",
			windowLedger.LastAcceptedRevision, windowLedger.States)
	}
	if len(windowLedger.Bindings) != 1 || !windowLedger.Bindings[0].Enabled || windowLedger.Bindings[0].StopConfirmed ||
		windowLedger.Bindings[0].ServiceAccount != "demo-classes-controller" {
		t.Fatalf("bindings inside the replacement window = %+v, want only the enabled old binding with stop unconfirmed", windowLedger.Bindings)
	}

	replacementResult := permissionPathComponent()
	replacementResult.Digest = newDigest
	replacementResult.Contributions.Controllers[0].Runtime.Image = newImage
	windowCondition := kernelConditionFor(t, client, server.URL, pki, replacementResult)
	if windowCondition == nil || windowCondition.Status == metav1.ConditionTrue {
		t.Fatalf("replacement ControllerReady inside the revocation window = %+v, want not True while the old enablement's evidence is still current", windowCondition)
	}
	if windowCondition.Reason != extension.ReasonControllerStopUnconfirmed {
		t.Fatalf("replacement ControllerReady reason inside the revocation window = %q, want %s", windowCondition.Reason, extension.ReasonControllerStopUnconfirmed)
	}

	close(releaseAcceptance)
	if err := <-reconcileResult; err != nil {
		t.Fatalf("window replacement reconcile: %v", err)
	}
	if _, err := client.Resource(kernelRoleBindingsGVR).Namespace("team-a").
		Get(context.Background(), "demo-classes-controller", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("old RoleBinding read = %v, want NotFound after formal revocation", err)
	}
	if kernelDeleteSAR(t, client, "team-a", "demo-classes-controller") {
		t.Fatal("same-username delete SAR still allowed after the old RoleBinding was revoked")
	}
	retiring, err := client.Resource(kernelDeploymentsGVR).Namespace(api.SystemNamespace).
		Get(context.Background(), "demo-classes-controller", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the retiring deployment: %v", err)
	}
	if replicas, _, _ := unstructured.NestedInt64(retiring.Object, "spec", "replicas"); replicas != 0 {
		t.Fatalf("retiring deployment replicas = %d, want 0 while stop is unconfirmed", replicas)
	}

	// C-111 stop confirmation: the deployment controller reports the current
	// generation with no replicas and no terminating pods.
	stopped := retiring.DeepCopy()
	stopped.Object["metadata"].(map[string]any)["generation"] = int64(1)
	stopped.Object["status"] = map[string]any{
		"observedGeneration": int64(1), "replicas": int64(0), "terminatingReplicas": int64(0),
	}
	if _, err := client.Resource(kernelDeploymentsGVR).Namespace(api.SystemNamespace).
		Update(context.Background(), stopped, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("confirm old workload stop: %v", err)
	}
	if err := extension.ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("confirmed replacement reconcile: %v", err)
	}
	confirmedData := kernelRegistrationData(t, client)
	confirmedLedger, present, err := approval.ParseLedger(confirmedData)
	if err != nil || !present {
		t.Fatalf("parse confirmed ledger: present=%v err=%v", present, err)
	}
	if confirmedLedger.States[newEntry.CanonicalKey()] != approval.StateActive {
		t.Fatalf("replacement state after confirmed revocation and stop = %q, want active", confirmedLedger.States[newEntry.CanonicalKey()])
	}
	newAccount := ""
	for _, binding := range confirmedLedger.Bindings {
		if binding.Entry == newEntry && binding.Enabled {
			newAccount = binding.ServiceAccount
		}
	}
	if newAccount == "" || newAccount == "demo-classes-controller" {
		t.Fatalf("replacement service account = %q, want a fresh account", newAccount)
	}
	confirmedRegistration := kernelRegistrationEntry(t, client, "demo-classes", "gadget")
	if confirmedRegistration["packageDigest"] != newDigest || confirmedRegistration["serviceAccount"] != newAccount ||
		confirmedRegistration["permissionsVerified"] != true {
		t.Fatalf("confirmed registration = %+v, want the new package, fresh account and verified permissions", confirmedRegistration)
	}
	if condition := kernelConditionFor(t, client, server.URL, pki, replacementResult); condition == nil ||
		condition.Status != metav1.ConditionTrue || condition.Reason != extension.ReasonControllerReady {
		t.Fatalf("replacement ControllerReady after confirmed revocation and stop = %+v, want True/%s", condition, extension.ReasonControllerReady)
	}
}

// TestControllerReady__same_name_same_digest_new_component_uid_does_not_reuse_old_enablement
// pins KOSD-C-127 against a same-name, same-digest rebuild with a new component
// UID: the ledger binding and the run registration still belong to the old
// component UID, so the rebuilt component must neither report
// ControllerReady=True nor be dispatched to the old enablement's endpoint. A
// normal restart of the same UID keeps reusing the existing readiness.
func TestControllerReady__same_name_same_digest_new_component_uid_does_not_reuse_old_enablement(t *testing.T) {
	pki := newRuntimePKI(t)
	server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
	artifacts := extension.MemoryArtifacts{}
	oldComponent, oldDigest := permissionPathComponentObject(t, artifacts)
	oldEntry := approval.Entry{
		Component: "demo-classes", PackageDigest: oldDigest, Controller: "gadget",
		Group: "widgets.example.test", Resource: "gadgets", Namespace: "team-a",
	}
	options := extension.ControllerBackendOptions{
		Namespace:                  api.SystemNamespace,
		Install:                    "install-1",
		Applications:               []string{"team-a"},
		Artifacts:                  artifacts,
		SharedClassDeleteApprovals: &approval.Input{Revision: "1", Entries: []approval.Entry{oldEntry}},
	}
	client := kernelApprovalCluster(t, oldComponent)
	installKernelApprovalSARModel(t, client)
	if err := extension.ReconcileControllerBackends(context.Background(), client, options); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	oldRegistration := kernelRegistrationEntry(t, client, "demo-classes", "gadget")
	if oldRegistration["componentUID"] != "uid-demo-classes" || oldRegistration["packageDigest"] != oldDigest {
		t.Fatalf("initial registration = %+v, want component UID uid-demo-classes and digest %s", oldRegistration, oldDigest)
	}
	oldResult := permissionPathComponent()
	oldResult.Digest = oldDigest
	contribution := oldResult.Contributions.Controllers[0]

	oldManager := kernelManagerFor(t, client, server.URL, pki)
	if condition := oldManager.ControllerReady(context.Background(), oldResult); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("old UID ControllerReady = %+v, want True", condition)
	}
	if reconciler, ok := oldManager.Dispatch(oldResult, contribution); !ok || reconciler == nil {
		t.Fatal("the old UID enablement was not dispatched")
	}

	// A normal restart keeps the component UID, so it keeps reusing readiness.
	restartManager := kernelManagerFor(t, client, server.URL, pki)
	if condition := restartManager.ControllerReady(context.Background(), oldResult); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("same UID restart ControllerReady = %+v, want True", condition)
	}
	if reconciler, ok := restartManager.Dispatch(oldResult, contribution); !ok || reconciler == nil {
		t.Fatal("the same UID restart was not dispatched")
	}

	// Rebuild the component under the same name and package digest with a new
	// UID. No approval revision has been accepted yet, so the old binding is
	// still effective and the old registration is still what the kernel reads.
	if err := client.Resource(kernelSystemComponentsGVR).Delete(context.Background(), "demo-classes", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("remove the old component: %v", err)
	}
	rebuiltComponent := oldComponent.DeepCopy()
	rebuiltComponent.SetUID(types.UID("uid-demo-classes-rebuilt"))
	if _, err := client.Resource(kernelSystemComponentsGVR).Create(context.Background(), rebuiltComponent, metav1.CreateOptions{}); err != nil {
		t.Fatalf("install the rebuilt component: %v", err)
	}
	rebuiltResult := permissionPathComponent()
	rebuiltResult.UID = "uid-demo-classes-rebuilt"
	rebuiltResult.Digest = oldDigest

	ledger, present, err := approval.ParseLedger(kernelRegistrationData(t, client))
	if err != nil || !present {
		t.Fatalf("parse the ledger before revocation: present=%v err=%v", present, err)
	}
	if len(ledger.Bindings) != 1 || !ledger.Bindings[0].Enabled ||
		ledger.Bindings[0].ComponentUID != "uid-demo-classes" ||
		ledger.Bindings[0].PackageDigest != oldDigest {
		t.Fatalf("ledger binding at the rebuild = %+v, want the enabled binding of the old component UID and digest", ledger.Bindings)
	}

	rebuiltManager := kernelManagerFor(t, client, server.URL, pki)
	condition := rebuiltManager.ControllerReady(context.Background(), rebuiltResult)
	if condition == nil || condition.Status == metav1.ConditionTrue {
		t.Fatalf("rebuilt UID ControllerReady = %+v, want not True while the old enablement's binding still belongs to the old UID", condition)
	}
	if reconciler, ok := rebuiltManager.Dispatch(rebuiltResult, contribution); ok || reconciler != nil {
		t.Fatalf("rebuilt UID dispatched to the old enablement (%v, %t), want no dispatch", reconciler, ok)
	}
	// The old UID's enablement is still in place at this point; the block is
	// by component identity, not a blanket withdrawal of readiness.
	if condition := rebuiltManager.ControllerReady(context.Background(), oldResult); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("old UID ControllerReady beside the rebuilt component = %+v, want True while its binding is effective", condition)
	}
}
