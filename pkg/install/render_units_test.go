package install

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// KOSD-TC-158 / KOSD-AC-73 / KOSD-TC-162 / KOSD-AC-74
func TestRenderWorkload__runsThePinnedImageAsTheControlPlaneIdentity(t *testing.T) {
	plan := Plan{Mode: ModeExisting, Owner: "owner", Namespace: DefaultNamespace}
	documents, err := Render(plan)
	if err != nil {
		t.Fatalf("Render(): %v", err)
	}
	deployments := documentsOfKind(documents, "Deployment")
	if len(deployments) != 1 {
		t.Fatalf("rendered %d control-plane deployments, want one", len(deployments))
	}
	deployment := deployments[0].Object
	if deployment.GetName() != ControlPlaneName || deployment.GetNamespace() != DefaultNamespace {
		t.Fatalf("workload = %s/%s, want %s/%s", deployment.GetNamespace(), deployment.GetName(), DefaultNamespace, ControlPlaneName)
	}
	if got := nestedString(t, deployment, "spec", "template", "spec", "serviceAccountName"); got != ControlPlaneServiceAccount {
		t.Fatalf("service account = %q, want %q", got, ControlPlaneServiceAccount)
	}
	if got := unitContainerString(t, deployment, "image"); got != DefaultImage {
		t.Fatalf("image = %q, want the pinned %q", got, DefaultImage)
	}
	replicas, found, err := unstructured.NestedInt64(deployment.Object, "spec", "replicas")
	if err != nil || !found || replicas != 1 {
		t.Fatalf("replicas = %d (found %v, err %v), want the single replica of C-54", replicas, found, err)
	}
	if got := nestedString(t, deployment, "spec", "strategy", "type"); got != "Recreate" {
		t.Fatalf("strategy = %q, want Recreate so a rebuild never shares the state volume", got)
	}
	group, found, err := unstructured.NestedInt64(deployment.Object, "spec", "template", "spec", "securityContext", "fsGroup")
	if err != nil || !found || group != controlPlaneGroup {
		t.Fatalf("fsGroup = %d (found %v, err %v), want the claim group %d", group, found, err, controlPlaneGroup)
	}
	volumes := nestedSlice(t, deployment, "spec", "template", "spec", "volumes")
	mounts, _ := unitContainer(t, deployment)["volumeMounts"].([]any)
	if !hasDataVolume(volumes) || !hasDataMount(mounts) {
		t.Fatalf("volumes = %v mounts = %v, want the state claim mounted at %s", volumes, mounts, StateDirectory)
	}
	if !hasPackageVolume(volumes) || !hasPackageMount(mounts) {
		t.Fatalf("volumes = %v mounts = %v, want the read-only package input", volumes, mounts)
	}
	if !hasWindowVerificationVolumes(volumes) || !hasWindowVerificationMounts(mounts) {
		t.Fatalf("volumes = %v mounts = %v, want the window-verification identities", volumes, mounts)
	}
	for _, document := range documents {
		if document.Object.GetKind() == "PodDisruptionBudget" {
			t.Fatal("the render promises availability with a disruption budget")
		}
	}
}

// KOSD-TC-120 / KOSD-AC-59 / KOSD-TC-87 / KOSD-AC-43
func TestRenderPermissions__keepsClusterWritesReadOnlyExceptTheReferenceGate(t *testing.T) {
	plan := Plan{Mode: ModeExisting, Owner: "owner", Applications: []string{"shop"}}
	documents, err := Render(plan)
	if err != nil {
		t.Fatalf("Render(): %v", err)
	}
	clusterRole := documentByKind(t, documents, "ClusterRole")
	readEvents, readIngresses := false, false
	for _, raw := range nestedSlice(t, clusterRole, "rules") {
		rule, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("rule = %v, want an object", raw)
		}
		groups := stringsOf(rule["apiGroups"])
		resources := stringsOf(rule["resources"])
		verbs := stringsOf(rule["verbs"])
		// Containment would let a rule that mixes the kernel group with another
		// group or an extra verb pass as the kernel rule (C-04).
		if containsString(groups, api.Group) {
			if len(groups) != 1 || groups[0] != api.Group ||
				len(resources) != 1 || resources[0] != "*" ||
				len(verbs) != 1 || verbs[0] != "*" {
				t.Fatalf("rule over %v writes %v on %v; the kernel rule carries only the kernel objects", groups, verbs, resources)
			}
			continue
		}
		if isReferenceGateRule(groups, resources) {
			if !isReferenceGateVerbs(verbs) {
				t.Fatalf("reference gate verbs = %v, want exactly the admission configuration lifecycle", verbs)
			}
			continue
		}
		if !isReadOnlyVerbs(verbs) {
			t.Fatalf("cluster role rule on %v has verbs %v, want exactly get, list and watch", groups, verbs)
		}
		if containsString(groups, "") && containsString(resources, "events") {
			readEvents = true
		}
		if containsString(groups, "networking.k8s.io") && containsString(resources, "ingresses") {
			readIngresses = true
		}
	}
	if !readEvents {
		t.Fatal("the cluster role cannot read the core events the overview and detail pages show")
	}
	if !readIngresses {
		t.Fatal("the cluster role cannot read the route objects the endpoint rebuild releases")
	}

	roles := documentsOfKind(documents, "Role")
	if len(roles) != 2 {
		t.Fatalf("rendered %d roles, want one per granted namespace", len(roles))
	}
	names := map[string]bool{}
	for _, role := range roles {
		names[role.Object.GetNamespace()] = true
	}
	if !names[DefaultNamespace] || !names["shop"] {
		t.Fatalf("roles live in %v, want the installation and the declared namespace", names)
	}
	bindings := documentsOfKind(documents, "RoleBinding")
	if len(bindings) != 2 {
		t.Fatalf("rendered %d role bindings, want one per granted namespace", len(bindings))
	}
	for _, binding := range bindings {
		if got := nestedString(t, binding.Object, "roleRef", "kind"); got != "Role" {
			t.Fatalf("binding roleRef kind = %q, want the namespaced Role", got)
		}
		if got := nestedString(t, binding.Object, "roleRef", "name"); got != ControlPlaneName {
			t.Fatalf("binding roleRef name = %q, want %q", got, ControlPlaneName)
		}
		subjects := nestedSlice(t, binding.Object, "subjects")
		subject, _ := subjects[0].(map[string]any)
		if subject["kind"] != "ServiceAccount" || subject["name"] != ControlPlaneServiceAccount {
			t.Fatalf("binding subject = %v, want the control-plane service account", subject)
		}
	}
}

// KOSD-TC-158 / KOSD-AC-73
func TestRenderControlPlane__keepsOnlyTheWorkloadSideOnTheControlPlaneCluster(t *testing.T) {
	plan := Plan{Mode: ModeExternal, Owner: "owner", Managed: ManagedEndpoint{Server: "https://managed.test"}}
	documents, err := RenderControlPlane(plan)
	if err != nil {
		t.Fatalf("RenderControlPlane(): %v", err)
	}
	for _, kind := range []string{"ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding"} {
		if len(documentsOfKind(documents, kind)) != 0 {
			t.Fatalf("the control-plane cluster render carries a %s", kind)
		}
	}
	for _, kind := range []string{"Namespace", "PersistentVolumeClaim", "Deployment", "Service"} {
		if len(documentsOfKind(documents, kind)) != 1 {
			t.Fatalf("the control-plane cluster render carries %d %s documents, want one", len(documentsOfKind(documents, kind)), kind)
		}
	}
	deployment := documentByKind(t, documents, "Deployment")
	volumes := nestedSlice(t, deployment, "spec", "template", "spec", "volumes")
	managed := false
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		secret, _ := volume["secret"].(map[string]any)
		if volume["name"] == "managed-credential" && secret["secretName"] == ManagedCredentialSecret {
			managed = true
		}
	}
	if !managed {
		t.Fatalf("volumes = %v, want the managed-cluster credential mounted", volumes)
	}
	if got := unitArgValue(t, deployment, "-kubeconfig"); got != ManagedCredentialDirectory+"/"+ManagedCredentialKey {
		t.Fatalf("-kubeconfig = %q, want the mounted credential path", got)
	}
	if _, err := RenderControlPlane(Plan{Mode: ModeExisting, Owner: "owner"}); err == nil || !strings.Contains(err.Error(), "keeps its control plane") {
		t.Fatalf("RenderControlPlane(existing form) error = %v, want a refusal", err)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestRenderExternal__keepsTheIdentityOnTheManagedCluster(t *testing.T) {
	plan := Plan{Mode: ModeExternal, Owner: "owner", Applications: []string{"shop"}, Managed: ManagedEndpoint{Server: "https://managed.test"}}
	documents, err := Render(plan)
	if err != nil {
		t.Fatalf("Render(): %v", err)
	}
	if len(documentsOfKind(documents, "ServiceAccount")) != 1 {
		t.Fatal("the managed cluster render carries no control-plane identity")
	}
	if len(documentsOfKind(documents, "ClusterRole")) != 1 || len(documentsOfKind(documents, "ClusterRoleBinding")) != 1 {
		t.Fatal("the managed cluster render carries no cluster-scoped permission")
	}
	for _, namespace := range []string{DefaultNamespace, "shop"} {
		roles := documentsOfKind(documents, "Role")
		found := false
		for _, role := range roles {
			if role.Object.GetNamespace() == namespace {
				found = true
			}
		}
		if !found {
			t.Fatalf("no namespaced role for %q in the external render", namespace)
		}
	}
	if len(documentsOfKind(documents, "Deployment")) != 0 || len(documentsOfKind(documents, "PersistentVolumeClaim")) != 0 || len(documentsOfKind(documents, "Service")) != 0 {
		t.Fatal("the managed cluster render carries the control-plane workload")
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestCreatePermissions__writesEveryRenderedPermissionObject(t *testing.T) {
	world := newUnitWorld(t, unitResources(), nil, []runtime.Object{}, nil)
	installer := &Installer{
		plan: Plan{Mode: ModeExisting, Owner: "owner", Namespace: DefaultNamespace, Applications: []string{"shop"}},
		config: Config{
			Dynamic: world.dynamic,
			Kube:    unitKube{Interface: world.kube, discovery: world.discovery},
		},
	}
	if err := installer.createPermissions(context.Background()); err != nil {
		t.Fatalf("createPermissions(): %v", err)
	}
	if len(installer.created) != 7 {
		t.Fatalf("created = %+v, want the identity, cluster permissions and one role pair per namespace", installer.created)
	}
	serviceAccount := schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}
	unitGet(t, world.dynamic, serviceAccount, DefaultNamespace, ControlPlaneServiceAccount)
	clusterRole := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	unitGet(t, world.dynamic, clusterRole, "", ControlPlaneName)
	roleBinding := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}
	for _, namespace := range []string{DefaultNamespace, "shop"} {
		unitGet(t, world.dynamic, roleBinding, namespace, ControlPlaneName)
	}
}

// KOSD-TC-120 / KOSD-AC-59
func TestComponentClasses__collectsTheClassesOfManagedComponentPackages(t *testing.T) {
	declaration := extension.Declaration{
		Identifier: "desktop.example", Version: "1.0.0", APIGroup: "desktop.example.test",
		Contributions: extension.Contributions{ObjectClasses: []extension.ObjectClass{{
			Group: "desktop.example.test", Kind: "DesktopEntry", Resource: "desktopentries",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}
	content, _, err := extension.Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack the declaration: %v", err)
	}
	artifacts := extension.MemoryArtifacts{"test://desktop": content}
	component := func(name string, labels map[string]any, reference string) *unstructured.Unstructured {
		spec := map[string]any{}
		if reference != "" {
			spec["package"] = map[string]any{"reference": reference}
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": api.Group + "/v1beta1", "kind": "SystemComponent",
			"metadata": map[string]any{"name": name, "labels": labels},
			"spec":     spec,
		}}
	}
	lists := []*metav1.APIResourceList{{GroupVersion: api.Group + "/v1beta1", APIResources: []metav1.APIResource{
		{Name: "systemcomponents", Kind: "SystemComponent", Verbs: metav1.Verbs{"get", "list", "watch"}},
	}}}
	world := newUnitWorld(t, lists, []runtime.Object{
		component("desktop", map[string]any{markers.ManagedBy: write.ManagedByValue}, "test://desktop"),
		component("adopted", map[string]any{markers.AdoptedBy: "bob", markers.AdoptionReason: "kept"}, ""),
		component("nospec", nil, ""),
	}, nil, nil)
	classes, err := ComponentClasses(context.Background(), world.dynamic, artifacts)
	if err != nil {
		t.Fatalf("ComponentClasses(): %v", err)
	}
	if len(classes) != 1 || classes[0] != (schema.GroupKind{Group: "desktop.example.test", Kind: "DesktopEntry"}) {
		t.Fatalf("classes = %v, want the managed component's declared class only", classes)
	}

	installer := &Installer{
		plan: Plan{Mode: ModeExisting, Owner: "owner"},
		config: Config{
			Dynamic:          world.dynamic,
			Artifacts:        artifacts,
			ExtensionClasses: []schema.GroupKind{{Group: "configured.test", Kind: "Thing"}},
		},
	}
	merged, err := installer.extensionClasses(context.Background())
	if err != nil {
		t.Fatalf("extensionClasses(): %v", err)
	}
	if !installerHasClass(merged, "configured.test", "Thing") || !installerHasClass(merged, "desktop.example.test", "DesktopEntry") {
		t.Fatalf("classes = %v, want the configured and the installed class", merged)
	}

	missing := extension.MemoryArtifacts{}
	if _, err := ComponentClasses(context.Background(), world.dynamic, missing); err == nil || !strings.Contains(err.Error(), "read the package of component desktop") {
		t.Fatalf("ComponentClasses() missing artifact error = %v, want the component named", err)
	}
	if classes, err := ComponentClasses(context.Background(), nil, artifacts); err != nil || classes != nil {
		t.Fatalf("ComponentClasses(nil client) = %v, %v, want no classes", classes, err)
	}
	if classes, err := ComponentClasses(context.Background(), world.dynamic, nil); err != nil || classes != nil {
		t.Fatalf("ComponentClasses(nil artifacts) = %v, %v, want no classes", classes, err)
	}
}

// installerHasClass reports whether one class is in the list.
func installerHasClass(classes []schema.GroupKind, group, kind string) bool {
	for _, class := range classes {
		if class.Group == group && class.Kind == kind {
			return true
		}
	}
	return false
}
