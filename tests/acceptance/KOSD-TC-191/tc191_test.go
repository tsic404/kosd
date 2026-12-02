// Package kosdtc191 verifies KOSD-TC-191: a write introduces a reference only
// with the referenced object's identity and the version it read. The control
// plane answers 409 with reference_refused; a direct write is refused by the
// running kernel's admission, not with a KOS error, and an undeclared path is
// never judged (KOSD-AC-87, KOSD-C-97, KOSD-C-98).
package kosdtc191

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/tests/acceptance/harness"
)

const (
	entryGroup      = "desktop.example.test"
	entryVersion    = "v1"
	entryKind       = "DesktopEntry"
	entryPlural     = "desktopentries"
	entryNamespace  = "desktop"
	applicationName = "shop"
	definitionRef   = "plain"
	entryPath       = "/api/v1/resources/DesktopEntry?apiVersion=desktop.example.test/v1&namespace=desktop"
	requestTimeout  = 30 * time.Second
	refusedCode     = "reference_refused"
)

// declaration serves one product class whose objects may reference an
// application.
func declaration() extension.Declaration {
	return extension.Declaration{
		Identifier: "thirdparty.desktop", Version: "1.0.0", APIGroup: entryGroup,
		Contributions: extension.Contributions{
			ObjectClasses: []extension.ObjectClass{{
				Group: entryGroup, Kind: entryKind, Resource: entryPlural,
				Versions: []string{entryVersion}, Namespaced: true,
				References: []extension.Reference{{Path: "spec.applicationRef", Group: api.Group, Kind: "Application"}},
			}},
		},
	}
}

// entry renders one desktop entry naming the application with the reference
// value the case supplies.
func entry(name string, reference any) map[string]any {
	return map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion,
		"kind":       entryKind,
		"metadata": map[string]any{
			"name": name, "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"},
		},
		"spec": map[string]any{"applicationRef": reference},
	}
}

// refused asserts one answer is C-97's refusal: 409 with reference_refused, and
// that it names the precondition the case exercises.
func refused(t *testing.T, step, reason string, status int, body map[string]any) {
	t.Helper()
	if status != http.StatusConflict {
		t.Fatalf("%s: status %d, body %v, want 409", step, status, body)
	}
	failure, _ := body["error"].(map[string]any)
	if failure["code"] != refusedCode {
		t.Fatalf("%s: error = %v, want code %q", step, body["error"], refusedCode)
	}
	message, _ := failure["message"].(string)
	if !strings.Contains(message, reason) {
		t.Fatalf("%s: message %q does not name %q", step, message, reason)
	}
}

// absent asserts the raw collection holds no object of that name.
func absent(t *testing.T, cluster *harness.Cluster, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	_, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, name, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("the refused write left object %q behind: %v", name, err)
	}
}

// TestTC191ReferenceIntroductionNeedsABasis runs the case.
func TestTC191ReferenceIntroductionNeedsABasis(t *testing.T) {
	cluster := harness.Start(t)
	cluster.EnsureNamespace(t, harness.Namespace)
	cluster.EnsureNamespace(t, entryNamespace)
	cluster.InstallCRD(t, entryGroup, entryVersion, entryKind, entryPlural, true)
	cluster.InstallDefinition(t, harness.Definition(t, definitionRef, nil))
	referenceGate := cluster.StartReferenceGate(t)
	installed := cluster.InstallPackage(t, "desktop", declaration(), extension.MemoryArtifacts{})
	referenceGate.Use(installed.Registry())
	gateway := cluster.StartControlPlane(t, func(config *controlplane.Config) {
		config.Extensions = installed.Registry()
		config.References = referenceGate.Service
	})
	controller := cluster.ApplicationController(t, app.Options{References: referenceGate.Gate(installed.Registry())})
	cluster.CreateApplication(t, applicationName, definitionRef, harness.Namespace)
	if phase := cluster.SettleApplication(t, controller, applicationName, 6); phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q", phase, app.PhaseReady)
	}
	cluster.WaitForReferenceGate(t, entryGroup, entryVersion, entryPlural, entryNamespace, "gate-canary", entry("gate-canary", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	}))
	basis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, applicationName)

	// 1. No basis at all.
	status, body := gateway.Call(t, http.MethodPost, entryPath, entry("no-basis", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	}), nil)
	refused(t, "create without a basis", "没有给出被引用对象的标识与读取版本", status, body)
	absent(t, cluster, "no-basis")

	// 2. The held basis succeeds and the reference resolves to the application.
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("held", basis), nil)
	if status != http.StatusAccepted {
		t.Fatalf("create with a held basis: status %d, body %v", status, body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	stored, err := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace).Get(ctx, "held", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the accepted entry: %v", err)
	}
	if name, _, _ := unstructured.NestedString(stored.Object, "spec", "applicationRef", "name"); name != applicationName {
		t.Fatalf("stored reference names %q, want %q", name, applicationName)
	}

	// 3. A version the object moved past.
	stale := copyOf(basis)
	stale["resourceVersion"] = "1"
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("stale", stale), nil)
	refused(t, "create with a stale basis", "版本已前进", status, body)
	absent(t, cluster, "stale")

	// 4. The same name now names another object.
	replaced := copyOf(basis)
	replaced["uid"] = "another-object"
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("replaced", replaced), nil)
	refused(t, "create with a replaced object", "已不存在，或同名对象已是另一个对象", status, body)
	absent(t, cluster, "replaced")

	// 5. A direct create bypassing the control plane is refused by the running
	// kernel's admission; the status is the kernel's, not the control plane's
	// 409, and it names the failed precondition.
	direct := cluster.ExtensionResource(entryGroup, entryVersion, entryPlural, entryNamespace)
	_, err = direct.Create(ctx, &unstructured.Unstructured{Object: entry("direct-no-basis", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	})}, metav1.CreateOptions{})
	if err == nil {
		t.Fatal("a direct write introducing a reference without a basis was stored")
	}
	if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
		t.Fatalf("a direct reference refusal was reported as a control-plane code: %v", err)
	}
	if !strings.Contains(err.Error(), "没有给出被引用对象的标识与读取版本") {
		t.Fatalf("the direct refusal does not name the missing basis: %v", err)
	}
	if _, failure := direct.Get(ctx, "direct-no-basis", metav1.GetOptions{}); !apierrors.IsNotFound(failure) {
		t.Fatalf("the refused direct write left an object behind: %v", failure)
	}

	// 6. The same shape at an undeclared path is not a reference and is not
	// refused.
	undeclared := entry("undeclared", nil)
	undeclared["spec"] = map[string]any{"sameShape": map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	}}
	if _, err := direct.Create(ctx, &unstructured.Unstructured{Object: undeclared}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("an undeclared same-shaped path was refused: %v", err)
	}

	// 6b. Only the referrer's own version is not the referenced object's basis:
	// the reference names the application but states the entry's own identity
	// (C-97).
	own := copyOf(basis)
	own["uid"] = "entry-uid"
	own["resourceVersion"] = stored.GetResourceVersion()
	status, body = gateway.Call(t, http.MethodPost, entryPath, entry("own-version", own), nil)
	refused(t, "create with the referrer's own version", "已不存在，或同名对象已是另一个对象", status, body)
	absent(t, cluster, "own-version")

	// 6c. The target is replaced under the same name after the basis was read: a
	// real delete and recreate gives the new object another identity, and the
	// direct admission refuses the old basis (C-97).
	cluster.CreateApplication(t, "second-target", definitionRef, harness.Namespace)
	secondBasis := cluster.ReferenceBasis(t, api.Group+"/"+v1beta1.GroupVersion.Version, "Application", harness.Namespace, "second-target")
	second := cluster.Direct(t, api.Group, v1beta1.GroupVersion.Version, "Application", harness.Namespace)
	if err := second.Delete(ctx, "second-target", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete the second target: %v", err)
	}
	cluster.CreateApplication(t, "second-target", definitionRef, harness.Namespace)
	_, err = direct.Create(ctx, &unstructured.Unstructured{Object: entry("direct-replaced", secondBasis)}, metav1.CreateOptions{})
	if err == nil || !strings.Contains(err.Error(), "已不存在，或同名对象已是另一个对象") {
		t.Fatalf("a direct write on a replaced target = %v, want the running kernel's refusal", err)
	}
	if _, failure := direct.Get(ctx, "direct-replaced", metav1.GetOptions{}); !apierrors.IsNotFound(failure) {
		t.Fatalf("the refused direct write left an object behind: %v", failure)
	}

	// 6d. A merge patch bypassing the control plane introduces a reference on an
	// existing entry: the running kernel's admission judges it (C-97).
	if _, err := direct.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": entryGroup + "/" + entryVersion, "kind": entryKind,
		"metadata": map[string]any{"name": "patched", "namespace": entryNamespace,
			"labels": map[string]any{"managed-by": "kosd"}},
		"spec": map[string]any{},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the entry to patch: %v", err)
	}
	stale = copyOf(basis)
	stale["resourceVersion"] = "1"
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"applicationRef": stale}})
	if err != nil {
		t.Fatalf("encode the merge patch: %v", err)
	}
	if _, err := direct.Patch(ctx, "patched", types.MergePatchType, patch, metav1.PatchOptions{}); err == nil {
		t.Fatal("a merge patch introducing a stale reference was stored")
	} else if !strings.Contains(err.Error(), "版本已前进") {
		t.Fatalf("the merge-patch refusal does not name the stale basis: %v", err)
	}
	if object, err := direct.Get(ctx, "patched", metav1.GetOptions{}); err != nil {
		t.Fatalf("read the patched entry: %v", err)
	} else if _, found, _ := unstructured.NestedMap(object.Object, "spec", "applicationRef"); found {
		t.Fatalf("the refused merge patch left a reference: %v", object.Object["spec"])
	}

	// 7. A direct write naming an object that does not carry the KOS attribution
	// is not matched by the gate at all (C-99).
	foreign := entry("foreign", map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version, "kind": "Application",
		"namespace": harness.Namespace, "name": applicationName,
	})
	foreign["metadata"].(map[string]any)["labels"] = map[string]any{"managed-by": "thirdparty"}
	if _, err := direct.Create(ctx, &unstructured.Unstructured{Object: foreign}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("a non-KOS object was judged by the reference gate: %v", err)
	}
}

// copyOf copies one basis map.
func copyOf(source map[string]any) map[string]any {
	copied := make(map[string]any, len(source))
	for key, value := range source {
		copied[key] = value
	}
	return copied
}
