package extension

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

const nonDefaultInstallationNamespace = "ops-system"

// installationCluster builds the fake cluster an installation pass writes to
// without seeding an installation epoch, so the pass has to record the boundary
// itself before history is provable.
func installationCluster(t *testing.T, objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), gateListKinds(), objects...)
	installComponentApplyReactor(client)
	installProviderCreateReactor(client)
	configMapApplyReactor(client)
	return client
}

// installationEpochFixture seeds the epoch record for a case whose release
// reads already-recorded history.
func installationEpochFixture(namespace string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      installationEpochName,
			"namespace": namespace,
		},
		"data": map[string]any{installationEpochKey: "2026-01-01T00:00:00Z"},
	}}
}

// installationWriter is the admitted status writer of an installation in one
// namespace: its own records classify as the system class only there.
func installationWriter(client *dynamicfake.FakeDynamicClient, namespace string) *write.Writer {
	return &write.Writer{
		Dynamic:   client,
		Resources: gateResources(),
		Scope:     write.Scope{SystemNamespace: namespace},
	}
}

// installationInventory seeds one component's contribution inventory in the
// installation namespace.
func installationInventory(t *testing.T, namespace string, uid types.UID, registered Registered) *unstructured.Unstructured {
	t.Helper()
	registered.Served = true
	registered.ServedKnown = true
	registered.EdgesRecorded = true
	encoded, err := json.Marshal(registered)
	if err != nil {
		t.Fatalf("encode the installation inventory: %v", err)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ContributionName(uid),
			"namespace": namespace,
			"labels": map[string]any{
				ContributionLabel: string(uid),
				markers.ManagedBy: write.ManagedByValue,
			},
		},
		"data": map[string]any{ContributionKey: string(encoded)},
	}}
}

// installationReleaseRecord seeds one component's accepted release action in
// the installation namespace.
func installationReleaseRecord(namespace string, uid types.UID) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      write.ComponentReleaseRecord(uid),
			"namespace": namespace,
			"labels": map[string]any{
				write.ActionRecordLabel: write.ComponentReleaseAction,
				write.ActionOwnerLabel:  string(uid),
				markers.ManagedBy:       write.ManagedByValue,
			},
		},
		"data": map[string]any{write.ComponentReleaseDataKey: "widgets"},
	}}
}

// TestInstall__keepsInstallationRecordsInTheInstallationNamespace covers
// KOSD-C-116 and KOSD-C-115 for the default and a non-default installation
// namespace: the contribution inventory and the installation epoch land in the
// installation's own namespace, and a non-default installation writes none of
// them into kos-system.
func TestInstall__keepsInstallationRecordsInTheInstallationNamespace(t *testing.T) {
	t.Parallel()

	for _, namespace := range []string{api.SystemNamespace, nonDefaultInstallationNamespace} {
		t.Run(namespace, func(t *testing.T) {
			t.Parallel()

			const uid = types.UID("uid-widgets")
			artifacts := MemoryArtifacts{}
			digest := classPackage(t, artifacts, "test://widgets", "example.widgets", gateBaseGroup, "Widget")
			client := installationCluster(t,
				gateComponent("widgets", string(uid), "test://widgets", digest, false),
			)
			installer := &Installer{
				Dynamic:   client,
				Namespace: namespace,
				Resources: gateResources(),
				Artifacts: artifacts,
				Status:    installationWriter(client, namespace),
			}
			installation, err := installer.Install(context.Background())
			if err != nil {
				t.Fatalf("install pass: %v", err)
			}
			if !installation.Registry().IsServing(gateBaseGroup, "Widget") {
				t.Fatal("the installed component's class is not served")
			}

			registered, found, err := readRegistered(context.Background(), client, namespace, uid)
			if err != nil || !found {
				t.Fatalf("read the inventory in %s: found %v err %v", namespace, found, err)
			}
			if !registered.Served || registered.Identifier != "example.widgets" {
				t.Fatalf("inventory in %s = %+v, want the served installation facts", namespace, registered)
			}
			epoch, err := client.Resource(configMapResource).Namespace(namespace).
				Get(context.Background(), installationEpochName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read the installation epoch written by Install in %s: %v", namespace, err)
			}
			epochValue, found, err := unstructured.NestedString(epoch.Object, "data", installationEpochKey)
			if err != nil || !found || epochValue == "" {
				t.Fatalf("installation epoch in %s = %q (found %v, err %v), want the boundary Install recorded", namespace, epochValue, found, err)
			}
			if _, err := time.Parse(time.RFC3339, epochValue); err != nil {
				t.Fatalf("installation epoch in %s = %q, want an RFC3339 timestamp: %v", namespace, epochValue, err)
			}

			other := api.SystemNamespace
			if namespace == api.SystemNamespace {
				other = nonDefaultInstallationNamespace
			}
			for _, name := range []string{ContributionName(uid), installationEpochName} {
				if _, err := client.Resource(configMapResource).Namespace(other).
					Get(context.Background(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("%s was written into %s (err %v)", name, other, err)
				}
			}
		})
	}
}

// TestInstall__releasesUnreadableComponentInTheInstallationNamespace covers
// KOSD-C-102 and KOSD-C-116: the release reads the recorded inventory and
// release action from the installation namespace, writes the residual manifest
// there, and clears the inventory and action there without touching kos-system.
func TestInstall__releasesUnreadableComponentInTheInstallationNamespace(t *testing.T) {
	t.Parallel()

	const uid = types.UID("uid-widgets")
	namespace := nonDefaultInstallationNamespace
	artifacts := MemoryArtifacts{}
	registered := Registered{
		Identifier: "example.widgets",
		Contributions: Contributions{ObjectClasses: []ObjectClass{{
			Group: gateBaseGroup, Kind: "Widget", Resource: "widgets",
			Versions: []string{"v1"}, Namespaced: true,
		}}},
	}
	client := installationCluster(t, installationEpochFixture(namespace),
		gateComponent("widgets", string(uid), "test://missing", "", true, ComponentFinalizer),
		installationInventory(t, namespace, uid, registered),
		installationReleaseRecord(namespace, uid),
		retainedObject(gateBaseGroup, "v1", "Widget", "kept-one", true),
	)
	installer := &Installer{
		Dynamic:    client,
		Namespace:  namespace,
		Resources:  gateResources(),
		Artifacts:  artifacts,
		Status:     installationWriter(client, namespace),
		References: &gateReferenceGate{},
		Publish:    func(*Registry) {},
	}
	if _, err := installer.Install(context.Background()); err != nil {
		t.Fatalf("install pass: %v", err)
	}
	if deletionBlocked(t, client, "widgets") {
		t.Fatal("the accepted release did not remove the component finalizer")
	}

	manifest, err := client.Resource(configMapResource).Namespace(namespace).
		Get(context.Background(), ResidualName(uid), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the residual manifest in %s: %v", namespace, err)
	}
	encoded, _, _ := unstructured.NestedString(manifest.Object, "data", ResidualKey)
	residuals, err := DecodeResiduals(encoded)
	if err != nil {
		t.Fatalf("decode the residual manifest: %v", err)
	}
	if len(residuals) != 1 || residuals[0].Object.Name != "kept-one" || residuals[0].Disposition != ResidualRetained {
		t.Fatalf("residuals = %+v, want the object retained from the recorded inventory", residuals)
	}
	if _, found, err := readRegistered(context.Background(), client, namespace, uid); err != nil || found {
		t.Fatalf("inventory in %s survived the release: found %v err %v", namespace, found, err)
	}
	if _, err := client.Resource(configMapResource).Namespace(namespace).
		Get(context.Background(), write.ComponentReleaseRecord(uid), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the release record in %s survived the release (err %v)", namespace, err)
	}
	for _, name := range []string{ResidualName(uid), ContributionName(uid), write.ComponentReleaseRecord(uid)} {
		if _, err := client.Resource(configMapResource).Namespace(api.SystemNamespace).
			Get(context.Background(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("%s was written into %s (err %v)", name, api.SystemNamespace, err)
		}
	}
}
