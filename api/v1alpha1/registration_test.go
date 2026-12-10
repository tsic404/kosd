package v1alpha1

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// TestRegistration__ServesTheKernelGroupVersion pins the version identity the
// package declares: the group name is the kernel group, every kernel kind
// resolves to a Go type in this package, and the builder registers under the
// same version (C-16).
func TestRegistration__ServesTheKernelGroupVersion(t *testing.T) {
	if GroupVersion.Group != "kos.tsic.top" || GroupVersion.Version != "v1alpha1" {
		t.Fatalf("GroupVersion = %s, want kos.tsic.top/v1alpha1", GroupVersion)
	}
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	for gvk := range scheme.AllKnownTypes() {
		if gvk.GroupVersion() != GroupVersion {
			continue
		}
		if _, err := scheme.New(gvk); err != nil {
			t.Fatalf("registered %s but cannot create it: %v", gvk, err)
		}
	}
	if !scheme.Recognizes(GroupVersion.WithKind("Application")) {
		t.Fatal("the scheme does not recognize Application in the served version")
	}
	if !scheme.Recognizes(schema.GroupVersionKind{Group: GroupVersion.Group, Version: GroupVersion.Version, Kind: "VolumeMigration"}) {
		t.Fatal("the scheme does not recognize VolumeMigration in the served version")
	}
}
