package v1beta1

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// TestRegistration__ServesTheStorageVersion pins the stored version identity
// (C-16): the package declares the kernel group's second version, and the
// builder registers every kernel kind under it.
func TestRegistration__ServesTheStorageVersion(t *testing.T) {
	if Version != "v1beta1" || GroupVersion.Group != "kos.tsic.top" || GroupVersion.Version != Version {
		t.Fatalf("GroupVersion = %s (Version %q), want kos.tsic.top/v1beta1", GroupVersion, Version)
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
	if !scheme.Recognizes(schema.GroupVersionKind{Group: GroupVersion.Group, Version: Version, Kind: "Application"}) {
		t.Fatal("the scheme does not recognize Application in the stored version")
	}
	if len(scheme.AllKnownTypes()) == 0 {
		t.Fatal("the builder registered nothing")
	}
}
