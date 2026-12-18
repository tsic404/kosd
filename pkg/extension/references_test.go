package extension

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/write"
)

// TestReferencesTargetFollowsDeclaredPaths checks C-19's reference reading: only
// declared paths count, a single reference and a list both resolve, an omitted
// namespace names the referring object's namespace, and another object is left
// alone.
func TestReferencesTargetFollowsDeclaredPaths(t *testing.T) {
	volume := write.Ref{
		Group: "kos.tsic.top", Version: "v1beta1", Kind: "Volume",
		Namespace: "vms", Name: "data",
	}
	paths := []Reference{
		{Path: "spec.volumeRef", Group: "kos.tsic.top", Kind: "Volume"},
		{Path: "spec.attachments", Group: "kos.tsic.top", Kind: "Volume"},
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "vm-one", "namespace": "vms"},
		"spec": map[string]any{
			"volumeRef": map[string]any{
				"apiVersion": "kos.tsic.top/v1beta1", "kind": "Volume", "name": "data",
			},
			"attachments": []any{
				map[string]any{"apiVersion": "kos.tsic.top/v1beta1", "kind": "Volume", "namespace": "other", "name": "data"},
			},
			"unrelated": map[string]any{"kind": "Volume", "name": "data"},
		},
	}}
	if !referencesTarget(object, paths, volume) {
		t.Fatal("a reference at a declared path was not resolved")
	}
	if referencesTarget(object, []Reference{{Path: "spec.unrelated", Group: "kos.tsic.top", Kind: "Volume"}}, volume) {
		t.Fatal("an undeclared path produced a reference")
	}
	if referencesTarget(object, paths, write.Ref{
		Group: "kos.tsic.top", Version: "v1beta1", Kind: "Volume", Namespace: "vms", Name: "other",
	}) {
		t.Fatal("a reference to another object matched")
	}

	// An omitted namespace is the referring object's namespace.
	if referencesTarget(object, paths, write.Ref{
		Group: "kos.tsic.top", Version: "v1beta1", Kind: "Volume", Namespace: "default", Name: "data",
	}) {
		t.Fatal("the default namespace matched a reference in another namespace")
	}
	// A value naming a class other than the declared one is not a reference
	// (C-98).
	if referencesTarget(object, []Reference{{Path: "spec.volumeRef", Group: "kos.tsic.top", Kind: "Image"}}, volume) {
		t.Fatal("a value naming another class produced a reference")
	}
}

// TestRetentionForMatchesAClass checks C-29's declaration lookup: the class key,
// kind and resource all match, an undeclared class is not kept, and the
// class-wide entry covers every class.
func TestRetentionForMatchesAClass(t *testing.T) {
	class := ObjectClass{Group: "vm.example.test", Kind: "VirtualMachine", Resource: "virtualmachines"}
	for _, resource := range []string{"vm.example.test/VirtualMachine", "VirtualMachine", "virtualmachines"} {
		keep, external, found := retentionFor([]Retention{{Resource: resource, Keep: true}}, class)
		if !found || !keep || external != "" {
			t.Fatalf("retention %q = keep %v external %q found %v", resource, keep, external, found)
		}
	}
	if keep, _, found := retentionFor(nil, class); found || keep {
		t.Fatal("an undeclared class was kept")
	}
	if keep, external, found := retentionFor([]Retention{{Resource: ClassObjectClasses, ExternalReference: "s3://bucket"}}, class); !found || keep || external != "s3://bucket" {
		t.Fatalf("class-wide external entry = keep %v external %q found %v", keep, external, found)
	}
}

// TestReferencesTarget__matches_the_recorded_uid_and_keeps_legacy_references_conservative
// pins KOSD-C-98: a complete reference under matchTargetUID blocks only the UID
// it recorded, while a stored reference without a UID keeps the name key and
// still blocks a same-name instance. A version advance does not change the UID
// match because resourceVersion is only the introduction basis.
func TestReferencesTarget__matches_the_recorded_uid_and_keeps_legacy_references_conservative(t *testing.T) {
	declaration := []Reference{{
		Path: "spec.applicationRef", Group: api.Group, Kind: "Application", MatchTargetUID: true,
	}}
	complete := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "entry", "namespace": "apps"},
		"spec": map[string]any{"applicationRef": map[string]any{
			"group": api.Group, "kind": "Application", "namespace": "apps", "name": "shop",
			"uid": "old-uid", "resourceVersion": "7",
		}},
	}}
	target := write.Ref{Group: api.Group, Kind: "Application", Namespace: "apps", Name: "shop", UID: "old-uid"}
	if !referencesTarget(complete, declaration, target) {
		t.Fatal("the complete reference did not block its recorded UID")
	}
	if referencesTarget(complete, declaration, write.Ref{
		Group: api.Group, Kind: "Application", Namespace: "apps", Name: "shop", UID: "new-uid",
	}) {
		t.Fatal("the complete reference blocked a same-name object with another UID")
	}
	if referencesTarget(complete, declaration, write.Ref{
		Group: api.Group, Kind: "Application", Namespace: "apps", Name: "shop",
	}) {
		t.Fatal("a complete reference matched a target whose UID was not supplied")
	}
	// A normal application version advance is not an identity change.
	advanced := complete.DeepCopy()
	advanced.Object["spec"].(map[string]any)["applicationRef"].(map[string]any)["resourceVersion"] = "99"
	if !referencesTarget(advanced, declaration, target) {
		t.Fatal("a version advance released the UID match")
	}

	// An older stored reference has no UID: it cannot be upgraded silently and
	// keeps blocking by the name key, including a same-name new instance.
	legacy := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "entry", "namespace": "apps"},
		"spec": map[string]any{"applicationRef": map[string]any{
			"group": api.Group, "kind": "Application", "namespace": "apps", "name": "shop",
		}},
	}}
	if !referencesTarget(legacy, declaration, write.Ref{
		Group: api.Group, Kind: "Application", Namespace: "apps", Name: "shop", UID: "new-uid",
	}) {
		t.Fatal("a legacy reference without a UID stopped blocking the name key")
	}
}
