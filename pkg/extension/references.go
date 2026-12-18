package extension

import (
	"context"
	"fmt"
	"sort"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// ReferenceGate reports the extension objects that declare a reference to one
// kernel object (C-19). The volume reconciler asks it before releasing a
// deleting volume; a nil registry reports nothing.
type ReferenceGate struct {
	Dynamic  dynamic.Interface
	Registry *Registry
}

// Referrers implements the reference gate.
func (g ReferenceGate) Referrers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	if g.Dynamic == nil || g.Registry == nil {
		return nil, nil
	}
	return Referrers(ctx, g.Dynamic, g.Registry, target)
}

// Referrers lists every served extension object whose declared reference paths
// name target (C-19). The kernel follows only the paths a class declares.
func Referrers(ctx context.Context, client dynamic.Interface, registry *Registry, target write.Ref) ([]v1beta1.ObjectRef, error) {
	if client == nil || registry == nil {
		return nil, nil
	}
	var referrers []v1beta1.ObjectRef
	for _, class := range registry.ObjectClasses() {
		if len(class.References) == 0 {
			continue
		}
		objects, err := listClassObjects(ctx, client, class)
		if err != nil {
			return nil, err
		}
		for _, object := range objects {
			if !referencesTarget(object, class.References, target) {
				continue
			}
			referrers = append(referrers, objectRefOf(object, class))
		}
	}
	sort.SliceStable(referrers, func(left, right int) bool {
		return objectRefKey(referrers[left]) < objectRefKey(referrers[right])
	})
	return referrers, nil
}

// referencesTarget reports whether one object names target at any declared
// path. Only values at declared paths, naming the declared class, count (C-98).
func referencesTarget(object *unstructured.Unstructured, declarations []Reference, target write.Ref) bool {
	for _, candidate := range references(object, declarations) {
		if candidate.Group != target.Group || candidate.Kind != target.Kind || candidate.Name != target.Name {
			continue
		}
		if candidate.Namespace != target.Namespace {
			continue
		}
		if candidate.MatchTargetUID && candidate.Basis.UID != "" {
			// A complete reference matches only the UID it recorded. A stored
			// reference without a UID stays on the name key and still blocks a
			// same-name instance (KOSD-C-98).
			if target.UID == "" || candidate.Basis.UID != target.UID {
				continue
			}
		}
		return true
	}
	return false
}

// references reads the reference values one object carries at its declared
// paths, with the referring object's namespace applied to a value that omits it.
func references(object *unstructured.Unstructured, declarations []Reference) []reference.Target {
	declared := make([]reference.Reference, 0, len(declarations))
	for _, declaration := range declarations {
		declared = append(declared, reference.Reference{
			Path: declaration.Path, Group: declaration.Group, Kind: declaration.Kind,
			MatchTargetUID: declaration.MatchTargetUID,
		})
	}
	return reference.At(object, declared)
}

// objectRefOf renders one extension object as a status reference.
func objectRefOf(object *unstructured.Unstructured, class ObjectClass) v1beta1.ObjectRef {
	version := ""
	if len(class.Versions) > 0 {
		version = class.Versions[0]
	}
	return v1beta1.ObjectRef{
		Group:     class.Group,
		Version:   version,
		Kind:      class.Kind,
		Namespace: object.GetNamespace(),
		Name:      object.GetName(),
	}
}

// objectRefKey is the stable sort key of a reference.
func objectRefKey(ref v1beta1.ObjectRef) string {
	return ref.Group + "/" + ref.Kind + "/" + ref.Namespace + "/" + ref.Name
}

// listClassObjects lists every instance of one declared class across
// namespaces.
func listClassObjects(ctx context.Context, client dynamic.Interface, class ObjectClass) ([]*unstructured.Unstructured, error) {
	version := ""
	if len(class.Versions) > 0 {
		version = class.Versions[0]
	}
	resource := client.Resource(schema.GroupVersionResource{
		Group: class.Group, Version: version, Resource: class.Resource,
	})
	var (
		list *unstructured.UnstructuredList
		err  error
	)
	if class.Namespaced {
		list, err = resource.Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	} else {
		list, err = resource.List(ctx, metav1.ListOptions{})
	}
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list %s/%s: %w", class.Group, class.Kind, err)
	}
	objects := make([]*unstructured.Unstructured, 0, len(list.Items))
	for index := range list.Items {
		objects = append(objects, &list.Items[index])
	}
	return objects, nil
}
