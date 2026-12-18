// Package reference holds the ordering rule of C-97: a write that introduces a
// declarative reference states the referenced object it read (identity and
// version), and the reference exists only while that basis still holds. The
// cluster admits the write through the admission configuration this package
// renders; the control plane judges the same basis before it submits, which
// covers the configuration being absent, disabled or configured to allow a
// failed call.
package reference

import (
	"errors"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Field names of the reference value. They are wire format: a writer declares
// the basis with these keys, and the admission webhook reads them.
const (
	// FieldGroup names the referenced object's API group. A value that carries
	// apiVersion instead is read for its group part.
	FieldGroup = "group"
	// FieldAPIVersion names the referenced object's group and version.
	FieldAPIVersion = "apiVersion"
	// FieldKind names the referenced object's kind.
	FieldKind = "kind"
	// FieldNamespace names the referenced object's namespace; omitted means the
	// referring object's namespace.
	FieldNamespace = "namespace"
	// FieldName names the referenced object.
	FieldName = "name"
	// FieldUID is the referenced object's identity at the time it was read.
	FieldUID = "uid"
	// FieldVersion is the referenced object's version at the time it was read.
	FieldVersion = "resourceVersion"
)

// Reference is one declaration entry: the field path inside an object class
// that carries references to another class.
type Reference struct {
	// Path is the dotted spec path the references live at.
	Path string
	// Group and Kind name the referenced object class.
	Group string
	Kind  string
	// MatchTargetUID enables UID matching for this path (KOSD-C-98).
	MatchTargetUID bool
}

// Basis is what a write says it read about the object it references.
type Basis struct {
	// UID is the referenced object's identity.
	UID string
	// Version is the referenced object's version.
	Version string
}

// Target is one reference value: the object named and the basis it was read
// with.
type Target struct {
	Group     string
	Kind      string
	Namespace string
	Name      string
	Basis     Basis
	// MatchTargetUID is the declaration's matching rule for this value: a
	// complete reference is matched by UID, and one without a UID stays on the
	// name key (KOSD-C-98).
	MatchTargetUID bool
}

// Key names the referenced object without its basis, so a retained reference is
// recognized as the same edge.
func (t Target) Key() string {
	return t.Group + "/" + t.Kind + "/" + t.Namespace + "/" + t.Name
}

// EdgeKey names the reference edge for introduction and retention. A path that
// opted into UID matching treats a complete reference to another UID as a new
// edge; a reference without a UID keeps the name key (KOSD-C-98).
func (t Target) EdgeKey() string {
	if t.MatchTargetUID && t.Basis.UID != "" {
		return t.Key() + "|" + t.Basis.UID
	}
	return t.Key()
}

// Judgement failures. The caller maps them to its own error surface: the
// control plane answers 409 with reference_refused, the admission webhook denies
// the request.
var (
	// ErrNoBasis reports a reference introduced without the identity and version
	// it was read with.
	ErrNoBasis = errors.New("reference carries no basis")
	// ErrReplaced reports a basis that names an object which is gone or is now a
	// different object under the same name.
	ErrReplaced = errors.New("referenced object is gone or replaced")
	// ErrStale reports a basis whose version the referenced object has moved past.
	ErrStale = errors.New("referenced object moved past the basis")
	// ErrRemoving reports a referenced object whose removal already started.
	ErrRemoving = errors.New("referenced object started deleting")
)

// Judge reports whether a basis still holds for the object as the cluster holds
// it now. live is the referenced object; nil means it is gone.
//
// The order is the contract's: a missing basis is reported before the object is
// read, an object that is gone or carries another identity before a version that
// moved, and a started removal last.
func Judge(target Target, live *unstructured.Unstructured) error {
	if target.Basis.UID == "" || target.Basis.Version == "" {
		return ErrNoBasis
	}
	if live == nil || string(live.GetUID()) != target.Basis.UID {
		return ErrReplaced
	}
	if live.GetResourceVersion() != target.Basis.Version {
		return ErrStale
	}
	if live.GetDeletionTimestamp() != nil {
		return ErrRemoving
	}
	return nil
}

// Decode reads the targets one reference value names: a single reference object
// or a list of them. Anything else is not a reference and contributes no edge.
func Decode(value any) []Target {
	switch typed := value.(type) {
	case map[string]any:
		if target, ok := decodeOne(typed); ok {
			return []Target{target}
		}
	case []any:
		targets := make([]Target, 0, len(typed))
		for _, item := range typed {
			targets = append(targets, Decode(item)...)
		}
		return targets
	}
	return nil
}

// At reads the targets an object carries at its declared reference paths. A
// path that resolves to no field, or to a value that is not a reference, and a
// value that names a class other than the one declared contribute nothing: only
// declared reference values participate (C-98).
func At(object *unstructured.Unstructured, declared []Reference) []Target {
	if object == nil {
		return nil
	}
	targets := make([]Target, 0, len(declared))
	for _, declaration := range declared {
		value, found, err := unstructured.NestedFieldNoCopy(object.Object, strings.Split(declaration.Path, ".")...)
		if err != nil || !found {
			continue
		}
		for _, target := range Decode(value) {
			if declaration.Group != "" || declaration.Kind != "" {
				if target.Group != declaration.Group || target.Kind != declaration.Kind {
					continue
				}
			}
			if target.Namespace == "" {
				target.Namespace = object.GetNamespace()
			}
			target.MatchTargetUID = declaration.MatchTargetUID
			targets = append(targets, target)
		}
	}
	return targets
}

func Introduced(desired, stored *unstructured.Unstructured, declared []Reference) []Target {
	known := make(map[string]bool)
	for _, target := range At(stored, declared) {
		known[target.EdgeKey()] = true
	}
	introduced := make([]Target, 0)
	for _, target := range At(desired, declared) {
		if known[target.EdgeKey()] {
			continue
		}
		introduced = append(introduced, target)
	}
	return introduced
}

// decodeOne reads one reference value. A value without a kind or a name is not a
// reference.
func decodeOne(value map[string]any) (Target, bool) {
	target := Target{}
	target.Kind, _ = value[FieldKind].(string)
	target.Name, _ = value[FieldName].(string)
	if target.Kind == "" || target.Name == "" {
		return Target{}, false
	}
	target.Group, _ = value[FieldGroup].(string)
	if target.Group == "" {
		if apiVersion, ok := value[FieldAPIVersion].(string); ok {
			if prefix, _, found := strings.Cut(apiVersion, "/"); found {
				target.Group = prefix
			}
		}
	}
	target.Namespace, _ = value[FieldNamespace].(string)
	target.Basis.UID, _ = value[FieldUID].(string)
	target.Basis.Version, _ = value[FieldVersion].(string)
	return target, true
}
