package extension

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// InstalledComponent is one managed system component read from the cluster
// together with the declaration its digest-verified package carries (C-17,
// KOSD-C-103). The installation identity reads this view to decide which user
// writes it may authorize and which dedicated grants it must keep.
type InstalledComponent struct {
	// Name is the component object's name.
	Name string
	// UID is the component object's identity; a reinstall creates a new one.
	UID string
	// Phase is the stored install phase (C-28).
	Phase string
	// Deleting tells that the component's deletion has begun.
	Deleting bool
	// Digest is the verified package digest.
	Digest string
	// Loaded is the declaration the package carries.
	Loaded Loaded
}

// Active reports whether the component may serve and authorize writes: a
// component whose deletion began or whose contributions are not active serves
// nothing (C-28, KOSD-C-103).
func (c InstalledComponent) Active() bool {
	return !c.Deleting && phaseContributing(c.Phase)
}

// Class returns the declared class the component serves.
func (c InstalledComponent) Class(group, kind string) (ObjectClass, bool) {
	for _, class := range c.Loaded.Contributions.ObjectClasses {
		if class.Group == group && class.Kind == kind {
			return class, true
		}
	}
	return ObjectClass{}, false
}

// ObjectWriters returns the declared writer roles of one class. ok is false
// when the declaration omits the set, which leaves the class to C-59's default
// (the global Owner); ok with no roles is the explicit empty set, which no
// session role may write (KOSD-C-18, KOSD-C-59).
func (c InstalledComponent) ObjectWriters(group, kind string) ([]write.Role, bool) {
	for _, permission := range c.Loaded.Permissions {
		if permission.ObjectWriters == nil {
			continue
		}
		if permission.Contribution != kind && permission.Contribution != group+"/"+kind {
			continue
		}
		writers := make([]write.Role, len(permission.ObjectWriters))
		copy(writers, permission.ObjectWriters)
		return writers, true
	}
	return nil, false
}

// Writable reports whether any session role may write the class. A declared
// empty set is not writable by anyone; an absent set is writable by the global
// Owner; a declared set is writable by the roles it lists (KOSD-C-59).
func (c InstalledComponent) Writable(group, kind string) bool {
	writers, declared := c.ObjectWriters(group, kind)
	if !declared {
		return true
	}
	return len(writers) > 0
}

// AllowsWrite judges one session role against the class's declaration.
func (c InstalledComponent) AllowsWrite(group, kind string, role write.Role) bool {
	writers, declared := c.ObjectWriters(group, kind)
	if !declared {
		return role == write.RoleOwner
	}
	for _, writer := range writers {
		if writer == role {
			return true
		}
	}
	return false
}

// InstalledComponents reads every managed component and the declaration its
// digest-verified package carries. A component whose package cannot be read is
// left out: it authorizes no user write (KOSD-C-102, KOSD-C-103).
func InstalledComponents(ctx context.Context, client dynamic.Interface, artifacts ArtifactSource) ([]InstalledComponent, error) {
	if client == nil || artifacts == nil {
		return nil, nil
	}
	plural, known := api.ResourceName("SystemComponent")
	if !known {
		return nil, fmt.Errorf("no resource name for SystemComponent")
	}
	list, err := client.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: plural,
	}).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list system components: %w", err)
	}
	components := make([]InstalledComponent, 0, len(list.Items))
	for index := range list.Items {
		object := &list.Items[index]
		attribution, err := markers.AttributionOf(object.GetLabels())
		if err != nil || attribution != markers.AttributionManaged {
			continue
		}
		declaration, digest, readable := verifiedDeclaration(ctx, object, artifacts)
		if !readable {
			continue
		}
		phase, _, err := unstructured.NestedString(object.Object, "status", "phase")
		if err != nil {
			continue
		}
		components = append(components, InstalledComponent{
			Name:     object.GetName(),
			UID:      string(object.GetUID()),
			Phase:    phase,
			Deleting: object.GetDeletionTimestamp() != nil,
			Digest:   digest,
			Loaded:   declaration,
		})
	}
	return components, nil
}

// verifiedDeclaration reads one component's digest-verified package declaration.
func verifiedDeclaration(ctx context.Context, object *unstructured.Unstructured, artifacts ArtifactSource) (Loaded, string, bool) {
	reference, _, err := unstructured.NestedString(object.Object, "spec", "package", "reference")
	if err != nil || reference == "" {
		return Loaded{}, "", false
	}
	digest, _, err := unstructured.NestedString(object.Object, "spec", "package", "digest")
	if err != nil {
		return Loaded{}, "", false
	}
	content, err := artifacts.Fetch(ctx, reference)
	if err != nil {
		return Loaded{}, "", false
	}
	artifact, err := (Package{Reference: reference, Digest: digest, Content: content}).Verify()
	if err != nil {
		return Loaded{}, "", false
	}
	loaded, err := artifact.Declaration.Load()
	if err != nil {
		return Loaded{}, "", false
	}
	return loaded, artifact.Digest, true
}
