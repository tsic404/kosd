package extension

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// The installation writes the object definitions of the classes its components
// declare (ADR-046). A definition carries the installation's ownership marker
// so the controller only updates or withdraws what it created; a definition
// another source wrote is reused only when its shape already matches the
// declaration, and is otherwise reported as a conflict instead of overwritten
// (KOSD-C-19).
const (
	// DefinitionOwnerLabel marks a CustomResourceDefinition the installation
	// created for one component. The value is the component name.
	DefinitionOwnerLabel = "kos.tsic.top/extension-definition-owner"
	// definitionsResource is the API resource carrying object definitions.
	definitionsResource = "customresourcedefinitions"
	// definitionsGroup is the group object definitions live in.
	definitionsGroup = "apiextensions.k8s.io"
)

// DefinitionComponent is one installed component the installation judges: the
// object classes its digest-verified package declares and whether the component
// still serves them.
type DefinitionComponent struct {
	// Name is the component object's name, recorded as the definition owner.
	Name string
	// Classes are the object classes the component's package declares.
	Classes []ObjectClass
	// IsWithdrawn tells that the component no longer serves its classes. Its
	// definitions stop serving; the stored objects stay (KOSD-C-19, KOSD-C-29).
	IsWithdrawn bool
	// IsUnreadable tells that the component exists but its package could not be
	// verified. A contributing component's definitions stay exactly as they
	// are; an explicit withdrawal still takes precedence (KOSD-C-102,
	// KOSD-C-28).
	IsUnreadable bool
}

// DefinitionConflict is a declared class whose definition the installation
// refused to take over: the existing definition is not the installation's and
// its shape differs from the declaration (ADR-046).
type DefinitionConflict struct {
	// Component is the declaring component.
	Component string
	// Definition is the definition's name.
	Definition string
	// Message states why the definition was left alone.
	Message string
}

// DefinitionResult is one definition pass: the API groups whose declared class
// is served by an established definition the installation created, updated or
// confirmed, and the definitions it left alone.
type DefinitionResult struct {
	// ServedGroups are the groups of the declared classes whose definition is
	// served in the cluster. Sorted and deduplicated.
	ServedGroups []string
	// Conflicts are the definitions the installation did not overwrite.
	Conflicts []DefinitionConflict
}

// desiredDefinition is one definition the installed classes ask for.
type desiredDefinition struct {
	class     ObjectClass
	component string
}

// definitionsResourceClient returns the client of the object definitions.
func definitionsResourceClient(client dynamic.Interface) dynamic.ResourceInterface {
	return client.Resource(schema.GroupVersionResource{
		Group: definitionsGroup, Version: "v1", Resource: definitionsResource,
	})
}

// definitionName is the API name a definition of one class carries.
func definitionName(class ObjectClass) string {
	return class.Resource + "." + class.Group
}

// ApplyObjectDefinitions creates or updates the definitions the installed
// components declare, and withdraws the definitions of classes their component
// no longer serves (ADR-046, KOSD-C-19, KOSD-C-29).
//
// A definition that already exists is the installation's to rewrite only when
// it carries DefinitionOwnerLabel. Another source's definition is reused when
// its served shape matches the declaration and reported as a conflict when it
// does not; either way it is never overwritten.
func ApplyObjectDefinitions(ctx context.Context, client dynamic.Interface, components []DefinitionComponent) (DefinitionResult, error) {
	if client == nil {
		return DefinitionResult{}, nil
	}
	resource := definitionsResourceClient(client)
	list, err := resource.List(ctx, metav1.ListOptions{})
	if err != nil {
		return DefinitionResult{}, fmt.Errorf("list object definitions: %w", err)
	}
	existing := make(map[string]*unstructured.Unstructured, len(list.Items))
	for index := range list.Items {
		item := &list.Items[index]
		existing[item.GetName()] = item.DeepCopy()
	}

	desired := desiredDefinitions(components)
	result := DefinitionResult{}
	confirmed := make(map[string]bool, len(desired))
	for _, name := range sortedDefinitionNames(desired) {
		want := desired[name]
		current := existing[name]
		if current == nil {
			definition := newDefinition(name, want)
			if _, err := resource.Create(ctx, definition, metav1.CreateOptions{FieldManager: InstallerServiceAccount}); err != nil {
				return result, fmt.Errorf("create object definition %s: %w", name, err)
			}
			confirmed[name] = true
			continue
		}
		if !definitionOwned(current) {
			if definitionServes(current, want.class) {
				// Another source already serves the declaration. The class is
				// served and nothing is written: the installation only confirms
				// the definition it did not create (ADR-046).
				confirmed[name] = true
				continue
			}
			result.Conflicts = append(result.Conflicts, DefinitionConflict{
				Component:  want.component,
				Definition: name,
				Message:    definitionConflictMessage(current, want.class),
			})
			continue
		}
		if !definitionShapeMatches(current, want.class) {
			// A definition the installation wrote cannot change its group,
			// kind, plural or scope. The declaration conflicts with it, so the
			// component is reported instead of the stored objects being
			// rewritten under another shape.
			result.Conflicts = append(result.Conflicts, DefinitionConflict{
				Component:  want.component,
				Definition: name,
				Message:    definitionConflictMessage(current, want.class),
			})
			continue
		}
		updated, changed := mergeDefinition(current, want)
		if !changed {
			confirmed[name] = true
			continue
		}
		if _, err := resource.Update(ctx, updated, metav1.UpdateOptions{FieldManager: InstallerServiceAccount}); err != nil {
			return result, fmt.Errorf("update object definition %s: %w", name, err)
		}
		confirmed[name] = true
	}

	owners := make(map[string]DefinitionComponent, len(components))
	for _, component := range components {
		owners[component.Name] = component
	}
	for _, name := range sortedExistingNames(existing) {
		if _, wanted := desired[name]; wanted {
			continue
		}
		current := existing[name]
		if !definitionOwned(current) || !definitionHasServedVersion(current) {
			continue
		}
		// An unreadable declaration keeps a contributing component's
		// definitions served, so they stay untouched until the declaration is
		// readable again. An explicit withdrawn phase takes precedence
		// (KOSD-C-102, KOSD-C-28).
		if owner, found := owners[current.GetLabels()[DefinitionOwnerLabel]]; found && owner.IsUnreadable && !owner.IsWithdrawn {
			continue
		}
		// A definition the installation wrote for a component that no longer
		// serves it stops serving. Its stored objects are kept, and the
		// uninstall's retention manifest names them (KOSD-C-19, KOSD-C-29).
		if err := withdrawDefinition(ctx, resource, current); err != nil {
			return result, fmt.Errorf("withdraw object definition %s: %w", name, err)
		}
	}

	// Read the definitions back so a just-created one reports the API server's
	// Established condition instead of this pass assuming it.
	settled, err := resource.List(ctx, metav1.ListOptions{})
	if err != nil {
		return result, fmt.Errorf("list object definitions: %w", err)
	}
	served := map[string]bool{}
	for index := range settled.Items {
		item := &settled.Items[index]
		if want, found := desired[item.GetName()]; found {
			if confirmed[item.GetName()] && definitionServes(item, want.class) {
				served[want.class.Group] = true
			}
			continue
		}
		// A definition the installation wrote earlier keeps its group readable
		// even when this pass cannot read the declaring package (KOSD-C-102).
		if !definitionOwned(item) || !definitionHasServedVersion(item) || !definitionEstablished(item) {
			continue
		}
		if group, found, err := unstructured.NestedString(item.Object, "spec", "group"); err == nil && found {
			served[group] = true
		}
	}
	result.ServedGroups = make([]string, 0, len(served))
	for group := range served {
		result.ServedGroups = append(result.ServedGroups, group)
	}
	sort.Strings(result.ServedGroups)
	return result, nil
}

// desiredDefinitions indexes the definitions the live components ask for. A
// class two components declare stays with the first one by name, so the owner
// label does not depend on the component list's order.
func desiredDefinitions(components []DefinitionComponent) map[string]desiredDefinition {
	ordered := append([]DefinitionComponent(nil), components...)
	sort.SliceStable(ordered, func(left, right int) bool { return ordered[left].Name < ordered[right].Name })
	desired := map[string]desiredDefinition{}
	for _, component := range ordered {
		if component.IsWithdrawn || component.Name == "" {
			continue
		}
		for _, class := range component.Classes {
			if class.Resource == "" || class.Group == "" || class.Kind == "" {
				continue
			}
			name := definitionName(class)
			if _, taken := desired[name]; taken {
				continue
			}
			desired[name] = desiredDefinition{class: class, component: component.Name}
		}
	}
	return desired
}

// sortedDefinitionNames orders the desired definitions by name.
func sortedDefinitionNames(desired map[string]desiredDefinition) []string {
	names := make([]string, 0, len(desired))
	for name := range desired {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// sortedExistingNames orders the cluster's definitions by name.
func sortedExistingNames(existing map[string]*unstructured.Unstructured) []string {
	names := make([]string, 0, len(existing))
	for name := range existing {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// definitionOwned reports whether the installation created one definition.
func definitionOwned(definition *unstructured.Unstructured) bool {
	return definition.GetLabels()[DefinitionOwnerLabel] != ""
}

// definitionScope renders the declaration's scope as the definition's.
func definitionScope(class ObjectClass) string {
	if class.Namespaced {
		return "Namespaced"
	}
	return "Cluster"
}

// newDefinition renders the definition of one declared class.
func newDefinition(name string, want desiredDefinition) *unstructured.Unstructured {
	versions := make([]any, 0, len(want.class.Versions))
	for index, version := range want.class.Versions {
		versions = append(versions, definitionVersion(version, index == 0))
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": definitionsGroup + "/v1",
		"kind":       "CustomResourceDefinition",
		"metadata": map[string]any{
			"name": name,
			"labels": map[string]any{
				markers.ManagedBy:    write.ManagedByValue,
				DefinitionOwnerLabel: want.component,
			},
		},
		"spec": map[string]any{
			"group":    want.class.Group,
			"scope":    definitionScope(want.class),
			"names":    definitionNames(want.class),
			"versions": versions,
		},
	}}
}

// definitionVersion renders one served version. The declaration carries no
// structural schema, so the definition preserves the fields the extension
// controller writes (KOSD-C-16, KOSD-C-19).
func definitionVersion(name string, isStorage bool) map[string]any {
	return map[string]any{
		"name":    name,
		"served":  true,
		"storage": isStorage,
		"schema": map[string]any{"openAPIV3Schema": map[string]any{
			"type":                                 "object",
			"x-kubernetes-preserve-unknown-fields": true,
		}},
		// Controllers are authorized to write this subresource only when the
		// definition serves it (KOSD-C-107).
		"subresources": map[string]any{"status": map[string]any{}},
	}
}

// definitionNames renders the names one class contributes.
func definitionNames(class ObjectClass) map[string]any {
	return map[string]any{
		"plural":   class.Resource,
		"singular": strings.ToLower(class.Kind),
		"kind":     class.Kind,
		"listKind": class.Kind + "List",
	}
}

// definitionConflictMessage states why an existing definition cannot serve the
// declaration without being overwritten.
func definitionConflictMessage(current *unstructured.Unstructured, class ObjectClass) string {
	if !definitionShapeMatches(current, class) {
		return fmt.Sprintf("对象定义 %s 已由其他来源写入且形状与声明不同，未覆盖", current.GetName())
	}
	return fmt.Sprintf("对象定义 %s 已由其他来源写入且未服务声明的版本，未覆盖", current.GetName())
}

// definitionShapeMatches reports whether the definition's immutable shape
// (group, kind, plural, scope) is the declaration's.
func definitionShapeMatches(definition *unstructured.Unstructured, class ObjectClass) bool {
	group, _, _ := unstructured.NestedString(definition.Object, "spec", "group")
	scope, _, _ := unstructured.NestedString(definition.Object, "spec", "scope")
	plural, _, _ := unstructured.NestedString(definition.Object, "spec", "names", "plural")
	kind, _, _ := unstructured.NestedString(definition.Object, "spec", "names", "kind")
	return group == class.Group && scope == definitionScope(class) &&
		plural == class.Resource && kind == class.Kind
}

// definitionServes reports whether the definition serves the declared shape:
// every declared version is served and the API server established the
// definition (KOSD-C-16, KOSD-C-19).
func definitionServes(definition *unstructured.Unstructured, class ObjectClass) bool {
	if !definitionShapeMatches(definition, class) || !definitionHasServedVersion(definition) {
		return false
	}
	versions, _, err := unstructured.NestedSlice(definition.Object, "spec", "versions")
	if err != nil {
		return false
	}
	served := map[string]bool{}
	for _, raw := range versions {
		version, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		name, _ := version["name"].(string)
		isServed, _ := version["served"].(bool)
		served[name] = isServed
	}
	for _, version := range class.Versions {
		if !served[version] {
			return false
		}
	}
	return definitionEstablished(definition)
}

// definitionHasServedVersion reports whether at least one version is served.
func definitionHasServedVersion(definition *unstructured.Unstructured) bool {
	versions, _, err := unstructured.NestedSlice(definition.Object, "spec", "versions")
	if err != nil {
		return false
	}
	for _, raw := range versions {
		version, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if served, ok := version["served"].(bool); ok && served {
			return true
		}
	}
	return false
}

// definitionEstablished reports whether the API server established the
// definition. A definition that exists but is not established serves nothing.
func definitionEstablished(definition *unstructured.Unstructured) bool {
	conditions, _, err := unstructured.NestedSlice(definition.Object, "status", "conditions")
	if err != nil {
		return false
	}
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if condition["type"] == "Established" && condition["status"] == "True" {
			return true
		}
	}
	return false
}

// mergeDefinition folds one declaration into a definition the installation
// wrote. It only adds versions: a version already served stays served even when
// the new declaration stops naming it, because removing it would delete the
// stored objects (KOSD-C-16). changed is false when the stored definition
// already serves the declaration.
func mergeDefinition(current *unstructured.Unstructured, want desiredDefinition) (*unstructured.Unstructured, bool) {
	updated := current.DeepCopy()
	if labels := updated.GetLabels(); labels[DefinitionOwnerLabel] != want.component {
		if labels == nil {
			labels = map[string]string{}
		}
		labels[DefinitionOwnerLabel] = want.component
		labels[markers.ManagedBy] = write.ManagedByValue
		updated.SetLabels(labels)
	}
	spec, _, err := unstructured.NestedMap(updated.Object, "spec")
	if err != nil {
		return current, false
	}
	versions, _, err := unstructured.NestedSlice(spec, "versions")
	if err != nil {
		return current, false
	}
	byName := map[string]int{}
	hasStorage := false
	for index, raw := range versions {
		version, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		name, _ := version["name"].(string)
		byName[name] = index
		if storage, _ := version["storage"].(bool); storage {
			hasStorage = true
		}
	}
	for _, name := range want.class.Versions {
		index, found := byName[name]
		if !found {
			version := definitionVersion(name, !hasStorage && name == want.class.Versions[0])
			if storage, _ := version["storage"].(bool); storage {
				hasStorage = true
			}
			versions = append(versions, version)
			continue
		}
		version := versions[index].(map[string]any)
		if served, _ := version["served"].(bool); !served {
			copied := make(map[string]any, len(version))
			for key, value := range version {
				copied[key] = value
			}
			copied["served"] = true
			versions[index] = copied
		}
	}
	if err := unstructured.SetNestedSlice(spec, versions, "versions"); err != nil {
		return current, false
	}
	if err := unstructured.SetNestedMap(updated.Object, spec, "spec"); err != nil {
		return current, false
	}
	return updated, !reflect.DeepEqual(current.Object["spec"], updated.Object["spec"]) ||
		!reflect.DeepEqual(current.GetLabels(), updated.GetLabels())
}

// withdrawDefinition stops a definition the installation wrote from serving its
// versions. The stored objects stay: withdrawal is a service change, never a
// deletion (KOSD-C-19, KOSD-C-29).
func withdrawDefinition(ctx context.Context, resource dynamic.ResourceInterface, current *unstructured.Unstructured) error {
	updated := current.DeepCopy()
	versions, _, err := unstructured.NestedSlice(updated.Object, "spec", "versions")
	if err != nil {
		return err
	}
	for index, raw := range versions {
		version, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if served, _ := version["served"].(bool); !served {
			continue
		}
		copied := make(map[string]any, len(version))
		for key, value := range version {
			copied[key] = value
		}
		copied["served"] = false
		versions[index] = copied
	}
	spec, _, err := unstructured.NestedMap(updated.Object, "spec")
	if err != nil {
		return err
	}
	if err := unstructured.SetNestedSlice(spec, versions, "versions"); err != nil {
		return err
	}
	if err := unstructured.SetNestedMap(updated.Object, spec, "spec"); err != nil {
		return err
	}
	if _, err := resource.Update(ctx, updated, metav1.UpdateOptions{FieldManager: InstallerServiceAccount}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// InstalledDefinitions reads the installed components and the classes their
// digest-verified packages declare. The definition content comes from the
// package the component's reference and digest name, never from a handoff the
// control plane can write (ADR-046). A component whose package cannot be
// verified is reported unreadable, so its definitions are left alone.
func InstalledDefinitions(ctx context.Context, client dynamic.Interface, artifacts ArtifactSource) ([]DefinitionComponent, error) {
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
	components := make([]DefinitionComponent, 0, len(list.Items))
	for index := range list.Items {
		object := &list.Items[index]
		attribution, err := markers.AttributionOf(object.GetLabels())
		if err != nil || attribution != markers.AttributionManaged {
			continue
		}
		// The kernel settles whether a disable request takes effect (a dependent
		// can hold it open), and the phase is that outcome. A request the kernel
		// did not apply keeps the class served, so the definition follows the
		// phase, not the request.
		phase, _, err := unstructured.NestedString(object.Object, "status", "phase")
		if err != nil {
			continue
		}
		component := DefinitionComponent{Name: object.GetName(), IsWithdrawn: !phaseContributing(phase)}
		classes, readable := verifiedClasses(ctx, object, artifacts)
		if !readable {
			component.IsUnreadable = true
			components = append(components, component)
			continue
		}
		component.Classes = classes
		components = append(components, component)
	}
	return components, nil
}

// verifiedClasses reads the classes of one component's digest-verified package.
// readable is false when the package cannot be fetched, verified or loaded; the
// caller then keeps the definitions the component already has (KOSD-C-102).
func verifiedClasses(ctx context.Context, object *unstructured.Unstructured, artifacts ArtifactSource) ([]ObjectClass, bool) {
	reference, _, err := unstructured.NestedString(object.Object, "spec", "package", "reference")
	if err != nil || reference == "" {
		return nil, false
	}
	digest, _, err := unstructured.NestedString(object.Object, "spec", "package", "digest")
	if err != nil {
		return nil, false
	}
	content, err := artifacts.Fetch(ctx, reference)
	if err != nil {
		return nil, false
	}
	artifact, err := (Package{Reference: reference, Digest: digest, Content: content}).Verify()
	if err != nil {
		return nil, false
	}
	loaded, err := artifact.Declaration.Load()
	if err != nil {
		return nil, false
	}
	return loaded.Contributions.ObjectClasses, true
}

// ObjectDefinitions reports whether the cluster serves the definitions of the
// declared classes (ADR-046, KOSD-C-19).
type ObjectDefinitions interface {
	// Unserved returns one message per class whose definition the cluster does
	// not serve with the declared shape.
	Unserved(ctx context.Context, classes []ObjectClass) (map[GroupKind]string, error)
}

// ClusterDefinitions reads the definitions the API server serves. The kernel
// uses it to hold a component out of the ready state until its declared class
// is served, so a definition conflict is reported instead of served blindly
// (ADR-046).
type ClusterDefinitions struct {
	// Client reads the object definitions.
	Client dynamic.Interface
}

// Unserved implements ObjectDefinitions.
func (d ClusterDefinitions) Unserved(ctx context.Context, classes []ObjectClass) (map[GroupKind]string, error) {
	problems := map[GroupKind]string{}
	if d.Client == nil || len(classes) == 0 {
		return problems, nil
	}
	list, err := definitionsResourceClient(d.Client).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list object definitions: %w", err)
	}
	byName := make(map[string]*unstructured.Unstructured, len(list.Items))
	for index := range list.Items {
		item := &list.Items[index]
		byName[item.GetName()] = item
	}
	for _, class := range classes {
		name := definitionName(class)
		definition := byName[name]
		switch {
		case definition == nil:
			problems[class.GroupKind()] = fmt.Sprintf("对象定义 %s 尚未创建，组件保持等待", name)
		case !definitionShapeMatches(definition, class):
			problems[class.GroupKind()] = fmt.Sprintf("对象定义 %s 已由其他来源写入且形状与声明不同，未覆盖", name)
		case !definitionServes(definition, class):
			problems[class.GroupKind()] = fmt.Sprintf("对象定义 %s 尚未按声明的版本提供服务", name)
		}
	}
	return problems, nil
}

// withholdUnservedClasses holds a contributing component out of the ready state
// while a declared class has no served definition, and withdraws the class from
// the projection. The installation writes the definitions; the kernel reports
// the wait instead of serving a class the API server cannot resolve
// (ADR-046, KOSD-C-19).
func (i *Installer) withholdUnservedClasses(ctx context.Context, assessment *Assessment) error {
	if i.Definitions == nil {
		return nil
	}
	declared := map[string][]ObjectClass{}
	classes := make([]ObjectClass, 0)
	for _, result := range assessment.Components {
		if result.Phase != PhaseReady || len(result.Contributions.ObjectClasses) == 0 {
			continue
		}
		declared[result.Name] = result.Contributions.ObjectClasses
		classes = append(classes, result.Contributions.ObjectClasses...)
	}
	if len(classes) == 0 {
		return nil
	}
	unserved, err := i.Definitions.Unserved(ctx, classes)
	if err != nil {
		return err
	}
	for index := range assessment.Components {
		result := &assessment.Components[index]
		componentClasses, found := declared[result.Name]
		if !found {
			continue
		}
		problems := make([]string, 0)
		withheld := map[GroupKind]bool{}
		for _, class := range componentClasses {
			message, isUnserved := unserved[class.GroupKind()]
			if !isUnserved {
				continue
			}
			problems = append(problems, message)
			withheld[class.GroupKind()] = true
		}
		if len(problems) == 0 {
			continue
		}
		sort.Strings(problems)
		result.Phase = PhaseDegraded
		result.Health = v1beta1.HealthStateDegraded
		result.Reason = ReasonContributionFailed
		result.Problems = append(result.Problems, ClassProblem{Class: ClassObjectClasses, Items: problems})
		result.Message = problemMessage(result.Problems)
		assessment.Registry.withdrawClasses(withheld)
	}
	return nil
}
