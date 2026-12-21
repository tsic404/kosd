// Package instance serves the per-instance operation surface of the control
// plane (KOSD-C-120, KOSD-C-122, KOSD-C-123): the rollback preflight, the
// uninstall preflight and the instance change history. The three reads resolve
// their facts from the application object, the application definition and the
// control-plane database; none of them writes an object, and none of them
// substitutes an empty answer for a refusal.
package instance

import (
	"context"
	"errors"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"
)

// The kernel classes this surface reads (KOSD-C-01). The control plane resolves
// the same classes for its resource routes; the previews read them directly so
// they can walk an instance's own objects.
var (
	applicationType = controlplane.ObjectType{
		Group: api.Group, Version: "v1beta1", Kind: "Application", Resource: "applications", Namespaced: true,
	}
	definitionType = controlplane.ObjectType{
		Group: api.Group, Version: "v1beta1", Kind: "ApplicationDefinition", Resource: "applicationdefinitions",
	}
	endpointType = controlplane.ObjectType{
		Group: api.Group, Version: "v1beta1", Kind: "Endpoint", Resource: "endpoints", Namespaced: true,
	}
)

// Config wires the instance surface.
type Config struct {
	// Source reads the cluster objects the previews walk (C-12); required.
	Source controlplane.ObjectSource
	// Authorizer judges every read and preview (C-59); required.
	Authorizer controlplane.Authorizer
	// Changes reads the instance change records (C-123); nil leaves the
	// history unreadable, which the route reports instead of an empty list.
	Changes change.Store
	// Receipts keeps the instance action receipts (C-123, KOSD-C-141); nil
	// makes the confirmations report an unavailable receipt store.
	Receipts change.ReceiptStore
	// Offers keeps the catalogue offer records (KOSD-C-141); nil makes the
	// upgrade preflight and confirmation report an unavailable offer store.
	Offers change.OfferStore
	// Terminal reports the running kernel's authoritative terminal record of a
	// storage request (KOSD-C-101, KOSD-C-141); nil keeps a pending receipt
	// unknown instead of guessing whether the write landed.
	Terminal reference.Terminal
	// PreviewRefs signs and verifies the preview references (KOSD-C-140); nil
	// makes a preflight that would issue one report an unavailable key ring.
	PreviewRefs *PreviewRefs
	// Installation is the installation identity bound into every preview
	// reference payload (KOSD-C-140).
	Installation string
	// Dynamic writes the confirmation targets: the conditional spec update,
	// the retryUpgrade action record and the uninstall delete. nil makes the
	// confirmations report an unavailable write surface.
	Dynamic dynamic.Interface
	// Now supplies the read clock; defaults to time.Now.
	Now func() time.Time
}

// Service answers the per-instance reads over one cluster source and the
// control-plane database.
type Service struct {
	source       controlplane.ObjectSource
	authorizer   controlplane.Authorizer
	changes      change.Store
	receipts     change.ReceiptStore
	offers       change.OfferStore
	terminal     reference.Terminal
	previewRefs  *PreviewRefs
	installation string
	dynamic      dynamic.Interface
	now          func() time.Time
}

// New builds the service.
func New(config Config) *Service {
	service := &Service{
		source:       config.Source,
		authorizer:   config.Authorizer,
		changes:      config.Changes,
		receipts:     config.Receipts,
		offers:       config.Offers,
		terminal:     config.Terminal,
		previewRefs:  config.PreviewRefs,
		installation: config.Installation,
		dynamic:      config.Dynamic,
		now:          config.Now,
	}
	if service.now == nil {
		service.now = time.Now
	}
	return service
}

// RollbackPreview answers what a rollback of one instance would do (C-120). The
// session must be allowed to write the instance; the preview itself writes
// nothing. A refusal carries the plan it refused, so the reader learns why
// instead of only that it cannot.
type RollbackPreview struct {
	// Application identifies the instance the preview is about.
	Application v1beta1.ObjectRef `json:"application"`
	// ObservedAt is when the instance was read (C-13).
	ObservedAt time.Time `json:"observedAt"`
	// Plan is what the rollback would change.
	Plan app.RollbackPlan `json:"plan"`
	// Refusal is the classified reason the rollback may not run; null when the
	// plan may be confirmed.
	Refusal *app.RollbackRefusal `json:"refusal"`
}

// RollbackPreview reads one instance and computes the rollback plan (C-120).
func (s *Service) RollbackPreview(ctx context.Context, namespace, name string) (RollbackPreview, *controlplane.Error) {
	observed, application, failure := s.instance(ctx, namespace, name)
	if failure != nil {
		return RollbackPreview{}, failure
	}
	ref := objectRefOf(observed.Object)
	if failure := s.authorize(ctx, controlplane.VerbUpdate, ref, observed.Object); failure != nil {
		return RollbackPreview{}, failure
	}
	definition, err := s.definition(ctx, application.Spec.DefinitionRef)
	if err != nil {
		return RollbackPreview{}, clusterFailure(err, ref)
	}
	plan, refusal, err := app.PlanRollback(application, definition)
	if err != nil {
		return RollbackPreview{}, internalFailure("回滚预检无法计算", ref)
	}
	return RollbackPreview{
		Application: ref,
		ObservedAt:  observed.ObservedAt.UTC(),
		Plan:        plan,
		Refusal:     refusal,
	}, nil
}

// UninstallPreview is the itemized uninstall preview of one instance (C-122).
type UninstallPreview struct {
	// Application identifies the instance the preview is about.
	Application v1beta1.ObjectRef `json:"application"`
	// ObservedAt is when the instance was read (C-13).
	ObservedAt time.Time `json:"observedAt"`
	// Plan separates what the uninstall removes, keeps and leaves untouched.
	Plan app.UninstallPlan `json:"plan"`
}

// UninstallPreview reads one instance and its endpoints and itemizes the
// uninstall (C-122). The confirmation is the application delete, so the plan
// reports the version it judged: a delete with another If-Match is refused as
// stale instead of running against the wrong state.
func (s *Service) UninstallPreview(ctx context.Context, namespace, name string) (UninstallPreview, *controlplane.Error) {
	observed, application, failure := s.instance(ctx, namespace, name)
	if failure != nil {
		return UninstallPreview{}, failure
	}
	ref := objectRefOf(observed.Object)
	if failure := s.authorize(ctx, controlplane.VerbDelete, ref, observed.Object); failure != nil {
		return UninstallPreview{}, failure
	}
	endpoints, err := s.endpoints(ctx, application.Spec.Namespace)
	if err != nil {
		return UninstallPreview{}, clusterFailure(err, ref)
	}
	blocked := make([]v1beta1.ObjectRef, 0)
	if application.Status.Uninstall != nil {
		blocked = append(blocked, application.Status.Uninstall.Blocked...)
	}
	projection := controlplane.ProjectUninstallBlockers(ctx, s.authorizer, blocked, s.blockerLookup(ctx))
	filtered := *application
	if application.Status.Uninstall != nil {
		status := *application.Status.Uninstall
		status.Blocked = append([]v1beta1.ObjectRef(nil), projection.Visible...)
		filtered.Status.Uninstall = &status
	}
	plan := app.PlanUninstall(&filtered, endpoints)
	if len(blocked) > 0 && projection.Message != "" {
		replaced := false
		for index := range plan.Warnings {
			if plan.Warnings[index].Code == app.UninstallWarningBlocked {
				plan.Warnings[index].Message = projection.Message
				replaced = true
				break
			}
		}
		if !replaced {
			plan.Warnings = append([]app.PlanWarning{{
				Code:    app.UninstallWarningBlocked,
				Message: projection.Message,
			}}, plan.Warnings...)
		}
	}
	return UninstallPreview{
		Application: ref,
		ObservedAt:  observed.ObservedAt.UTC(),
		Plan:        plan,
	}, nil
}

// blockerLookup reads a desktop entry for the session projection's per-object
// rule. Other extension classes are judged from the class declaration and need
// no object read (KOSD-C-33, DASH-C-84).
func (s *Service) blockerLookup(ctx context.Context) controlplane.BlockerLookup {
	return func(ref controlplane.ObjectRef) (map[string]any, bool) {
		if ref.Group != controlplane.DesktopEntryGroup || ref.Kind != controlplane.DesktopEntryKind {
			return nil, false
		}
		version := "v1alpha1"
		observed, err := s.source.Get(ctx, controlplane.ObjectType{
			Group: ref.Group, Version: version, Kind: ref.Kind,
			Resource: "desktopentries", Namespaced: true,
		}, ref.Namespace, ref.Name)
		if err != nil {
			return nil, false
		}
		return observed.Object, true
	}
}

// Changes is the instance change history (C-123). While the instance exists it
// follows the instance's current visibility; after deletion only the owner the
// instance had and the global Owner read it, and a same-name reinstall never
// lends its visibility to the records of the instance it replaced.
type Changes struct {
	// Application identifies the instance, or is null once it is deleted.
	Application *v1beta1.ObjectRef `json:"application"`
	// ObservedAt is when the history was read.
	ObservedAt time.Time `json:"observedAt"`
	// Items are the records, oldest first.
	Items []change.Record `json:"items"`
}

// Changes reads one instance's change history (C-123).
func (s *Service) Changes(ctx context.Context, namespace, name string) (Changes, *controlplane.Error) {
	session, ok := identity.FromContext(ctx)
	if !ok {
		return Changes{}, unauthenticatedFailure()
	}
	if s.changes == nil {
		return Changes{}, unavailableFailure()
	}
	stored, err := s.source.Get(ctx, applicationType, namespace, name)
	now := s.now().UTC()
	existing := err == nil
	if err != nil && !isNotFound(err) {
		return Changes{}, clusterFailure(err, instanceRef(namespace, name))
	}
	records, storeErr := s.changes.Changes(ctx, namespace, name)
	if storeErr != nil {
		return Changes{}, unavailableFailure()
	}
	if existing {
		application := &v1beta1.Application{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, application); err != nil {
			return Changes{}, internalFailure("读取实例状态失败", objectRefOf(stored.Object))
		}
		ref := objectRefOf(stored.Object)
		if failure := s.authorize(ctx, controlplane.VerbRead, ref, stored.Object); failure != nil {
			return Changes{}, failure
		}
		visible := make([]change.Record, 0, len(records))
		for _, record := range records {
			if record.InstanceUID != string(application.UID) {
				// A same-name instance keeps its own history; the record of the
				// instance it replaced is not its own (C-123).
				continue
			}
			visible = append(visible, record)
		}
		return Changes{Application: new(ref), ObservedAt: now, Items: visible}, nil
	}
	visible := make([]change.Record, 0, len(records))
	for _, record := range records {
		if session.Role == write.RoleOwner || (record.Owner != "" && record.Owner == session.Username) {
			visible = append(visible, record)
		}
	}
	if len(visible) == 0 {
		return Changes{}, notFoundFailure(instanceRef(namespace, name))
	}
	return Changes{ObservedAt: now, Items: visible}, nil
}

// instance reads one application and decodes it.
func (s *Service) instance(ctx context.Context, namespace, name string) (controlplane.ObservedObject, *v1beta1.Application, *controlplane.Error) {
	observed, err := s.source.Get(ctx, applicationType, namespace, name)
	ref := instanceRef(namespace, name)
	if err != nil {
		if isNotFound(err) {
			return controlplane.ObservedObject{}, nil, notFoundFailure(ref)
		}
		return controlplane.ObservedObject{}, nil, clusterFailure(err, ref)
	}
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(observed.Object, application); err != nil {
		return controlplane.ObservedObject{}, nil, internalFailure("读取实例状态失败", ref)
	}
	return observed, application, nil
}

// definition reads the package the instance was installed from (C-32). A
// missing definition is not a failure of the preview: the rollback plan needs
// the config structure only to redact sensitive fields, so an absent definition
// redacts nothing it cannot name.
func (s *Service) definition(ctx context.Context, name string) (*v1beta1.ApplicationDefinition, error) {
	_, definition, found, err := s.readDefinition(ctx, name)
	if err != nil || !found {
		return nil, err
	}
	return definition, nil
}

// readDefinition reads one definition object and decodes it, keeping the
// object's labels and UID with the decoded spec (KOSD-C-141). A missing
// definition is reported as not found, not as an error.
func (s *Service) readDefinition(ctx context.Context, name string) (*unstructured.Unstructured, *v1beta1.ApplicationDefinition, bool, error) {
	if name == "" {
		return nil, nil, false, nil
	}
	observed, err := s.source.Get(ctx, definitionType, "", name)
	if err != nil {
		if isNotFound(err) {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}
	definition := &v1beta1.ApplicationDefinition{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(observed.Object, definition); err != nil {
		return nil, nil, false, err
	}
	return &unstructured.Unstructured{Object: observed.Object}, definition, true, nil
}

// endpoints lists the endpoints of one namespace and reads what the uninstall
// preview needs from each: the instance it exposes and whether KOS attributes
// it (C-43, C-02).
func (s *Service) endpoints(ctx context.Context, namespace string) ([]app.ObservedEndpoint, error) {
	observed, err := s.source.List(ctx, endpointType, namespace)
	if err != nil {
		return nil, err
	}
	endpoints := make([]app.ObservedEndpoint, 0, len(observed))
	for _, item := range observed {
		target, _, _ := unstructured.NestedString(item.Object, "spec", "targetApp")
		endpoints = append(endpoints, app.ObservedEndpoint{
			Ref:        objectRefOf(item.Object),
			TargetApp:  target,
			Attributed: attributed(item.Object),
		})
	}
	return endpoints, nil
}

// attributed reports whether a KOS attribution marker is on the object (C-02).
// Either marker is enough: an object KOS created and one it adopted are both
// managed, and the uninstall removes both.
func attributed(object map[string]any) bool {
	metadata, ok := object["metadata"].(map[string]any)
	if !ok {
		return false
	}
	labels, _ := metadata["labels"].(map[string]any)
	for _, key := range []string{markers.ManagedBy, markers.AdoptedBy} {
		if value, found := labels[key]; found && value != "" {
			return true
		}
	}
	return false
}

// authorize judges one read or preview (C-59). The previews are judged as the
// write they would lead to, so a session that may not write the instance cannot
// preview it.
func (s *Service) authorize(ctx context.Context, verb controlplane.Verb, ref v1beta1.ObjectRef, object map[string]any) *controlplane.Error {
	_, err := s.authorizer.Decide(ctx, controlplane.Request{Verb: verb, Ref: kernelRef(ref), Object: object, Current: object})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, controlplane.ErrHidden):
		// A hidden instance answers as absent, exactly like a missing one
		// (C-59).
		return notFoundFailure(ref)
	case errors.Is(err, controlplane.ErrUnavailable):
		return unavailableFailure()
	default:
		return permissionFailure(ref)
	}
}

// objectRefOf reads an object's identity into the API's reference shape.
func objectRefOf(object map[string]any) v1beta1.ObjectRef {
	group, _, _ := unstructured.NestedString(object, "apiVersion") // "group/version" or "version"
	kind, _, _ := unstructured.NestedString(object, "kind")
	metadata, _ := object["metadata"].(map[string]any)
	name, _ := metadata["name"].(string)
	namespace, _ := metadata["namespace"].(string)
	ref := v1beta1.ObjectRef{Kind: kind, Namespace: namespace, Name: name}
	if before, after, found := cutSlash(group); found {
		ref.Group = before
		ref.Version = after
	} else {
		ref.Version = group
	}
	return ref
}

// cutSlash splits one apiVersion into its group and version halves.
func cutSlash(value string) (string, string, bool) {
	for index, character := range value {
		if character == '/' {
			return value[:index], value[index+1:], true
		}
	}
	return "", "", false
}
