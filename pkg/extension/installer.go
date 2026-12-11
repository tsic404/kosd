package extension

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// UnmanagedComponentMessage explains, on the component itself, why creating it
// installed nothing and how to recover (KOSD-C-17).
const UnmanagedComponentMessage = "系统组件未带 managed-by 归属标记，未发起安装；请由 Owner 为原 UID 补写合法 managed-by，或经控制面资源创建入口新建组件"

// Installer evaluates the live system components and writes their status: it
// is the install pipeline of C-17 read through C-28.
type Installer struct {
	// Dynamic reads the system components.
	Dynamic dynamic.Interface
	// Resources maps a kernel kind to its served resource name.
	Resources map[schema.GroupKind]string
	// Artifacts resolves a package reference to its bytes.
	Artifacts ArtifactSource
	// Status writes component status as the component reconciler (C-03).
	Status *write.Writer
	// Frameworks is the framework API version set this kernel serves (C-16);
	// nil selects SupportedFrameworks.
	Frameworks []string
	// Controllers applies each component's enabled state to its controller
	// loops, so a disabled component stops reconciling (C-28); nil leaves the
	// loops alone.
	Controllers ControllerEnabler
	// Preferences applies the declared fate of preference data when a component
	// is withdrawn (C-27, C-29); nil keeps the store untouched.
	Preferences PreferenceRetention
	// Admission writes the admission configuration a served class's reference
	// declaration requires (C-97, C-98); nil leaves it untouched.
	Admission kubernetes.Interface
	// Webhook is where this process serves the admission review. Without it the
	// reference gate has no endpoint and no configuration is written (C-99,
	// C-100).
	Webhook *reference.WebhookEndpoint
	// References orders a component release against the pending and stored
	// references of the component (C-101, C-102); nil keeps a release closed.
	References ReferenceRelease
	// Publish replaces the served projection with the pass's registry. A
	// release calls it after removing the component's contributions from the
	// registry and before writing the manifest, so the withdrawal is observable
	// before the finalizer goes (C-102); nil refuses a release because that
	// order could not be kept.
	Publish func(*Registry)
	// Definitions reports whether the declared object classes are served by the
	// object definitions in the cluster. A component whose class has no served
	// definition stays out of the ready state, so a missing or conflicting
	// definition is reported instead of served (ADR-046); nil keeps the pass
	// from gating readiness on the definitions, which is what a test without an
	// API server needs.
	Definitions ObjectDefinitions
	// Readiness computes the ControllerReady condition of a component's
	// declared controllers (KOSD-C-110). nil leaves the condition untouched,
	// which is what a process that hosts no controller backend reports.
	Readiness ControllerReadiness
	// Log records preference bookkeeping failures; nil discards them.
	Log *slog.Logger
}

// ControllerReadiness computes the ControllerReady condition for one
// component's declared controllers (KOSD-C-110). A nil condition means the
// component declares none, or this process has no readiness source.
type ControllerReadiness interface {
	// ControllerReady reports whether the installation-managed backend of every
	// declared controller is serving rounds. It performs no business write.
	ControllerReady(ctx context.Context, result ComponentResult) *metav1.Condition
}

// PreferenceRetention is where the install pipeline settles the preference data
// of a component that is no longer installed. An extension's preferences
// survive its withdrawal only when its declaration asked for that (C-27, C-29).
type PreferenceRetention interface {
	// Retain records the declared fate of one installed component's preference
	// data, keyed by the component object that declares it.
	Retain(ctx context.Context, component, identifier string, keep bool) error
	// Withdraw applies the recorded fates. present maps every live component
	// object to the extension identifier it declares now; an empty identifier
	// means this round could not read the declaration, so its domains stay.
	Withdraw(ctx context.Context, present map[string]string) error
}

// ControllerEnabler applies a component's enabled state to its controllers
// (C-28). A disabled component's loops stop producing rounds.
type ControllerEnabler interface {
	SetEnabled(component string, isEnabled bool)
}

// ControllerRetirement retires the controllers of components that left the
// install set, so a component released or uninstalled stops reconciling even
// though this pass has no result for it (C-28, C-102). A ControllerEnabler that
// does not implement it keeps its own lifecycle.
type ControllerRetirement interface {
	Retire(present map[string]bool)
}

// Installation is the result of one install pass.
type Installation struct {
	components []ComponentResult
	registry   *Registry
	declared   []ObjectClass
}

// Components returns every evaluated component in install order.
func (i *Installation) Components() []ComponentResult {
	return append([]ComponentResult(nil), i.components...)
}

// Component returns one component's result by object name.
func (i *Installation) Component(name string) (ComponentResult, bool) {
	for _, component := range i.components {
		if component.Name == name {
			return component, true
		}
	}
	return ComponentResult{}, false
}

// Registry returns the visibility projection of the active components.
func (i *Installation) Registry() *Registry {
	return i.registry
}

// ReadClasses returns every class a live component's package declares,
// including classes a disabled, terminating or dependency-blocked component no
// longer serves. Their objects stay stored, so the control plane keeps read
// access for cleanup and retention (KOSD-C-19, KOSD-C-29).
func (i *Installation) ReadClasses() []ObjectClass {
	return append([]ObjectClass(nil), i.declared...)
}

// Install reads every live component, verifies its package, evaluates the
// declarations and writes the resulting status. A component without an
// attribution marker is not installed; the pass writes the one diagnostic
// condition KOSD-C-17 allows on it (C-02, C-17).
func (i *Installer) Install(ctx context.Context) (*Installation, error) {
	if i.Dynamic == nil || i.Artifacts == nil || i.Status == nil {
		return nil, errors.New("installer needs a dynamic client, an artifact source and a status writer")
	}
	// The gate runs first: a component whose deletion nothing blocks leaves the
	// install set in this same pass, and one a dependent holds stays installed
	// with the blocked condition already on it (C-17, C-48).
	gate := &Gate{Dynamic: i.Dynamic, Resources: i.Resources, Status: i.Status, Artifacts: i.Artifacts, References: i.References}
	blocked, releases, err := gate.Reconcile(ctx)
	if err != nil {
		return nil, err
	}
	kept := BlockedNames(blocked)
	for _, release := range releases {
		kept[release.Name] = true
	}
	read, err := i.readComponents(ctx, kept)
	if err != nil {
		return nil, err
	}

	// Only the install round reports an unattributed component. The read is
	// shared with the upgrade preflight, which writes nothing; a failed report is
	// logged with its object and cause and retried by the next round, never
	// stalling another component (KOSD-C-17).
	for _, object := range read.unmanaged {
		if err := i.reportUnmanagedComponent(ctx, object); err != nil {
			i.logger().Error("report the unattributed system component", "component", object.GetName(), "uid", object.GetUID(), "error", err)
		}
	}

	heldContributions := make(map[string]Loaded, len(blocked)+len(releases))
	for _, held := range blocked {
		if held.Held != nil {
			heldContributions[held.Name] = *held.Held
		}
	}
	requests := read.requests
	var released *Release
	for index := range releases {
		if releases[index].Held != nil {
			heldContributions[releases[index].Name] = *releases[index].Held
		}
	}
	if len(releases) > 0 {
		released = &releases[0]
	}
	assessment := EvaluateHeld(requests, i.frameworks(), heldContributions)
	if err := i.withholdUnservedClasses(ctx, &assessment); err != nil {
		return nil, err
	}
	i.applyControllerReadiness(ctx, &assessment)
	// The projection after the release: the candidate's registered
	// contributions are gone, and no other component's inventory changes.
	var releasedAssessment Assessment
	if released != nil {
		remaining := make(map[string]Loaded, len(heldContributions))
		for name, loaded := range heldContributions {
			if name != released.Name {
				remaining[name] = loaded
			}
		}
		releasedAssessment = EvaluateHeld(requests, i.frameworks(), remaining)
	}
	withdrawn := make(map[string]bool, len(requests))
	for _, request := range requests {
		withdrawn[request.Name] = request.IsDisabled || request.IsTerminating
	}
	heldNames := BlockedNames(blocked)
	for _, release := range releases {
		heldNames[release.Name] = true
	}
	// A failed write must not starve the components behind it: every component
	// still gets its status, inventory and registration in this pass, and the
	// failed ones are retried on the next. Aborting the pass on the first error
	// restarted it from the same first component every round once the client's
	// request budget ran out mid-pass, which is the starvation the install
	// channel must not have (C-28).
	var writeErrors []error
	for _, result := range assessment.Components {
		object := read.objects[result.Name]
		if object == nil {
			continue
		}
		status := StatusFor(result, existingConditions(object))
		if err := i.writeStatus(ctx, result.Name, status, object); err != nil {
			writeErrors = append(writeErrors, err)
		}
		if result.HasVerifiedPackage {
			// The inventory is the kernel's own registration, kept so a later
			// unreadable declaration can still answer its dependency edges and
			// name the data it must retain (C-102).
			registered := Registered{
				Identifier:    result.Identifier,
				Contributions: result.Contributions,
				Retention:     result.Retention,
			}
			if err := writeRegistered(ctx, i.Status, object.GetUID(), registered); err != nil {
				// The inventory is the kernel's record for a later unreadable
				// release; a failed write is retried by the next pass and must
				// not stop the install that is serving the component now.
				i.logger().Error("record contribution inventory", "component", result.Name, "error", err)
			}
		}
		if result.HasVerifiedPackage && result.HasMetDependencies && isContributing(result) {
			if err := i.registerProvider(ctx, result, object); err != nil {
				writeErrors = append(writeErrors, err)
			}
			continue
		}
		// A component that is known not to contribute keeps no registration: its
		// capabilities are no longer served (C-28, C-29). An unreadable package
		// is a transient failure, not a withdrawal: the last registration stays,
		// and a component the gate still holds keeps it too, because a release
		// withdraws it only once the action clears (C-102).
		if !heldNames[result.Name] && shouldClearRegistration(result, withdrawn[result.Name]) {
			if err := i.clearRegistration(ctx, result.Name, object.GetUID()); err != nil {
				writeErrors = append(writeErrors, err)
			}
		}
	}
	// Controller loops follow the component state: a disabled, unavailable or
	// incompatible component stops reconciling, a held uninstall keeps running
	// until the uninstall completes (C-28).
	if i.Controllers != nil {
		present := make(map[string]bool, len(assessment.Components))
		for _, result := range assessment.Components {
			present[result.Name] = true
			i.Controllers.SetEnabled(result.Name, isContributing(result))
		}
		// A component that disappeared in this round has no result to disable;
		// the controller set retires it from the names still installed (C-102).
		if retirement, ok := i.Controllers.(ControllerRetirement); ok {
			retirement.Retire(present)
		}
	}
	// The reference policies follow the served classes: a declaration that names
	// references installs the configuration that orders them, and a class that stops
	// being served drops it (C-97, C-98).
	// Preference bookkeeping records what it can and never fails the pass: the
	// control-plane database is not on the reconciliation path (C-27, C-61).
	i.retainPreferences(ctx, assessment, read.live)
	if released != nil {
		// The whole withdrawal runs inside the reference gate's per-target lock:
		// the gate settles the pending writes and re-reads the stored referrers
		// immediately before this callback, so a referrer that arrived after the
		// action was submitted still keeps the component and its contributions
		// (C-101, C-102).
		withdraw := func() error {
			if i.Publish == nil {
				return errors.New("installer cannot withdraw a released component without a projection")
			}
			if i.Controllers != nil {
				i.Controllers.SetEnabled(released.Name, false)
			}
			i.Publish(releasedAssessment.Registry)
			return gate.FinishRelease(ctx, released.Component)
		}
		judged, blocking, err := gate.CommitRelease(ctx, released.Component, withdraw)
		if err != nil {
			return nil, err
		}
		if !judged || len(blocking) > 0 {
			if err := gate.NoteReleaseBlocked(ctx, released.Component, blocking, released.Cause); err != nil {
				return nil, err
			}
			return &Installation{components: assessment.Components, registry: assessment.Registry, declared: assessment.DeclaredObjectClasses}, errors.Join(writeErrors...)
		}
		return &Installation{components: releasedAssessment.Components, registry: releasedAssessment.Registry, declared: releasedAssessment.DeclaredObjectClasses}, errors.Join(writeErrors...)
	}
	return &Installation{components: assessment.Components, registry: assessment.Registry, declared: assessment.DeclaredObjectClasses}, errors.Join(writeErrors...)
}

// componentRead is the live system component set one pass judges: the install
// requests, the objects their status is written through, the component names
// still in the install set, and the unattributed components the install pass
// reports the diagnostic on.
type componentRead struct {
	requests  []Request
	objects   map[string]*unstructured.Unstructured
	live      map[string]bool
	unmanaged []*unstructured.Unstructured
}

// readComponents lists the system components and builds the install requests
// from them. A component without an attribution marker is not KOS's: it is left
// out of the install set and collected so the install pass can report the
// diagnostic on it; an
// adopted one joins the set with no package. held names the terminating
// components a dependent still holds, so a gate-released deletion has already
// left the set. The install pass and the upgrade preflight share this read so
// neither judges a component the other cannot see (C-17, C-55). The read writes
// nothing: the install pass reports the unattributed components, and a
// preflight, which runs outside an install round, leaves them alone.
func (i *Installer) readComponents(ctx context.Context, held map[string]bool) (componentRead, error) {
	resource, err := i.resource()
	if err != nil {
		return componentRead{}, err
	}
	list, err := resource.List(ctx, metav1.ListOptions{})
	if err != nil {
		return componentRead{}, fmt.Errorf("list system components: %w", err)
	}

	read := componentRead{
		requests: make([]Request, 0, len(list.Items)),
		objects:  make(map[string]*unstructured.Unstructured, len(list.Items)),
		live:     make(map[string]bool, len(list.Items)),
	}
	for index := range list.Items {
		object := &list.Items[index]
		if object.GetDeletionTimestamp() != nil && !held[object.GetName()] {
			continue
		}
		// A gate-released component has left the set, so it is not live here.
		read.live[object.GetName()] = true
		attribution, err := markers.AttributionOf(object.GetLabels())
		if err != nil {
			return componentRead{}, fmt.Errorf("component %s: %w", object.GetName(), err)
		}
		if attribution == markers.AttributionUnmanaged {
			// A declined object stays untouched: its diagnostic is neither added,
			// refreshed nor cleared (KOSD-C-02).
			if _, declined := object.GetLabels()[markers.Declined]; declined {
				continue
			}
			// The object is not KOS's, so no install request is built for it.
			// It is collected for the one diagnostic KOSD-C-17 grants, and the
			// read itself writes nothing (C-02, C-17).
			read.unmanaged = append(read.unmanaged, object)
			continue
		}
		request := Request{
			Name:          object.GetName(),
			UID:           string(object.GetUID()),
			Generation:    object.GetGeneration(),
			Created:       object.GetCreationTimestamp().Time,
			IsAdopted:     attribution == markers.AttributionAdopted,
			IsTerminating: object.GetDeletionTimestamp() != nil,
		}
		if disabled, _, err := unstructured.NestedBool(object.Object, "spec", "disable"); err != nil {
			return componentRead{}, fmt.Errorf("component %s: read spec.disable: %w", object.GetName(), err)
		} else {
			request.IsDisabled = disabled
		}
		if phase, found, err := unstructured.NestedString(object.Object, "status", "phase"); err != nil {
			return componentRead{}, fmt.Errorf("component %s: read status.phase: %w", object.GetName(), err)
		} else {
			request.WasDisabled = request.IsDisabled && found && phase == PhaseDisabled
		}
		if !request.IsAdopted {
			reference, _, err := unstructured.NestedString(object.Object, "spec", "package", "reference")
			if err != nil {
				return componentRead{}, fmt.Errorf("component %s: read spec.package.reference: %w", object.GetName(), err)
			}
			digest, _, err := unstructured.NestedString(object.Object, "spec", "package", "digest")
			if err != nil {
				return componentRead{}, fmt.Errorf("component %s: read spec.package.digest: %w", object.GetName(), err)
			}
			if reference != "" {
				content, fetchErr := i.Artifacts.Fetch(ctx, reference)
				if fetchErr != nil {
					request.FetchError = fetchErr
				} else {
					request.Package = &Package{Reference: reference, Digest: digest, Content: content}
				}
			}
		}
		read.requests = append(read.requests, request)
		read.objects[request.Name] = object
	}
	return read, nil
}

// reportUnmanagedComponent writes the one diagnostic KOSD-C-17 grants on an
// unattributed SystemComponent: a Reconciled=False blocker, on the object the
// caller observed, that says why creating it installed nothing and how to
// recover (KOSD-C-02, KOSD-C-07, KOSD-C-17). The write touches only
// status.conditions; phase, health, the other conditions and every business
// field stay as they are, and an unchanged condition is not written again.
func (i *Installer) reportUnmanagedComponent(ctx context.Context, object *unstructured.Unstructured) error {
	existing := existingConditions(object)
	diagnostic := state.Blocked(object.GetGeneration(), ReasonUnmanagedComponent, UnmanagedComponentMessage)
	if slices.Equal(state.Set(append([]metav1.Condition(nil), existing...), diagnostic), existing) {
		return nil
	}
	// The applied config carries the Reconciled entry alone. Conditions are a map
	// list keyed by type, so this owns that entry's fields and leaves the other
	// conditions, phase and health as they are, while the apply keeps field
	// ownership in the manager the install status writes with (KOSD-C-02,
	// KOSD-C-17, ADR-056).
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name":            object.GetName(),
			"uid":             string(object.GetUID()),
			"resourceVersion": object.GetResourceVersion(),
		},
		"status": map[string]any{"conditions": conditionsValue([]metav1.Condition{diagnostic})},
	}}
	if _, err := i.Status.ApplyStatusObserved(ctx, write.SubjectBackupReconciler, write.Session{}, document); err != nil {
		return fmt.Errorf("write the unattributed condition: %w", err)
	}
	return nil
}

// retainPreferences records the declared fate of every active extension's
// preference data and then applies the recorded fates to the domains whose owner
// is gone (C-27, C-29). A database failure is logged and changes nothing else:
// the control-plane database is not on the reconciliation path (C-61).
func (i *Installer) retainPreferences(ctx context.Context, assessment Assessment, live map[string]bool) {
	if i.Preferences == nil {
		return
	}
	present := make(map[string]string, len(live))
	for name := range live {
		// Every component object that still exists keeps its domains, whatever
		// this round could read from it: only an object that is gone withdraws
		// data.
		present[name] = ""
	}
	recorded := true
	for _, component := range assessment.Components {
		present[component.Name] = component.Identifier
		if component.Identifier == "" || !component.HasMetDependencies || len(component.Contributions.Preferences) == 0 {
			continue
		}
		if err := i.Preferences.Retain(ctx, component.Name, component.Identifier, keepsContribution(component.Retention, ClassPreferences)); err != nil {
			recorded = false
			i.logger().Error("record preference domain", "component", component.Name, "identifier", component.Identifier, "error", err)
		}
	}
	if !recorded {
		// Acting on a partly recorded round could delete data whose declaration
		// did not reach the store; the next round settles it.
		return
	}
	if err := i.Preferences.Withdraw(ctx, present); err != nil {
		i.logger().Error("settle preference domains", "error", err)
	}
}

// logger resolves the install log.
func (i *Installer) logger() *slog.Logger {
	if i.Log != nil {
		return i.Log
	}
	return slog.New(slog.DiscardHandler)
}

// applyControllerReadiness attaches the readiness of a component's declared
// controllers and degrades a contribution that is active while its backend
// cannot serve (KOSD-C-110). It runs after the definition gate so a class that
// is not served keeps the richer class problem.
func (i *Installer) applyControllerReadiness(ctx context.Context, assessment *Assessment) {
	if i.Readiness == nil {
		return
	}
	for index := range assessment.Components {
		result := &assessment.Components[index]
		if len(result.Contributions.Controllers) == 0 {
			continue
		}
		// A disabled component still reports its controller stopped; skipping
		// it would leave the previous condition in place after a stop
		// (KOSD-C-111).
		if !isContributing(*result) && result.Phase != PhaseDisabled {
			continue
		}
		condition := i.Readiness.ControllerReady(ctx, *result)
		if condition == nil {
			continue
		}
		result.ControllerReady = condition
		if condition.Status == metav1.ConditionTrue || result.Phase != PhaseReady {
			continue
		}
		result.Phase = PhaseDegraded
		result.Health = v1beta1.HealthStateDegraded
		result.Reason = condition.Reason
		result.Message = condition.Message
	}
}

// frameworks returns the framework version set this installer judges against.
func (i *Installer) frameworks() []string {
	if len(i.Frameworks) == 0 {
		return SupportedFrameworks()
	}
	return i.Frameworks
}

// isContributing reports whether a result's declared contributions are active:
// ready, degraded, installed (an extension with no contribution to activate) or
// terminating while a dependent holds the uninstall open.
func isContributing(result ComponentResult) bool {
	switch result.Phase {
	case PhaseReady, PhaseDegraded, PhaseInstalled, PhaseTerminating:
		return true
	default:
		return false
	}
}

// IsContributing reports whether a result's declared contributions are active
// (C-28). A process that hosts reconcile loops uses it to decide whether a
// component's controllers are part of the active set.
func IsContributing(result ComponentResult) bool {
	return isContributing(result)
}

// shouldClearRegistration reports whether the pass knows the component no
// longer serves its registration. A withdrawn component (disable request or
// deletion) and an evaluated component without active contributions clear it;
// an unreadable package leaves the last registration alone because the failure
// is transient, not a withdrawal.
func shouldClearRegistration(result ComponentResult, isWithdrawn bool) bool {
	if isWithdrawn {
		return true
	}
	switch result.Phase {
	case PhaseIncompatible, PhaseTerminating, PhaseDisabled:
		return true
	}
	return result.HasVerifiedPackage && result.HasEvaluatedDependencies && !isContributing(result)
}

// clearRegistration removes the capability registration a component no longer
// serves. The Provider object stays (C-29 does not delete kernel objects); only
// the spec fields the component-registry manager wrote are cleared. A Provider
// this component does not own is left alone (C-02).
func (i *Installer) clearRegistration(ctx context.Context, name string, uid types.UID) error {
	return clearRegistration(ctx, i.Dynamic, i.Resources, i.Status, name, uid)
}

// Preflight reads the installed extensions and reports which ones the target
// framework version set would strand (C-16). The upgrade is blocked while any
// extension still depends on a removed version. A managed component whose
// package reference is absent, unreadable or cannot be fetched, read or loaded
// is an error: dropping it from the input would let the caller store a record
// that claims nothing depends on the removal. Adopted and unmanaged components
// carry no declaration to judge and stay out (C-17).
func (i *Installer) Preflight(ctx context.Context, target []string) (FrameworkPreflight, error) {
	if i.Dynamic == nil || i.Artifacts == nil {
		return FrameworkPreflight{}, errors.New("preflight needs a dynamic client and an artifact source")
	}
	resource, err := i.resource()
	if err != nil {
		return FrameworkPreflight{}, err
	}
	list, err := resource.List(ctx, metav1.ListOptions{})
	if err != nil {
		return FrameworkPreflight{}, fmt.Errorf("list system components: %w", err)
	}
	installed := make([]FrameworkDeclaration, 0, len(list.Items))
	for index := range list.Items {
		object := &list.Items[index]
		if object.GetDeletionTimestamp() != nil {
			continue
		}
		attribution, err := markers.AttributionOf(object.GetLabels())
		if err != nil {
			return FrameworkPreflight{}, fmt.Errorf("component %s: %w", object.GetName(), err)
		}
		if attribution == markers.AttributionUnmanaged || attribution == markers.AttributionAdopted {
			continue
		}
		reference, _, err := unstructured.NestedString(object.Object, "spec", "package", "reference")
		if err != nil {
			return FrameworkPreflight{}, fmt.Errorf("component %s: read package reference: %w", object.GetName(), err)
		}
		if reference == "" {
			// A cleared reference is not an uninstall: the install pipeline keeps
			// the component registered while its package stays unverified.
			return FrameworkPreflight{}, fmt.Errorf("component %s: the managed component declares no package reference", object.GetName())
		}
		content, err := i.Artifacts.Fetch(ctx, reference)
		if err != nil {
			return FrameworkPreflight{}, fmt.Errorf("component %s: fetch package %s: %w", object.GetName(), reference, err)
		}
		artifact, err := Read(content)
		if err != nil {
			return FrameworkPreflight{}, fmt.Errorf("component %s: read package %s: %w", object.GetName(), reference, err)
		}
		loaded, err := artifact.Declaration.Load()
		if err != nil {
			return FrameworkPreflight{}, fmt.Errorf("component %s: load the declaration of %s: %w", object.GetName(), reference, err)
		}
		installed = append(installed, FrameworkDeclaration{
			Component:        object.GetName(),
			Identifier:       loaded.Identifier,
			FrameworkVersion: loaded.FrameworkVersion,
		})
	}
	return PreflightUpgradeFrom(i.frameworks(), target, installed)
}

// keepsContribution reports whether the declaration kept the data of one
// contribution class. An undeclared class is deleted, which is C-29's default.
func keepsContribution(retention []Retention, class string) bool {
	for _, entry := range retention {
		if entry.Resource == class {
			return entry.Keep
		}
	}
	return false
}

// registerProvider writes the registration a component declares (C-47). The
// component path owns Provider.spec and the attribution markers; the validator
// owns status, so the two writers never touch one field (C-03).
func (i *Installer) registerProvider(ctx context.Context, result ComponentResult, component *unstructured.Unstructured) error {
	contribution := result.Contributions.Capabilities
	capabilities := make([]v1beta1.ProviderCapability, 0, len(contribution.Items))
	for _, entry := range contribution.Items {
		// A baseline capability without a declared scope takes the value the
		// kernel fixes for it; an extension capability must declare one and is
		// left empty for the validator to refuse (C-09).
		scope := entry.Scope
		if scope == "" {
			if baseline, found := baselineCapability(entry.Name); found {
				scope = baseline.Scope
			}
		}
		capabilities = append(capabilities, v1beta1.ProviderCapability{
			Name:          entry.Name,
			Version:       entry.Version,
			Scope:         scope,
			Parameters:    append([]v1beta1.CapabilityParameter(nil), entry.Parameters...),
			Guarantees:    append([]v1beta1.CapabilityGuarantee(nil), entry.Guarantees...),
			CaseSet:       entry.CaseSet,
			CaseSetDigest: entry.CaseSetDigest,
		})
	}
	reports := make([]v1beta1.ProviderSelfReport, 0, len(contribution.SelfReported))
	for _, report := range contribution.SelfReported {
		reports = append(reports, v1beta1.ProviderSelfReport{
			Capability:  report.Capability,
			Version:     report.Version,
			FailedCases: append([]string(nil), report.FailedCases...),
		})
	}
	spec := v1beta1.ProviderSpec{
		ComponentRef:   result.Name,
		Version:        result.Version,
		StorageClasses: append([]string(nil), contribution.StorageClasses...),
		Capabilities:   capabilities,
		SelfReported:   reports,
	}
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&spec)
	if err != nil {
		return fmt.Errorf("provider %s: encode spec: %w", result.Name, err)
	}
	metadata := map[string]any{"name": result.Name}
	labels, err := i.registrationAttribution(ctx, result.Name, component)
	if err != nil {
		return err
	}
	if len(labels) > 0 {
		metadata["labels"] = labels
	}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "Provider",
		"metadata":   metadata,
		"spec":       raw,
	}}
	if _, err := i.Status.Apply(ctx, write.SubjectComponentRegistry, write.Session{}, write.PartSpec, document); err != nil {
		return fmt.Errorf("register provider %s: %w", result.Name, err)
	}
	return nil
}

// registrationAttribution returns the attribution labels one Provider write
// carries (C-02, C-47). A first registration takes this component's identity;
// an existing registration keeps what was written at creation, because
// attribution does not change after the object exists.
func (i *Installer) registrationAttribution(ctx context.Context, name string, component *unstructured.Unstructured) (map[string]any, error) {
	resource, err := i.providerResource()
	if err != nil {
		return nil, err
	}
	current, err := resource.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return map[string]any{
			markers.ManagedBy: write.ManagedByValue,
			markers.OwnerUID:  string(component.GetUID()),
		}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read provider %s: %w", name, err)
	}
	labels := map[string]any{}
	for _, key := range []string{markers.ManagedBy, markers.OwnerUID} {
		if value := current.GetLabels()[key]; value != "" {
			labels[key] = value
		}
	}
	return labels, nil
}

// providerResource resolves the Provider client.
func (i *Installer) providerResource() (dynamic.ResourceInterface, error) {
	plural, ok := i.Resources[schema.GroupKind{Group: api.Group, Kind: "Provider"}]
	if !ok {
		return nil, errors.New("installer has no resource name for Provider")
	}
	return i.Dynamic.Resource(schema.GroupVersionResource{
		Group:    api.Group,
		Version:  v1beta1.GroupVersion.Version,
		Resource: plural,
	}), nil
}

// resource resolves the system component client.
func (i *Installer) resource() (dynamic.ResourceInterface, error) {
	plural, ok := i.Resources[schema.GroupKind{Group: api.Group, Kind: "SystemComponent"}]
	if !ok {
		return nil, errors.New("installer has no resource name for SystemComponent")
	}
	return i.Dynamic.Resource(schema.GroupVersionResource{
		Group:    api.Group,
		Version:  v1beta1.GroupVersion.Version,
		Resource: plural,
	}), nil
}

// writeStatus applies the component status only when it differs from the stored
// one, so an unchanged round writes nothing (C-06).
func (i *Installer) writeStatus(ctx context.Context, name string, status v1beta1.ObjectStatus, current *unstructured.Unstructured) error {
	document, err := statusDocument(status)
	if err != nil {
		return fmt.Errorf("component %s: render status: %w", name, err)
	}
	stored, _, err := unstructured.NestedMap(current.Object, "status")
	if err != nil {
		return fmt.Errorf("component %s: read status: %w", name, err)
	}
	if sameJSON(stored, document) {
		return nil
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata":   map[string]any{"name": name},
		"status":     document,
	}}
	if _, err := i.Status.Apply(ctx, write.SubjectBackupReconciler, write.Session{}, write.PartStatus, object); err != nil {
		return fmt.Errorf("component %s: write status: %w", name, err)
	}
	return nil
}

// statusDocument renders the status as the map the dynamic client writes.
func statusDocument(status v1beta1.ObjectStatus) (map[string]any, error) {
	encoded, err := json.Marshal(status)
	if err != nil {
		return nil, err
	}
	document := map[string]any{}
	if err := json.Unmarshal(encoded, &document); err != nil {
		return nil, err
	}
	if _, present := document["conditions"]; !present {
		document["conditions"] = []any{}
	}
	return document, nil
}

// existingConditions reads the stored condition list.
func existingConditions(object *unstructured.Unstructured) []metav1.Condition {
	raw, found, err := unstructured.NestedSlice(object.Object, "status", "conditions")
	if err != nil || !found {
		return nil
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil
	}
	var conditions []metav1.Condition
	if err := json.Unmarshal(encoded, &conditions); err != nil {
		return nil
	}
	return conditions
}

// sameJSON compares two decoded JSON values by their encoding.
func sameJSON(left, right any) bool {
	leftEncoded, err := json.Marshal(left)
	if err != nil {
		return false
	}
	rightEncoded, err := json.Marshal(right)
	if err != nil {
		return false
	}
	return string(leftEncoded) == string(rightEncoded)
}
