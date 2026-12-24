package extension

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sort"
	"time"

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
	"github.com/tsic404/kosd/pkg/windowrouting"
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
	// Namespace is the installation namespace holding the contribution
	// inventories and release records (KOSD-C-116). Empty selects
	// api.SystemNamespace.
	Namespace string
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
	// ConsoleOrigin is the validated KOSD_CONSOLE_ORIGIN of this deployment
	// (KOSD-C-130). Empty leaves App contributions inactive.
	ConsoleOrigin string
	// Claims is the authoritative origin claim registry (KOSD-C-130). An
	// unreadable registry keeps App contributions out of service.
	Claims windowrouting.ClaimStore
	// Log records preference bookkeeping failures; nil discards them.
	Log *slog.Logger
}

// systemNamespace is the namespace the installation keeps its own records in.
func (i *Installer) systemNamespace() string {
	if i.Namespace != "" {
		return i.Namespace
	}
	return api.SystemNamespace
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
	// Record the installation facts of the live components before the gate
	// judges any deletion: a component whose record cannot be written is not a
	// live substitute, and a component without a record is not served (C-102).
	// This read ignores the gate's held set, so it sees every live component.
	live, err := i.readComponents(ctx, nil)
	if err != nil {
		return nil, err
	}
	// The inventory each component carries before this pass writes anything is
	// the only state a rollback can restore: a snapshot taken after the
	// pre-registration would restore the pre-registration itself (C-102).
	previousRecords, snapshotErrors := i.readInventories(ctx, live.requests)
	previousActive, previousErrors, previousUnconfirmed := i.activatedInventories(ctx, previousRecords, live.requests)
	for index := range live.requests {
		// A component whose standing record cannot be read cannot be taken back:
		// it is not recorded and not served this round, so nothing it would have
		// written can escape a rollback (C-102).
		if failure, failed := snapshotErrors[live.requests[index].Name]; failed {
			live.requests[index].RecordError = failure
		}
		if failure, failed := previousErrors[live.requests[index].Name]; failed {
			live.requests[index].PreviousError = failure
		}
	}
	recordErrors := i.recordInstallations(ctx, live.requests)
	for name, failure := range snapshotErrors {
		if _, known := recordErrors[name]; !known {
			recordErrors[name] = failure
		}
	}
	for index := range live.requests {
		if failure, failed := recordErrors[live.requests[index].Name]; failed {
			live.requests[index].RecordError = failure
		}
	}
	// The served facts are written before anything is published: a component
	// whose record cannot be written is not in service, so it is neither a
	// provider nor a substitute for a capability this round (C-28, C-102). Only
	// the components this pass actually serves are recorded, providers before
	// their dependents, so a failure never leaves a downstream fact behind. The
	// records standing before the pass are kept, because this first evaluation
	// cannot see a held instance the gate may prefer over a live candidate.
	_, serving, err := i.serve(ctx, live, live.requests, nil, previousActive, previousUnconfirmed)
	if err != nil {
		return nil, err
	}
	// The gate runs first: a component whose deletion nothing blocks leaves the
	// install set in this same pass, and one a dependent holds stays installed
	// with the blocked condition already on it (C-17, C-48).
	gate := &Gate{
		Dynamic:    i.Dynamic,
		Resources:  i.Resources,
		Status:     i.Status,
		Artifacts:  i.Artifacts,
		References: i.References,
		Serving:    serving,
		Namespace:  i.systemNamespace(),
	}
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
	// The first read and the first evaluation only cover the live components, so
	// the snapshot above misses a deleting instance the gate keeps. Its inventory
	// is read here, before the second evaluation records it, so a rollback can
	// restore what the pass is about to write for it (C-102).
	added := make([]Request, 0, len(read.requests))
	for _, request := range read.requests {
		before, known := previousRecords[request.Name]
		if !known || before.uid != types.UID(request.UID) {
			added = append(added, request)
		}
	}
	if len(added) > 0 {
		keptBefore, keptErrors := i.readInventories(ctx, added)
		for name, before := range keptBefore {
			previousRecords[name] = before
		}
		for name, failure := range keptErrors {
			if _, known := recordErrors[name]; !known {
				recordErrors[name] = failure
			}
			for index := range read.requests {
				if read.requests[index].Name == name {
					read.requests[index].RecordError = failure
				}
			}
		}
	}
	previousActive, previousErrors, previousUnconfirmed = i.activatedInventories(ctx, previousRecords, read.requests)
	for index := range read.requests {
		if failure, failed := previousErrors[read.requests[index].Name]; failed {
			read.requests[index].PreviousError = failure
		}
	}
	// The second read builds fresh requests; keep the record outcome the gate
	// already judged by, so the assessment excludes the same components.
	for index := range read.requests {
		if failure, failed := recordErrors[read.requests[index].Name]; failed {
			read.requests[index].RecordError = failure
		}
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
	var writeErrors []error
	var released *Release
	for index := range releases {
		if releases[index].Held != nil {
			heldContributions[releases[index].Name] = *releases[index].Held
		}
	}
	if len(releases) > 0 {
		released = &releases[0]
	}
	// The final set is recorded before it is published: a component the gate
	// keeps is served here too, so every instance in the projection has the fact
	// that names it and a failed write removes it from the projection instead of
	// publishing it unrecorded (C-28, C-102).
	assessment, _, err := i.serve(ctx, read, requests, heldContributions, previousActive, previousUnconfirmed)
	if err != nil {
		return nil, err
	}
	if rollbackErr := i.rollbackUnpublished(ctx, previousRecords, assessment); rollbackErr != nil {
		return nil, rollbackErr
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
		// The process releases the old instance before this projection is
		// published, so the components that only become eligible now must record
		// their facts first: a released projection is recorded like any other
		// (C-102).
		releasedSnapshot, releasedSnapshotErrors := i.readInventories(ctx, requests)
		_ = releasedSnapshot
		for name, failure := range releasedSnapshotErrors {
			if _, known := recordErrors[name]; !known {
				recordErrors[name] = failure
			}
			for index := range requests {
				if requests[index].Name == name {
					requests[index].RecordError = failure
				}
			}
		}
		releasedAssessment, err = i.serveAssessment(ctx, read, requests, remaining, previousActive, previousUnconfirmed, i.evaluate(ctx, requests, remaining, previousActive, previousUnconfirmed))
		if err != nil {
			return nil, err
		}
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
	for _, result := range assessment.Components {
		object := read.objects[result.Name]
		if object == nil {
			continue
		}
		status := StatusFor(result, existingConditions(object))
		if err := i.writeStatus(ctx, result.Name, status, object); err != nil {
			writeErrors = append(writeErrors, err)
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
		// publishedRelease records that the callback already handed the released
		// projection out: an error after that point leaves the released facts
		// online, so they may not be taken back as if nothing was published
		// (C-102).
		publishedRelease := false
		withdraw := func() error {
			if i.Publish == nil {
				return errors.New("installer cannot withdraw a released component without a projection")
			}
			if i.Controllers != nil {
				i.Controllers.SetEnabled(released.Name, false)
			}
			i.Publish(releasedAssessment.Registry)
			publishedRelease = true
			return gate.FinishRelease(ctx, released.Component)
		}
		judged, blocking, err := gate.CommitRelease(ctx, released.Component, withdraw)
		if err != nil {
			// The release did not finish. Before the callback the released
			// projection never left the pass, so no record of it may stay; after
			// the callback that projection is online and only the records it does
			// not serve are taken back (C-102).
			online := Assessment{}
			if publishedRelease {
				online = releasedAssessment
			}
			writeErrors = append(writeErrors, i.rollbackUnpublished(ctx, previousRecords, online))
			return nil, errors.Join(append(writeErrors, err)...)
		}
		if !judged || len(blocking) > 0 {
			// The release did not run, so the projection it would have published
			// is not served: the facts written for it are taken back, and the
			// components it would have made eligible keep the records they had
			// (C-102).
			// Every record this pass wrote outside the projection it returns is
			// taken back to the inventory that stood before the pass: the released
			// projection was recorded but never published, so nothing may keep a
			// fact or a class handover that only it would have served (C-102).
			// A rollback that could not finish leaves records that the returned
			// projection does not serve, so the pass fails instead of handing out
			// a projection that disagrees with what is stored (C-102).
			if rollbackErr := i.rollbackUnpublished(ctx, previousRecords, assessment); rollbackErr != nil {
				writeErrors = append(writeErrors, rollbackErr)
				return nil, errors.Join(writeErrors...)
			}
			if err := gate.NoteReleaseBlocked(ctx, released.Component, blocking, released.Cause); err != nil {
				return nil, err
			}
			return &Installation{components: assessment.Components, registry: assessment.Registry, declared: assessment.DeclaredObjectClasses}, errors.Join(writeErrors...)
		}
		// The retained pass recorded components the released projection leaves
		// out (a registration that failed on the second evaluation, an instance
		// the release withdraws), so those facts are taken back before the
		// released projection is handed out. The released instance is not
		// restored: the release cleared its inventory on purpose (C-102).
		remaining := make(map[string]inventoryBefore, len(previousRecords))
		for name, before := range previousRecords {
			if name != released.Name {
				remaining[name] = before
			}
		}
		if rollbackErr := i.rollbackUnpublished(ctx, remaining, releasedAssessment); rollbackErr != nil {
			writeErrors = append(writeErrors, rollbackErr)
			return nil, errors.Join(writeErrors...)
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
	return phaseContributing(result.Phase)
}

// phaseContributing reports whether a component phase keeps its declared
// contributions active (KOSD-C-28).
func phaseContributing(phase string) bool {
	switch phase {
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
// markInstallationRecorded keeps the fact that a pass verified this component's
// package. The annotation is written once; a component that already carries it
// costs no request.
func (i *Installer) markInstallationRecorded(ctx context.Context, object *unstructured.Unstructured) error {
	if object == nil {
		return nil
	}
	if object.GetAnnotations()[AnnotationInstallationRecorded] != "" {
		return nil
	}
	resource, known := i.Resources[schema.GroupKind{Group: api.Group, Kind: "SystemComponent"}]
	if !known {
		return nil
	}
	recordedAt := time.Now().UTC().Format(time.RFC3339)
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, AnnotationInstallationRecorded, recordedAt)
	if _, err := i.Dynamic.Resource(schema.GroupVersionResource{Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: resource}).
		Patch(ctx, object.GetName(), types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("record the installation of %s: %w", object.GetName(), err)
	}
	return nil
}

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

// serve evaluates one component set and records the served facts of everything
// it publishes, providers before their dependents (C-28, C-102). The two happen
// together because either alone can lie: a projection without the fact that
// names it is an instance the release cannot attribute, and a fact without the
// projection claims service the round did not provide. A component whose fact
// cannot be written leaves the served set for this round, because the next
// evaluation no longer admits it, and the projection is rebuilt from that
// reduced set before it is published.
func (i *Installer) serve(ctx context.Context, read componentRead, requests []Request, held map[string]Loaded, previous map[string]Registered, unconfirmed map[string]error) (Assessment, map[string]bool, error) {
	assessment, err := i.serveAssessment(ctx, read, requests, held, previous, unconfirmed, i.evaluate(ctx, requests, held, previous, unconfirmed))
	if err != nil {
		return Assessment{}, nil, err
	}
	serving := make(map[string]bool, len(assessment.Components))
	for _, result := range assessment.Components {
		serving[result.Name] = result.HasVerifiedPackage && result.HasMetDependencies && isContributing(result)
	}
	return assessment, serving, nil
}

// serveAssessment records the served facts of one evaluated set and returns the
// set the write outcomes leave: a component whose fact cannot be written leaves
// the set, the projection is rebuilt and the remaining facts are recorded again
// (C-28, C-102). Both the pass and the projection a release publishes run
// through it, so neither can publish an instance it did not record.
func (i *Installer) serveAssessment(ctx context.Context, read componentRead, requests []Request, held map[string]Loaded, previous map[string]Registered, unconfirmed map[string]error, assessment Assessment) (Assessment, error) {
	for round := 0; ; round++ {
		if err := i.withholdUnservedClasses(ctx, &assessment); err != nil {
			return Assessment{}, err
		}
		failures := i.recordServed(ctx, read, assessment)
		if len(failures) == 0 || round >= len(requests) {
			break
		}
		for index := range requests {
			if failure, failed := failures[requests[index].Name]; failed {
				requests[index].RecordError = failure
			}
		}
		assessment = i.evaluate(ctx, requests, held, previous, unconfirmed)
	}
	return assessment, nil
}

// evaluate runs the install rules with this process's deployment facts.
func (i *Installer) evaluate(ctx context.Context, requests []Request, held map[string]Loaded, previous map[string]Registered, unconfirmed map[string]error) Assessment {
	return i.evaluateWithClaims(ctx, requests, held, i.Claims, previous, unconfirmed)
}

// evaluateReadOnly runs the same rules for the upgrade preflight, which must
// not write the origin claim registry (KOSD-C-130).
func (i *Installer) evaluateReadOnly(ctx context.Context, requests []Request, held map[string]Loaded) Assessment {
	return i.evaluateWithClaims(ctx, requests, held, nil, nil, nil)
}

func (i *Installer) evaluateWithClaims(ctx context.Context, requests []Request, held map[string]Loaded, claims windowrouting.ClaimStore, previous map[string]Registered, unconfirmed map[string]error) Assessment {
	return EvaluateWithOptions(ctx, requests, i.frameworks(), held, EvaluationOptions{
		ConsoleOrigin:       i.ConsoleOrigin,
		EnforceAppOrigins:   true,
		Claims:              claims,
		Previous:            previous,
		PreviousUnconfirmed: unconfirmed,
	})
}

// activatedInventories selects the served contribution records a pass reads as
// the versions active before it (KOSD-C-73:19, KOSD-C-102). A snapshot only
// applies to the same component UID, and a record that does not carry the
// complete declaration facts recovers its version from the existing Provider
// registration (when it names none) and its framework range and permissions
// from the artifact whose verified digest the record carries. A non-empty
// version alone is not enough: a record written before the framework range and
// permissions were stored still lacks them and must not stand in as a complete
// served snapshot. A component whose served version cannot be confirmed is
// reported in failures instead of failing the whole pass: only that component
// and its dependents lose service while its inventory stays.
func (i *Installer) activatedInventories(ctx context.Context, records map[string]inventoryBefore, requests []Request) (map[string]Registered, map[string]error, map[string]error) {
	current := make(map[string]types.UID, len(requests))
	withdrawing := make(map[string]bool, len(requests))
	for _, request := range requests {
		current[request.Name] = types.UID(request.UID)
		// A disable or deletion withdraws contributions; it publishes no
		// candidate, so it does not need the served version to roll back
		// (KOSD-C-28, KOSD-C-130).
		withdrawing[request.Name] = request.IsDisabled || request.IsTerminating
	}
	active := make(map[string]Registered, len(records))
	failures := make(map[string]error)
	unconfirmed := make(map[string]error)
	for name, before := range records {
		if !before.found || !before.registered.ServedFacts() {
			continue
		}
		if uid, known := current[name]; !known || before.uid != uid {
			continue
		}
		registered := before.registered
		if !registered.FactsRecorded && !withdrawing[name] {
			if registered.Version == "" {
				version, err := i.providerVersion(ctx, name, before.uid)
				if err != nil {
					failures[name] = fmt.Errorf("served version could not be confirmed: %w", err)
					continue
				}
				registered.Version = version
			}
			recovered, err := i.recoverLegacyDeclaration(ctx, registered)
			if err != nil {
				unconfirmed[name] = fmt.Errorf("served declaration could not be recovered and is retried next pass: %w", err)
				continue
			}
			registered = recovered
		}
		active[name] = registered
	}
	return active, failures, unconfirmed
}

// recoverLegacyDeclaration fills the served version, framework range and
// permissions a contribution inventory written before those fields existed did
// not record (KOSD-C-73:19, KOSD-C-102). The artifact must verify to the digest
// the inventory names and declare the same identifier (and version when known),
// so the recovered facts provably belong to the served artifact instead of a
// candidate or a default. A record that cannot be recovered stays untouched and
// out of service; the next pass tries again instead of storing defaults.
func (i *Installer) recoverLegacyDeclaration(ctx context.Context, registered Registered) (Registered, error) {
	if registered.Digest == "" || i.Artifacts == nil {
		return registered, errors.New("the served inventory names no package digest")
	}
	source, ok := i.Artifacts.(DigestArtifacts)
	if !ok {
		return registered, errors.New("the artifact source cannot resolve a package by digest")
	}
	content, err := source.FetchDigest(ctx, registered.Digest)
	if err != nil {
		return registered, fmt.Errorf("read the served artifact %s: %w", registered.Digest, err)
	}
	artifact, err := (Package{Digest: registered.Digest, Content: content}).Verify()
	if err != nil {
		return registered, fmt.Errorf("verify the served artifact %s: %w", registered.Digest, err)
	}
	loaded, err := artifact.Declaration.Load()
	if err != nil {
		return registered, fmt.Errorf("load the served declaration of %s: %w", registered.Digest, err)
	}
	if loaded.Identifier != registered.Identifier {
		return registered, fmt.Errorf("the served artifact %s declares %s, not %s", registered.Digest, loaded.Identifier, registered.Identifier)
	}
	if registered.Version != "" && loaded.Version != registered.Version {
		return registered, fmt.Errorf("the served artifact %s declares version %s, not %s", registered.Digest, loaded.Version, registered.Version)
	}
	registered.Version = loaded.Version
	registered.FrameworkVersion = loaded.FrameworkVersion
	registered.Permissions = append([]Permission(nil), loaded.Permissions...)
	return registered, nil
}

// providerVersion recovers the served version of a legacy inventory from the
// Provider registration written for the same component instance (KOSD-C-47,
// KOSD-C-73:19). It never falls back to the candidate's version.
func (i *Installer) providerVersion(ctx context.Context, name string, uid types.UID) (string, error) {
	resource, err := i.providerResource()
	if err != nil {
		return "", nil
	}
	provider, err := resource.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read provider %s: %w", name, err)
	}
	if owner := provider.GetLabels()[markers.OwnerUID]; owner != "" && owner != string(uid) {
		return "", nil
	}
	componentRef, _, err := unstructured.NestedString(provider.Object, "spec", "componentRef")
	if err != nil {
		return "", fmt.Errorf("provider %s: read spec.componentRef: %w", name, err)
	}
	if componentRef != "" && componentRef != name {
		return "", nil
	}
	version, _, err := unstructured.NestedString(provider.Object, "spec", "version")
	if err != nil {
		return "", fmt.Errorf("provider %s: read spec.version: %w", name, err)
	}
	return version, nil
}

// readInventories reads the inventory standing before the pass for every
// component it may record, so a fact written for a component the final set does
// not publish can be taken back (C-102).
func (i *Installer) readInventories(ctx context.Context, requests []Request) (map[string]inventoryBefore, map[string]error) {
	previous := make(map[string]inventoryBefore, len(requests))
	failures := make(map[string]error)
	for _, request := range requests {
		registered, found, err := readRegistered(ctx, i.Dynamic, i.systemNamespace(), types.UID(request.UID))
		if err != nil {
			// Without the standing record this pass could not restore what it
			// overwrote, so the component stays out of service this round.
			failures[request.Name] = err
			continue
		}
		previous[request.Name] = inventoryBefore{registered: registered, found: found, uid: types.UID(request.UID)}
	}
	return previous, failures
}

// restoreRegistered writes one component's inventory exactly as it stood before
// the pass. It bypasses the rule that keeps a served record from being
// downgraded, because the point here is to take back a served fact the round
// wrote for a component it did not publish (C-102).
func restoreRegistered(ctx context.Context, writer *write.Writer, namespace string, uid types.UID, registered Registered) error {
	if writer == nil || uid == "" {
		return nil
	}
	stored, current, found, err := readRegisteredObject(ctx, writer.Dynamic, namespace, uid)
	if err != nil {
		return err
	}
	if found && attributionOf(stored) != markers.AttributionManaged {
		// The record cannot be rewritten; leaving it is the closest state to the
		// one it carried before the pass (C-02).
		return nil
	}
	if found && reflect.DeepEqual(current, registered) {
		return nil
	}
	encoded, err := json.Marshal(registered)
	if err != nil {
		return fmt.Errorf("encode the contribution inventory: %w", err)
	}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ContributionName(uid),
			"namespace": namespace,
			"labels":    map[string]any{ContributionLabel: string(uid)},
		},
		"data": map[string]any{ContributionKey: string(encoded)},
	}}
	if _, err := writer.Apply(ctx, write.SubjectInstaller, write.Session{}, write.PartObject, document); err != nil {
		return fmt.Errorf("restore the contribution inventory: %w", err)
	}
	return nil
}

// inventoryBefore is the record one component carried before the pass wrote it.
type inventoryBefore struct {
	registered Registered
	found      bool
	uid        types.UID
}

// rollbackUnpublished takes back the served facts of every component the final
// set does not publish. The first evaluation cannot see a held instance the gate
// keeps, so a candidate it served may lose its identifier to that instance and
// must not keep a record of service it never gave: the record standing before
// the pass is restored, and a record the pass created is removed (C-102).
func (i *Installer) rollbackUnpublished(ctx context.Context, previous map[string]inventoryBefore, published Assessment) error {
	var failures []error
	kept := make(map[string]bool, len(published.Components))
	for _, result := range published.Components {
		// Only a component this round serves publishes a fact; one the final set
		// leaves out (a duplicate, a missing dependency, a failed record) may not
		// keep a record of service it did not give.
		kept[result.Name] = result.HasVerifiedPackage && result.HasMetDependencies && isContributing(result)
	}
	expected := make(map[string]Registered, len(published.Components))
	for _, result := range published.Components {
		if !kept[result.Name] {
			continue
		}
		expected[result.Name] = servedRegistered(result)
	}
	for name, before := range previous {
		if want, publishedNow := expected[name]; publishedNow {
			// A component the round still publishes keeps the facts this
			// projection serves: another projection's handover of its classes is
			// not what it serves now, and an older inventory is not either
			// (C-102).
			current, found, err := readRegistered(ctx, i.Dynamic, i.systemNamespace(), before.uid)
			if err == nil && found && sameRegisteredFacts(current, want) {
				continue
			}
			if err := writeRegistered(ctx, i.Status, i.systemNamespace(), before.uid, want); err != nil {
				failures = append(failures, fmt.Errorf("rewrite the contribution inventory of %s: %w", name, err))
			}
			continue
		}
		if before.found {
			if err := restoreRegistered(ctx, i.Status, i.systemNamespace(), before.uid, before.registered); err != nil && !errors.Is(err, errInventoryUnmanaged) {
				failures = append(failures, fmt.Errorf("restore the contribution inventory of %s: %w", name, err))
			}
			continue
		}
		if err := clearRegistered(ctx, i.Dynamic, i.Status, i.systemNamespace(), before.uid); err != nil {
			failures = append(failures, fmt.Errorf("drop the unpublished inventory of %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

// recordServed writes the served facts of one evaluated set and returns the
// components whose write failed. A component is recorded only after every
// dependency this round records is already recorded: a dependency that fails
// removes its dependents from service, so writing them first would leave a
// served fact for a component the same round then stops serving (C-28, C-102).
func (i *Installer) recordServed(ctx context.Context, read componentRead, assessment Assessment) map[string]error {
	pending := make(map[string]ComponentResult, len(assessment.Components))
	order := make([]string, 0, len(assessment.Components))
	for _, result := range assessment.Components {
		// Only a component whose contributions this round actually activated is
		// served: a terminating one a dependent holds keeps its contributions
		// through its record, and one whose dependencies never met served
		// nothing to record (C-28, C-102).
		if !result.HasVerifiedPackage || !result.HasMetDependencies || !isContributing(result) || read.objects[result.Name] == nil {
			continue
		}
		pending[result.Name] = result
		order = append(order, result.Name)
	}
	if len(pending) == 0 {
		return nil
	}
	sort.Strings(order)
	byIdentifier := make(map[string]string, len(pending))
	byCapability := make(map[string][]string, len(pending))
	for name, result := range pending {
		if result.Identifier != "" {
			byIdentifier[result.Identifier] = name
		}
		for _, capability := range result.Contributions.Capabilities.Items {
			byCapability[capability.Name] = append(byCapability[capability.Name], name)
		}
	}
	recorded := make(map[string]bool, len(pending))
	failures := make(map[string]error)
	// The fact that this installation served outlives the round: an unreadable
	// package rewrites the status and a failed inventory write leaves no record,
	// so neither can prove the installation later (C-102).
	for name := range pending {
		if err := i.markInstallationRecorded(ctx, read.objects[name]); err != nil {
			failures[name] = err
		}
	}
	// skipped names the components this round will not record because a
	// dependency of theirs is not recorded: their dependents are skipped too, so
	// a failure is never mistaken for a cycle and written anyway (C-28).
	skipped := make(map[string]bool, len(pending))
	waiting := order
	for len(waiting) > 0 {
		next := make([]string, 0, len(waiting))
		for _, name := range waiting {
			obstructed, blocked := servedDependencyState(pending[name], pending, byIdentifier, byCapability, recorded, failures, skipped)
			if blocked {
				// The dependency failed, and the reduced set removes this
				// component with it: recording it now would outlive the service.
				skipped[name] = true
				continue
			}
			if obstructed {
				next = append(next, name)
				continue
			}
			if err := i.recordServedFacts(ctx, read.objects[name], pending[name]); err != nil {
				failures[name] = err
				continue
			}
			recorded[name] = true
		}
		if len(next) == len(waiting) {
			// Every remaining component waits on another one here. A real cycle
			// leaves no order, but one that also waits on a provider that failed
			// has nothing to serve: only the components whose whole closure is
			// inside this waiting set are recorded by name (C-28).
			hopeless := hopelessComponents(next, pending, byIdentifier, byCapability, failures, skipped)
			for _, name := range next {
				if hopeless[name] {
					continue
				}
				if err := i.recordServedFacts(ctx, read.objects[name], pending[name]); err != nil {
					failures[name] = err
					continue
				}
				recorded[name] = true
				// A component recorded here can unblock the ones that waited on
				// it only in the next round; this round keeps them unrecorded.
			}
			break
		}
		waiting = next
	}
	if len(failures) == 0 {
		return nil
	}
	return failures
}

// hopelessComponents names the components in one waiting set whose dependency
// closure reaches a provider that failed or was skipped. They are not a cycle
// with nothing else to wait for: writing them by name would give them a served
// fact for a service their chain never provided (C-28).
func hopelessComponents(waiting []string, pending map[string]ComponentResult, byIdentifier map[string]string, byCapability map[string][]string, failures map[string]error, skipped map[string]bool) map[string]bool {
	inSet := make(map[string]bool, len(waiting))
	for _, name := range waiting {
		inSet[name] = true
	}
	hopeless := make(map[string]bool, len(waiting))
	var reaches func(name string, seen map[string]bool) bool
	reaches = func(name string, seen map[string]bool) bool {
		if seen[name] {
			return false
		}
		seen[name] = true
		result := pending[name]
		for _, requirement := range result.Dependencies.Components {
			dependency, known := byIdentifier[requirement.Identifier]
			if !known {
				continue
			}
			if failures[dependency] != nil || skipped[dependency] {
				return true
			}
			if reaches(dependency, seen) {
				return true
			}
		}
		for _, requirement := range result.Dependencies.Capabilities {
			for _, provider := range byCapability[requirement.Name] {
				if provider == name {
					continue
				}
				if !contributesRequirement(Loaded{Identifier: pending[provider].Identifier, Contributions: pending[provider].Contributions}, requirement) {
					continue
				}
				// A provider that already failed or was skipped anywhere in the
				// round cannot serve this requirement, whether or not it is part
				// of the waiting set (C-28).
				if failures[provider] != nil || skipped[provider] {
					return true
				}
				if !inSet[provider] {
					continue
				}
				if reaches(provider, seen) {
					return true
				}
			}
		}
		return false
	}
	for _, name := range waiting {
		hopeless[name] = reaches(name, map[string]bool{})
	}
	return hopeless
}

// servedDependencyState reports whether one component's served fact must wait
// (obstructed) or must not be written at all (blocked) because a dependency of
// it is recorded in this same round. A dependency outside the set being
// recorded is answered by history and does not order this write.
func servedDependencyState(result ComponentResult, pending map[string]ComponentResult, byIdentifier map[string]string, byCapability map[string][]string, recorded map[string]bool, failures map[string]error, skipped map[string]bool) (bool, bool) {
	check := func(dependency string) (bool, bool) {
		if _, inRound := pending[dependency]; !inRound {
			return false, false
		}
		if _, failed := failures[dependency]; failed {
			return true, true
		}
		if skipped[dependency] {
			// Its own dependency is missing, so it will not serve either: this
			// component cannot be recorded ahead of a service it never gets.
			return true, true
		}
		return !recorded[dependency], false
	}
	obstructed := false
	for _, requirement := range result.Dependencies.Components {
		dependency, known := byIdentifier[requirement.Identifier]
		if !known {
			continue
		}
		wait, blocked := check(dependency)
		if blocked {
			return true, true
		}
		obstructed = obstructed || wait
	}
	for _, requirement := range result.Dependencies.Capabilities {
		// Only the providers that satisfy the declared version can carry this
		// requirement: another version of the same capability says nothing about
		// whether it is met (C-28).
		satisfying := make([]string, 0, len(byCapability[requirement.Name]))
		for _, provider := range byCapability[requirement.Name] {
			if provider == result.Name {
				continue
			}
			if contributesRequirement(Loaded{Identifier: pending[provider].Identifier, Contributions: pending[provider].Contributions}, requirement) {
				satisfying = append(satisfying, provider)
			}
		}
		if len(satisfying) == 0 {
			continue
		}
		servedHere := false
		waitingHere := false
		failedHere := false
		for _, provider := range satisfying {
			switch {
			case recorded[provider]:
				servedHere = true
			case failures[provider] != nil || skipped[provider]:
				failedHere = true
			default:
				waitingHere = true
			}
		}
		switch {
		case servedHere:
			// A satisfying provider is recorded already, so another one failing
			// this round does not decide this component.
		case waitingHere:
			// Another satisfying provider may still be recorded: wait for it.
			obstructed = true
		case failedHere:
			return true, true
		}
	}
	return obstructed, false
}

// recordServedFacts writes one component's served facts: the effective
// contributions, the dependencies it registered, the digest it was served from
// and the served flag that keeps a later release from attributing more
// (C-102). An unchanged record is not rewritten.
func (i *Installer) recordServedFacts(ctx context.Context, object *unstructured.Unstructured, result ComponentResult) error {
	registered := servedRegistered(result)
	return writeRegistered(ctx, i.Status, i.systemNamespace(), object.GetUID(), registered)
}

// servedRegistered is the inventory one evaluated component records. When the
// pass only filtered the public projection of a restored version, the complete
// served snapshot stands in storage instead of the trimmed projection, so a
// failed upgrade cannot erase historical served facts (KOSD-C-73:19,
// KOSD-C-102).
func servedRegistered(result ComponentResult) Registered {
	if result.preserved != nil {
		preserved := *result.preserved
		preserved.Served = true
		preserved.FactsRecorded = true
		return preserved
	}
	return Registered{
		Identifier:       result.Identifier,
		Version:          result.Version,
		FrameworkVersion: result.FrameworkVersion,
		Permissions:      append([]Permission(nil), result.Permissions...),
		Contributions:    result.Contributions,
		Dependencies:     result.Dependencies,
		Retention:        result.Retention,
		Served:           true,
		Digest:           result.Digest,
	}
}

// recordInstallations writes the pre-registration of every package that
// verifies, and the installation epoch that bounds provable history. It runs
// before the assessment serves anything, so an installation the kernel cannot
// record never becomes a component the release has to attribute data to
// (C-102). A package that fails to verify is left to the assessment, which
// reports it on the component.
func (i *Installer) recordInstallations(ctx context.Context, requests []Request) map[string]error {
	// The epoch is the first moment this kernel recorded installations before
	// serving them. A component created before it has no provable history, so a
	// missing served record cannot prove it never served (C-102).
	if _, _, err := ensureInstallationEpoch(ctx, i.Status, i.systemNamespace()); err != nil {
		i.logger().Error("record the installation epoch", "error", err)
	}
	failures := make(map[string]error)
	for index := range requests {
		request := &requests[index]
		if request.IsAdopted || request.Package == nil || request.FetchError != nil || request.RecordError != nil {
			continue
		}
		artifact, err := request.Package.Verify()
		if err != nil {
			continue
		}
		loaded, err := artifact.Declaration.Load()
		if err != nil {
			continue
		}
		registered := Registered{
			Identifier:       loaded.Identifier,
			Version:          loaded.Version,
			FrameworkVersion: loaded.FrameworkVersion,
			Permissions:      append([]Permission(nil), loaded.Permissions...),
			Contributions:    loaded.Contributions,
			Dependencies:     loaded.Dependencies,
			Retention:        loaded.Retention,
			Digest:           artifact.Digest,
		}
		if err := writeRegistered(ctx, i.Status, i.systemNamespace(), types.UID(request.UID), registered); err != nil {
			// A record that cannot carry this round's facts keeps the component
			// out of service instead of serving under a record naming something
			// else; a record that already matches is not a failure (C-02, C-102).
			request.RecordError = err
			failures[request.Name] = err
		}
	}
	return failures
}
