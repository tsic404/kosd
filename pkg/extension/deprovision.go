package extension

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/endpoint"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// ComponentFinalizer keeps a system component visible while another object
// still depends on it (C-17, C-48). It is written by the component reconciler,
// the subject that also writes the component status (C-03).
const ComponentFinalizer = "kos.tsic.top/system-component"

// AnnotationInstallationRecorded marks a component whose package a pass once
// verified. The status condition that records the same fact is rewritten when
// the package becomes unreadable, and an inventory write can fail in the round
// the component served, so neither can prove the installation on its own: the
// annotation is about the installation and survives both (C-102).
const AnnotationInstallationRecorded = "kos.tsic.top/installation-recorded"

// DeprovisionBlocked is the condition of a component whose deletion a hold
// keeps open: a dependent object (C-48), or a declaration that cannot be read
// (C-29).
const (
	// ConditionDeprovisionBlocked reports a blocked deletion.
	ConditionDeprovisionBlocked = "DeprovisionBlocked"
	// ReasonDeprovisionBlocked is its reason when a dependent holds it.
	ReasonDeprovisionBlocked = "DeprovisionBlocked"
	// ReasonDeclarationUnreadable is the reason of an uninstall held by a
	// structurally broken extension declaration (C-29).
	ReasonDeclarationUnreadable = "DeclarationUnreadable"
	// ReasonInstallationRecordMissing is the reason of an uninstall whose
	// component served a verified package but left no registered inventory.
	// The withdrawal has no recorded facts to settle, so it waits rather than
	// claim the installation registered nothing (C-102).
	ReasonInstallationRecordMissing = "InstallationRecordMissing"
	// ReasonInstallationHistoryUnknown is the reason of an uninstall held
	// because the installation boundary is unreadable or the component is not
	// provably younger than it. Unlike the missing-record reason it is re-read
	// every round, so a repaired boundary releases what it proves (C-102).
	ReasonInstallationHistoryUnknown = "InstallationHistoryUnknown"
)

// Gate holds a deleting system component open while another object depends on
// it, and releases the component once nothing does (C-17, C-46, C-48, C-29). It
// reads the dependency edges from every live component's declaration, from the
// applications and Providers that require its capabilities, from extension
// objects that reference its classes, and from the endpoints that reference it.
// A declaration that cannot be read holds its own uninstall until the user
// submits the one-shot release of C-102.
type Gate struct {
	// Dynamic reads the components and the objects that depend on them.
	Dynamic dynamic.Interface
	// Namespace is the installation namespace holding the release records,
	// inventories and residual manifests (KOSD-C-102, KOSD-C-116). Empty selects
	// api.SystemNamespace.
	Namespace string
	// Resources maps a kernel kind to its served resource name.
	Resources map[schema.GroupKind]string
	// Status writes the component condition, finalizers and the residual
	// manifest (C-03, C-29).
	Status *write.Writer
	// Artifacts resolves the package of a live component so its declaration can
	// be read. It is optional while nothing is being deleted; a pending deletion
	// without it fails the round, because the dependents and the retention
	// cannot be judged.
	Artifacts ArtifactSource
	// References orders a release against the pending and stored references of
	// the component (C-101, C-102). A nil value settles nothing and runs the
	// release once the dependency scan is clear.
	References ReferenceRelease
	// Served answers the projection this kernel published, so the control plane
	// judges a substitute against what is actually served rather than a record
	// alone. A nil function leaves the judgement on the record; a function that
	// has published nothing yet reports no serving component (C-28, C-101).
	Served func() *Registry
	// Serving names the live components whose contributions the current install
	// pass actually serves: verified, recorded and contributing. A component
	// whose served facts could not be written is not serving, so it is no
	// substitute for a capability this round (C-28, C-102). The control plane
	// leaves it nil and the gate reads the recorded facts instead.
	Serving map[string]bool
}

// systemNamespace is the namespace the installation keeps its own records in.
func (g *Gate) systemNamespace() string {
	if g.Namespace != "" {
		return g.Namespace
	}
	return api.SystemNamespace
}

// ReferenceRelease settles the pending writes of one component and runs its
// release under the same gate (C-101). A component release has no partial
// answer: the returned referrers still block it.
type ReferenceRelease interface {
	// Referrers lists the stored references that name the target.
	Referrers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error)
	// Release settles the pending writes, then runs release when no referrer
	// remains, and reports the referrers that still block it.
	Release(ctx context.Context, target write.Ref, stored func(context.Context) ([]v1beta1.ObjectRef, error), release func() error) ([]v1beta1.ObjectRef, error)
}

// Blocked is one component a hold kept from being removed. A dependent-driven
// hold names every dependent; a hold for an unreadable declaration names none,
// because its edges cannot be read.
type Blocked struct {
	// Name is the component's object name.
	Name string
	// Dependents are the objects that reference it, ordered. The list is empty
	// when the hold comes from an unreadable declaration.
	Dependents []write.Ref
	// Held is the registered contribution inventory that keeps an unreadable
	// component in service while the gate holds it (C-102). It is nil when the
	// component's declaration is readable or no inventory was recorded.
	Held *Loaded
}

// Release is one component whose one-shot release cleared the dependency and
// reference checks of C-101 and C-102. Its contributions leave the served set
// before the abandonment manifest is written and the finalizer is released.
type Release struct {
	// Name is the component's object name.
	Name string
	// Component is the deleting object the release settles.
	Component *unstructured.Unstructured
	// Held is the registered inventory that must leave the served set only
	// inside the reference gate's lock (C-102).
	Held *Loaded
	// Cause is the unreadable declaration the release answers.
	Cause error
}

// Reconcile keeps the gate on every managed component, blocks the deletion of a
// component that still has dependents and releases one that has none. It
// returns the components it held open.
func (g *Gate) Reconcile(ctx context.Context) ([]Blocked, []Release, error) {
	if g.Dynamic == nil || g.Status == nil {
		return nil, nil, errors.New("component gate needs a dynamic client and a status writer")
	}
	components, err := g.list(ctx, "SystemComponent")
	if err != nil {
		return nil, nil, err
	}
	endpoints, err := g.list(ctx, "Endpoint")
	if err != nil {
		return nil, nil, err
	}
	declarationSet, err := g.declarations(ctx, components)
	if err != nil {
		return nil, nil, err
	}
	dependents := dependentsOf(endpoints)
	blocked := make([]Blocked, 0, len(components))
	releases := make([]Release, 0)
	for _, component := range components {
		attribution, err := markers.AttributionOf(component.GetLabels())
		if err != nil {
			return nil, nil, fmt.Errorf("component %s: %w", component.GetName(), err)
		}
		if attribution == markers.AttributionUnmanaged {
			continue
		}
		if component.GetDeletionTimestamp() == nil {
			if err := g.keepFinalizer(ctx, component); err != nil {
				return nil, nil, err
			}
			if err := g.clearBlocked(ctx, component); err != nil {
				return nil, nil, err
			}
			continue
		}
		if !hasFinalizer(component, ComponentFinalizer) {
			// The deletion started before the gate ever observed the component:
			// the API server refuses new finalizers on a deleting object, so the
			// gate cannot hold it and must not claim a block that would not hold
			// (C-48). The component leaves the install set like any uninstall.
			continue
		}
		if peers := declarationSet.unresolvedExcept(component.GetName()); len(peers) > 0 {
			// Another live component has neither a readable declaration nor a
			// recorded edge set, so it may name this component and the kernel
			// cannot tell. The deletion waits while the rest of the round
			// proceeds, and the peers are named so the block is actionable
			// (C-28). A readable target keeps its declaration and version in
			// service: only a target whose own declaration cannot be read is
			// restored from its served record (C-102).
			var held *Loaded
			if _, broken := declarationSet.unreadable[component.GetName()]; broken {
				registered, hasInventory, err := readRegistered(ctx, g.Dynamic, g.systemNamespace(), component.GetUID())
				if err != nil {
					return nil, nil, err
				}
				if hasInventory && registered.ServedFacts() {
					loaded := registered.Loaded()
					held = &loaded
				}
			}
			if err := g.blockUnreadablePeers(ctx, component, peers); err != nil {
				return nil, nil, err
			}
			blocked = append(blocked, Blocked{Name: component.GetName(), Held: held})
			continue
		}
		if cause, broken := declarationSet.unreadable[component.GetName()]; broken {
			// The edges an unreadable declaration can no longer answer are read
			// from the record its last readable declaration registered, so a
			// known dependent still blocks the release (C-102). Only a record
			// that recorded served facts keeps the component's contributions in
			// service while the gate holds it.
			registered, hasInventory, err := readRegistered(ctx, g.Dynamic, g.systemNamespace(), component.GetUID())
			if err != nil {
				return nil, nil, err
			}
			served := hasInventory && registered.ServedFacts()
			var held *Loaded
			if served {
				loaded := registered.Loaded()
				held = &loaded
			}
			refs, err := g.unreadableDependents(ctx, component.GetName(), declarationSet.edges, declarationSet.serving, registered, hasInventory)
			if err != nil {
				return nil, nil, err
			}
			refs = orderedRefs(append(dependents[component.GetName()], refs...))
			if len(refs) > 0 {
				if err := g.blockDeletion(ctx, component, refs); err != nil {
					return nil, nil, err
				}
				blocked = append(blocked, Blocked{Name: component.GetName(), Dependents: refs, Held: held})
				continue
			}
			requested, err := g.releaseRequested(ctx, component)
			if err != nil {
				return nil, nil, err
			}
			reason, message := ReasonDeclarationUnreadable, "卸载无法判定：扩展声明不可读："+cause.Error()
			// History the kernel cannot prove is not "never served": a component
			// created before the installation epoch, or one whose status still
			// records a served package, may hold data the empty manifest would
			// omit (C-102). The reason stays on the component, so a later round
			// still reads the distinction after the pass rewrote the status.
			// Two different reasons keep the release closed, and only one of them
			// is a fact about this component. A status that once recorded a
			// verified package is the component's own evidence, so it stays
			// closed after the pass rewrites the status. A boundary that could not
			// be read, or a component created at or before it, is unknown for
			// this round only: re-reading a repaired boundary must let a provably
			// never-served component finish, or a past outage would keep every
			// release closed forever (C-102). Only a component created strictly
			// after the boundary has a provable history; an equal timestamp is
			// unknown, because the epoch has second precision.
			componentMissing := !served && (installedRecorded(component) || blockedReason(component) == ReasonInstallationRecordMissing)
			historyUnknown := !served && (!declarationSet.epochKnown || !component.GetCreationTimestamp().Time.After(declarationSet.epoch))
			recordMissing := componentMissing || historyUnknown
			switch {
			case componentMissing:
				reason = ReasonInstallationRecordMissing
				message = "卸载无法判定：组件可能曾在未登记安装事实的内核上投产，已登记的贡献与保留数据无法核对"
			case historyUnknown:
				reason = ReasonInstallationHistoryUnknown
				message = "卸载无法判定：组件创建于内核开始登记安装事实之前或该边界不可读，已登记的贡献与保留数据无法核对"
			}
			if !requested {
				// Without the action the structural hold stays, however long
				// the component has been deleting (C-102).
				if err := g.blockUnreadableCause(ctx, component, reason, message); err != nil {
					return nil, nil, err
				}
				blocked = append(blocked, Blocked{Name: component.GetName(), Held: held})
				continue
			}
			if recordMissing {
				// The action was accepted, but there is no recorded fact to
				// settle: the release stays closed rather than under-record the
				// data it cannot attribute (C-102).
				if err := g.blockUnreadableCause(ctx, component, reason, message); err != nil {
					return nil, nil, err
				}
				blocked = append(blocked, Blocked{Name: component.GetName(), Held: held})
				continue
			}
			// One release per pass keeps the withdrawal's projection exact: the
			// other ready components stay held with their registered inventory.
			if len(releases) > 0 {
				if err := g.blockUnreadableCause(ctx, component, reason, message); err != nil {
					return nil, nil, err
				}
				blocked = append(blocked, Blocked{Name: component.GetName(), Held: held})
				continue
			}
			// A component that never verified a package has no contribution to
			// withdraw and no data it can attribute, so the accepted action has
			// nothing left to settle and the finalizer goes (KOSD-C-102).
			// Keeping it closed would leave the release without the terminal
			// state the contract replaces the manual finalizer patch with.
			releases = append(releases, Release{Name: component.GetName(), Component: component, Held: held, Cause: cause})
			continue
		}
		refs, err := g.componentDependents(ctx, component.GetName(), declarationSet.edges, declarationSet.serving)
		if err != nil {
			return nil, nil, err
		}
		refs = orderedRefs(append(dependents[component.GetName()], refs...))
		if len(refs) > 0 {
			if err := g.blockDeletion(ctx, component, refs); err != nil {
				return nil, nil, err
			}
			blocked = append(blocked, Blocked{Name: component.GetName(), Dependents: refs})
			continue
		}
		if err := g.uninstall(ctx, component, declarationSet.readable[component.GetName()]); err != nil {
			return nil, nil, err
		}
	}
	return blocked, releases, nil
}

// unreadableDependents returns the edges that still keep one unreadable
// component installed. The target's identifier, classes and capabilities come
// from the inventory its last readable declaration registered: without it the
// edges a dependent names cannot be matched, and the release would run while a
// known dependent still relies on the component (C-102).
func (g *Gate) unreadableDependents(ctx context.Context, name string, declarations map[string]Loaded, serving map[string]bool, registered Registered, found bool) ([]write.Ref, error) {
	if !found {
		return nil, nil
	}
	merged := make(map[string]Loaded, len(declarations)+1)
	for other, declaration := range declarations {
		merged[other] = declaration
	}
	merged[name] = registered.Loaded()
	return g.componentDependents(ctx, name, merged, serving)
}

// releaseRequested reports whether the one-shot release record exists for the
// component. The record is the only form the action takes: it never writes the
// component spec (C-102).
func (g *Gate) releaseRequested(ctx context.Context, component *unstructured.Unstructured) (bool, error) {
	record, err := g.releaseRecord(ctx, component)
	if err != nil {
		return false, err
	}
	return record != nil, nil
}

// releaseRecord reads one component's release record. A record that does not
// carry this component's UID and action is not the user's release.
func (g *Gate) releaseRecord(ctx context.Context, component *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if g.Dynamic == nil {
		return nil, nil
	}
	resource := g.Dynamic.Resource(configMapResource).Namespace(g.systemNamespace())
	record, err := resource.Get(ctx, write.ComponentReleaseRecord(component.GetUID()), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read release record of %s: %w", component.GetName(), err)
	}
	labels := record.GetLabels()
	if labels[write.ActionRecordLabel] != write.ComponentReleaseAction || labels[write.ActionOwnerLabel] != string(component.GetUID()) {
		return nil, nil
	}
	return record, nil
}

// CommitRelease runs withdraw under the reference gate's per-target lock,
// immediately after the gate re-reads the pending and stored references. A
// referrer that still blocks returns without running withdraw, so no
// contribution leaves the served set and no finalizer is removed (C-101,
// C-102). judged is false when the process has no reference gate: the caller
// keeps the release closed.
func (g *Gate) CommitRelease(ctx context.Context, component *unstructured.Unstructured, withdraw func() error) (bool, []write.Ref, error) {
	if g.References == nil {
		return false, nil, nil
	}
	target := write.RefOf(component)
	stored := func(ctx context.Context) ([]v1beta1.ObjectRef, error) {
		return g.References.Referrers(ctx, target)
	}
	blocking, err := g.References.Release(ctx, target, stored, withdraw)
	if err != nil {
		return true, nil, err
	}
	refs := make([]write.Ref, 0, len(blocking))
	for _, ref := range blocking {
		refs = append(refs, write.Ref{
			Group: ref.Group, Version: ref.Version, Kind: ref.Kind,
			Namespace: ref.Namespace, Name: ref.Name,
		})
	}
	return true, orderedRefs(refs), nil
}

// NoteReleaseBlocked reports why one release could not run: a referrer list, or
// the unreadable declaration when the reference gate is absent (C-102).
func (g *Gate) NoteReleaseBlocked(ctx context.Context, component *unstructured.Unstructured, refs []write.Ref, cause error) error {
	if len(refs) > 0 {
		return g.blockDeletion(ctx, component, refs)
	}
	return g.blockUnreadable(ctx, component, cause)
}

// FinishRelease withdraws the registered contribution, writes the immutable
// abandonment manifest and releases the finalizer, in that order. The caller
// runs it after the install pass removed the component from the served
// projection and stopped its controllers, so the contract's order holds
// observably (C-102). The action record is consumed only after the finalizer.
func (g *Gate) FinishRelease(ctx context.Context, component *unstructured.Unstructured) error {
	if err := clearRegistration(ctx, g.Dynamic, g.Resources, g.Status, component.GetName(), component.GetUID()); err != nil {
		return err
	}
	registered, found, err := readRegistered(ctx, g.Dynamic, g.systemNamespace(), component.GetUID())
	if err != nil {
		return err
	}
	residuals := make([]Residual, 0)
	// Only a served record may attribute data. A pre-registration carries the
	// declared classes of a component that never contributed, so enumerating
	// them would write another component's objects into this manifest (C-102).
	if found && registered.ServedFacts() {
		residuals, err = retainedData(ctx, g.Dynamic, registered.Contributions.ObjectClasses)
		if err != nil {
			return err
		}
	}
	if err := writeResidualManifest(ctx, g.Status, g.systemNamespace(), component.GetUID(), residuals); err != nil {
		return err
	}
	if err := g.releaseFinalizer(ctx, component); err != nil {
		return err
	}
	if found {
		if err := clearRegistered(ctx, g.Dynamic, g.Status, g.systemNamespace(), component.GetUID()); err != nil {
			return err
		}
	}
	if record, err := g.releaseRecord(ctx, component); err != nil {
		return err
	} else if record != nil {
		ref := write.RefOf(record)
		if err := g.Status.Delete(ctx, write.SubjectInstaller, write.Session{}, ref); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("consume release record of %s: %w", component.GetName(), err)
		}
	}
	return nil
}

// configMapResource is the native class the action records and the
// contribution inventory live in (C-04).
var configMapResource = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

// JudgeRelease answers one control-plane release request (C-102). It reads the
// live facts rather than a stored condition, so the three refusals are exact:
// a component that is not deleting, a declaration that is readable, and the
// dependents that still block the component. Accepted means the action record
// may be written.
func (g *Gate) JudgeRelease(ctx context.Context, name string) (controlplane.ComponentReleaseVerdict, error) {
	components, err := g.list(ctx, "SystemComponent")
	if err != nil {
		return controlplane.ComponentReleaseVerdict{}, err
	}
	var target *unstructured.Unstructured
	for _, component := range components {
		if component.GetName() == name {
			target = component
			break
		}
	}
	if target == nil {
		return controlplane.ComponentReleaseVerdict{Reason: controlplane.ReleaseRefusedNotFound}, nil
	}
	if target.GetDeletionTimestamp() == nil {
		return controlplane.ComponentReleaseVerdict{Reason: controlplane.ReleaseRefusedNotDeleting}, nil
	}
	declarationSet, err := g.declarations(ctx, components)
	if err != nil {
		return controlplane.ComponentReleaseVerdict{}, err
	}
	if _, broken := declarationSet.unreadable[name]; !broken {
		return controlplane.ComponentReleaseVerdict{Reason: controlplane.ReleaseRefusedReadable}, nil
	}
	endpoints, err := g.list(ctx, "Endpoint")
	if err != nil {
		return controlplane.ComponentReleaseVerdict{}, err
	}
	registered, hasInventory, err := readRegistered(ctx, g.Dynamic, g.systemNamespace(), target.GetUID())
	if err != nil {
		return controlplane.ComponentReleaseVerdict{}, err
	}
	refs, err := g.unreadableDependents(ctx, name, declarationSet.edges, declarationSet.serving, registered, hasInventory)
	if err != nil {
		return controlplane.ComponentReleaseVerdict{}, err
	}
	refs = orderedRefs(append(dependentsOf(endpoints)[name], refs...))
	// A live component whose edges no record answers may depend on the target:
	// releasing would run while a known dependent cannot be named (C-28).
	for _, peer := range declarationSet.unresolvedExcept(name) {
		refs = append(refs, write.Ref{
			Group: api.Group, Version: v1beta1.GroupVersion.Version, Kind: "SystemComponent", Name: peer,
		})
	}
	refs = orderedRefs(refs)
	if len(refs) > 0 {
		dependents := make([]controlplane.ObjectRef, 0, len(refs))
		for _, ref := range refs {
			dependents = append(dependents, controlplane.ObjectRef{
				Group: ref.Group, Kind: ref.Kind,
				Namespace: ref.Namespace, Name: ref.Name,
			})
		}
		return controlplane.ComponentReleaseVerdict{
			Reason: controlplane.ReleaseRefusedDependents, Dependents: dependents,
		}, nil
	}
	return controlplane.ComponentReleaseVerdict{Accepted: true}, nil
}

// declarationSet is what the gate could read from the live components: the
// loaded declarations, the permanent parse/load errors that block only their
// own deleting component, and the registered facts that answer the edges of a
// component whose declaration cannot be read.
type declarationSet struct {
	readable   map[string]Loaded
	unreadable map[string]error
	// edges answers the dependency scan for every live component one record
	// still describes: a readable declaration, or the inventory whose edges
	// were recorded (C-102). An inventory from before the edges were recorded
	// answers no edge, so its component stays unresolved instead.
	edges map[string]Loaded
	// serving names the components whose contributions this round actually
	// serves. A registered inventory is not a serving component: its classes and
	// capabilities are not served while its declaration cannot be read (C-28).
	serving map[string]bool
	// unresolved names the live components whose edges no record answers. A
	// deletion cannot be judged while one of them exists, because it may name
	// the target as a dependency and the kernel cannot tell (C-28).
	unresolved map[string]bool
	// epoch is the moment this kernel began recording installations before
	// serving them, and epochKnown reports that the record could be read. A
	// component created before it, or one read while the boundary is unknown,
	// has no provable history (C-102).
	epoch      time.Time
	epochKnown bool
}

// unresolvedExcept returns the live components other than the target whose
// edges no record answers, ordered so the same set always renders the same
// message.
func (d declarationSet) unresolvedExcept(name string) []string {
	peers := make([]string, 0, len(d.unresolved))
	for other := range d.unresolved {
		if other == name {
			continue
		}
		peers = append(peers, other)
	}
	sort.Strings(peers)
	return peers
}

// recordUnreadable keeps one component's unreadable declaration against itself
// and adds what its inventory still answers to the dependency scan. A live
// component with neither a readable declaration nor a recorded edge set is
// marked unresolved: its edges are unknown, so no other deletion is judged
// blind (C-28). A deleting component contributes no such peer, because it is
// leaving the install set and its own uninstall is judged in its own branch
// (C-29).
func (s declarationSet) recordUnreadable(ctx context.Context, client dynamic.Interface, namespace string, component *unstructured.Unstructured, cause error) {
	s.unreadable[component.GetName()] = cause
	if component.GetDeletionTimestamp() != nil {
		return
	}
	registered, found, err := readRegistered(ctx, client, namespace, component.GetUID())
	if err != nil || !found || !registered.EdgesRecorded {
		// An inventory written before edges were recorded cannot tell "no edge"
		// from "not recorded", so the component stays unresolved (C-28).
		s.unresolved[component.GetName()] = true
		return
	}
	s.edges[component.GetName()] = registered.Loaded()
}

// declarations reads the declaration of every live component that names a
// package. A package that cannot be fetched, parsed or loaded is recorded
// against its own component, whose deletion then waits while every other
// component proceeds (C-29, KOSD-C-102): one unreadable package must not decide
// the status of the whole install set (C-28). Without a deletion no declaration
// is needed.
func (g *Gate) declarations(ctx context.Context, components []*unstructured.Unstructured) (declarationSet, error) {
	// An unreadable or malformed epoch leaves the boundary unknown for every
	// component: the deletion stays closed with the missing-record reason while
	// the rest of the round proceeds (C-28, C-102).
	epoch, epochKnown, _ := readInstallationEpoch(ctx, g.Dynamic, g.systemNamespace())
	set := declarationSet{
		readable:   make(map[string]Loaded, len(components)),
		unreadable: make(map[string]error),
		edges:      make(map[string]Loaded, len(components)),
		serving:    make(map[string]bool, len(components)),
		unresolved: make(map[string]bool),
		epoch:      epoch,
		epochKnown: epochKnown,
	}
	claims := make(map[string]claim, len(components))
	if !hasDeletion(components) {
		return set, nil
	}
	if g.Artifacts == nil {
		return declarationSet{}, errors.New("component gate cannot read package declarations while a deletion is pending")
	}
	for _, component := range components {
		attribution, err := markers.AttributionOf(component.GetLabels())
		if err != nil {
			return declarationSet{}, fmt.Errorf("component %s: %w", component.GetName(), err)
		}
		if attribution == markers.AttributionUnmanaged || attribution == markers.AttributionAdopted {
			continue
		}
		reference, _, err := unstructured.NestedString(component.Object, "spec", "package", "reference")
		if err != nil {
			set.recordUnreadable(ctx, g.Dynamic, g.systemNamespace(), component, fmt.Errorf("read spec.package.reference: %w", err))
			continue
		}
		if reference == "" {
			continue
		}
		content, err := g.Artifacts.Fetch(ctx, reference)
		if err != nil {
			// The package is unreadable for this component alone: aborting here
			// withheld every other component's status for as long as one bad
			// reference existed (C-28). Its deletion shows the cause and waits
			// for the one-shot release of KOSD-C-102.
			set.recordUnreadable(ctx, g.Dynamic, g.systemNamespace(), component, fmt.Errorf("read package %q: %w", reference, err))
			continue
		}
		declared, _, err := unstructured.NestedString(component.Object, "spec", "package", "digest")
		if err != nil {
			set.recordUnreadable(ctx, g.Dynamic, g.systemNamespace(), component, fmt.Errorf("read spec.package.digest: %w", err))
			continue
		}
		// The bytes on disk must be the package the spec names: a record that
		// names the same digest proves what the component once declared, never
		// what it would serve now (C-28, C-102).
		artifact, err := Package{Reference: reference, Digest: declared, Content: content}.Verify()
		if err != nil {
			set.recordUnreadable(ctx, g.Dynamic, g.systemNamespace(), component, err)
			continue
		}
		loaded, err := artifact.Declaration.Load()
		if err != nil {
			set.recordUnreadable(ctx, g.Dynamic, g.systemNamespace(), component, err)
			continue
		}
		set.readable[component.GetName()] = loaded
		set.edges[component.GetName()] = loaded
		// A readable declaration is a candidate, not yet a serving component: it
		// counts as a substitute only once this pass proves it serves (C-28).
		set.serving[component.GetName()] = g.serves(ctx, component, loaded)
		if component.GetDeletionTimestamp() != nil && !hasFinalizer(component, ComponentFinalizer) {
			// A deleting instance the gate cannot hold does not keep the
			// identifier, even when its declaration is still readable (C-48).
			continue
		}
		claims[component.GetName()] = claim{identifier: loaded.Identifier, created: component.GetCreationTimestamp().Time}
	}
	// A live candidate whose identifier is claimed by an older live instance is
	// not in service: the evaluation prefers the older instance and the candidate
	// loses the identifier, so releasing a deletion on it would publish a
	// substitute that the same round withdraws (C-28, C-102).
	// A deleting, unreadable instance the gate restores from its record keeps the
	// identifier it registered: a live candidate with the same identifier and a
	// later creation is not the instance this round serves (C-28, C-102).
	for name := range set.unreadable {
		for _, component := range components {
			if component.GetName() != name || component.GetDeletionTimestamp() == nil {
				continue
			}
			if !hasFinalizer(component, ComponentFinalizer) {
				// Without the KOS finalizer the gate cannot hold this instance, so
				// its history does not keep a live candidate out of service (C-48).
				continue
			}
			registered, found, err := readRegistered(ctx, g.Dynamic, g.systemNamespace(), component.GetUID())
			if err != nil || !found || !registered.ServedFacts() {
				// A pre-registration is not a history of service: it does not keep
				// the identifier once a real substitute serves it (C-102).
				continue
			}
			claims[name] = claim{identifier: registered.Loaded().Identifier, created: component.GetCreationTimestamp().Time}
		}
	}
	winner := make(map[string]string, len(claims))
	for name, heldClaim := range claims {
		if heldClaim.identifier == "" {
			continue
		}
		best, known := winner[heldClaim.identifier]
		if !known {
			winner[heldClaim.identifier] = name
			continue
		}
		other := claims[best]
		if heldClaim.created.Before(other.created) || (heldClaim.created.Equal(other.created) && name < best) {
			winner[heldClaim.identifier] = name
		}
	}
	for name, heldClaim := range claims {
		if heldClaim.identifier != "" && winner[heldClaim.identifier] != name {
			set.serving[name] = false
		}
	}
	return set, nil
}

// claim is one component's right to an extension identifier, taken from its
// readable declaration or the record it registered.
type claim struct {
	identifier string
	created    time.Time
}

// serves reports whether one readable component really serves this round. The
// install pass answers from its own assessment of the live set; the control
// plane has no such table, so the recorded facts decide there: the record must
// prove service and name the digest the spec currently declares, because a
// pre-registration, a record of another package and an old inventory cannot
// stand in for the target (C-101, C-102).
func (g *Gate) serves(ctx context.Context, component *unstructured.Unstructured, loaded Loaded) bool {
	name := component.GetName()
	if g.Serving != nil {
		return g.Serving[name]
	}
	// A disable that already took effect withdrew every contribution, so the
	// record of an earlier service no longer describes this cluster (C-28).
	if phase, _, err := unstructured.NestedString(component.Object, "status", "phase"); err == nil && phase == PhaseDisabled {
		return false
	}
	declared, _, err := unstructured.NestedString(component.Object, "spec", "package", "digest")
	if err != nil || declared == "" {
		return false
	}
	registered, found, err := readRegistered(ctx, g.Dynamic, g.systemNamespace(), component.GetUID())
	if err != nil || !found {
		return false
	}
	if !registered.ServedFacts() || registered.Digest != declared {
		return false
	}
	if g.Served != nil {
		// The projection is what this kernel serves, and it belongs to one
		// install instance: another component carrying the same identifier has
		// its own UID, and its classes are not this one's (C-28, C-101).
		registry := g.Served()
		if registry == nil || !registry.IsActive(loaded.Identifier) {
			return false
		}
		classes := 0
		for _, class := range loaded.Contributions.ObjectClasses {
			classes++
			install, found := registry.InstallOf(class.Group, class.Kind)
			if !found || install.UID != string(component.GetUID()) {
				continue
			}
			// The instance must serve the package this component declares now: an
			// older build of the same instance does not stand in for it (C-102).
			if install.Declaration == "" || install.Declaration != declared {
				continue
			}
			return true
		}
		if classes > 0 {
			return false
		}
		// A declaration with no object class carries capabilities only, so the
		// capability that makes it a substitute has to be served by the
		// projection, not merely an identifier the registry marks active (C-28).
		// The capability has to be served by this instance: the target's own
		// capability in the projection is not the candidate's (C-28).
		for _, capability := range loaded.Contributions.Capabilities.Items {
			for _, owner := range registry.CapabilityServedBy(capability.Name, capability.Version) {
				if owner.UID != string(component.GetUID()) {
					continue
				}
				// The projected instance must serve the package declared now: a
				// build it served before, or one whose package the projection
				// does not name, does not stand in for this one (C-102).
				if owner.Digest == "" || owner.Digest != declared {
					continue
				}
				return true
			}
		}
		return false
	}
	return true
}

// hasDeletion reports whether any live component carries a deletion timestamp.
func hasDeletion(components []*unstructured.Unstructured) bool {
	for _, component := range components {
		if component.GetDeletionTimestamp() != nil {
			return true
		}
	}
	return false
}

// componentDependents returns every edge that keeps one component installed:
// dependent components, extension objects referencing its classes, and the
// applications and Providers that require its capabilities (C-28, C-29).
func (g *Gate) componentDependents(ctx context.Context, name string, declarations map[string]Loaded, serving map[string]bool) ([]write.Ref, error) {
	refs := componentDependents(name, declarations, serving)
	target, known := declarations[name]
	if !known {
		return refs, nil
	}
	objects, err := objectDependents(ctx, g.Dynamic, name, declarations)
	if err != nil {
		return nil, err
	}
	refs = append(refs, objects...)
	applications, err := applicationAndProviderDependents(ctx, g.Dynamic, g.Resources, name, target)
	if err != nil {
		return nil, err
	}
	refs = append(refs, applications...)
	return refs, nil
}

// uninstall settles the declared fate of the component's data, records the
// residual manifest and clears the capability registration before the finalizer
// is released (C-29).
func (g *Gate) uninstall(ctx context.Context, component *unstructured.Unstructured, declaration Loaded) error {
	if g.Artifacts != nil && len(declaration.Identifier) > 0 {
		residuals, err := applyRetention(ctx, g.Dynamic, g.Status, declaration.Contributions.ObjectClasses, declaration.Retention)
		if err != nil {
			return err
		}
		if err := writeResiduals(ctx, g.Status, g.systemNamespace(), component.GetUID(), residuals); err != nil {
			return err
		}
	}
	if err := clearRegistration(ctx, g.Dynamic, g.Resources, g.Status, component.GetName(), component.GetUID()); err != nil {
		return err
	}
	// The manifest now carries the facts the inventory kept, so the inventory
	// goes with the component (C-102).
	if err := clearRegistered(ctx, g.Dynamic, g.Status, g.systemNamespace(), component.GetUID()); err != nil {
		return err
	}
	return g.releaseFinalizer(ctx, component)
}

// BlockedNames returns the names of the components a round held open, so the
// install pass does not treat a refused deletion as an uninstall (C-48).
func BlockedNames(blocked []Blocked) map[string]bool {
	names := make(map[string]bool, len(blocked))
	for _, component := range blocked {
		names[component.Name] = true
	}
	return names
}

// dependentsOf indexes the endpoints by the component each of them depends on
// (C-46).
func dependentsOf(endpoints []*unstructured.Unstructured) map[string][]write.Ref {
	dependents := make(map[string][]write.Ref, len(endpoints))
	for _, object := range endpoints {
		ref := write.RefOf(object)
		for _, component := range endpoint.ComponentRefs(object) {
			dependents[component] = append(dependents[component], ref)
		}
	}
	for name, refs := range dependents {
		dependents[name] = orderedRefs(refs)
	}
	return dependents
}

// orderedRefs sorts a dependent list and drops repeats, so the same set always
// renders the same message.
func orderedRefs(refs []write.Ref) []write.Ref {
	kept := make([]write.Ref, 0, len(refs))
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		if seen[ref.Key()] {
			continue
		}
		seen[ref.Key()] = true
		kept = append(kept, ref)
	}
	sort.Slice(kept, func(left, right int) bool { return kept[left].Key() < kept[right].Key() })
	return kept
}

// namesOf renders the dependent list the way the condition carries it: every
// dependent named, namespace-qualified.
func namesOf(refs []write.Ref) string {
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		name := ref.Name
		if ref.Namespace != "" {
			name = ref.Namespace + "/" + name
		}
		names = append(names, name)
	}
	joined := ""
	for index, name := range names {
		if index > 0 {
			joined += ", "
		}
		joined += name
	}
	return joined
}

// keepFinalizer puts the gate on a component the first time its reconciler
// observes it, so a later deletion is observed instead of vanishing (C-48).
func (g *Gate) keepFinalizer(ctx context.Context, component *unstructured.Unstructured) error {
	if hasFinalizer(component, ComponentFinalizer) {
		return nil
	}
	finalizers := append(append([]string{}, component.GetFinalizers()...), ComponentFinalizer)
	_, err := g.Status.SetFinalizers(ctx, write.SubjectBackupReconciler, write.RefOf(component), finalizers)
	return err
}

// releaseFinalizer lets a deletion finish once nothing depends on the
// component. The object is gone when the API server removes it, so a missing
// object is the desired state.
func (g *Gate) releaseFinalizer(ctx context.Context, component *unstructured.Unstructured) error {
	if !hasFinalizer(component, ComponentFinalizer) {
		return nil
	}
	finalizers := make([]string, 0, len(component.GetFinalizers()))
	for _, finalizer := range component.GetFinalizers() {
		if finalizer == ComponentFinalizer {
			continue
		}
		finalizers = append(finalizers, finalizer)
	}
	_, err := g.Status.SetFinalizers(ctx, write.SubjectBackupReconciler, write.RefOf(component), finalizers)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// blockDeletion writes the blocked condition and lists every dependent, so the
// panel can show who holds the component (C-48).
func (g *Gate) blockDeletion(ctx context.Context, component *unstructured.Unstructured, dependents []write.Ref) error {
	status, err := statusOf(component)
	if err != nil {
		return err
	}
	conditions, err := conditionsFrom(status["conditions"])
	if err != nil {
		return fmt.Errorf("component %s: %w", component.GetName(), err)
	}
	condition := state.Condition(ConditionDeprovisionBlocked, metav1.ConditionTrue, component.GetGeneration(),
		ReasonDeprovisionBlocked, "删除被依赖阻塞：依赖者 "+namesOf(dependents))
	status["conditions"] = conditionsValue(state.Set(conditions, condition))
	return g.applyStatus(ctx, component, status)
}

// clearBlocked drops a block that no longer holds, so a component that stays
// installed does not keep a stale condition.
func (g *Gate) clearBlocked(ctx context.Context, component *unstructured.Unstructured) error {
	status, err := statusOf(component)
	if err != nil {
		return err
	}
	conditions, err := conditionsFrom(status["conditions"])
	if err != nil {
		return fmt.Errorf("component %s: %w", component.GetName(), err)
	}
	kept := make([]metav1.Condition, 0, len(conditions))
	for _, condition := range conditions {
		if condition.Type == ConditionDeprovisionBlocked {
			continue
		}
		kept = append(kept, condition)
	}
	if len(kept) == len(conditions) {
		return nil
	}
	status["conditions"] = conditionsValue(kept)
	return g.applyStatus(ctx, component, status)
}

// blockUnreadable marks one component's uninstall as undecidable because its
// own declaration cannot be parsed or loaded. The error is permanent until the
// package changes, so it holds this deletion and lets the round continue (C-29).
func (g *Gate) blockUnreadable(ctx context.Context, component *unstructured.Unstructured, cause error) error {
	return g.blockUnreadableCause(ctx, component, ReasonDeclarationUnreadable,
		"卸载无法判定：扩展声明不可读："+cause.Error())
}

// blockUnreadableCause writes the blocked condition with the reason and message
// the round judged, so a missing installation record and an unreadable
// declaration stay distinguishable on the component (C-102).
func (g *Gate) blockUnreadableCause(ctx context.Context, component *unstructured.Unstructured, reason, message string) error {
	status, err := statusOf(component)
	if err != nil {
		return err
	}
	conditions, err := conditionsFrom(status["conditions"])
	if err != nil {
		return fmt.Errorf("component %s: %w", component.GetName(), err)
	}
	condition := state.Condition(ConditionDeprovisionBlocked, metav1.ConditionTrue, component.GetGeneration(), reason, message)
	status["conditions"] = conditionsValue(state.Set(conditions, condition))
	return g.applyStatus(ctx, component, status)
}

// blockUnreadablePeers holds a deletion whose dependents cannot be enumerated
// because other live components have neither a readable declaration nor a
// registered inventory. The peers are named, so the block is actionable
// (C-28).
func (g *Gate) blockUnreadablePeers(ctx context.Context, component *unstructured.Unstructured, peers []string) error {
	return g.blockUnreadableCause(ctx, component, ReasonDeclarationUnreadable,
		"卸载无法判定：依赖者无法枚举，"+strings.Join(peers, "、")+" 的声明不可读且无登记清单")
}

// installedRecorded reports whether the stored status says a package verified,
// which is the kernel's own statement that it served this component. The gate
// runs before the pass rewrites the status, so the first round after a package
// becomes unreadable still reads the installation's record (C-102).
func installedRecorded(component *unstructured.Unstructured) bool {
	if component.GetAnnotations()[AnnotationInstallationRecorded] != "" {
		return true
	}
	conditions, err := storedConditions(component)
	if err != nil {
		return false
	}
	for _, condition := range conditions {
		if condition.Type == ConditionPackageVerified && condition.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

// blockedReason returns the stored DeprovisionBlocked reason. A component whose
// own status once recorded a served package keeps that evidence after the pass
// rewrites the status, because the fact is about the installation, not about
// this round (C-102).
func blockedReason(component *unstructured.Unstructured) string {
	conditions, err := storedConditions(component)
	if err != nil {
		return ""
	}
	for _, condition := range conditions {
		if condition.Type == ConditionDeprovisionBlocked && condition.Status == metav1.ConditionTrue {
			return condition.Reason
		}
	}
	return ""
}

// storedConditions decodes the conditions of one component's stored status.
func storedConditions(component *unstructured.Unstructured) ([]metav1.Condition, error) {
	status, err := statusOf(component)
	if err != nil {
		return nil, err
	}
	return conditionsFrom(status["conditions"])
}

// statusOf reads the stored status map; an object without one starts empty, so
// the phase and health another writer already set are never dropped.
func statusOf(component *unstructured.Unstructured) (map[string]any, error) {
	status, found, err := unstructured.NestedMap(component.Object, "status")
	if err != nil {
		return nil, fmt.Errorf("component %s: %w", component.GetName(), err)
	}
	if !found || status == nil {
		status = map[string]any{}
	}
	return status, nil
}

// applyStatus writes the whole status only when it differs from the stored one,
// so an unchanged round writes nothing (C-06).
func (g *Gate) applyStatus(ctx context.Context, component *unstructured.Unstructured, status map[string]any) error {
	stored, found, err := unstructured.NestedMap(component.Object, "status")
	if err != nil {
		return fmt.Errorf("component %s: %w", component.GetName(), err)
	}
	if found && sameJSON(stored, status) {
		return nil
	}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": api.Group + "/" + v1beta1.GroupVersion.Version,
		"kind":       "SystemComponent",
		"metadata":   map[string]any{"name": component.GetName()},
		"status":     status,
	}}
	_, err = g.Status.Apply(ctx, write.SubjectBackupReconciler, write.Session{}, write.PartStatus, document)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// list reads every object of one kernel kind across namespaces.
func (g *Gate) list(ctx context.Context, kind string) ([]*unstructured.Unstructured, error) {
	plural, known := g.Resources[schema.GroupKind{Group: api.Group, Kind: kind}]
	if !known {
		return nil, fmt.Errorf("component gate: the resource name of %s is unknown", kind)
	}
	client := g.Dynamic.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: plural,
	})
	namespace := ""
	if scope, _ := api.ScopeOf(kind); scope == api.ScopeNamespaced {
		namespace = metav1.NamespaceAll
	}
	list, err := client.Namespace(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", kind, err)
	}
	objects := make([]*unstructured.Unstructured, 0, len(list.Items))
	for index := range list.Items {
		objects = append(objects, &list.Items[index])
	}
	return objects, nil
}

// hasFinalizer reports whether an object carries one finalizer.
func hasFinalizer(object *unstructured.Unstructured, finalizer string) bool {
	for _, existing := range object.GetFinalizers() {
		if existing == finalizer {
			return true
		}
	}
	return false
}

// conditionsFrom decodes the condition list of a status map.
func conditionsFrom(value any) ([]metav1.Condition, error) {
	if value == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var conditions []metav1.Condition
	if err := json.Unmarshal(encoded, &conditions); err != nil {
		return nil, fmt.Errorf("decode conditions: %w", err)
	}
	return conditions, nil
}

// conditionsValue encodes a condition list as the value a status map carries.
func conditionsValue(conditions []metav1.Condition) any {
	if conditions == nil {
		return []any{}
	}
	encoded, err := json.Marshal(conditions)
	if err != nil {
		return []any{}
	}
	var value any
	if err := json.Unmarshal(encoded, &value); err != nil {
		return []any{}
	}
	return value
}
