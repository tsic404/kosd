// Package v1beta1 contains the second served version of the kernel object
// model (C-01). It is a structural twin of v1alpha1 (C-16).
package v1beta1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// HealthState is the availability axis of an object (C-08).
//
// +kubebuilder:validation:Enum=Healthy;Degraded;Unavailable;Unknown
type HealthState string

const (
	// HealthStateHealthy means every desired workload is ready.
	HealthStateHealthy HealthState = "Healthy"
	// HealthStateDegraded means part of the desired state is not ready.
	HealthStateDegraded HealthState = "Degraded"
	// HealthStateUnavailable means a required part of the desired state is gone.
	HealthStateUnavailable HealthState = "Unavailable"
	// HealthStateUnknown means the object cannot be observed right now.
	HealthStateUnknown HealthState = "Unknown"
)

// Health carries the availability axis; it moves independently of phase (C-07).
type Health struct {
	// State is the aggregate health of the object (C-08).
	// +optional
	State HealthState `json:"state,omitempty"`
}

// ObjectStatus is the status shape shared by the eight kinds that have a
// status writer (C-07).
type ObjectStatus struct {
	// Phase is the flow stage; it is orthogonal to health (C-07).
	// +optional
	Phase string `json:"phase,omitempty"`
	// Health is the availability axis of the object (C-08).
	// +optional
	Health Health `json:"health,omitempty"`
	// Conditions carries Reconciled and the object's failure conditions (C-07).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Application is a namespaced application instance.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=applications,scope=Namespaced
// +kubebuilder:subresource:status
type Application struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the user (C-03).
	// +optional
	Spec ApplicationSpec `json:"spec,omitempty"`
	// Status is written by the application reconciler (C-03, C-07, C-33).
	// +optional
	Status ApplicationStatus `json:"status,omitempty"`
}

// ApplicationStatus is the status of an application: the two shared axes plus
// the lifecycle facts C-33 makes observable.
type ApplicationStatus struct {
	ObjectStatus `json:",inline"`
	// RetryCount is the number of failed attempts in the current retry budget
	// (C-33).
	// +optional
	RetryCount int32 `json:"retryCount,omitempty"`
	// NextRetryAt is the earliest time the next automatic attempt may run
	// (C-33).
	// +optional
	NextRetryAt *metav1.Time `json:"nextRetryAt,omitempty"`
	// Uninstall carries the objects that block an uninstall (C-33).
	// +optional
	Uninstall *UninstallStatus `json:"uninstall,omitempty"`
	// Rendered lists the objects the last applied render wrote, so an uninstall
	// does not depend on the definition still existing (C-33).
	// +optional
	Rendered []ObjectRef `json:"rendered,omitempty"`
	// Applied is the baseline the last completed install or upgrade established
	// (C-34).
	// +optional
	Applied *AppliedState `json:"applied,omitempty"`
	// PreviousApplied is the successful baseline immediately before Applied:
	// the package, config and manifest set a user rollback returns to
	// (C-120).
	// +optional
	PreviousApplied *AppliedState `json:"previousApplied,omitempty"`
	// UpgradeHold records a completed rollback that keeps an older version
	// effective while the spec still asks for a newer definition (KOSD-C-141).
	// It is written in the same status commit as the restored applied state, and
	// cleared when a retryUpgrade confirmation takes over the spec target.
	// +optional
	UpgradeHold *UpgradeHoldStatus `json:"upgradeHold,omitempty"`
	// Upgrade is the preflight report of a requested upgrade (C-34, C-35).
	// +optional
	Upgrade *UpgradeStatus `json:"upgrade,omitempty"`
	// Rollback is the last user rollback request and its outcome (C-120).
	// +optional
	Rollback *RollbackStatus `json:"rollback,omitempty"`
	// Drift carries the downstream values an external write changed and the
	// adopt policy accepted (C-35).
	// +optional
	Drift []DriftEntry `json:"drift,omitempty"`
	// Resources is the resource view of the last applied round (C-67).
	// +optional
	Resources *ResourceStatus `json:"resources,omitempty"`
	// ResourceDefaults is the package default request and limit set frozen at
	// the first installation (C-67); a later definition update does not change
	// it (C-32).
	// +optional
	ResourceDefaults *ResourceRequirements `json:"resourceDefaults,omitempty"`
}

// AppliedState is the baseline a completed install or upgrade established: the
// spec that requested it, the package it rendered from and the manifest set it
// wrote (C-34).
type AppliedState struct {
	// SpecDigest is the digest of the user spec the baseline answers (C-34).
	// +optional
	SpecDigest string `json:"specDigest,omitempty"`
	// DefinitionDigest is the package digest the baseline rendered from
	// (C-32, C-34).
	// +optional
	DefinitionDigest string `json:"definitionDigest,omitempty"`
	// DataFormat is the data format the package declared (C-34).
	// +optional
	DataFormat string `json:"dataFormat,omitempty"`
	// RenderDigest is the digest of the package render the baseline kept. The
	// pause, replica and resource facts the apply wrote are recorded beside it in
	// Lifecycle and are not part of this digest (C-34, C-35, C-66, C-67).
	// +optional
	RenderDigest string `json:"renderDigest,omitempty"`
	// Config is the resolved config the baseline rendered with (C-34).
	// +optional
	Config runtime.RawExtension `json:"config,omitempty"`
	// Volumes are the volume declarations the baseline was applied with (C-34).
	// +optional
	Volumes []string `json:"volumes,omitempty"`
	// Claims is the claim each declared volume was bound to when the baseline
	// was rendered. A migration that cuts a volume over to another claim
	// changes this render input, so the reconciler re-renders the baseline
	// instead of re-applying one that names the released claim (C-40).
	// +optional
	Claims map[string]string `json:"claims,omitempty"`
	// Render is the manifest set the baseline wrote. It is kept so an automatic
	// rollback re-applies the previous manifests and an external write is told
	// from the desired shape (C-34, C-35).
	// +optional
	Render []runtime.RawExtension `json:"render,omitempty"`
	// Lifecycle is the pause, replica and resource fact set the baseline put on
	// the workloads. The render does not carry them, so a round that reads the
	// baseline back has to converge it the same way before comparing it with the
	// live objects (C-35, C-66, C-67).
	// +optional
	Lifecycle *LifecycleState `json:"lifecycle,omitempty"`
	// DefinitionVersion is the package version string of the
	// ApplicationDefinition this baseline actually applied (KOSD-C-141). It is
	// the version of the package the render came from, not the name of the
	// definition.
	// +optional
	DefinitionVersion string `json:"definitionVersion,omitempty"`
	// CatalogueSource and CatalogueEntry name the catalogue source and entry the
	// applied definition came from (KOSD-C-141). They mirror the SourceLabel
	// and EntryLabel labels on the definition object and let a preflight read
	// the catalogue upgrade path of an instance whose baseline predates this
	// field.
	// +optional
	CatalogueSource string `json:"catalogueSource,omitempty"`
	// +optional
	CatalogueEntry string `json:"catalogueEntry,omitempty"`
}

// UpgradeHold records that a rollback restored an older version while the spec
// still asks for a newer one (KOSD-C-141). While the hold is in force the
// ordinary reconciliation keeps the restored baseline instead of re-applying the
// spec target; a new preflight and confirmation are required to take over the
// spec target again, which the controller performs as a one-shot retryUpgrade
// action.
type UpgradeHoldStatus struct {
	// RollbackID is the identity of the rollback that produced this hold. A
	// completed rollback records one, and a new hold replaces the old identity.
	// +optional
	RollbackID string `json:"rollbackId,omitempty"`
	// SuppressedDefinitionRef is the definitionRef the spec still names and
	// which the hold keeps from being re-applied.
	// +optional
	SuppressedDefinitionRef string `json:"suppressedDefinitionRef,omitempty"`
	// SuppressedDigest is the package digest the suppressed ref resolves to.
	// +optional
	SuppressedDigest string `json:"suppressedDigest,omitempty"`
	// RestoredDefinitionDigest is the package digest of the restored baseline.
	// +optional
	RestoredDefinitionDigest string `json:"restoredDefinitionDigest,omitempty"`
	// RestoredRenderDigest is the render digest of the restored baseline.
	// +optional
	RestoredRenderDigest string `json:"restoredRenderDigest,omitempty"`
	// TakenOverConfirmationID names the retryUpgrade confirmation the controller
	// already took over under this hold. A second confirmation of the same hold
	// is refused; a new preflight is required to extend the hold (KOSD-C-141).
	// +optional
	TakenOverConfirmationID string `json:"takenOverConfirmationId,omitempty"`
}

// LifecycleState is the operational fact set one apply wrote on the workloads
// (C-66, C-67).
type LifecycleState struct {
	// Paused is the pause marker the apply converged to (C-66).
	// +optional
	Paused bool `json:"paused,omitempty"`
	// Replicas is the replica count the apply wrote; absent means the count the
	// package renders (C-66).
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	// Resources is the request and limit set the apply put on every container
	// (C-67).
	// +optional
	Resources *ResourceRequirements `json:"resources,omitempty"`
}

// UpgradeStatus is the preflight report of one requested upgrade (C-34).
type UpgradeStatus struct {
	// Target is the package digest the current spec names (C-34).
	// +optional
	Target string `json:"target,omitempty"`
	// SpecDigest is the digest of the spec that requests the target (C-34).
	// +optional
	SpecDigest string `json:"specDigest,omitempty"`
	// RenderDigest is the digest of the manifest set the target writes: the
	// package render converged to the stop, replica and resource facts of the
	// spec, which is what the cluster holds once the target is applied. A
	// confirmation of an external change names it (C-34, C-35, C-66, C-67).
	// +optional
	RenderDigest string `json:"renderDigest,omitempty"`
	// ConfigChanges lists the config fields the upgrade rewrites (C-34).
	// +optional
	ConfigChanges []ConfigChange `json:"configChanges,omitempty"`
	// RenderChanges lists the manifests the upgrade creates, rewrites or drops
	// (C-34).
	// +optional
	RenderChanges []RenderChange `json:"renderChanges,omitempty"`
	// Irreversible lists the items the preflight refuses (C-34).
	// +optional
	Irreversible []IrreversibleItem `json:"irreversible,omitempty"`
	// Migrations names the migration objects a storage-class change requires
	// (C-34).
	// +optional
	Migrations []ObjectRef `json:"migrations,omitempty"`
	// RolledBack reports that this target was applied and reverted; KOS does
	// not attempt the same target again (C-34).
	// +optional
	RolledBack bool `json:"rolledBack,omitempty"`
}

// ConfigChange is one config field an upgrade rewrites (C-34). Values are
// rendered as JSON so a change keeps its shape.
type ConfigChange struct {
	// Field is the config field name.
	Field string `json:"field"`
	// From is the value the baseline held, as JSON.
	// +optional
	From string `json:"from,omitempty"`
	// To is the value the upgrade writes, as JSON.
	// +optional
	To string `json:"to,omitempty"`
}

// Operations of one preflight manifest change (C-34).
const (
	// RenderCreate marks a manifest the upgrade adds.
	RenderCreate = "create"
	// RenderUpdate marks a manifest the upgrade rewrites.
	RenderUpdate = "update"
	// RenderDelete marks a manifest the upgrade drops.
	RenderDelete = "delete"
)

// RenderChange is one manifest an upgrade creates, rewrites or drops (C-34).
type RenderChange struct {
	// Object is the manifest the change is about.
	Object ObjectRef `json:"object"`
	// Operation is create, update or delete.
	Operation string `json:"operation"`
	// Fields lists the changed field paths of an update, sorted.
	// +optional
	Fields []string `json:"fields,omitempty"`
}

// Categories of the irreversible items a preflight refuses (C-34).
const (
	// IrreversibleVolumeShrink marks a volume the upgrade would shrink.
	IrreversibleVolumeShrink = "volumeShrink"
	// IrreversibleVolumeDelete marks a volume or a volume declaration the
	// upgrade would drop.
	IrreversibleVolumeDelete = "volumeDelete"
	// IrreversibleDataFormat marks a data format change.
	IrreversibleDataFormat = "dataFormat"
)

// IrreversibleItem is one upgrade item the preflight refuses; no confirmation
// bypasses it (C-34).
type IrreversibleItem struct {
	// Kind is volumeShrink, volumeDelete or dataFormat.
	Kind string `json:"kind"`
	// Object is the object the item is about.
	// +optional
	Object *ObjectRef `json:"object,omitempty"`
	// Detail explains why KOS cannot perform the upgrade.
	// +optional
	Detail string `json:"detail,omitempty"`
}

// DriftEntry is one downstream value written outside KOS and recorded under the
// adopt policy (C-35).
type DriftEntry struct {
	// Object is the object the value was found on.
	Object ObjectRef `json:"object"`
	// Path is the field path of the value.
	Path string `json:"path"`
	// External is the value found outside KOS, as JSON (C-35).
	// +optional
	External string `json:"external,omitempty"`
	// Expected is the value KOS renders, as JSON (C-35).
	// +optional
	Expected string `json:"expected,omitempty"`
}

// UninstallStatus is the uninstall blocking state of C-33.
type UninstallStatus struct {
	// Blocked lists the objects that have not gone away yet.
	// +optional
	Blocked []ObjectRef `json:"blocked,omitempty"`
	// BlockedSince is when the first blocking object was observed.
	// +optional
	BlockedSince *metav1.Time `json:"blockedSince,omitempty"`
	// Stalled reports a block that has outlasted the stall window.
	// +optional
	Stalled bool `json:"stalled,omitempty"`
}

// RollbackStatus is one user-initiated version rollback (C-120). The target is
// the previous successful baseline, bound to the package digest, the config it
// rendered with and the manifests it wrote; the request names the baseline it
// was judged against so a concurrent change makes it stale.
type RollbackStatus struct {
	// Target is the package digest of the baseline the rollback returns to.
	// +optional
	Target string `json:"target,omitempty"`
	// RenderDigest is the render digest of that baseline.
	// +optional
	RenderDigest string `json:"renderDigest,omitempty"`
	// Baseline is the render digest of the effective version when the request
	// was accepted (C-120).
	// +optional
	Baseline string `json:"baseline,omitempty"`
	// SpecDigest is the digest of the spec stored when the rollback was
	// accepted. While it still matches, the rolled-back baseline stays the
	// effective one instead of being replaced by an upgrade (C-120).
	// +optional
	SpecDigest string `json:"specDigest,omitempty"`
	// AcceptedAt is when the request was accepted.
	// +optional
	AcceptedAt *metav1.Time `json:"acceptedAt,omitempty"`
	// CompletedAt is when the rolled-back baseline became effective. A
	// completed rollback is not the automatic rollback marker of C-34.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// Failed explains a rollback that could not complete. The reason is kept
	// and the state never reads as a performed rollback (C-120).
	// +optional
	Failed string `json:"failed,omitempty"`
}

// ObjectRef identifies one object inside a status list.
type ObjectRef struct {
	// Group is the API group; empty for the core group.
	// +optional
	Group string `json:"group,omitempty"`
	// Version is the object version.
	// +optional
	Version string `json:"version,omitempty"`
	// Kind is the object kind.
	Kind string `json:"kind"`
	// Namespace is the object namespace; empty for cluster-scoped objects.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Name is the object name.
	Name string `json:"name"`
}

// Visibility decides who sees an application in the panel; it does not gate
// access to its endpoints (C-59).
type Visibility struct {
	// Members lists local usernames that may see the application (C-59).
	// +optional
	Members []string `json:"members,omitempty"`
	// AllowGuests lets users without a role see the application (C-59).
	// +optional
	AllowGuests bool `json:"allowGuests,omitempty"`
}

// DriftPolicy decides what KOS does with a downstream write made outside KOS
// (C-35).
//
// +kubebuilder:validation:Enum=reconcile;adopt;ignore
type DriftPolicy string

const (
	// DriftPolicyReconcile wins with the desired value and writes the external
	// value back (C-35).
	DriftPolicyReconcile DriftPolicy = "reconcile"
	// DriftPolicyAdopt records the external value and leaves it in place until
	// the user writes it back through the API (C-35).
	DriftPolicyAdopt DriftPolicy = "adopt"
	// DriftPolicyIgnore keeps the external value and only reports it (C-35).
	DriftPolicyIgnore DriftPolicy = "ignore"
)

// ResourceList is the CPU and memory quantity pair of a request or limit set
// (C-67). An empty value means KOS sets that field to nothing.
type ResourceList struct {
	// CPU is a Kubernetes quantity such as 100m.
	// +optional
	CPU string `json:"cpu,omitempty"`
	// Memory is a Kubernetes quantity such as 128Mi.
	// +optional
	Memory string `json:"memory,omitempty"`
}

// ResourceRequirements is the CPU and memory request and limit set of an
// application or of a package default (C-67).
type ResourceRequirements struct {
	// Requests is the CPU and memory a container requests.
	// +optional
	Requests ResourceList `json:"requests,omitempty"`
	// Limits is the CPU and memory a container may use.
	// +optional
	Limits ResourceList `json:"limits,omitempty"`
}

// ResourceStatus is the projected resource view of an application (C-67).
type ResourceStatus struct {
	// Requests are the CPU and memory requests KOS set.
	// +optional
	Requests ResourceList `json:"requests,omitempty"`
	// Limits are the CPU and memory limits KOS set.
	// +optional
	Limits ResourceList `json:"limits,omitempty"`
	// Unlimited marks an application whose spec declares no requests and no
	// limits; the namespace LimitRange still applies (C-67).
	// +optional
	Unlimited bool `json:"unlimited,omitempty"`
	// LimitRange names the namespace LimitRange that still supplies container
	// defaults when KOS declares nothing; empty when the namespace has none.
	// +optional
	LimitRange string `json:"limitRange,omitempty"`
}

// ApplicationSpec holds the user-owned desired state of an application.
type ApplicationSpec struct {
	// Owner is the local username of the creating session; the API writes it
	// and only the global Owner may transfer it (C-60).
	// +optional
	Owner string `json:"owner,omitempty"`
	// Visibility decides who sees the application in the panel (C-59).
	// +optional
	Visibility Visibility `json:"visibility,omitempty"`
	// DefinitionRef names the application definition the application was
	// installed from (C-32).
	// +optional
	DefinitionRef string `json:"definitionRef,omitempty"`
	// Namespace is the namespace the application declares for everything it
	// renders; it must already exist (C-32, C-54).
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Config carries the values of the definition's config structure (C-32).
	// +optional
	Config runtime.RawExtension `json:"config,omitempty"`
	// Volumes names the volume objects whose claims the render references
	// (C-32, C-38).
	// +optional
	Volumes []string `json:"volumes,omitempty"`
	// DriftPolicy decides what happens when a downstream object is written
	// outside KOS (C-35); empty reads as reconcile.
	// +optional
	DriftPolicy DriftPolicy `json:"driftPolicy,omitempty"`
	// Replicas is the desired replica count (C-66). Absent leaves the count the
	// package renders; a written value converges the workloads to it.
	// +optional
	// +kubebuilder:validation:Minimum=0
	Replicas *int32 `json:"replicas,omitempty"`
	// Paused is the stop marker: the reconciler drives the workloads to zero
	// without modifying Replicas (C-66).
	// +optional
	Paused bool `json:"paused,omitempty"`
	// Resources is the CPU and memory request and limit set (C-67); the
	// package defaults are materialized into it at installation.
	// +optional
	Resources *ResourceRequirements `json:"resources,omitempty"`
}

// ApplicationList is the list form of Application.
//
// +kubebuilder:object:root=true
type ApplicationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Application `json:"items"`
}

// ApplicationDefinition is a cluster-scoped application definition.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=applicationdefinitions,scope=Cluster
type ApplicationDefinition struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the catalogue (C-03).
	// +optional
	Spec ApplicationDefinitionSpec `json:"spec,omitempty"`
}

// ApplicationDefinitionSpec holds the catalogue-owned definition: the package
// identity, the config structure that is the sole source of interface fields,
// the one-way translation template and the optional hooks (C-32).
type ApplicationDefinitionSpec struct {
	// Package identifies the packaged artifact the definition was installed
	// from (C-32).
	// +optional
	Package PackageIdentity `json:"package,omitempty"`
	// Config is the config structure the interface fields are generated from
	// (C-32).
	// +optional
	Config []ConfigField `json:"config,omitempty"`
	// Template is the one-way translation template; it is a pure function of
	// the application and its config (C-32).
	// +optional
	Template string `json:"template,omitempty"`
	// Hooks are optional lifecycle hooks; an exit status expresses the result
	// (C-32).
	// +optional
	Hooks []Hook `json:"hooks,omitempty"`
	// Chart references the chart the package ships (C-32).
	// +optional
	Chart string `json:"chart,omitempty"`
	// Requires lists the capability requirements of the definition (C-11).
	// +optional
	Requires []CapabilityRequirement `json:"requires,omitempty"`
	// Resources is the package's default CPU and memory request and limit set,
	// materialized into an application at installation (C-67).
	// +optional
	Resources *ResourceRequirements `json:"resources,omitempty"`
	// Volumes declares the volume names the definition materializes into an
	// application at installation; each entry names a volume object in the
	// application's declared namespace (C-32).
	// +optional
	Volumes []string `json:"volumes,omitempty"`
	// Permissions declares the application permissions the entry requires
	// (APPSTORE-C-77, KOSD-C-75).
	// +optional
	Permissions []string `json:"permissions,omitempty"`
}

// PackageIdentity is the identity of a packaged artifact (C-32).
type PackageIdentity struct {
	// Version is the package version.
	// +optional
	Version string `json:"version,omitempty"`
	// Digest is the package digest; the catalogue locks it instead of a tag
	// (C-32).
	// +optional
	Digest string `json:"digest,omitempty"`
	// DataFormat names the stored data format the package reads and writes. An
	// upgrade that changes it is irreversible and is refused (C-34).
	// +optional
	DataFormat string `json:"dataFormat,omitempty"`
}

// ConfigField is one entry of a config structure. Type decides the value
// shape: string, integer, number, boolean or enum (C-32).
type ConfigField struct {
	// Name is the field name a submitted config uses.
	Name string `json:"name"`
	// Type is one of string, integer, number, boolean or enum (C-32).
	// +kubebuilder:validation:Enum=string;integer;number;boolean;enum
	Type string `json:"type"`
	// Required rejects a submission that omits the field.
	// +optional
	Required bool `json:"required,omitempty"`
	// Default is the textual default, interpreted by Type.
	// +optional
	Default *string `json:"default,omitempty"`
	// Minimum is the textual inclusive lower bound of an integer or number
	// field, interpreted by Type.
	// +optional
	Minimum *string `json:"minimum,omitempty"`
	// Maximum is the textual inclusive upper bound of an integer or number
	// field, interpreted by Type.
	// +optional
	Maximum *string `json:"maximum,omitempty"`
	// Enum lists the accepted values of an enum field.
	// +optional
	Enum []string `json:"enum,omitempty"`
	// Sensitive marks a value the read path masks; it is never returned to a
	// browser (C-31).
	// +optional
	Sensitive bool `json:"sensitive,omitempty"`
	// Description is the help text the interface shows.
	// +optional
	Description string `json:"description,omitempty"`
}

// Hook is one package hook; a zero exit status succeeds and any other value
// fails (C-32).
type Hook struct {
	// Name identifies the hook.
	Name string `json:"name"`
	// Command is the command the hook runs.
	// +optional
	Command []string `json:"command,omitempty"`
	// TimeoutSeconds bounds one run.
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// CapabilityRequirement is one capability an application needs (C-11).
type CapabilityRequirement struct {
	// Name is the capability name.
	Name string `json:"name"`
	// Version is the optional version range; empty matches any version.
	// +optional
	Version string `json:"version,omitempty"`
	// Scope is the availability the requirement needs: cluster demands a
	// cluster-wide capability; node, the default, accepts both scopes (C-11).
	// +optional
	Scope CapabilityScope `json:"scope,omitempty"`
	// Guarantees are the guarantee values the capability must hold (C-11).
	// +optional
	Guarantees []GuaranteeRequirement `json:"guarantees,omitempty"`
	// Optional makes a failed requirement degrade the application instead of
	// keeping it Pending (C-11).
	// +optional
	Optional bool `json:"optional,omitempty"`
}

// GuaranteeRequirement declares one guarantee value: a boolean must be equal,
// an enum must be equal or inside the declared set (C-11).
type GuaranteeRequirement struct {
	// Key is the guarantee key.
	Key string `json:"key"`
	// Bool is the required boolean value.
	// +optional
	Bool *bool `json:"bool,omitempty"`
	// Enum is the required enum value.
	// +optional
	Enum string `json:"enum,omitempty"`
	// OneOf is the set an enum value may come from.
	// +optional
	OneOf []string `json:"oneOf,omitempty"`
}

// ApplicationDefinitionList is the list form of ApplicationDefinition.
//
// +kubebuilder:object:root=true
type ApplicationDefinitionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ApplicationDefinition `json:"items"`
}

// Volume is a namespaced storage claim owned by KOS.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=volumes,scope=Namespaced
// +kubebuilder:subresource:status
type Volume struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the user (C-03).
	// +optional
	Spec VolumeSpec `json:"spec,omitempty"`
	// Status is written by the volume reconciler (C-03, C-07, C-38).
	// +optional
	Status VolumeStatus `json:"status,omitempty"`
}

// VolumeMobility is how far a volume can follow its data (C-38, ADR-006). It is
// required and has no default: an omitted value is an invalid spec, not a
// local volume.
//
// +kubebuilder:validation:Enum=node-local;cluster-movable;shared-rwx
type VolumeMobility string

const (
	// VolumeMobilityNodeLocal pins the volume to one node (C-38).
	VolumeMobilityNodeLocal VolumeMobility = "node-local"
	// VolumeMobilityClusterMovable lets the volume follow its workload to
	// another node (C-38).
	VolumeMobilityClusterMovable VolumeMobility = "cluster-movable"
	// VolumeMobilitySharedRWX serves several nodes from one read-write
	// volume (C-38).
	VolumeMobilitySharedRWX VolumeMobility = "shared-rwx"
)

// VolumeSpec holds the user-owned desired state of a volume.
type VolumeSpec struct {
	// Owner is the local username of the creating session; the API writes it
	// and only the global Owner may transfer it (C-60).
	// +optional
	Owner string `json:"owner,omitempty"`
	// Mobility is how far the volume can move with its data; it is required
	// and has no default (C-38, ADR-006).
	// +optional
	Mobility VolumeMobility `json:"mobility,omitempty"`
	// Capacity is the size the claim requests and expands to (C-38).
	// +optional
	Capacity string `json:"capacity,omitempty"`
	// StorageClass is the backend policy of the claim. A package may not
	// declare it, so it lives on the volume (C-32, C-38).
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
	// PurgeToken authorizes deleting the claim: only the volume's own name
	// deletes it (C-39).
	// +optional
	PurgeToken string `json:"purgeToken,omitempty"`
	// NodeConstraint pins a node-local volume to one node (C-38). It is
	// exactly {"nodeName":"<node>"} for node-local volumes and absent for the
	// other mobilities.
	// +optional
	NodeConstraint *VolumeNodeConstraint `json:"nodeConstraint,omitempty"`
}

// VolumeNodeConstraint is the single-key node pin of a node-local volume
// (C-38, ADM-C-70).
type VolumeNodeConstraint struct {
	// NodeName is the Kubernetes Node.metadata.name the volume is pinned to.
	NodeName string `json:"nodeName"`
}

// VolumeStatus is the status of a volume: the two shared axes plus the facts
// C-38 and C-39 make observable.
type VolumeStatus struct {
	ObjectStatus `json:",inline"`
	// BoundClaim is the claim the volume is bound to. The migration flow writes
	// it when it moves the volume, so it is empty until a migration binds a
	// claim; the volume's own claim is then the one named here (C-40).
	// +optional
	BoundClaim string `json:"boundClaim,omitempty"`
	// StorageClass is the policy the bound claim actually resolved. The
	// migration flow writes it together with BoundClaim, so the preflight of
	// C-34 can compare it with the desired policy (C-34, C-40).
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
	// Provider is the storage provider the claim resolved to (C-38).
	// +optional
	Provider VolumeBackend `json:"provider,omitempty"`
	// Capabilities is the capability set the backend resolved, each an item
	// carrying a name and a version (C-38).
	// +optional
	// +listType=map
	// +listMapKey=name
	Capabilities []VolumeCapability `json:"capabilities,omitempty"`
	// ReclaimPolicy is the policy the resolved volume carries; KOS never
	// rewrites it (C-39).
	// +optional
	ReclaimPolicy string `json:"reclaimPolicy,omitempty"`
	// Node is the node a node-local volume is bound to (C-38).
	// +optional
	Node string `json:"node,omitempty"`
	// SnapshotConsistency is the consistency a snapshot of this volume can
	// reach; it is crash-consistent for shared-rwx (C-38).
	// +optional
	SnapshotConsistency string `json:"snapshotConsistency,omitempty"`
	// VolumeUID is the metadata.uid of the volume, recorded for the install
	// database volume so kosadm can verify the identity it was given (C-38).
	// +optional
	VolumeUID string `json:"volumeUid,omitempty"`
	// BoundClaimName is the claim the install database volume is bound to
	// (C-38).
	// +optional
	BoundClaimName string `json:"boundClaimName,omitempty"`
	// BoundNodeName is the node the install database volume's claim is bound
	// to (C-38).
	// +optional
	BoundNodeName string `json:"boundNodeName,omitempty"`
	// ObservedSpecHash is the SHA-256 of the canonical request spec the
	// install database volume was created from (C-38).
	// +optional
	ObservedSpecHash string `json:"observedSpecHash,omitempty"`
}

// VolumeBackend names the storage backend a claim resolved to (C-38).
type VolumeBackend struct {
	// Name is the provisioner or driver name.
	// +optional
	Name string `json:"name,omitempty"`
	// Version is the backend version when it reports one.
	// +optional
	Version string `json:"version,omitempty"`
}

// VolumeCapability is one capability a volume backend resolved, with the
// version it resolved at (C-09, C-38).
type VolumeCapability struct {
	// Name is the capability name.
	Name string `json:"name"`
	// Version is the resolved capability version.
	Version string `json:"version"`
}

// VolumeList is the list form of Volume.
//
// +kubebuilder:object:root=true
type VolumeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Volume `json:"items"`
}

// Endpoint is a namespaced ingress into an application.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=endpoints,scope=Namespaced
// +kubebuilder:subresource:status
type Endpoint struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the user (C-03).
	// +optional
	Spec EndpointSpec `json:"spec,omitempty"`
	// Status is written by the endpoint reconciler (C-03, C-07, C-46).
	// +optional
	Status EndpointStatus `json:"status,omitempty"`
}

// EndpointStatus is the status of an endpoint: the two shared axes plus the
// certificate state C-46 makes a first-class item.
type EndpointStatus struct {
	ObjectStatus `json:",inline"`
	// Certificate is the certificate state of an endpoint that serves TLS
	// (C-46); it is absent when the endpoint serves no certificate.
	// +optional
	Certificate *EndpointCertificate `json:"certificate,omitempty"`
}

// EndpointCertificate is the observed certificate state of one endpoint
// (C-46): the issuer in use, whether a certificate covers the route now, and
// when it expires.
type EndpointCertificate struct {
	// Issuer is the resolved issuer identity: the spec's issuerRef, or the
	// distribution's reserved built-in issuer when the spec omits it (C-46).
	Issuer string `json:"issuer"`
	// Ready reports that a certificate covering now serves the route (C-46).
	Ready bool `json:"ready"`
	// NotAfter is the expiry of the served certificate (C-46).
	// +optional
	NotAfter *metav1.Time `json:"notAfter,omitempty"`
	// ExpiringSoon reports an expiry inside the warning window (C-46).
	// +optional
	ExpiringSoon bool `json:"expiringSoon,omitempty"`
	// Reason explains a certificate that is not ready (C-46).
	// +optional
	Reason string `json:"reason,omitempty"`
}

// EndpointKind is the form of an endpoint (C-43).
//
// +kubebuilder:validation:Enum=http.host;http.path;l4.tcp;l4.udp;mdns
type EndpointKind string

const (
	// EndpointKindHTTPHost exposes an application under a hostname (C-43).
	EndpointKindHTTPHost EndpointKind = "http.host"
	// EndpointKindHTTPPath exposes an application under a hostname and path (C-43).
	EndpointKindHTTPPath EndpointKind = "http.path"
	// EndpointKindTCP exposes a TCP port (C-43).
	EndpointKindTCP EndpointKind = "l4.tcp"
	// EndpointKindUDP exposes a UDP port (C-43).
	EndpointKindUDP EndpointKind = "l4.udp"
	// EndpointKindMDNS advertises an application over multicast DNS (C-43).
	EndpointKindMDNS EndpointKind = "mdns"
)

// EndpointSpec holds the user-owned desired state of an endpoint. The five
// shapes and the fields each accepts are C-43's matrix: every shape takes kind
// and targetApp, and a field the shape does not list is invalid.
//
// +kubebuilder:validation:XValidation:rule="self.targetApp == oldSelf.targetApp",message="spec.targetApp 创建后不可修改"
type EndpointSpec struct {
	// Kind selects the shape (C-43).
	Kind EndpointKind `json:"kind"`
	// TargetApp names the application the endpoint exposes; the reference is
	// fixed at creation and resolved in the endpoint's namespace (C-43, C-45).
	TargetApp string `json:"targetApp"`
	// Host is the hostname of an http.host or http.path endpoint (C-43).
	// +optional
	Host string `json:"host,omitempty"`
	// Path is the path prefix of an http.path endpoint (C-43).
	// +optional
	Path string `json:"path,omitempty"`
	// Port is the port of an l4.tcp, l4.udp or mdns endpoint (C-43).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
	// ServiceName is the advertised name of an mdns endpoint (C-43).
	// +optional
	ServiceName string `json:"serviceName,omitempty"`
	// TLS names the certificate issuer of an http.host or http.path endpoint
	// (C-43, C-46).
	// +optional
	TLS *EndpointTLS `json:"tls,omitempty"`
	// Auth names the authentication provider of an http.host or http.path
	// endpoint (C-43, C-46).
	// +optional
	Auth *EndpointAuth `json:"auth,omitempty"`
}

// EndpointTLS is the certificate provider reference of an endpoint (C-46).
type EndpointTLS struct {
	// IssuerRef names the issuer component; empty means the distribution's
	// built-in issuer (C-46).
	// +optional
	IssuerRef string `json:"issuerRef,omitempty"`
}

// EndpointAuth is the authentication provider reference of an endpoint (C-46).
type EndpointAuth struct {
	// ProviderRef names the forward-auth provider (C-46).
	// +optional
	ProviderRef string `json:"providerRef,omitempty"`
}

// EndpointList is the list form of Endpoint.
//
// +kubebuilder:object:root=true
type EndpointList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Endpoint `json:"items"`
}

// Provider is a cluster-scoped capability provider registration.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=providers,scope=Cluster
// +kubebuilder:subresource:status
type Provider struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the registration declared by the component that owns the
	// provider (C-03, C-47).
	// +optional
	Spec ProviderSpec `json:"spec,omitempty"`
	// Status is written by the validator (C-03, C-07).
	// +optional
	Status ProviderStatus `json:"status,omitempty"`
}

// ProviderSpec holds the registration a system component declares (C-47).
type ProviderSpec struct {
	// ComponentRef names the system component that registered the provider;
	// the provider's owner-uid is that component's UID (C-02, C-47).
	// +optional
	ComponentRef string `json:"componentRef,omitempty"`
	// Version is the provider version the component registered (C-47).
	// +optional
	Version string `json:"version,omitempty"`
	// StorageClasses are the storage classes the provider supplies; a
	// provider without a storage capability declares an empty set (C-47).
	// +optional
	StorageClasses []string `json:"storageClasses,omitempty"`
	// Capabilities are the registered capabilities, each with its parameter
	// structure, guarantees and conformance case set (C-09).
	// +optional
	Capabilities []ProviderCapability `json:"capabilities,omitempty"`
	// SelfReported is the conformance result the provider declares about
	// itself; only a KOS run verifies (C-10).
	// +optional
	SelfReported []ProviderSelfReport `json:"selfReported,omitempty"`
}

// CapabilityScope says where a capability's guarantee holds (C-09): cluster
// means the whole cluster, node means only the nodes providing the capability.
type CapabilityScope string

const (
	// CapabilityScopeCluster holds across the whole cluster (C-09).
	CapabilityScopeCluster CapabilityScope = "cluster"
	// CapabilityScopeNode holds only on the nodes providing the capability
	// (C-09).
	CapabilityScopeNode CapabilityScope = "node"
)

// ProviderCapability is one capability at one version a provider registers
// (C-09). Two versions of the same capability may be registered at once.
type ProviderCapability struct {
	// Name is the capability name.
	Name string `json:"name"`
	// Version is the registered version.
	Version string `json:"version"`
	// Scope is where the capability's guarantee holds (C-09): the whole
	// cluster or only the nodes that provide it. A baseline capability that
	// omits it takes the kernel baseline's value; an extension capability must
	// declare one.
	// +optional
	Scope CapabilityScope `json:"scope,omitempty"`
	// Parameters is the parameter structure the capability accepts (C-09).
	// +optional
	Parameters []CapabilityParameter `json:"parameters,omitempty"`
	// Guarantees are the boolean and enum values the capability promises
	// (C-09).
	// +optional
	Guarantees []CapabilityGuarantee `json:"guarantees,omitempty"`
	// CaseSet names the conformance case set the capability is verified
	// against (C-09).
	CaseSet string `json:"caseSet"`
	// CaseSetDigest pins the case set contents; a case set whose contents
	// differ from the distribution's is not comparable (C-10).
	CaseSetDigest string `json:"caseSetDigest"`
}

// CapabilityParameter is one parameter of a capability's parameter structure
// (C-09).
type CapabilityParameter struct {
	// Name is the parameter name.
	Name string `json:"name"`
	// Type is one of string, integer, number, boolean or enum.
	// +kubebuilder:validation:Enum=string;integer;number;boolean;enum
	Type string `json:"type"`
	// Required rejects a call that omits the parameter.
	// +optional
	Required bool `json:"required,omitempty"`
	// Enum lists the accepted values of an enum parameter.
	// +optional
	Enum []string `json:"enum,omitempty"`
}

// CapabilityGuarantee is one guarantee value: a boolean or an enum (C-09).
type CapabilityGuarantee struct {
	// Key is the guarantee key.
	Key string `json:"key"`
	// Bool is the boolean value.
	// +optional
	Bool *bool `json:"bool,omitempty"`
	// Enum is the enum value.
	// +optional
	Enum string `json:"enum,omitempty"`
}

// ProviderSelfReport is one conformance result a provider declares about
// itself (C-10). An empty FailedCases means the provider claims every case
// passed.
type ProviderSelfReport struct {
	// Capability is the capability the result speaks about.
	Capability string `json:"capability"`
	// Version is the capability version.
	Version string `json:"version"`
	// FailedCases are the cases the provider reports as failed.
	// +optional
	FailedCases []string `json:"failedCases,omitempty"`
}

// ProviderStatus is what the validator observes (C-47, C-48).
type ProviderStatus struct {
	// ObjectStatus carries the shared status axes (C-07).
	ObjectStatus `json:",inline"`
	// Capabilities are the verification results, one per effective
	// capability (C-10).
	// +optional
	Capabilities []ProviderCapabilityResult `json:"capabilities,omitempty"`
	// EffectiveCapabilities is the capability set actually in service; a
	// blocked withdrawal leaves it at the old set (C-48).
	// +optional
	EffectiveCapabilities []ProviderCapability `json:"effectiveCapabilities,omitempty"`
	// Dependents lists the objects that keep a deleting provider in place
	// (C-48).
	// +optional
	Dependents []ObjectRef `json:"dependents,omitempty"`
	// References lists the objects that reference a withdrawn capability
	// (C-48).
	// +optional
	References []ObjectRef `json:"references,omitempty"`
}

// ProviderCapabilityResult is the outcome of one capability's conformance
// run (C-10).
type ProviderCapabilityResult struct {
	// Name is the capability name.
	Name string `json:"name"`
	// Version is the capability version.
	Version string `json:"version"`
	// Source is who produced the outcome: KOS or the provider itself (C-10).
	// +optional
	Source string `json:"source,omitempty"`
	// State is Verified, Degraded or Unverified (C-10).
	State string `json:"state"`
	// Reason names why the state is not Verified (C-10).
	// +optional
	Reason string `json:"reason,omitempty"`
	// FailedCases lists every case that did not pass (C-10).
	// +optional
	FailedCases []string `json:"failedCases,omitempty"`
}

// ProviderList is the list form of Provider.
//
// +kubebuilder:object:root=true
type ProviderList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Provider `json:"items"`
}

// SystemComponent is a cluster-scoped installed extension instance.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=systemcomponents,scope=Cluster
// +kubebuilder:subresource:status
type SystemComponent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the installer (C-03).
	// +optional
	Spec SystemComponentSpec `json:"spec,omitempty"`
	// Status is written by the component reconciler (C-03, C-07).
	// +optional
	Status ObjectStatus `json:"status,omitempty"`
}

// SystemComponentSpec holds the installation request of an extension.
type SystemComponentSpec struct {
	// Package is the artifact this component installs (C-17). An adopted
	// component installs no package and leaves it empty.
	// +optional
	Package ExtensionPackage `json:"package,omitempty"`
	// Disable asks for the component's contributions to be withdrawn while its
	// objects and data stay (C-28). Clearing it restores the contributions.
	// +optional
	Disable bool `json:"disable,omitempty"`
}

// ExtensionPackage identifies one extension package artifact and the digest it
// must match; a mismatch rejects the install (C-17).
type ExtensionPackage struct {
	// Reference locates the artifact.
	// +optional
	Reference string `json:"reference,omitempty"`
	// Digest is the artifact's sha256 in the form sha256:<hex>.
	// +optional
	Digest string `json:"digest,omitempty"`
}

// SystemComponentList is the list form of SystemComponent.
//
// +kubebuilder:object:root=true
type SystemComponentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SystemComponent `json:"items"`
}

// BackupPolicy is a namespaced backup schedule.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=backuppolicies,scope=Namespaced
// +kubebuilder:subresource:status
type BackupPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the user (C-03).
	// +optional
	Spec BackupPolicySpec `json:"spec,omitempty"`
	// Status is written by the backup reconciler (C-03, C-07).
	// +optional
	Status BackupPolicyStatus `json:"status,omitempty"`
}

// BackupPolicySpec holds the user-owned backup schedule.
type BackupPolicySpec struct {
	// Owner is the local username of the creating session; the API writes it
	// and only the global Owner may transfer it (C-60).
	// +optional
	Owner string `json:"owner,omitempty"`
	// Selector decides which applications and volumes the policy covers; it is
	// a label selector in the syntax kubectl accepts (C-41). The selector only
	// decides the backup range: the policy's owner stays its creator, and a
	// member may not reach another account's objects with it (C-60).
	// +optional
	Selector string `json:"selector,omitempty"`
	// Schedule is the five-field cron expression the policy runs on (C-41).
	// +optional
	Schedule string `json:"schedule,omitempty"`
	// Consistency is the consistency level the copies reach (C-41).
	// +optional
	Consistency BackupConsistency `json:"consistency,omitempty"`
	// Target is where the copies are written and the failure domain they live
	// in (C-41).
	// +optional
	Target BackupTarget `json:"target,omitempty"`
	// Retention is how many completed runs are kept (C-41).
	// +optional
	Retention BackupRetention `json:"retention,omitempty"`
	// Drill decides whether every successful run is verified by a restore
	// drill (C-41, C-42).
	// +optional
	Drill BackupDrill `json:"drill,omitempty"`
}

// BackupConsistency is the consistency level a backup reaches (C-41).
type BackupConsistency string

const (
	// BackupConsistencyCrash copies the volumes as they are (C-41).
	BackupConsistencyCrash BackupConsistency = "crash-consistent"
	// BackupConsistencyQuiesced copies volumes whose applications are stopped
	// (C-41).
	BackupConsistencyQuiesced BackupConsistency = "quiesced-consistent"
	// BackupConsistencyHook runs the application's backup hook before the
	// copy; a hook that exits non-zero fails the whole backup (C-41, C-32).
	BackupConsistencyHook BackupConsistency = "application-hook"
)

// BackupTarget is where a policy writes its copies (C-41). The failure domain
// names the node or device the target lives on, so a target in the source's
// failure domain is refused instead of being sold as a backup.
type BackupTarget struct {
	// Path is the directory runs are written to; the default target is another
	// local disk (C-41).
	// +optional
	Path string `json:"path,omitempty"`
	// FailureDomain names the node or device the target lives on. Empty means
	// the domain cannot be determined: the policy runs and keeps a hint (C-41).
	// +optional
	FailureDomain string `json:"failureDomain,omitempty"`
}

// BackupRetention is how many completed runs a policy keeps (C-41).
type BackupRetention struct {
	// Keep is the number of newest runs to keep; zero keeps every run (C-41).
	// +optional
	Keep int32 `json:"keep,omitempty"`
}

// BackupDrill decides whether a policy verifies each successful run by
// restoring it and comparing the four baseline items (C-41, C-42).
type BackupDrill struct {
	// Enabled runs a drill after every successful backup (C-42).
	// +optional
	Enabled bool `json:"enabled,omitempty"`
}

// BackupPolicyList is the list form of BackupPolicy.
//
// +kubebuilder:object:root=true
type BackupPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []BackupPolicy `json:"items"`
}

// RestoreJob is a namespaced restore run.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=restorejobs,scope=Namespaced
// +kubebuilder:subresource:status
type RestoreJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the user (C-03).
	// +optional
	Spec RestoreJobSpec `json:"spec,omitempty"`
	// Status is written by the restore reconciler (C-03, C-07).
	// +optional
	Status RestoreJobStatus `json:"status,omitempty"`
}

// Phases of a restore job (C-42). A failure in any phase ends the job in Failed
// with the reason kept readable.
const (
	// RestorePhasePreflight validates the request before any data moves.
	RestorePhasePreflight = "Preflight"
	// RestorePhaseRestoring copies the backup into the new instance.
	RestorePhaseRestoring = "Restoring"
	// RestorePhaseVerifying compares the restored data with the baseline.
	RestorePhaseVerifying = "Verifying"
	// RestorePhaseSucceeded is the terminal success phase.
	RestorePhaseSucceeded = "Succeeded"
	// RestorePhaseFailed is the terminal failure phase.
	RestorePhaseFailed = "Failed"
)

// RestoreJobSpec holds the user-owned restore request.
type RestoreJobSpec struct {
	// Owner is the local username of the creating session; the API writes it
	// and only the global Owner may transfer it (C-60).
	// +optional
	Owner string `json:"owner,omitempty"`
	// Policy names the backup policy whose run is restored (C-41).
	// +optional
	Policy string `json:"policy,omitempty"`
	// Run names the successful run to restore; empty reads the newest
	// successful run of the policy (C-41, C-42).
	// +optional
	Run string `json:"run,omitempty"`
	// Drill marks a drill request triggered on demand: it verifies the run
	// without creating an instance, and its phases are recorded on this job
	// (KOSD-C-83).
	// +optional
	Drill bool `json:"drill,omitempty"`
	// TargetApplication names the new instance. Each backed-up volume becomes
	// a new volume named <targetApplication>-<sourceVolume> (C-41).
	// +optional
	TargetApplication string `json:"targetApplication,omitempty"`
	// InPlace restores over the source instance; it must be declared, and the
	// applications must be stopped (C-41).
	// +optional
	InPlace bool `json:"inPlace,omitempty"`
}

// RestoreJobStatus is the status of a restore: the phases C-42 fixes plus the
// items they compare.
type RestoreJobStatus struct {
	ObjectStatus `json:",inline"`
	// StartedAt is when the preflight began.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// CompletedAt is when the job settled.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// Baseline is the backup's four items (C-42).
	// +optional
	Baseline *BackupBaseline `json:"baseline,omitempty"`
	// BackupPath is the run directory this job restores; it is resolved once in
	// the preflight, so a later run of the policy cannot change it mid-flight.
	// +optional
	BackupPath string `json:"backupPath,omitempty"`
	// Observed is what the restored data measured (C-42).
	// +optional
	Observed *BackupBaseline `json:"observed,omitempty"`
	// Running is the long action the restore component is executing and the
	// job has not observed yet (C-06, C-42).
	// +optional
	Running *Running `json:"running,omitempty"`
	// Diffs lists the differences that failed the verification (C-42).
	// +optional
	Diffs []BackupDiff `json:"diffs,omitempty"`
	// Reason keeps the failure reason readable (C-42).
	// +optional
	Reason string `json:"reason,omitempty"`
	// Created records the new instance a new-instance restore produced
	// (C-41, KOSD-C-39).
	// +optional
	Created *RestoreCreated `json:"created,omitempty"`
	// Source records the source objects the restore left in place (C-41,
	// KOSD-C-39).
	// +optional
	Source *RestoreSource `json:"source,omitempty"`
	// TargetApplication is the instance the restore writes.
	// +optional
	TargetApplication string `json:"targetApplication,omitempty"`
	// TargetVolumes are the volumes the restore writes.
	// +optional
	TargetVolumes []string `json:"targetVolumes,omitempty"`
}

// RestoreCreated names the new application and volumes a restore to a new
// instance created (C-41).
type RestoreCreated struct {
	// Application is the new application's name.
	// +optional
	Application string `json:"application,omitempty"`
	// Volumes are the new volume names.
	// +optional
	Volumes []string `json:"volumes,omitempty"`
}

// RestoreSource names the source objects a restore read and kept (KOSD-C-39).
type RestoreSource struct {
	// Application is the source application's name.
	// +optional
	Application string `json:"application,omitempty"`
	// Volumes are the source volume names.
	// +optional
	Volumes []string `json:"volumes,omitempty"`
	// PVC is the source volume's claim name.
	// +optional
	PVC string `json:"pvc,omitempty"`
	// Retained reports that the source objects were left in place.
	// +optional
	Retained bool `json:"retained,omitempty"`
}

// RestoreJobList is the list form of RestoreJob.
//
// +kubebuilder:object:root=true
type RestoreJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RestoreJob `json:"items"`
}

// BackupPolicyStatus is the status of a backup policy: the two shared axes plus
// the runs and drills C-41 and C-42 make observable.
type BackupPolicyStatus struct {
	ObjectStatus `json:",inline"`
	// NextRunTime is the next instant the schedule runs at (C-41).
	// +optional
	NextRunTime *metav1.Time `json:"nextRunTime,omitempty"`
	// Runs is the retained run history in chronological order, so a failure
	// stays visible without hiding an earlier successful restore point
	// (C-41, C-42).
	// +optional
	Runs []BackupRecord `json:"runs,omitempty"`
	// LastBackup is the newest run (C-41).
	// +optional
	LastBackup *BackupRecord `json:"lastBackup,omitempty"`
	// LastDrill is the newest drill of a run, in progress or settled (C-42).
	// +optional
	LastDrill *DrillRecord `json:"lastDrill,omitempty"`
	// Running is the long action the backup component is executing and the
	// policy has not observed yet (C-06, C-42). It is cleared when the outcome
	// is recorded, so a restarted controller resubmits instead of losing it.
	// +optional
	Running *Running `json:"running,omitempty"`
}

// BackupRecord is one backup run (C-41). A run a hook or a drill failed is
// recorded with Succeeded false and the reason; it is never reported as a
// success.
type BackupRecord struct {
	// ScheduledAt is the schedule instant the run answers (C-41).
	// +optional
	ScheduledAt *metav1.Time `json:"scheduledAt,omitempty"`
	// StartedAt is when the run began.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// CompletedAt is when the run settled.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// Consistency is the level the run reached (C-41).
	// +optional
	Consistency BackupConsistency `json:"consistency,omitempty"`
	// Path is the run directory the copies were written to.
	// +optional
	Path string `json:"path,omitempty"`
	// Succeeded reports whether the run and its drill passed (C-41, C-42).
	// +optional
	Succeeded bool `json:"succeeded,omitempty"`
	// Reason explains a failure; it points at the drill when the drill found
	// the restored data inconsistent (C-42).
	// +optional
	Reason string `json:"reason,omitempty"`
	// Baseline is the four items recorded at backup time (C-42).
	// +optional
	Baseline *BackupBaseline `json:"baseline,omitempty"`
	// Diffs lists the drill differences that failed the run (C-42).
	// +optional
	Diffs []BackupDiff `json:"diffs,omitempty"`
}

// BackupBaseline is the four items C-42 compares: every table's row count, the
// number of files, the total bytes and the content checksum. The checksum is
// computed over every row and every file, never over a sample.
type BackupBaseline struct {
	// Tables carries one entry per table (C-42).
	// +optional
	Tables []TableBaseline `json:"tables,omitempty"`
	// Files is the number of regular files across the covered volumes (C-42).
	Files int64 `json:"files"`
	// Bytes is the total size of those files (C-42).
	Bytes int64 `json:"bytes"`
	// Checksum is the content checksum of every row and file (C-42).
	Checksum string `json:"checksum"`
	// Engines names the table engines the table entries cover, or "none" when
	// no recognized database was found: an empty table list is then not
	// mistaken for a measured empty schema (C-42).
	// +optional
	Engines string `json:"engines,omitempty"`
	// Order records the sorting and digest rules the checksum was computed
	// with (C-42).
	// +optional
	Order string `json:"order,omitempty"`
}

// TableBaseline is one table's row count and row checksum (C-42).
type TableBaseline struct {
	// Volume is the volume the database file lives in.
	// +optional
	Volume string `json:"volume,omitempty"`
	// Database is the database file path inside the volume.
	// +optional
	Database string `json:"database,omitempty"`
	// Name is the table name.
	Name string `json:"name"`
	// Rows is the table's row count (C-42).
	Rows int64 `json:"rows"`
	// Checksum is the row checksum, computed in primary-key order (C-42).
	// +optional
	Checksum string `json:"checksum,omitempty"`
}

// BackupDiff is one item a restore found different from the baseline (C-42).
type BackupDiff struct {
	// Item names the compared item.
	Item string `json:"item"`
	// Baseline is the recorded value.
	// +optional
	Baseline string `json:"baseline,omitempty"`
	// Observed is the value the restored data carried.
	// +optional
	Observed string `json:"observed,omitempty"`
}

// Phases of a restore drill (C-42). A drill that finds a difference settles in
// Failed and the backup it verified is no longer reported as a success.
const (
	// DrillPhaseRestoring copies the run into the drill destination.
	DrillPhaseRestoring = "Restoring"
	// DrillPhaseVerifying compares the drill data with the baseline.
	DrillPhaseVerifying = "Verifying"
	// DrillPhaseSucceeded is the terminal pass.
	DrillPhaseSucceeded = "Succeeded"
	// DrillPhaseFailed is the terminal failure.
	DrillPhaseFailed = "Failed"
)

// DrillRecord is one restore drill of a run (C-42).
type DrillRecord struct {
	// Phase is the drill stage: Restoring, Verifying, Succeeded or Failed.
	// +optional
	Phase string `json:"phase,omitempty"`
	// Run is the run directory the drill restores.
	// +optional
	Run string `json:"run,omitempty"`
	// CompletedAt is when the drill settled.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// Succeeded reports whether the restored data equals the baseline (C-42).
	// +optional
	Succeeded bool `json:"succeeded,omitempty"`
	// Reason points at the drill inconsistency when it failed (C-42).
	// +optional
	Reason string `json:"reason,omitempty"`
	// Diffs lists the differences (C-42).
	// +optional
	Diffs []BackupDiff `json:"diffs,omitempty"`
}

// Running names one long data action the backup component executes for an
// object (C-06, C-42). The reconciler hands the action off, records it here and
// observes the outcome on a later round; it never performs the copy or the
// checksum itself.
type Running struct {
	// Kind is the action: capture, copy or measure.
	Kind string `json:"kind"`
	// Run is the run directory the action reads or writes.
	// +optional
	Run string `json:"run,omitempty"`
	// Sequence is the action's ordinal on its object: a result pairs only with
	// the action that started it (C-06).
	// +optional
	Sequence int64 `json:"sequence,omitempty"`
	// Scope is the set of volumes the action reads or writes, so two actions
	// over the same run never pair (C-06).
	// +optional
	Scope string `json:"scope,omitempty"`
	// ScheduledAt is the schedule instant a capture answers (C-41).
	// +optional
	ScheduledAt *metav1.Time `json:"scheduledAt,omitempty"`
	// StartedAt is when the action was handed off.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
}

// NodeDevice is a cluster-scoped hardware fact reported by discovery.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=nodedevices,scope=Cluster
type NodeDevice struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the fact owned by discovery (C-03).
	// +optional
	Spec NodeDeviceSpec `json:"spec,omitempty"`
}

// NodeDeviceSpec holds the device fact; it has no status writer (C-07).
type NodeDeviceSpec struct {
	// Node is the node the facts belong to; it must equal metadata.name (C-37).
	// +optional
	Node string `json:"node,omitempty"`
	// Collector is the collection identity that reported the facts (C-25).
	// +optional
	Collector string `json:"collector,omitempty"`
	// ObservedAt is when the collector last observed the facts (C-37).
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
	// Devices lists the hardware facts of the node (C-37).
	// +optional
	Devices []DeviceFact `json:"devices,omitempty"`
}

// DeviceFact is one device the collector observed (C-37). The four layers are
// independent facts: one being true never implies another.
type DeviceFact struct {
	// Name is the device's name on the node.
	// +optional
	Name string `json:"name,omitempty"`
	// Serial is the device serial number; duplicate records keep the newest.
	// +optional
	Serial string `json:"serial,omitempty"`
	// Model is the device model.
	// +optional
	Model string `json:"model,omitempty"`
	// Kind is the device class, such as disk or gpu.
	// +optional
	Kind string `json:"kind,omitempty"`
	// IsPresent reports that the hardware exists.
	// +optional
	IsPresent bool `json:"present,omitempty"`
	// IsRecognized reports that Linux recognised the device.
	// +optional
	IsRecognized bool `json:"recognized,omitempty"`
	// IsDriverReady reports that the device driver works.
	// +optional
	IsDriverReady bool `json:"driverReady,omitempty"`
	// IsPublished reports that the device is published as a schedulable resource.
	// +optional
	IsPublished bool `json:"published,omitempty"`
	// Occupancy names the system holding the device; empty means free (C-37).
	// +optional
	Occupancy *DeviceOccupancy `json:"occupancy,omitempty"`
	// ObservedAt orders duplicate records of one serial number.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// DeviceOccupancy is the system that holds a device (C-37).
type DeviceOccupancy struct {
	// Source names the holding system, such as a storage pool.
	// +optional
	Source string `json:"source,omitempty"`
	// Reference names the holding object inside that system.
	// +optional
	Reference string `json:"reference,omitempty"`
}

// NodeDeviceList is the list form of NodeDevice.
//
// +kubebuilder:object:root=true
type NodeDeviceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NodeDevice `json:"items"`
}

// VolumeMigration is a namespaced move of a volume to another backend.
//
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=volumemigrations,scope=Namespaced
// +kubebuilder:subresource:status
type VolumeMigration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec is the desired state owned by the user (C-03).
	// +optional
	Spec VolumeMigrationSpec `json:"spec,omitempty"`
	// Status is written by the migration reconciler (C-03, C-07).
	// +optional
	Status VolumeMigrationStatus `json:"status,omitempty"`
}

// VolumeMigrationSpec holds the user-owned migration request. It never changes
// the volume's spec: the target policy is the one the user already wrote on the
// volume, and the preflight refuses a request that names another (C-40).
type VolumeMigrationSpec struct {
	// Owner is the local username of the creating session; the API writes it
	// and only the global Owner may transfer it (C-60).
	// +optional
	Owner string `json:"owner,omitempty"`
	// Volume is the volume this migration moves, in the migration's own
	// namespace (C-40).
	// +optional
	Volume string `json:"volume,omitempty"`
	// TargetStorageClass is the policy the volume must already declare; the
	// preflight refuses a request that names another value (C-40).
	// +optional
	TargetStorageClass string `json:"targetStorageClass,omitempty"`
	// Window is the downtime the migration is allowed (C-40).
	// +optional
	Window MigrationWindow `json:"window,omitempty"`
}

// MigrationWindow is the allowed downtime of one migration (C-40). The duration
// counts from Quiesce; a start time in the future makes the preflight wait, and
// a window that closed before Quiesce ends the attempt without changing the
// volume.
type MigrationWindow struct {
	// Start is when the window opens; empty reads as immediately (C-40).
	// +optional
	Start *metav1.Time `json:"start,omitempty"`
	// Duration is the allowed downtime as a Go duration string, such as 30m.
	// +optional
	Duration string `json:"duration,omitempty"`
}

// VolumeMigrationStatus is the status of one migration: the flow stage, the
// attempt's rollback point and what a failed attempt reports (C-40).
type VolumeMigrationStatus struct {
	ObjectStatus `json:",inline"`
	// SourceClaim is the claim the volume was bound to when the attempt
	// started; a rollback returns the volume to it (C-40).
	// +optional
	SourceClaim string `json:"sourceClaim,omitempty"`
	// RollbackPoint is the phase the current attempt started from. It is
	// written when the phase is entered and cleared once the attempt is rolled
	// back or completes (C-40).
	// +optional
	RollbackPoint string `json:"rollbackPoint,omitempty"`
	// TargetClaim is the claim the flow created for the copy; it belongs to no
	// volume before Cutover (C-40).
	// +optional
	TargetClaim string `json:"targetClaim,omitempty"`
	// WindowStartedAt is when Quiesce began, which is what the window counts
	// from (C-40).
	// +optional
	WindowStartedAt *metav1.Time `json:"windowStartedAt,omitempty"`
	// Failure names the phase the attempt failed in and why; a rolled-back
	// attempt keeps it (C-40).
	// +optional
	Failure *MigrationFailure `json:"failure,omitempty"`
}

// MigrationFailure is one failed attempt's phase and reason (C-40).
type MigrationFailure struct {
	// Phase is the phase the attempt failed in.
	Phase string `json:"phase"`
	// Message is why it failed.
	Message string `json:"message"`
}

// VolumeMigrationList is the list form of VolumeMigration.
//
// +kubebuilder:object:root=true
type VolumeMigrationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []VolumeMigration `json:"items"`
}
