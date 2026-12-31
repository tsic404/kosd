// Package api holds the identity of the KOS API group and its closed kind set.
package api

import "sort"

// Group is the API group of the kernel objects.
//
// Extension object classes must live in their own group (C-19); a kind added
// here is a framework change (C-01).
const Group = "kos.tsic.top"

// ConditionReconciled is the condition every object with a status writer
// carries; failure conditions are separate (C-07).
const ConditionReconciled = "Reconciled"

// SystemNamespace holds the objects KOS keeps for itself: the control plane,
// action records and adoption snapshots (C-04, C-35, C-54).
const SystemNamespace = "kos-system"

// The database volume operation object and the claim annotation that ties a
// created or adopted Volume/PVC to the request that wrote it (KOSD-C-39,
// KOSD-C-146). These are wire names the reconciler and kosadm share.
const (
	// DatabaseVolumeName is the fixed name of the control-plane database
	// Volume and its claim.
	DatabaseVolumeName = "kos-control-plane-database"
	// DatabaseOperationConfigMap is the operation object in the KOS namespace.
	DatabaseOperationConfigMap = "kosd-database-volume-operation"
	// DatabaseOperationKey is the kosadm-written request key.
	DatabaseOperationKey = "operation.json"
	// DatabaseStatusKey is the reconciler-written status key.
	DatabaseStatusKey = "status.json"
	// DatabaseOriginKey is the reconciler-written immutable evidence key.
	DatabaseOriginKey = "origin.json"
	// DatabaseRequestAnnotation binds a created or adopted Volume/PVC to the
	// original request id. It is not a C-02 marker.
	DatabaseRequestAnnotation = "kosd.tsic.top/database-volume-request-id"
	// DatabaseAdoptionReason is the adoption-reason of the database claim.
	DatabaseAdoptionReason = "database-volume-adoption"
)

// Adoption snapshot record labels and data key (C-02). The database volume
// reconciler writes its pre-adoption snapshot in the same record shape the
// generic adoption actions use.
const (
	AdoptionRecordLabel    = "kos.tsic.top/record"
	AdoptionRecordValue    = "adoption-snapshot"
	AdoptionUIDLabel       = "kos.tsic.top/adopted-uid"
	AdoptionSnapshotKey    = "snapshot"
	AdoptionSnapshotPrefix = "adoption-snapshot-"
)

// Scope is the reach of an object kind.
type Scope string

const (
	// ScopeCluster marks a kind that exists once per cluster.
	ScopeCluster Scope = "Cluster"
	// ScopeNamespaced marks a kind that exists inside a namespace.
	ScopeNamespaced Scope = "Namespaced"
)

// kindInfo describes one kernel kind. hasStatus follows C-07: the eight kinds
// with a status writer carry Reconciled conditions, the other two carry none.
type kindInfo struct {
	scope     Scope
	hasStatus bool
}

// kinds is the closed kernel object model (C-01). Membership is not a
// configuration value: the ten entries are the whole model.
var kinds = map[string]kindInfo{
	"Application":           {scope: ScopeNamespaced, hasStatus: true},
	"ApplicationDefinition": {scope: ScopeCluster, hasStatus: false},
	"Volume":                {scope: ScopeNamespaced, hasStatus: true},
	"Endpoint":              {scope: ScopeNamespaced, hasStatus: true},
	"Provider":              {scope: ScopeCluster, hasStatus: true},
	"SystemComponent":       {scope: ScopeCluster, hasStatus: true},
	"BackupPolicy":          {scope: ScopeNamespaced, hasStatus: true},
	"RestoreJob":            {scope: ScopeNamespaced, hasStatus: true},
	"NodeDevice":            {scope: ScopeCluster, hasStatus: false},
	"VolumeMigration":       {scope: ScopeNamespaced, hasStatus: true},
}

// Kinds returns the ten kernel kinds in sorted order.
func Kinds() []string {
	names := make([]string, 0, len(kinds))
	for name := range kinds {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// ScopeOf reports the scope of a kernel kind; ok is false for an unknown kind.
func ScopeOf(kind string) (scope Scope, ok bool) {
	info, ok := kinds[kind]
	return info.scope, ok
}

// HasStatus reports whether the kind has a status writer and therefore
// carries Reconciled conditions (C-07).
func HasStatus(kind string) (has bool, ok bool) {
	info, ok := kinds[kind]
	return info.hasStatus, ok
}

// resourceNames are the resource names the generated CRDs declare. They are
// written out rather than derived from the kind: English plurals cannot be
// guessed, and a wrong guess reaches the wrong resource.
var resourceNames = map[string]string{
	"Application":           "applications",
	"ApplicationDefinition": "applicationdefinitions",
	"BackupPolicy":          "backuppolicies",
	"Endpoint":              "endpoints",
	"NodeDevice":            "nodedevices",
	"Provider":              "providers",
	"RestoreJob":            "restorejobs",
	"SystemComponent":       "systemcomponents",
	"Volume":                "volumes",
	"VolumeMigration":       "volumemigrations",
}

// ResourceName returns the resource name a kind is served under; ok is false
// for a kind outside the kernel model.
func ResourceName(kind string) (name string, ok bool) {
	name, ok = resourceNames[kind]
	return name, ok
}
