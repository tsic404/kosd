package write

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
)

// ownerField is the field C-60 lets only the global Owner transfer.
const ownerField = "spec.owner"

// routeKinds are the downstream objects C-43 maps the endpoint shapes to: the
// Ingress of both HTTP shapes and the Service of both L4 shapes.
var routeKinds = map[schema.GroupKind]bool{
	{Group: "networking.k8s.io", Kind: "Ingress"}: true,
	{Group: "", Kind: "Service"}:                  true,
}

// cronJobKinds is the downstream object C-41 allocates to the backup
// reconciler: the CronJob that carries the policy's schedule.
var cronJobKinds = map[schema.GroupKind]bool{
	{Group: "batch", Kind: "CronJob"}: true,
}

// migrationJobKinds are the downstream objects C-40 gives the migration flow:
// the batch Job a copy or a verification runs. The row is object-level, so the
// flow cannot use it for another kind.
var migrationJobKinds = map[schema.GroupKind]bool{
	{Group: "batch", Kind: "Job"}: true,
}

// migrationVolumeStatusFields is the Volume status field set C-40 and ADR-015
// allocate to the migration flow: the bound claim and the policy it actually
// resolved. The volume reconciler writes every other status field and neither
// of these, so the two writers merge by field (C-05).
var migrationVolumeStatusFields = map[string]bool{
	"status.boundClaim":   true,
	"status.storageClass": true,
}

// Admit decides one write. A nil error means it may proceed; a *Denied names
// the subject, the object and the rule that refused it.
func Admit(req Request) error {
	if !knownSubjects[req.Subject] {
		return denyf(req, "subject is not in the allocation tables")
	}
	if req.Subject == SubjectUser && !req.Session.IsSignedIn() {
		return denyf(req, "a user write needs a session with a role")
	}

	class := ClassOf(req.Object, req.Scope)
	var err error
	switch class {
	case ClassKernel:
		err = admitKernel(req)
	case ClassExtension:
		err = admitExtension(req)
	case ClassSystem:
		err = admitSystem(req)
	case ClassPVC:
		err = admitClaim(req)
	case ClassNode:
		err = admitClass(req, nodeWriters, "run-kernel node objects", false)
	case ClassDownstream:
		err = admitDownstream(req)
	default:
		return denyf(req, "object is outside every allocation table")
	}
	if err != nil {
		return err
	}
	if req.Force {
		if err := admitForce(req); err != nil {
			return err
		}
	}
	return admitOwnerMarker(req, class)
}

// admitForce refuses a forced apply outside the force allocation. A force is a
// field-set takeover rather than a verb of its own, so it is granted per subject
// and only for the apply it applies to (C-05). A claim write is forced by the
// subject its claim row allocates: the claim it created carries the same
// manager under the create operation, which a plain apply reports as a
// conflict (C-04).
func admitForce(req Request) error {
	if req.Verb != VerbApply {
		return denyf(req, "only an apply can be forced")
	}
	if req.Claim != "" || forceWriters[req.Subject] {
		return nil
	}
	return denyf(req, "subject %q does not force writes", req.Subject)
}

// admitKernel checks every part of a kernel object a write touches.
func admitKernel(req Request) error {
	if req.Verb == VerbDelete {
		return admitKernelDelete(req)
	}
	if len(req.Parts) == 0 {
		return denyf(req, "a kernel write names no part")
	}
	for _, part := range req.Parts {
		switch part {
		case PartSpec:
			if err := admitKernelSpec(req); err != nil {
				return err
			}
		case PartStatus:
			if err := admitKernelStatus(req); err != nil {
				return err
			}
		case PartMarker:
			if err := admitMarkers(req, false); err != nil {
				return err
			}
		case PartMeta:
			if err := admitKernelMeta(req); err != nil {
				return err
			}
		default:
			return denyf(req, "kernel objects are written by part, not as a whole")
		}
	}
	return nil
}

// admitKernelDelete applies the kernel delete paths: a user deletes what it
// owns, the application reconciler deletes its cascade endpoints (C-45), and
// discovery reclaims the device fact of a vanished node (C-37). Nobody else
// deletes kernel objects.
func admitKernelDelete(req Request) error {
	if req.Subject == SubjectVolumeReconciler && isDatabaseVolume(req.Object, req.Scope) {
		// The volume reconciler removes the database volume only from the
		// authorized rollback or purge request (KOSD-C-39, KOSD-C-146).
		return nil
	}
	switch req.Subject {
	case SubjectUser:
		return admitUserSpec(req)
	case SubjectApplicationReconciler:
		if req.Object.Kind != "Endpoint" {
			return denyf(req, "the application reconciler deletes only cascade endpoints")
		}
		return admitAttributed(req)
	case SubjectDiscovery:
		if req.Object.Kind != "NodeDevice" {
			return denyf(req, "discovery deletes only device facts")
		}
		return admitAttributed(req)
	default:
		return denyf(req, "subject does not delete kernel objects")
	}
}

// admitKernelSpec applies the spec column of C-03: the user writes a user spec,
// one named subject writes a system spec, nobody else writes either. A restore
// creates the new instance's application and volumes (C-41, ADR-015) and may
// not rewrite one that already exists.
func admitKernelSpec(req Request) error {
	if req.Subject == SubjectVolumeReconciler && isDatabaseVolume(req.Object, req.Scope) {
		if req.Current != nil {
			return denyf(req, "the database volume spec is written only when the authorized operation creates it")
		}
		return nil
	}
	if creator, isRestore := restoreCreators[req.Object.Kind]; isRestore && req.Subject == creator {
		if req.Current != nil {
			return denyf(req, "the restore flow creates a new instance and never rewrites an existing object")
		}
		return nil
	}
	if writer, isSystem := systemSpecWriters[req.Object.Kind]; isSystem {
		if req.Subject != writer {
			return denyf(req, "the system spec is written by %q", writer)
		}
		return admitAttributed(req)
	}
	if req.Subject != SubjectUser {
		return denyf(req, "the user spec is written by the user")
	}
	return admitUserSpec(req)
}

// admitKernelStatus applies the status column of C-03: one subject per kind.
// ADR-015 carves two fields of the volume status out to the migration flow, so
// a migration writes only the binding it cut over to and the policy that
// binding resolved, while the volume reconciler writes the rest (C-05, C-40).
func admitKernelStatus(req Request) error {
	if req.Object.Kind == "Volume" {
		switch req.Subject {
		case SubjectMigrationReconciler:
			if len(req.Fields) == 0 {
				return denyf(req, "the migration flow writes no field of the volume status")
			}
			for _, field := range req.Fields {
				if !migrationVolumeStatusFields[field] {
					return denyf(req, "the migration flow does not write %s of the volume status", field)
				}
			}
			return admitAttributed(req)
		case SubjectVolumeReconciler:
			for _, field := range req.Fields {
				if migrationVolumeStatusFields[field] {
					return denyf(req, "%s of the volume status is written by the migration flow", field)
				}
			}
		}
	}
	writer, hasWriter := statusWriters[req.Object.Kind]
	if !hasWriter {
		return denyf(req, "the kind has no status writer")
	}
	if req.Subject != writer {
		return denyf(req, "status is written by %q", writer)
	}
	// A diagnostic write names the object it observed, so a successor at the
	// same name does not inherit it and a component that became attributed in
	// between does not receive the unattributed report (KOSD-C-17).
	if req.ObservedUID != "" {
		if req.Current == nil || string(req.Current.GetUID()) != string(req.ObservedUID) {
			return denyf(req, "the observed object was replaced")
		}
		if attribution, err := markers.AttributionOf(req.Current.GetLabels()); err != nil || attribution != markers.AttributionUnmanaged {
			return denyf(req, "the observed object is no longer unattributed")
		}
	}
	if req.Object.Group == api.Group && req.Object.Kind == "SystemComponent" {
		if attribution, err := markers.AttributionOf(labelsOf(req.Current)); err == nil && attribution == markers.AttributionUnmanaged {
			return admitUnmanagedComponentDiagnostic(req)
		}
	}
	return admitAttributed(req)
}

// admitUnmanagedComponentDiagnostic is the one status write C-17 grants on an
// unattributed SystemComponent: the component reconciler's Reconciled condition,
// written at the identity it observed (KOSD-C-02, KOSD-C-17). Everything else
// about an unattributed object stays unwritable.
func admitUnmanagedComponentDiagnostic(req Request) error {
	if req.Verb != VerbApply {
		return denyf(req, "an unattributed system component accepts only a status apply")
	}
	if len(req.Parts) != 1 || req.Parts[0] != PartStatus {
		return denyf(req, "an unattributed system component accepts only a status write")
	}
	if len(req.Fields) != 1 || req.Fields[0] != "status.conditions" {
		return denyf(req, "an unattributed system component accepts only status.conditions")
	}
	if req.Current == nil || req.Current.GetDeletionTimestamp() != nil {
		return denyf(req, "the diagnostic needs the live stored object")
	}
	if req.ObservedUID == "" || string(req.ObservedUID) != string(req.Current.GetUID()) {
		return denyf(req, "the observed object was replaced")
	}
	if req.ObservedResourceVersion == "" || req.ObservedResourceVersion != req.Current.GetResourceVersion() {
		return denyf(req, "the observed object moved")
	}
	// The applied config carries the Reconciled entry alone: the conditions are a
	// map list keyed by type, so the apply owns that entry's fields and leaves
	// every other condition, phase and health untouched (KOSD-C-02).
	if len(req.Conditions) != 1 || req.Conditions[0].Type != api.ConditionReconciled {
		return denyf(req, "the diagnostic applies only the Reconciled condition")
	}
	if _, declined := req.Current.GetLabels()[markers.Declined]; declined {
		return denyf(req, "a declined object accepts no diagnostic")
	}
	return nil
}

// labelsOf reads the labels of a stored object, nil for a create.
func labelsOf(object *unstructured.Unstructured) map[string]string {
	if object == nil {
		return nil
	}
	return object.GetLabels()
}

// admitKernelMeta applies the finalizer rule: an object's finalizers belong to
// the reconciler that writes its status, so uninstall is observed and released
// by the same subject (C-33, C-54).
func admitKernelMeta(req Request) error {
	writer, hasWriter := statusWriters[req.Object.Kind]
	if !hasWriter {
		return denyf(req, "the kind has no reconciler of its own")
	}
	if req.Subject != writer {
		return denyf(req, "finalizers are written by %q", writer)
	}
	if req.Current == nil {
		return denyf(req, "finalizers need the stored object")
	}
	return admitAttributed(req)
}

// admitAttributed refuses a KOS subject's write to an object without an
// attribution marker: KOS does not write what it neither created nor adopted
// (C-02).
func admitAttributed(req Request) error {
	if req.Current == nil {
		return nil
	}
	attribution, err := markers.AttributionOf(req.Current.GetLabels())
	if err != nil {
		return denyf(req, "attribution is unreadable: %v", err)
	}
	if attribution == markers.AttributionUnmanaged {
		return denyf(req, "object carries no attribution marker")
	}
	return nil
}

// admitUserSpec applies C-59 and C-60 to a user's write: a guest reads only,
// the global Owner writes everything, and a member writes the five owned kinds,
// only when it owns the object. Ownerless objects and the kinds only the Owner
// manages are refused to members. A member may not write spec.owner either:
// that field is the global Owner's to transfer.
func admitUserSpec(req Request) error {
	if req.Session.Role == RoleGuest {
		return denyf(req, "guest is read-only")
	}
	if req.Session.Role == RoleOwner {
		return nil
	}
	if !ownedKinds[req.Object.Kind] {
		return denyf(req, "only the global Owner may write %s", req.Object.Kind)
	}
	if req.Current == nil {
		return nil
	}
	if contains(req.Fields, ownerField) {
		return denyf(req, "only the global Owner may transfer %s", ownerField)
	}
	owner, _, err := unstructured.NestedString(req.Current.Object, "spec", "owner")
	if err != nil {
		return denyf(req, "%s is unreadable: %v", ownerField, err)
	}
	if owner != req.Session.Username {
		return denyf(req, "the object is owned by %q", owner)
	}
	return nil
}

// admitClaim applies C-04 to claims. A claim write names the row it belongs to;
// a bound claim is the volume reconciler's, a migration target the migration
// flow's, and neither may write the other's claims. Release markers stay a
// marker-column write (C-03), so the migration flow can mark a source claim
// released without gaining the right to delete it.
func admitClaim(req Request) error {
	if req.Subject == SubjectVolumeReconciler && isDatabaseClaim(req.Object, req.Scope) {
		// The database claim is adopted while unmanaged and cleaned back to
		// unmanaged on rollback, so the attribution check of C-02 does not
		// apply to this fixed object (KOSD-C-39, KOSD-C-146).
		if len(req.Parts) == 1 && req.Parts[0] == PartMarker {
			return admitMarkers(req, false)
		}
		writers, roleKnown := claimWriters[req.Claim]
		if !roleKnown || !writers[req.Subject][req.Verb] {
			return denyf(req, "a %s claim has no %s writer of that subject", req.Claim, req.Verb)
		}
		return admitMarkers(req, creates(req))
	}
	if len(req.Parts) == 1 && req.Parts[0] == PartMarker {
		if err := admitAttributed(req); err != nil {
			return err
		}
		return admitMarkers(req, false)
	}
	writers, roleKnown := claimWriters[req.Claim]
	if !roleKnown {
		return denyf(req, "a claim write names no claim role")
	}
	if !writers[req.Subject][req.Verb] {
		return denyf(req, "a %s claim has no %s writer of that subject", req.Claim, req.Verb)
	}
	if err := admitAttributed(req); err != nil {
		return err
	}
	return admitMarkers(req, creates(req))
}

// admitDownstream applies C-04 to native objects: the application reconciler
// writes inside the namespaces its application declared, an extension
// controller writes only the namespaces and kinds its declaration grants, the
// other named subjects write their own downstream kind, and the creator marks
// what it creates.
func admitDownstream(req Request) error {
	switch req.Subject {
	case SubjectInstaller:
		if !req.Scope.Namespaces[req.Object.Namespace] {
			return denyf(req, "namespace is not declared by the installer")
		}
	case SubjectEndpointReconciler:
		// C-04 allocates the route object to the endpoint reconciler; C-43 fixes
		// the two kinds, so the row cannot carry another downstream object and
		// the scope only names the entry's namespace.
		if !routeKinds[req.Object.GroupKind()] {
			return denyf(req, "the endpoint reconciler writes only the route objects of C-43")
		}
		if !req.Scope.Namespaces[req.Object.Namespace] {
			return denyf(req, "namespace is not declared by the endpoint")
		}
	case SubjectApplicationReconciler:
		if !req.Scope.Namespaces[req.Object.Namespace] {
			return denyf(req, "namespace is not declared by the application")
		}
	case SubjectMigrationReconciler:
		// C-04 allocates the flow's Jobs by kind: a copy or a verification Job
		// below the migration, in the namespace of the volume it moves.
		if !migrationJobKinds[req.Object.GroupKind()] {
			return denyf(req, "the migration flow writes only the Jobs of C-40")
		}
		if !req.Scope.Namespaces[req.Object.Namespace] {
			return denyf(req, "namespace is not declared by the migration")
		}
	case SubjectExtensionReconciler:
		if !req.Scope.Namespaces[req.Object.Namespace] {
			return denyf(req, "namespace is not declared by the extension")
		}
		if !req.Scope.Kinds[req.Object.GroupKind()] {
			return denyf(req, "kind is not declared by the extension")
		}
	case SubjectBackupReconciler:
		// C-04 allocates the schedule CronJob to the backup reconciler (C-41), so
		// the row cannot carry another downstream object.
		if !cronJobKinds[req.Object.GroupKind()] {
			return denyf(req, "the backup reconciler writes only the schedule CronJob")
		}
		if !req.Scope.Namespaces[req.Object.Namespace] {
			return denyf(req, "namespace is not declared by the backup policy")
		}
	}
	if !downstreamWriters[req.Subject][req.Verb] {
		return denyf(req, "downstream objects have no %s writer of that subject", req.Verb)
	}
	if err := admitAttributed(req); err != nil {
		return err
	}
	return admitMarkers(req, creates(req))
}

// admitExtension applies C-20 and C-19: one controller per declared group,
// nothing else, and extension objects follow the same attribution rule as
// kernel objects (C-02).
func admitExtension(req Request) error {
	if !extensionWriters[req.Subject] {
		return denyf(req, "extension objects are written by their extension controller")
	}
	if !req.Scope.Groups[req.Object.Group] {
		return denyf(req, "group is not declared by the controller")
	}
	if err := admitAttributed(req); err != nil {
		return err
	}
	return admitMarkers(req, creates(req))
}

// admitSystem applies C-04 to the KOS namespace. The installer owns the
// namespace, the API process creates action records, the application
// reconciler creates one abandonment manifest per application and deletes the
// records it consumed, and the backup reconciler writes the schedule CronJob of
// an authorized policy; no subject gets the whole namespace by class.
func admitSystem(req Request) error {
	if req.Subject == SubjectVolumeReconciler {
		if isDatabaseOperationObject(req) {
			if req.Verb != VerbApply {
				return denyf(req, "the volume reconciler writes only status and evidence keys of the database operation object")
			}
			return admitMarkers(req, false)
		}
		if isAdoptionSnapshot(req) {
			if req.Verb != VerbCreate && req.Verb != VerbDelete {
				return denyf(req, "the volume reconciler creates and removes only adoption snapshots")
			}
			if err := admitAttributed(req); err != nil {
				return err
			}
			return admitMarkers(req, creates(req))
		}
		return denyf(req, "the volume reconciler writes only database volume operation records in the KOS namespace")
	}
	if req.Subject == SubjectApplicationReconciler {
		switch req.Verb {
		case VerbDelete:
			// C-04 grants this subject "action records (delete)", not the whole
			// namespace: a consumed record is a ConfigMap under the record prefix
			// and carrying the action label. The abandonment manifest is immutable
			// and never deletable. A missing object has nothing to judge; the
			// delete itself reports it gone.
			if req.Current != nil && (req.Object.Kind != "ConfigMap" ||
				req.Current.GetLabels()[ActionRecordLabel] == "" ||
				!strings.HasPrefix(req.Object.Name, ActionRecordPrefix)) {
				return denyf(req, "the application reconciler deletes only consumed action records")
			}
		default:
			if req.Object.Kind != "ConfigMap" || req.Labels[AbandonmentLabel] == "" {
				return denyf(req, "the application reconciler creates only abandonment manifests in the KOS namespace")
			}
		}
	}
	// C-04 allocates the schedule CronJob to the backup reconciler by kind, and
	// C-41 authorizes a policy in the KOS namespace like any other. That row
	// decides the CronJob's writers there, not the installer-owned system row,
	// which would refuse the round's every schedule write.
	if req.Subject == SubjectBackupReconciler {
		return admitDownstream(req)
	}
	return admitClass(req, systemWriters, "KOS namespace objects", true)
}

// admitClass applies one C-04 verb table. attributed adds C-02's unmanaged
// rule for the classes KOS creates itself; run-kernel nodes are not KOS's and
// carry no attribution marker.
func admitClass(req Request, table map[Subject]map[Verb]bool, what string, attributed bool) error {
	if !table[req.Subject][req.Verb] {
		return denyf(req, "%s have no %s writer of that subject", what, req.Verb)
	}
	if attributed {
		if err := admitAttributed(req); err != nil {
			return err
		}
	}
	return admitMarkers(req, attributed && creates(req))
}

// creates reports whether req brings its object into existence, whether by an
// explicit create or by a merged apply that found nothing stored. A creator
// writes the attribution marker (C-02).
func creates(req Request) bool {
	return req.Verb != VerbDelete && (req.Verb == VerbCreate || req.Current == nil)
}

// ownedClass reports whether C-02 gives the class's objects an owner: a
// downstream object belongs to the KOS object that renders it, a claim to the
// volume or migration that created it, and a Provider to its SystemComponent.
// Every other managed object — action records and adoption snapshots,
// application definitions, device facts, extension objects — carries
// managed-by alone.
func ownedClass(class Class, ref Ref) bool {
	switch class {
	case ClassDownstream, ClassPVC:
		return true
	case ClassKernel:
		return ref.Kind == "Provider"
	}
	return false
}

// admitOwnerMarker applies C-02's existence rule for owner-uid: an object with
// an owner is created with the owner's UID, so a creation that omits it is
// refused instead of stored as a managed object no ownership filter can find.
// The value is the caller's; the write path can judge that it is there, not who
// it names.
func admitOwnerMarker(req Request, class Class) error {
	if !creates(req) || !ownedClass(class, req.Object) {
		return nil
	}
	for _, marker := range req.Markers {
		if marker.Key == markers.OwnerUID && marker.Present && marker.Value != "" {
			return nil
		}
	}
	return denyf(req, "the object has an owner but no %s", markers.OwnerUID)
}

// admitMarkers checks carrier, class and attribution stability of every marker
// key a write touches (C-02). creator allows the implicit attribution a
// creator writes on the object it creates.
func admitMarkers(req Request, creator bool) error {
	if req.Subject == SubjectUser && req.Session.Role == RoleGuest {
		return denyf(req, "guest is read-only")
	}
	if len(req.Markers) == 0 {
		if !hasPart(req.Parts, PartMarker) {
			return nil
		}
		return denyf(req, "a marker write names no key")
	}
	allowed := markerClasses[req.Subject]
	for _, marker := range req.Markers {
		if marker.Key == api.DatabaseRequestAnnotation {
			if marker.Carrier != markers.CarrierAnnotation {
				return denyf(req, "marker key %q belongs on annotation, not %s", marker.Key, marker.Carrier)
			}
			if !databaseTransaction(req) {
				return denyf(req, "subject may not write %q", marker.Key)
			}
			continue
		}
		carrier, isMarker := markers.CarrierOf(marker.Key)
		if !isMarker {
			return denyf(req, "unknown marker key %q", marker.Key)
		}
		if carrier != marker.Carrier {
			return denyf(req, "marker key %q belongs on %s, not %s", marker.Key, carrier, marker.Carrier)
		}
		class, _ := markers.ClassOf(marker.Key)
		if !allowed[class] && !(creator && class == markers.ClassAttribution) && !(databaseTransaction(req) && class == markers.ClassAttribution) {
			return denyf(req, "subject may not write %s markers", class)
		}
		if class == markers.ClassAttribution {
			if err := admitAttributionChange(req, marker); err != nil {
				return err
			}
		}
	}
	return nil
}

// admitAttributionChange keeps the attribution stable: a managed object keeps
// its markers, an adopted object keeps them until a release removes them, and
// managed-by is only ever written by the creator.
func admitAttributionChange(req Request, marker MarkerWrite) error {
	if req.Current == nil {
		return nil
	}
	attribution, err := markers.AttributionOf(req.Current.GetLabels())
	if err != nil {
		return denyf(req, "attribution is unreadable: %v", err)
	}
	current := markerValue(req.Current, marker)
	if databaseTransaction(req) {
		// The database claim is adopted once and cleaned back to unmanaged on
		// rollback, which removes the attribution this request wrote
		// (KOSD-C-39, KOSD-C-146).
		if !marker.Present {
			return nil
		}
		if marker.Key == markers.ManagedBy {
			if attribution == markers.AttributionManaged && marker.Value == current {
				return nil
			}
			return denyf(req, "%q is written by the creator at creation", marker.Key)
		}
		if attribution == markers.AttributionUnmanaged || current == marker.Value {
			return nil
		}
		return denyf(req, "adoption markers are written once, at adoption")
	}
	switch attribution {
	case markers.AttributionManaged:
		if !marker.Present || marker.Value != current {
			return denyf(req, "attribution of a managed object is fixed at creation")
		}
	case markers.AttributionAdopted:
		if marker.Present && marker.Value != current {
			return denyf(req, "adoption markers are written once, at adoption")
		}
	case markers.AttributionUnmanaged:
		if marker.Present && (marker.Key == markers.ManagedBy || marker.Key == markers.OwnerUID) {
			return denyf(req, "%q is written by the creator at creation", marker.Key)
		}
	}
	return nil
}

// markerValue reads the current value of a marker key from its carrier.
func markerValue(object *unstructured.Unstructured, marker MarkerWrite) string {
	if marker.Carrier == markers.CarrierAnnotation {
		return object.GetAnnotations()[marker.Key]
	}
	return object.GetLabels()[marker.Key]
}

// denyf builds the refusal for req with a formatted reason.
func denyf(req Request, format string, args ...any) error {
	return &Denied{Subject: req.Subject, Object: req.Object, Reason: fmt.Sprintf(format, args...)}
}

// hasPart reports whether parts names part.
func hasPart(parts []Part, part Part) bool {
	for _, candidate := range parts {
		if candidate == part {
			return true
		}
	}
	return false
}

// contains reports whether paths holds path.
func contains(paths []string, path string) bool {
	for _, candidate := range paths {
		if candidate == path {
			return true
		}
	}
	return false
}
