package write

import "github.com/tsic404/kosd/api"

// The database volume operation is KOSD-C-03/C-04's one kernel-object
// exception (KOSD-C-39, KOSD-C-146): kosadm records the authorized request in
// ConfigMap/kosd-database-volume-operation, and the volume reconciler creates,
// adopts, rolls back and purges the fixed database Volume and its claim from
// it. The checks below keep that exception to the fixed names and the one
// annotation, so it cannot admit another object.

// systemNamespaceOf resolves the installation namespace a scope names.
func systemNamespaceOf(scope Scope) string {
	if scope.SystemNamespace != "" {
		return scope.SystemNamespace
	}
	return api.SystemNamespace
}

// isDatabaseVolume reports whether ref is the install database Volume in the
// KOS namespace.
func isDatabaseVolume(ref Ref, scope Scope) bool {
	return ref.Group == api.Group && ref.Kind == "Volume" &&
		ref.Name == api.DatabaseVolumeName && ref.Namespace == systemNamespaceOf(scope)
}

// isDatabaseClaim reports whether ref is the install database claim in the KOS
// namespace.
func isDatabaseClaim(ref Ref, scope Scope) bool {
	return ref.Group == "" && ref.Kind == "PersistentVolumeClaim" &&
		ref.Name == api.DatabaseVolumeName && ref.Namespace == systemNamespaceOf(scope)
}

// isDatabaseOperationObject reports whether req addresses the operation
// ConfigMap itself.
func isDatabaseOperationObject(req Request) bool {
	return req.Object.Group == "" && req.Object.Kind == "ConfigMap" &&
		req.Object.Name == api.DatabaseOperationConfigMap &&
		req.Object.Namespace == systemNamespaceOf(req.Scope)
}

// isAdoptionSnapshot reports whether req addresses an immutable adoption
// snapshot record in the KOS namespace.
func isAdoptionSnapshot(req Request) bool {
	if req.Object.Group != "" || req.Object.Kind != "ConfigMap" ||
		req.Object.Namespace != systemNamespaceOf(req.Scope) {
		return false
	}
	labels := req.Labels
	if req.Current != nil {
		labels = req.Current.GetLabels()
	}
	return labels[api.AdoptionRecordLabel] == api.AdoptionRecordValue &&
		labels[api.AdoptionUIDLabel] != ""
}

// databaseTransaction reports whether req is the volume reconciler writing the
// database Volume or its claim.
func databaseTransaction(req Request) bool {
	return req.Subject == SubjectVolumeReconciler &&
		(isDatabaseVolume(req.Object, req.Scope) || isDatabaseClaim(req.Object, req.Scope))
}
