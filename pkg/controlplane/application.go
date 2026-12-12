package controlplane

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/markers"
)

// validateApplicationWrite rejects an application write the config structure or
// the field boundary of C-32 forbids, before anything reaches the cluster. A
// missing definition is not a rejection: the application stays Pending until
// it appears (C-33).
func (s *Server) validateApplicationWrite(ctx context.Context, object *unstructured.Unstructured) *Error {
	if object.GetKind() != "Application" {
		return nil
	}
	spec, found, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil {
		return invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		spec = map[string]any{}
	}
	definitionRef, _ := spec["definitionRef"].(string)
	config := map[string]any{}
	if raw, present := spec["config"]; present && raw != nil {
		values, ok := raw.(map[string]any)
		if !ok {
			return invalidField("spec.config 必须是一个对象")
		}
		config = values
	}
	// The field boundary of F3 holds whether or not a definition is named; the
	// structure check needs one.
	if err := app.CheckReserved(config); err != nil {
		return invalidApplication(err)
	}
	if failure := validateApplicationResources(object); failure != nil {
		return failure
	}
	if definitionRef == "" {
		return nil
	}
	definition, err := s.applicationDefinition(ctx, definitionRef)
	if err != nil {
		return s.readFailure(err, kernelRef("ApplicationDefinition", "", definitionRef))
	}
	if definition == nil {
		return nil
	}
	if err := app.ValidateDefinition(definition.Spec); err != nil {
		return invalidField(err.Error())
	}
	if _, err := app.Resolve(definition.Spec.Config, config); err != nil {
		return invalidApplication(err)
	}
	return nil
}

// validateApplicationInstall refuses an install of a catalogue entry that cannot
// be installed now (C-24, C-31). Only a write that creates the object is an
// install: an application that already exists follows C-33's pending rule and
// C-34's preflight, so a capability withdrawn after installation does not freeze
// the object.
func (s *Server) validateApplicationInstall(object *unstructured.Unstructured) *Error {
	if s.catalogue == nil || object.GetKind() != "Application" {
		return nil
	}
	definitionRef := nestedText(object.Object, "spec", "definitionRef")
	if definitionRef == "" {
		return nil
	}
	verdict, offered := s.catalogue.JudgeInstall(definitionRef)
	if !offered || verdict.Installable {
		return nil
	}
	return installRefused(definitionRef, verdict)
}

// applicationDefinition reads one definition; a missing one is nil.
func (s *Server) applicationDefinition(ctx context.Context, name string) (*v1beta1.ApplicationDefinition, error) {
	objectType, ok := kernelType("ApplicationDefinition")
	if !ok {
		return nil, fmt.Errorf("ApplicationDefinition is not a kernel kind")
	}
	stored, err := resourceOf(s.dynamic, objectType, "").Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	definition := &v1beta1.ApplicationDefinition{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(stored.Object, definition); err != nil {
		return nil, fmt.Errorf("decode definition %q: %w", name, err)
	}
	return definition, nil
}

// installRefused is the answer to installing a catalogue entry that cannot be
// installed now: the entry is not an application, so nothing is written (C-24,
// C-31). The code follows the cause, so a stable code keeps its meaning (C-12):
// a broken package or an unjudgeable requirement is a rejected value, while a
// missing capability is the class's extension not being loaded (C-21).
func installRefused(definition string, verdict CatalogueVerdict) *Error {
	failure := &Error{
		Code:               CodeInvalidField,
		Message:            "目录条目 " + definition + " 不可安装：" + verdict.Reason,
		Stage:              StageValidate,
		RequiresUserAction: true,
		SideEffects:        SideEffectsNone,
	}
	if verdict.Cause == CatalogueRefusalCapability {
		failure.Code = CodeCapabilityMissing
		failure.Stage = StageCapability
	}
	return failure.about(kernelRef("ApplicationDefinition", "", definition))
}

// invalidApplication renders a config refusal as the field-level failure C-12
// requires.
func invalidApplication(err error) *Error {
	return (&Error{
		Code:               CodeInvalidField,
		Message:            fmt.Sprintf("spec.config 被拒绝: %v", err),
		Stage:              StageValidate,
		RequiresUserAction: true,
		SideEffects:        SideEffectsNone,
	})
}

// validateApplicationResources rejects a resource set whose quantities or
// request to limit relation C-67 forbids, naming the offending field.
func validateApplicationResources(object *unstructured.Unstructured) *Error {
	if object.GetKind() != "Application" {
		return nil
	}
	spec, found, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil {
		return invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		return nil
	}
	resources, failure := resourcesOfSpec(spec)
	if failure != nil {
		return failure
	}
	if err := app.ValidateResources(resources, "spec.resources"); err != nil {
		return invalidField(err.Error())
	}
	return nil
}

// materializeApplicationResources fills the resource fields a create leaves
// empty with the package defaults (C-67). The write happens once: the values
// belong to the application spec afterwards, so a later definition update does
// not change them (C-32).
func (s *Server) materializeApplicationResources(ctx context.Context, object *unstructured.Unstructured) *Error {
	if object.GetKind() != "Application" {
		return nil
	}
	spec, found, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil {
		return invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		return nil
	}
	definitionRef, _ := spec["definitionRef"].(string)
	if definitionRef == "" {
		return nil
	}
	definition, err := s.applicationDefinition(ctx, definitionRef)
	if err != nil {
		return s.readFailure(err, kernelRef("ApplicationDefinition", "", definitionRef))
	}
	if definition == nil || definition.Spec.Resources == nil {
		return nil
	}
	submitted, failure := resourcesOfSpec(spec)
	if failure != nil {
		return failure
	}
	merged := app.MergeResources(definition.Spec.Resources, submitted)
	if merged == nil {
		return nil
	}
	if err := app.ValidateResources(merged, "spec.resources"); err != nil {
		return invalidField(err.Error())
	}
	encoded, err := runtime.DefaultUnstructuredConverter.ToUnstructured(merged)
	if err != nil {
		return internal(StageValidate, "资源默认值无法编码")
	}
	spec["resources"] = encoded
	if err := unstructured.SetNestedMap(object.Object, spec, "spec"); err != nil {
		return internal(StageValidate, "资源默认值无法写入 spec")
	}
	return nil
}

// materializeApplicationVolumes adds the volume names a definition declares to
// the create that installs it, before the write is authorized: the persisted
// volume set is what the ownership rule judges (C-32, C-59, C-60). It answers
// with the names it added, so the retained-data check runs on the set the
// decision allowed instead of ahead of it: a session that does not own the
// volume learns that, and only the session that may write meets the field
// refusal. The write happens once, so a later definition update never reaches an
// installed application (C-32).
func (s *Server) materializeApplicationVolumes(ctx context.Context, object *unstructured.Unstructured) ([]string, *Error) {
	if object.GetKind() != "Application" {
		return nil, nil
	}
	spec, found, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil {
		return nil, invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		return nil, nil
	}
	definitionRef, _ := spec["definitionRef"].(string)
	if definitionRef == "" {
		return nil, nil
	}
	definition, err := s.applicationDefinition(ctx, definitionRef)
	if err != nil {
		return nil, s.readFailure(err, kernelRef("ApplicationDefinition", "", definitionRef))
	}
	if definition == nil || len(definition.Spec.Volumes) == 0 {
		return nil, nil
	}
	submitted, failure := volumeNamesOfSpec(spec)
	if failure != nil {
		return nil, failure
	}
	merged := app.MergeVolumeNames(definition.Spec.Volumes, submitted)
	if slices.Equal(merged, submitted) {
		return nil, nil
	}
	values := make([]any, len(merged))
	for index, name := range merged {
		values[index] = name
	}
	spec["volumes"] = values
	if err := unstructured.SetNestedMap(object.Object, spec, "spec"); err != nil {
		return nil, internal(StageValidate, "卷默认值无法写入 spec")
	}
	return volumeNamesAbsentFrom(merged, submitted), nil
}

// refuseVolumeConflicts applies KOSD-C-122's admission matrix to the effective
// volume names of one install: the explicit names the request lists and the
// defaults the definition adds. The permission decision runs before this call, so
// only names the session may use reach it; here the objects behind them are
// judged conflict by conflict, and one conflict refuses the whole install before
// it writes.
//
// A same-named claim decides first: rendering follows the volume's binding, so a
// claim that no volume binds — no Volume object, no binding statement, or C-39's
// release marker, which never counts as bound — has no usable binding and is
// refused whether the name is explicit or a default. Without that conflict an
// existing Volume may only be referenced explicitly; a default is refused
// whatever the owner, history or binding of that volume. A name neither object
// carries stays a default and the install writes it, so the user can create the
// volume and its binding later (KOSD-C-32, KOSD-AC-103). An unreadable source is
// a retryable answer, never an absence.
func (s *Server) refuseVolumeConflicts(ctx context.Context, object *unstructured.Unstructured, explicit, defaults []string) *Error {
	if len(explicit) == 0 && len(defaults) == 0 {
		return nil
	}
	volumeType, ok := kernelType("Volume")
	if !ok {
		return internal(StageValidate, "Volume 不是内核对象类")
	}
	namespace := nestedText(object.Object, "spec", "namespace")
	isDefault := make(map[string]bool, len(defaults))
	for _, name := range defaults {
		isDefault[name] = true
	}
	names := make([]string, 0, len(explicit)+len(defaults))
	names = append(names, explicit...)
	names = append(names, defaults...)
	for _, name := range names {
		claim, err := s.source.Get(ctx, claimType, namespace, name)
		switch {
		case err != nil && !apierrors.IsNotFound(err):
			return s.readFailure(err, ObjectRef{Kind: "PersistentVolumeClaim", Namespace: namespace, Name: name})
		}
		volume, volumeErr := s.source.Get(ctx, volumeType, namespace, name)
		if volumeErr != nil && !apierrors.IsNotFound(volumeErr) {
			return s.readFailure(volumeErr, ObjectRef{Group: api.Group, Kind: "Volume", Namespace: namespace, Name: name})
		}
		if err == nil {
			// The binding the volume reports is the claim a migration wrote; a
			// volume the controller bound normally carries no such field, and its
			// claim is the volume's own name. A migrated binding supersedes a
			// same-named claim, so an old released claim belongs to a valid
			// migration rather than to a conflict (C-122, C-40). Everything else
			// has to answer the claim: a released claim is not bound, a claim
			// without an object has nothing behind it, and a claim that is not
			// bound yet is no usable binding.
			bound := ""
			if volumeErr == nil {
				bound = nestedText(volume.Object, "status", "boundClaim")
			}
			migrated := volumeErr == nil && bound != "" && bound != name
			if !migrated {
				switch {
				case nestedText(claim.Object, "metadata", "labels", markers.Released) != "":
					return volumeConflict(object, fmt.Sprintf("卷 %q 的同名声明带释放标记，没有可用绑定；需由有权操作者按 C-39 导入为卷并在绑定后显式重试", name))
				case volumeErr != nil:
					return volumeConflict(object, fmt.Sprintf("卷 %q 的同名声明没有对应卷对象，没有可用绑定；导入并绑定后显式重试", name))
				case bound == "" && !claimBound(claim.Object):
					return volumeConflict(object, fmt.Sprintf("卷 %q 的同名声明尚未绑定，没有可用的卷绑定；绑定后显式重试", name))
				}
			}
		}
		if volumeErr == nil && isDefault[name] {
			return volumeConflict(object, fmt.Sprintf("定义声明的卷 %q 已存在，默认卷名不能引用既有卷；确认后在请求的 spec.volumes 中显式列出该卷名", name))
		}
	}
	return nil
}

// claimBound reports whether a claim is bound, which is how a volume bound
// without a migration is observed: the controller keeps the claim's phase and
// drops the boundClaim field on every status write (C-38, C-40).
func claimBound(claim map[string]any) bool {
	return nestedText(claim, "status", "phase") == "Bound"
}

// volumeConflict refuses one conflicting volume name: the install stops before
// writing anything, and the caller has to act before retrying (C-122).
func volumeConflict(object *unstructured.Unstructured, message string) *Error {
	return (&Error{
		Code:               CodeInvalidField,
		Message:            message,
		Stage:              StageValidate,
		RequiresUserAction: true,
		SideEffects:        SideEffectsNone,
	}).about(refOfObject(object))
}

// volumeAuthority records the owner of every volume an install references, so
// the accepted write can tell whether the basis its decision judged still holds
// (C-59, C-60). An absent volume is recorded as absent, because a volume that
// appeared after the plan is a different reference than the one that was judged.
func (s *Server) volumeAuthority(ctx context.Context, object *unstructured.Unstructured) (map[string]string, *Error) {
	names, failure := volumeNamesOfObject(object)
	if failure != nil || len(names) == 0 {
		return nil, failure
	}
	volumeType, ok := kernelType("Volume")
	if !ok {
		return nil, internal(StageValidate, "Volume 不是内核对象类")
	}
	namespace := nestedText(object.Object, "spec", "namespace")
	owners := make(map[string]string, len(names))
	for _, name := range names {
		volume, err := s.source.Get(ctx, volumeType, namespace, name)
		switch {
		case err == nil:
			owners[name] = "owner=" + nestedText(volume.Object, "spec", "owner")
		case apierrors.IsNotFound(err):
			owners[name] = "absent"
		default:
			return nil, s.readFailure(err, ObjectRef{Group: api.Group, Kind: "Volume", Namespace: namespace, Name: name})
		}
	}
	return owners, nil
}

// explicitVolumeNames returns the names a submission listed: the effective set
// without the defaults materialization added after it.
func explicitVolumeNames(effective, added []string) []string {
	if len(added) == 0 {
		return effective
	}
	return effective[:len(effective)-len(added)]
}

// claimType is the claim a volume binds (C-39, C-40): C-122 reads it to decide
// whether a same-named volume name has a usable binding.
var claimType = ObjectType{
	Version:    "v1",
	Kind:       "PersistentVolumeClaim",
	Resource:   "persistentvolumeclaims",
	Namespaced: true,
}

// volumeNamesAbsentFrom returns the names of one list the other does not carry,
// in order and without repeats.
func volumeNamesAbsentFrom(names, present []string) []string {
	seen := make(map[string]bool, len(present))
	for _, name := range present {
		seen[name] = true
	}
	absent := make([]string, 0, len(names))
	for _, name := range names {
		if seen[name] {
			continue
		}
		seen[name] = true
		absent = append(absent, name)
	}
	return absent
}

// volumeNamesOfSpec reads the volume names a submitted application carries.
func volumeNamesOfSpec(spec map[string]any) ([]string, *Error) {
	names, _, err := unstructured.NestedStringSlice(spec, "volumes")
	if err != nil {
		return nil, invalidField("spec.volumes 不是卷名列表：" + err.Error())
	}
	return names, nil
}

// volumeNamesOfObject reads the volume names one desired object declares; a
// class that carries none answers with an empty set.
func volumeNamesOfObject(object *unstructured.Unstructured) ([]string, *Error) {
	if object.GetKind() != "Application" {
		return nil, nil
	}
	spec, found, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil {
		return nil, invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		return nil, nil
	}
	return volumeNamesOfSpec(spec)
}

// volumeNamesOfRaw reads the volume names a submitted body carries, before any
// default is materialized into the decoded object.
func volumeNamesOfRaw(raw map[string]any) []string {
	spec, _ := raw["spec"].(map[string]any)
	values, _ := spec["volumes"].([]any)
	names := make([]string, 0, len(values))
	for _, value := range values {
		if name, ok := value.(string); ok {
			names = append(names, name)
		}
	}
	return names
}

// keepStoredMaterializedFields judges a repeat create against the fields the
// first write materialized on the server's behalf: the package's resource
// defaults and the definition's volume names. The retry carries neither, so
// treating the stored values as this request's own keeps it idempotent without
// rewriting anything (C-12, C-32, C-67). The owner is not one of them: it is
// the value this request's authorization resolves, compared like any other
// submitted field, so a session that would create under another owner is not
// mistaken for the request that installed the object. A submission that names
// a volume the stored set lacks still differs and reports the object exists.
func keepStoredMaterializedFields(object *unstructured.Unstructured, current map[string]any, submitted []string) *Error {
	if object.GetKind() != "Application" {
		return nil
	}
	spec, found, err := unstructured.NestedMap(object.Object, "spec")
	if err != nil {
		return invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		return nil
	}
	currentSpec, _, _ := unstructured.NestedMap(current, "spec")
	changed := false
	stored, failure := resourcesOfSpec(currentSpec)
	if failure != nil {
		return failure
	}
	requested, failure := resourcesOfSpec(spec)
	if failure != nil {
		return failure
	}
	if merged := app.MergeResources(stored, requested); merged != nil {
		encoded, err := runtime.DefaultUnstructuredConverter.ToUnstructured(merged)
		if err != nil {
			return internal(StageValidate, "资源规格无法编码")
		}
		spec["resources"] = encoded
		changed = true
	}
	storedVolumes, present, err := unstructured.NestedStringSlice(currentSpec, "volumes")
	if err == nil && present && len(storedVolumes) > 0 {
		merged := app.MergeVolumeNames(submitted, storedVolumes)
		values := make([]any, len(merged))
		for index, name := range merged {
			values[index] = name
		}
		spec["volumes"] = values
		changed = true
	}
	if !changed {
		return nil
	}
	if err := unstructured.SetNestedMap(object.Object, spec, "spec"); err != nil {
		return internal(StageValidate, "对象期望状态无法写入 spec")
	}
	return nil
}

// mergeStoredApplicationVolumes keeps the stored volume names an update leaves
// out: volumes are added by a spec write, never removed, because removing one is
// irreversible and has its own confirmation (C-34, C-32). A replay of the
// manifest that installed the application therefore keeps what the installation
// materialized instead of dropping it.
func mergeStoredApplicationVolumes(desired *unstructured.Unstructured, current map[string]any) *Error {
	if desired.GetKind() != "Application" {
		return nil
	}
	spec, found, err := unstructured.NestedMap(desired.Object, "spec")
	if err != nil {
		return invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		return nil
	}
	currentSpec, _, _ := unstructured.NestedMap(current, "spec")
	stored, present, err := unstructured.NestedStringSlice(currentSpec, "volumes")
	if err != nil || !present || len(stored) == 0 {
		return nil
	}
	submitted, failure := volumeNamesOfSpec(spec)
	if failure != nil {
		return failure
	}
	merged := app.MergeVolumeNames(submitted, stored)
	if slices.Equal(merged, submitted) {
		return nil
	}
	values := make([]any, len(merged))
	for index, name := range merged {
		values[index] = name
	}
	spec["volumes"] = values
	if err := unstructured.SetNestedMap(desired.Object, spec, "spec"); err != nil {
		return internal(StageValidate, "卷集合无法写入 spec")
	}
	return nil
}

// mergeStoredApplicationResources keeps every resource field an update leaves
// out: a submitted field overrides the stored value and the rest stays (C-67).
// The relation between requests and limits is judged on the set the workloads
// converge to, which is the package defaults plus the stored spec plus the
// submission. The defaults come from the snapshot an installation froze, and
// from the definition while no round has frozen one yet: an application that is
// still Pending carries its defaults nowhere else, and a limit below such a
// default would otherwise be accepted while the workload it produces is invalid.
func (s *Server) mergeStoredApplicationResources(ctx context.Context, desired, current map[string]any) *Error {
	if kind, _ := desired["kind"].(string); kind != "Application" {
		return nil
	}
	desiredObject := &unstructured.Unstructured{Object: desired}
	desiredSpec, found, err := unstructured.NestedMap(desired, "spec")
	if err != nil {
		return invalidField("spec 无法读取: " + err.Error())
	}
	if !found {
		desiredSpec = map[string]any{}
	}
	submitted, failure := resourcesOfSpec(desiredSpec)
	if failure != nil {
		return failure
	}
	currentSpec, _, _ := unstructured.NestedMap(current, "spec")
	stored, _ := resourcesOfSpec(currentSpec)
	merged := app.MergeResources(stored, submitted)
	if merged == nil {
		delete(desiredSpec, "resources")
	} else {
		encoded, err := runtime.DefaultUnstructuredConverter.ToUnstructured(merged)
		if err != nil {
			return internal(StageValidate, "资源规格无法编码")
		}
		desiredSpec["resources"] = encoded
	}
	if err := unstructured.SetNestedMap(desired, desiredSpec, "spec"); err != nil {
		return internal(StageValidate, "资源规格无法写入 spec").about(refOfObject(desiredObject))
	}
	defaults, frozen, failure := resourcesOfStatus(current)
	if failure != nil {
		return failure
	}
	if !frozen {
		defaults, failure = s.packageDefaults(ctx, desiredSpec)
		if failure != nil {
			return failure
		}
	}
	if err := app.ValidateResources(app.MergeResources(defaults, merged), "spec.resources"); err != nil {
		return invalidField(err.Error()).about(refOfObject(desiredObject))
	}
	return nil
}

// resourcesOfStatus reads the package defaults an installation froze into the
// status snapshot; frozen reports whether the snapshot exists at all, so an empty
// one keeps its meaning and a missing one can fall back to the definition (C-32).
func resourcesOfStatus(object map[string]any) (*v1beta1.ResourceRequirements, bool, *Error) {
	raw, present, err := unstructured.NestedFieldNoCopy(object, "status", "resourceDefaults")
	if err != nil {
		return nil, false, internal(StageRead, "status.resourceDefaults 无法读取")
	}
	if !present || raw == nil {
		return nil, false, nil
	}
	fields, ok := raw.(map[string]any)
	if !ok {
		return nil, false, internal(StageRead, "status.resourceDefaults 不是合法的资源规格")
	}
	resources := &v1beta1.ResourceRequirements{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, resources); err != nil {
		return nil, false, internal(StageRead, "status.resourceDefaults 不是合法的资源规格")
	}
	return resources, true, nil
}

// packageDefaults reads the defaults the definition a write names declares. An
// application that has not reached its first round has no frozen snapshot yet,
// and the definition is the set its installation will converge to (C-32, C-67).
func (s *Server) packageDefaults(ctx context.Context, spec map[string]any) (*v1beta1.ResourceRequirements, *Error) {
	definitionRef, _ := spec["definitionRef"].(string)
	if definitionRef == "" {
		return nil, nil
	}
	definition, err := s.applicationDefinition(ctx, definitionRef)
	if err != nil {
		return nil, s.readFailure(err, kernelRef("ApplicationDefinition", "", definitionRef))
	}
	if definition == nil {
		return nil, nil
	}
	return definition.Spec.Resources, nil
}

// resourcesOfSpec reads one spec's resource set; a missing value is nil.
func resourcesOfSpec(spec map[string]any) (*v1beta1.ResourceRequirements, *Error) {
	raw, present := spec["resources"]
	if !present || raw == nil {
		return nil, nil
	}
	fields, ok := raw.(map[string]any)
	if !ok {
		return nil, invalidField("spec.resources 必须是一个对象")
	}
	resources := &v1beta1.ResourceRequirements{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, resources); err != nil {
		return nil, invalidField("spec.resources 不是合法的资源规格：" + err.Error())
	}
	return resources, nil
}

// sensitiveKeys reads the config keys the application's definition marks
// sensitive (C-31, C-32). known is false when no definition resolves, so the
// caller cannot tell which values were sensitive and must mask all of them. A
// definition that cannot be read is an error: the caller must not serve the
// value unmasked.
func (s *Server) sensitiveKeys(ctx context.Context, definitionRef string) (keys map[string]bool, known bool, failure *Error) {
	if definitionRef == "" {
		return nil, false, nil
	}
	definition, err := s.applicationDefinition(ctx, definitionRef)
	if err != nil {
		return nil, false, s.readFailure(err, kernelRef("ApplicationDefinition", "", definitionRef))
	}
	if definition == nil {
		return nil, false, nil
	}
	keys = make(map[string]bool)
	for _, field := range definition.Spec.Config {
		if field.Sensitive {
			keys[field.Name] = true
		}
	}
	return keys, true, nil
}

// sensitiveMask is what every sensitive config value becomes before an
// application leaves the API (C-31, KOSD-C-14).
const sensitiveMask = "***"

// applicationConfigPaths are the places an application keeps a config object
// that is read back: the submitted spec and the baseline the last round
// applied (C-31, C-34).
var applicationConfigPaths = [][]string{{"spec", "config"}, {"status", "applied", "config"}}

// maskSensitive replaces every copy of a sensitive config value with a mask
// before an application read reaches a browser: the read path never returns
// them (C-31, KOSD-C-14). The spec is not the only carrier: the applied
// baseline keeps the resolved config and the manifests rendered from it, and
// the preflight report keeps the values it compared, so masking only
// spec.config would hand the value back through any of them. A definition that
// cannot be read fails the projection rather than serving an unmasked value; a
// definition that no longer exists leaves the sensitive keys unknown, so every
// value is masked.
func (s *Server) maskSensitive(ctx context.Context, kind string, object map[string]any) (map[string]any, *Error) {
	if kind != "Application" || object == nil {
		return object, nil
	}
	keys, known, failure := s.sensitiveKeys(ctx, nestedText(object, "spec", "definitionRef"))
	if failure != nil {
		return nil, failure
	}
	if known && len(keys) == 0 {
		return object, nil
	}
	values := sensitiveValues(object, keys, known)
	view, changed := maskConfigMaps(object, keys, known)
	if masked, didMask := maskConfigChanges(view, keys, known); didMask {
		view, changed = masked, true
	}
	if redacted, didRedact := redactValues(view, values); didRedact {
		view, changed = redacted, true
	}
	if !changed {
		return object, nil
	}
	return view, nil
}

// maskConfigMaps replaces the marked values of every config object an
// application carries, copying only the path it changes.
func maskConfigMaps(object map[string]any, keys map[string]bool, known bool) (map[string]any, bool) {
	view := object
	changed := false
	for _, path := range applicationConfigPaths {
		masked, didMask := maskConfigAt(view, path, keys, known)
		if !didMask {
			continue
		}
		view = masked
		changed = true
	}
	if !changed {
		return object, false
	}
	return view, true
}

// maskConfigChanges masks both sides of every sensitive config change the
// preflight report keeps; the change names its field, so the mask can follow
// that name (C-31, KOSD-C-14).
func maskConfigChanges(object map[string]any, keys map[string]bool, known bool) (map[string]any, bool) {
	status, ok := object["status"].(map[string]any)
	if !ok {
		return object, false
	}
	upgrade, ok := status["upgrade"].(map[string]any)
	if !ok {
		return object, false
	}
	changes, ok := upgrade["configChanges"].([]any)
	if !ok || len(changes) == 0 {
		return object, false
	}
	var masked []any
	for index, entry := range changes {
		change, isChange := entry.(map[string]any)
		if !isChange {
			continue
		}
		field, _ := change["field"].(string)
		if known && !keys[field] {
			continue
		}
		copied := maps.Clone(change)
		didMask := false
		for _, side := range []string{"from", "to"} {
			if _, present := copied[side]; !present {
				continue
			}
			copied[side] = sensitiveMask
			didMask = true
		}
		if !didMask {
			continue
		}
		if masked == nil {
			masked = slices.Clone(changes)
		}
		masked[index] = copied
	}
	if masked == nil {
		return object, false
	}
	statusCopy := maps.Clone(status)
	upgradeCopy := maps.Clone(upgrade)
	upgradeCopy["configChanges"] = masked
	statusCopy["upgrade"] = upgradeCopy
	view := maps.Clone(object)
	view["status"] = statusCopy
	return view, true
}

// maskConfigAt masks one config object and copies the maps leading to it, so
// the observed object keeps its values.
func maskConfigAt(object map[string]any, path []string, keys map[string]bool, known bool) (map[string]any, bool) {
	config, found, err := unstructured.NestedMap(object, path...)
	if err != nil || !found || len(config) == 0 {
		return object, false
	}
	masked := maps.Clone(config)
	changed := false
	for key := range masked {
		if known && !keys[key] {
			continue
		}
		masked[key] = sensitiveMask
		changed = true
	}
	if !changed {
		return object, false
	}
	view := maps.Clone(object)
	parent := view
	for _, field := range path[:len(path)-1] {
		child, _ := parent[field].(map[string]any)
		copied := maps.Clone(child)
		parent[field] = copied
		parent = copied
	}
	parent[path[len(path)-1]] = masked
	return view, true
}

// sensitiveValues lists the stored sensitive values, so the mask can follow
// them into the status text and manifests that repeat them (KOSD-C-14).
func sensitiveValues(object map[string]any, keys map[string]bool, known bool) []string {
	var values []string
	for _, path := range applicationConfigPaths {
		config, found, err := unstructured.NestedMap(object, path...)
		if err != nil || !found {
			continue
		}
		for key, raw := range config {
			if known && !keys[key] {
				continue
			}
			value, ok := raw.(string)
			if !ok || value == "" || value == sensitiveMask || slices.Contains(values, value) {
				continue
			}
			values = append(values, value)
		}
	}
	return values
}

// redactValues replaces every occurrence of the stored sensitive values in one
// object, copying only the nodes it changes. The value, not the field, is the
// target: a render or a diff may embed it in a string of their own shape
// (KOSD-C-14).
func redactValues(object map[string]any, values []string) (map[string]any, bool) {
	if len(values) == 0 {
		return object, false
	}
	redacted, changed := redactAny(object, values)
	if !changed {
		return object, false
	}
	view, _ := redacted.(map[string]any)
	return view, true
}

// redactAny is redactValues for one value of any shape.
func redactAny(value any, values []string) (any, bool) {
	switch typed := value.(type) {
	case string:
		redacted := typed
		for _, stored := range values {
			redacted = strings.ReplaceAll(redacted, stored, sensitiveMask)
		}
		return redacted, redacted != typed
	case map[string]any:
		changed := false
		for key, item := range typed {
			redacted, itemChanged := redactAny(item, values)
			if !itemChanged {
				continue
			}
			if !changed {
				typed = maps.Clone(typed)
				changed = true
			}
			typed[key] = redacted
		}
		return typed, changed
	case []any:
		changed := false
		for index, item := range typed {
			redacted, itemChanged := redactAny(item, values)
			if !itemChanged {
				continue
			}
			if !changed {
				typed = slices.Clone(typed)
				changed = true
			}
			typed[index] = redacted
		}
		return typed, changed
	}
	return value, false
}

// maskChanges replaces the sensitive config sides of an application diff with a
// mask, so a plan or apply response never hands back a stored value (C-31).
func (s *Server) maskChanges(ctx context.Context, object desiredObject, differences []Change) ([]Change, *Error) {
	if object.Type.Kind != "Application" || len(differences) == 0 {
		return differences, nil
	}
	keys, known, failure := s.sensitiveKeys(ctx, nestedText(object.Object.Object, "spec", "definitionRef"))
	if failure != nil {
		return nil, failure
	}
	if known && len(keys) == 0 {
		return differences, nil
	}
	masked := make([]Change, len(differences))
	copy(masked, differences)
	for index := range masked {
		if !configPathIsSensitive(masked[index].Path, keys, known) {
			continue
		}
		if masked[index].From != nil {
			masked[index].From = sensitiveMask
		}
		if masked[index].To != nil {
			masked[index].To = sensitiveMask
		}
	}
	return masked, nil
}

// configPathIsSensitive reports whether one flattened diff path can carry a
// sensitive config value: the definition's marked keys decide when it is known,
// and every config value counts as sensitive when it is not (C-31).
func configPathIsSensitive(path string, keys map[string]bool, known bool) bool {
	if !known {
		return strings.HasPrefix(path, "spec.config.")
	}
	for key := range keys {
		if sensitiveConfigPath(path, key) {
			return true
		}
	}
	return false
}

// sensitiveConfigPath reports whether a flattened diff path names one sensitive
// config key, including a value below it.
func sensitiveConfigPath(path, key string) bool {
	prefix := "spec.config." + key
	return path == prefix || strings.HasPrefix(path, prefix+".") || strings.HasPrefix(path, prefix+"[")
}
