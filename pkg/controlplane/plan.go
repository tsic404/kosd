package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/volume"
)

// Warning codes are stable like error codes: a client can branch on them.
const (
	// WarningUnattributed marks a desired object without an ownership marker;
	// the write still happens, but nothing claims the object (C-02).
	WarningUnattributed = "unattributed"
	// WarningRetained marks an object the plan keeps because deleting it would
	// release data (C-39, F5).
	WarningRetained = "retained"
	// WarningReclaimDelete marks a volume whose storage class reclaims the
	// backend data when its claim is deleted (C-39).
	WarningReclaimDelete = "reclaim-delete"
	// WarningReclaimUnknown marks a volume whose reclaim policy cannot be
	// resolved; the warning is conservative because an unknown policy may
	// reclaim data (C-39).
	WarningReclaimUnknown = "reclaim-unknown"
	// WarningExpansionPreflight carries C-38's three expansion answers before a
	// capacity change is applied.
	WarningExpansionPreflight = "expansion-preflight"
)

// maxSetObjects bounds one plan or apply request.
const maxSetObjects = 200

// volumeKind is the kind whose deletion would release data (C-39).
const volumeKind = "Volume"

// storageClassType is the native class whose reclaim policy C-39 requires the
// plan to read; it resolves through the same source as the domain objects.
var storageClassType = ObjectType{
	Group:    "storage.k8s.io",
	Version:  "v1",
	Kind:     "StorageClass",
	Resource: "storageclasses",
}

// VolumeExpansion answers C-38's expansion preflight for one volume; a nil
// implementation leaves capacity plans without a preflight warning.
type VolumeExpansion interface {
	ExpansionPreflight(ctx context.Context, namespace, name string) (volume.ExpansionPlan, error)
}

// Change is one field a plan would rewrite (C-62). A null from or to means the
// field is absent on that side.
type Change struct {
	Path string `json:"path"`
	From any    `json:"from"`
	To   any    `json:"to"`
}

// Warning is a condition a plan reports without failing (C-62).
type Warning struct {
	Code    string     `json:"code"`
	Message string     `json:"message"`
	Object  *ObjectRef `json:"object,omitempty"`
}

// PlannedObject is one object a plan creates or deletes.
type PlannedObject struct {
	Ref ObjectRef `json:"ref"`
	// ResultPath is the opaque readback reference of a placeholder-free write
	// (KOSD-C-105); placeholder creates omit it.
	ResultPath string `json:"resultPath,omitempty"`
	// objectType is the class the object belongs to; a plan answer does not
	// carry it, the execution uses it.
	objectType ObjectType
}

// PlannedUpdate is one object a plan rewrites, with the fields that differ.
type PlannedUpdate struct {
	Ref     ObjectRef `json:"ref"`
	Changes []Change  `json:"changes"`
	// ResultPath is the placeholder-free update's opaque readback reference
	// (KOSD-C-105).
	ResultPath string `json:"resultPath,omitempty"`
}

// Plan is the answer to a plan request: the three deviation classes, a rendered
// summary and warnings (C-62).
type Plan struct {
	Create   []PlannedObject `json:"create"`
	Update   []PlannedUpdate `json:"update"`
	Delete   []PlannedObject `json:"delete"`
	Summary  string          `json:"summary"`
	Warnings []Warning       `json:"warnings"`
}

// Scope bounds what a plan may delete. Only objects carrying this scope's
// ownership label are candidates, so a request never removes objects it does
// not own (C-02).
type Scope struct {
	OwnerUID string `json:"ownerUID"`
}

// SetRequest is the body of a plan or apply request: the desired object set and
// the scope its deletions are bounded to (C-62).
type SetRequest struct {
	Scope   *Scope           `json:"scope,omitempty"`
	Objects []map[string]any `json:"objects"`
}

// buildPlan computes the three deviation classes without writing anything
// (C-62). verb is the permission the desired objects are judged under; deletes
// are judged as deletes. judge carries the session the authorization seam reads
// (C-59), and ctx carries the reads: a caller that outlives its client — an
// accepted apply, C-12 — passes a context of its own for those.
func (s *Server) buildPlan(ctx context.Context, judge context.Context, verb Verb, request SetRequest) (*Plan, []desiredObject, map[string]Grant, *Error) {
	return s.buildPlanWith(ctx, judge, verb, request, false)
}

// buildPlanWith is buildPlan with the choice to accept an empty desired set.
// A retried accepted set whose every object already has an admitted write has
// no new objects to plan, but still returns the original plan entries
// (KOSD-C-12).
func (s *Server) buildPlanWith(ctx context.Context, judge context.Context, verb Verb, request SetRequest, allowEmpty bool) (*Plan, []desiredObject, map[string]Grant, *Error) {
	if len(request.Objects) == 0 && !allowEmpty {
		return nil, nil, nil, invalidField("请求必须至少给出一个对象")
	}
	if len(request.Objects) > maxSetObjects {
		return nil, nil, nil, invalidField("一次请求最多 " + strconv.Itoa(maxSetObjects) + " 个对象")
	}

	desired := make([]desiredObject, 0, len(request.Objects))
	seen := make(map[string]bool, len(request.Objects))
	for _, raw := range request.Objects {
		kind := text(raw["kind"])
		if kind == "" {
			return nil, nil, nil, invalidField("每个对象都必须给出 kind")
		}
		objectType, failure := resolveType(kind, text(raw["apiVersion"]), s.extensions)
		if failure != nil {
			return nil, nil, nil, withIdentity(failure,
				nestedText(raw, "metadata", "namespace"), nestedText(raw, "metadata", "name"))
		}
		object, failure := decodeObject(objectType, "", raw)
		if failure != nil {
			return nil, nil, nil, failure
		}
		if failure := s.validateDesired(ctx, object); failure != nil {
			return nil, nil, nil, failure
		}
		// Attribution is not stamped here: only an object this request creates
		// gets the creation marker, and an existing object keeps its own (C-02).
		if seen[object.Ref.String()] {
			return nil, nil, nil, invalidField("请求重复给出了对象 " + object.Ref.String()).about(object.Ref)
		}
		seen[object.Ref.String()] = true
		// An Application in a desired set meets the same C-32/F3 judgement as a
		// single-object write; the set path must not be a way around it (C-12).
		if failure := s.validateApplicationWrite(ctx, object.Object); failure != nil {
			return nil, nil, nil, failure
		}
		desired = append(desired, object)
	}

	plan := &Plan{Create: []PlannedObject{}, Update: []PlannedUpdate{}, Delete: []PlannedObject{}, Warnings: []Warning{}}
	// C-39's reclaim judgement reads the class set once for the whole plan: the
	// set does not change between two creates in the same request.
	classes := newStorageClassIndex(s.source, s.log)
	// Each object carries its own decision: a set may mix kernel and extension
	// classes, so the audit record of each write names that class's extension
	// and never the batch's (C-14).
	grants := make(map[string]Grant, len(desired))
	for index := range desired {
		object := desired[index]
		current, err := s.source.Get(ctx, object.Type, object.Ref.Namespace, object.Ref.Name)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				s.log.Error("plan read failed", "object", object.Ref.String(), "error", err)
				return nil, nil, nil, internal(StagePlan, "读取对象 "+object.Ref.String()+" 失败").about(object.Ref)
			}
			// A create under the set path is judged like a single-object create
			// (C-12, C-59). The role decision comes first, on the fields the
			// caller submitted: a session that may not write here learns that
			// before any field of the package is validated, so the set path
			// does not answer 400 where the single-object path answers 403
			// (C-59). Materialization then lands the declared volume names, and
			// the decision made on that final object is the one that stands, so
			// the ownership rule judges the set that will be persisted in the
			// namespace the application declares (C-32, C-60). The API writes
			// the owner that decision returned.
			item, failure := s.decide(judge, verb, object.Ref, object.Object.Object, nil)
			if failure != nil {
				return nil, nil, nil, s.refused(ctx, judge, item, object.Ref, verb, string(verb), failure)
			}
			added, failure := s.materializeApplicationVolumes(ctx, object.Object)
			if failure != nil {
				return nil, nil, nil, failure
			}
			// The authority snapshot is read before the decision that judges the
			// effective set, so a transfer between the two reads cannot be
			// missed: the decision either sees the new owner and refuses, or the
			// snapshot keeps the old one and the write refuses when it re-reads.
			// Snapshotting after the decision would let a transfer land inside
			// the window with the old grant still applying (C-59, C-60).
			authority, failure := s.volumeAuthority(ctx, object.Object)
			if failure != nil {
				return nil, nil, nil, failure
			}
			object.authority = authority
			item, failure = s.decide(judge, verb, object.Ref, object.Object.Object, nil)
			if failure != nil {
				return nil, nil, nil, s.refused(ctx, judge, item, object.Ref, verb, string(verb), failure)
			}
			// The decision judged the effective set; the objects behind those
			// names are read only now, so a session that may not use them is
			// refused as such instead of being told what exists (C-59, C-122).
			effective, failure := volumeNamesOfObject(object.Object)
			if failure != nil {
				return nil, nil, nil, failure
			}
			if failure := s.refuseVolumeConflicts(ctx, object.Object, explicitVolumeNames(effective, added), added); failure != nil {
				return nil, nil, nil, failure
			}
			object.materialized = added
			// Only a create is an install: the entry judgement is skipped for
			// objects the plan rewrites, exactly as the single-object update path
			// does (C-24, C-33).
			if failure := s.validateApplicationInstall(object.Object); failure != nil {
				return nil, nil, nil, failure
			}
			// The set path is not a way around C-97: a create whose reference
			// basis does not hold is refused here, before the request is accepted
			// (C-12). The accepted write judges the same basis again when it
			// executes, so a target that moved in between is not landed on.
			if verb == VerbApply {
				if failure := s.judgeReferences(ctx, object.Object, nil); failure != nil {
					return nil, nil, nil, failure
				}
			}
			object.stored = nil
			grants[object.Ref.String()] = item
			if failure := applyOwner(object.Object, item); failure != nil {
				return nil, nil, nil, s.auditFailure(ctx, s.actorOfGrant(judge, item), item.Extension, object.Ref, setVerb(verb), failure)
			}
			if !hasLabel(object.Object, markers.ManagedBy) {
				plan.Warnings = append(plan.Warnings, Warning{
					Code:    WarningUnattributed,
					Message: "对象 " + object.Ref.String() + " 的请求体没有归属标记，控制面创建时会补创建者标记",
					Object:  new(object.Ref),
				})
			}
			object = withCreationAttribution(object)
			desired[index] = object
			plan.Create = append(plan.Create, PlannedObject{Ref: object.Ref, objectType: object.Type})
			if warning := reclaimWarning(ctx, classes, object); warning != nil {
				plan.Warnings = append(plan.Warnings, *warning)
			}
			continue
		}
		// Volumes are added by a set write, never removed: a replay of the
		// manifest that installed the application keeps the set the installation
		// materialized instead of dropping it (C-12, C-34). The merged set is
		// what the write is decided on, so the references that land are the ones
		// the ownership rule judged (C-59, C-60).
		if failure := mergeStoredApplicationVolumes(object.Object, current.Object); failure != nil {
			return nil, nil, nil, failure
		}
		item, failure := s.decide(judge, verb, object.Ref, object.Object.Object, current.Object)
		if failure != nil {
			return nil, nil, nil, s.refused(ctx, judge, item, object.Ref, verb, string(verb), failure)
		}
		grants[object.Ref.String()] = item
		if failure := applyOwner(object.Object, item); failure != nil {
			return nil, nil, nil, s.auditFailure(ctx, s.actorOfGrant(judge, item), item.Extension, object.Ref, setVerb(verb), failure)
		}
		if failure := validateEndpointUpdate(current.Object, object); failure != nil {
			return nil, nil, nil, s.auditFailure(ctx, s.actorOfGrant(judge, item), item.Extension, object.Ref, setVerb(verb), failure)
		}
		// An update keeps the attribution and decline markers the object already
		// carries, so a body that omits labels neither drops them nor grants new
		// ones (C-02).
		object, failure = withStoredAttribution(object, current.Object)
		if failure != nil {
			return nil, nil, nil, s.auditFailure(ctx, s.actorOfGrant(judge, item), item.Extension, object.Ref, setVerb(verb), failure)
		}
		normalized, normalizeFailure := s.normalizeChannelCredentialRevision(ctx, object, current.Object)
		if normalizeFailure != nil {
			return nil, nil, nil, normalizeFailure
		}
		object = normalized
		// An update in a set introduces a reference exactly as a single-object
		// update does, so it meets the same judgement (C-97).
		object.stored = &unstructured.Unstructured{Object: current.Object}
		if verb == VerbApply {
			if failure := s.judgeReferences(ctx, object.Object, object.stored); failure != nil {
				return nil, nil, nil, failure
			}
		}
		desired[index] = object
		if differences := changes(current.Object, object.Object.Object); len(differences) > 0 {
			// A plan is an outbound payload too: a stored sensitive value must not
			// come back through the diff (C-31).
			differences, failure := s.maskChanges(ctx, object, differences)
			if failure != nil {
				return nil, nil, nil, failure
			}
			plan.Update = append(plan.Update, PlannedUpdate{Ref: object.Ref, Changes: differences})
			if warning := s.expansionWarning(ctx, object, current.Object); warning != nil {
				plan.Warnings = append(plan.Warnings, *warning)
			}
		}
	}

	retained, failure := s.planDeletes(ctx, judge, verb, request.Scope, seen, plan, grants)
	if failure != nil {
		return nil, nil, nil, failure
	}
	plan.sort()
	plan.render(retained)
	return plan, desired, grants, nil
}

// planDeletes adds the objects the scope owns but the desired set dropped. A
// volume is never deleted this way: releasing data needs its own confirmation
// (C-39, F5).
func (s *Server) planDeletes(ctx context.Context, judge context.Context, verb Verb, scope *Scope, desired map[string]bool, plan *Plan, grants map[string]Grant) (int, *Error) {
	if scope == nil || scope.OwnerUID == "" {
		return 0, nil
	}
	retained := 0
	types := make([]ObjectType, 0, len(api.Kinds())+1)
	for _, kind := range api.Kinds() {
		objectType, known := kernelType(kind)
		if !known {
			continue
		}
		types = append(types, objectType)
	}
	if s.extensions != nil {
		if class, ok := s.extensions.ObjectClass(DesktopEntryEvidenceGroup, DesktopEntryEvidenceKind); ok && len(class.Versions) > 0 {
			types = append(types, ObjectType{
				Group: DesktopEntryEvidenceGroup, Version: class.Versions[0],
				Kind: DesktopEntryEvidenceKind, Resource: class.Resource, Namespaced: class.Namespaced,
			})
		}
	}
	for _, objectType := range types {
		kind := objectType.Kind
		observed, err := s.source.List(ctx, objectType, "")
		if err != nil {
			s.log.Error("plan read failed", "kind", kind, "error", err)
			return 0, internal(StagePlan, "读取 "+kind+" 失败").about(ObjectRef{
				Group: objectType.Group, Kind: kind, Namespace: "", Name: "",
			})
		}
		for _, item := range observed {
			if text(labelOf(item.Object, markers.OwnerUID)) != scope.OwnerUID {
				continue
			}
			ref := refOf(item.Object, objectType)
			if desired[ref.String()] {
				continue
			}
			if kind == volumeKind {
				retained++
				plan.Warnings = append(plan.Warnings, Warning{
					Code:    WarningRetained,
					Message: "卷 " + ref.String() + " 保留数据，计划不删除它",
					Object:  new(ref),
				})
				continue
			}
			grant, failure := s.decide(judge, VerbDelete, ref, nil, item.Object)
			if failure != nil {
				return 0, s.refused(ctx, judge, grant, ref, verb, string(VerbDelete), failure)
			}
			grants[ref.String()] = grant
			plan.Delete = append(plan.Delete, PlannedObject{Ref: ref, objectType: objectType})
		}
	}
	return retained, nil
}

// refused answers one planned request the seam rejected. A plan writes nothing,
// so its refusal records nothing (C-62); an apply is a write request, and its
// refusal is recorded like any other attempt (C-14).
func (s *Server) refused(ctx context.Context, judge context.Context, grant Grant, ref ObjectRef, request Verb, verb string, failure *Error) *Error {
	if request == VerbApply {
		s.audit(ctx, s.actorOfGrant(judge, grant), grant.Extension, ref, verb, ResultRejected)
	}
	return failure
}

// storageClassIndex answers C-39's reclaim questions from one read of the
// class set per plan: however many volumes a request creates, the classes are
// listed once and both the named and the unnamed branch read that index.
type storageClassIndex struct {
	source ObjectSource
	log    *slog.Logger
	loaded bool
	err    error
	names  []string
	byName map[string]map[string]any
}

// newStorageClassIndex returns an index over a plan's source.
func newStorageClassIndex(source ObjectSource, log *slog.Logger) *storageClassIndex {
	return &storageClassIndex{source: source, log: log}
}

// read loads the class set on first use and remembers a failed read, so every
// volume it affects still gets the conservative warning without another list.
// The failed read is logged here, once per plan, because every later volume
// shares the same error.
func (i *storageClassIndex) read(ctx context.Context) error {
	if i.loaded {
		return i.err
	}
	i.loaded = true
	classes, err := i.source.List(ctx, storageClassType, "")
	if err != nil {
		i.err = err
		if i.log != nil {
			i.log.Warn("storage class read failed", "error", err)
		}
		return err
	}
	i.byName = make(map[string]map[string]any, len(classes))
	for _, class := range classes {
		name := nestedText(class.Object, "metadata", "name")
		i.names = append(i.names, name)
		i.byName[name] = class.Object
	}
	return nil
}

// defaultName is the class the cluster provisions an unnamed claim with, empty
// when no class is marked default; the first marked class wins, as before.
func (i *storageClassIndex) defaultName() string {
	for _, name := range i.names {
		if defaultStorageClass(i.byName[name]) {
			return name
		}
	}
	return ""
}

// setVerb names the write a set request performs for the audit stream: a plan
// writes nothing, so it records nothing (C-14, C-62).
func setVerb(verb Verb) string {
	if verb == VerbApply {
		return string(VerbApply)
	}
	return ""
}

// reclaimWarning answers C-39 before a volume is created: the storage class it
// names reclaims the backend data when the claim is deleted, so the plan says
// so rather than leaving the user to discover it on deletion. An unnamed class
// resolves through the cluster default class, and a class set the plan cannot
// read warns conservatively (C-39).
func reclaimWarning(ctx context.Context, classes *storageClassIndex, object desiredObject) *Warning {
	if object.Ref.Kind != volumeKind {
		return nil
	}
	if err := classes.read(ctx); err != nil {
		return unknownReclaimWarning(object.Ref)
	}
	className := nestedText(object.Object.Object, "spec", "storageClass")
	unnamed := className == ""
	if unnamed {
		className = classes.defaultName()
	}
	class, found := classes.byName[className]
	if className == "" || !found {
		// No class will provision the claim, so there is no backend data to
		// reclaim.
		return nil
	}
	policy, _, _ := unstructured.NestedString(class, "reclaimPolicy")
	if !reclaimsOnDelete(policy) {
		return nil
	}
	ref := object.Ref
	if unnamed {
		return &Warning{
			Code:    WarningReclaimDelete,
			Message: "卷 " + ref.String() + " 的集群默认存储类 " + className + " 回收策略为 Delete，删除 PVC 会回收后端数据",
			Object:  &ref,
		}
	}
	return &Warning{
		Code:    WarningReclaimDelete,
		Message: "卷 " + ref.String() + " 的存储类 " + className + " 回收策略为 Delete，删除 PVC 会回收后端数据",
		Object:  &ref,
	}
}

// unknownReclaimWarning is the conservative answer: a policy the plan cannot
// resolve must not read as safe (C-39).
func unknownReclaimWarning(ref ObjectRef) *Warning {
	return &Warning{
		Code:    WarningReclaimUnknown,
		Message: "卷 " + ref.String() + " 的回收策略无法解析，删除 PVC 可能回收后端数据",
		Object:  &ref,
	}
}

// reclaimsOnDelete reports a policy that keeps its data: only Delete, or the
// empty value Kubernetes defaults dynamically provisioned volumes to, reclaims
// it (C-39).
func reclaimsOnDelete(policy string) bool {
	return policy == "" || policy == "Delete"
}

// defaultStorageClass reports the class a cluster provisions an unnamed claim
// with.
func defaultStorageClass(object map[string]any) bool {
	for _, key := range []string{
		"storageclass.kubernetes.io/is-default-class",
		"storageclass.beta.kubernetes.io/is-default-class",
	} {
		if nestedText(object, "metadata", "annotations", key) == "true" {
			return true
		}
	}
	return false
}

// expansionWarning answers C-38's three expansion questions before a plan
// applies a capacity increase. A nil VolumeExpansion leaves the plan without a
// preflight; a failed preflight is not a plan failure.
func (s *Server) expansionWarning(ctx context.Context, object desiredObject, current map[string]any) *Warning {
	if object.Ref.Kind != volumeKind || s.volumeExpansion == nil {
		return nil
	}
	wanted, ok := quantityOf(object.Object.Object, "spec", "capacity")
	if !ok {
		return nil
	}
	stored, ok := quantityOf(current, "spec", "capacity")
	if !ok || wanted.Cmp(stored) <= 0 {
		return nil
	}
	plan, err := s.volumeExpansion.ExpansionPreflight(ctx, object.Ref.Namespace, object.Ref.Name)
	if err != nil {
		if s.log != nil {
			s.log.Warn("expansion preflight failed", "volume", object.Ref.String(), "error", err)
		}
		return nil
	}
	ref := object.Ref
	return &Warning{Code: WarningExpansionPreflight, Message: expansionMessage(ref, plan), Object: &ref}
}

// expansionMessage renders C-38's three answers; an unanswerable duration is
// what makes the expansion require downtime.
func expansionMessage(ref ObjectRef, plan volume.ExpansionPlan) string {
	online := func(value bool) string {
		if value {
			return "支持"
		}
		return "不支持"
	}
	estimate := plan.EstimatedDuration.String()
	if estimate == "0s" {
		estimate = "不可判定"
	}
	downtime := "无需停机"
	if plan.DowntimeRequired {
		downtime = "需要停机"
	}
	return "卷 " + ref.String() + " 扩容预检：后端在线扩容=" + online(plan.BackendOnline) +
		"，文件系统在线扩容=" + online(plan.FilesystemOnline) + "，预计耗时=" + estimate + "，" + downtime
}

// quantityOf reads one resource quantity from an object.
func quantityOf(object map[string]any, path ...string) (resource.Quantity, bool) {
	value, found, err := unstructured.NestedString(object, path...)
	if err != nil || !found || value == "" {
		return resource.Quantity{}, false
	}
	quantity, err := resource.ParseQuantity(value)
	if err != nil {
		return resource.Quantity{}, false
	}
	return quantity, true
}

// sort orders the three classes and the warnings so two identical requests
// render the same plan.
func (p *Plan) sort() {
	sort.Slice(p.Create, func(left, right int) bool { return p.Create[left].Ref.String() < p.Create[right].Ref.String() })
	sort.Slice(p.Update, func(left, right int) bool { return p.Update[left].Ref.String() < p.Update[right].Ref.String() })
	sort.Slice(p.Delete, func(left, right int) bool { return p.Delete[left].Ref.String() < p.Delete[right].Ref.String() })
	sort.Slice(p.Warnings, func(left, right int) bool {
		leftRef, rightRef := "", ""
		if p.Warnings[left].Object != nil {
			leftRef = p.Warnings[left].Object.String()
		}
		if p.Warnings[right].Object != nil {
			rightRef = p.Warnings[right].Object.String()
		}
		if p.Warnings[left].Code != p.Warnings[right].Code {
			return p.Warnings[left].Code < p.Warnings[right].Code
		}
		return leftRef < rightRef
	})
}

// render writes the summary a page shows before confirmation (C-62).
func (p *Plan) render(retained int) {
	p.Summary = "计划创建 " + strconv.Itoa(len(p.Create)) + " 个对象，更新 " + strconv.Itoa(len(p.Update)) +
		" 个对象，删除 " + strconv.Itoa(len(p.Delete)) + " 个对象"
	if retained > 0 {
		p.Summary += "，保留 " + strconv.Itoa(retained) + " 个对象"
	}
}

// planIdentity names one accepted set: the same request retried keeps its
// staging state, and a concurrent plan aiming at the same names cannot adopt it
// (C-05, C-13).
func planIdentity(desired []desiredObject) string {
	parts := make([]string, 0, len(desired))
	for _, object := range desired {
		encoded, err := json.Marshal(object.Object)
		if err != nil {
			continue
		}
		parts = append(parts, object.Ref.String()+"="+string(encoded))
	}
	sort.Strings(parts)
	digest := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(digest[:8])
}

// execute carries out a plan under the operation context: a client that
// disconnected cannot stop it (C-12). Each object reaches its own terminal state,
// read from the object, so one refused object does not strand the others (C-13).
//
// A create is staged first: the accepted set writes a placeholder that carries no
// reference, then materializes it once the reference basis still holds. A refused
// object keeps its placeholder with the failure condition and reason, and never
// carries the reference (C-13, C-97).
func (s *Server) execute(ctx context.Context, plan *Plan, desired []desiredObject, grants map[string]Grant, leaseMaps ...map[string]UserWriteLease) {
	var leases map[string]UserWriteLease
	if len(leaseMaps) > 0 {
		leases = leaseMaps[0]
	}
	byRef := make(map[string]desiredObject, len(desired))
	for _, object := range desired {
		byRef[object.Ref.String()] = object
	}
	leaseFor := func(ref ObjectRef) UserWriteLease {
		if leases == nil {
			return nil
		}
		return leases[ref.String()]
	}
	// The placeholder each accepted create took, so only that object's own
	// staging state is turned into the desired object (C-05, C-13).
	identity := planIdentity(desired)
	staged := make(map[string]types.UID, len(plan.Create))
	for _, planned := range plan.Create {
		object := byRef[planned.Ref.String()]
		lease := leaseFor(object.Ref)
		objectCtx := withUserWriteLease(ctx, lease)
		if object.Type.IsKernel() {
			continue
		}
		if lease != nil {
			record, found, readErr := lease.Current(objectCtx)
			if readErr != nil || !found {
				s.log.Error("read the admitted create stage", "object", object.Ref.String(), "error", readErr)
				continue
			}
			if record.FinishedAt != nil || record.Stage != UserWriteStagePlaceholderIntent {
				if record.PlaceholderUID != "" {
					staged[object.Ref.String()] = types.UID(record.PlaceholderUID)
				}
				continue
			}
			grant := grants[planned.Ref.String()]
			objectCtx = withUserWriteStageMeta(objectCtx, stageMetaForGrant(identity, grant))
		}
		uid, failure := s.stagePlaceholder(objectCtx, object, identity)
		if failure != nil {
			s.log.Error("stage the accepted object", "object", object.Ref.String(), "error", failure.Message)
			continue
		}
		staged[object.Ref.String()] = uid
	}
	for _, planned := range plan.Create {
		object := byRef[planned.Ref.String()]
		lease := leaseFor(object.Ref)
		objectCtx := withUserWriteLease(ctx, lease)
		grant := grants[planned.Ref.String()]
		actor := s.actorOfGrant(ctx, grant)
		if lease != nil {
			objectCtx = withUserWriteStageMeta(objectCtx, stageMetaForGrant(identity, grant))
		}
		if object.Type.IsKernel() {
			// The decision judged these references; the objects must still
			// support it. A volume whose owner moved, or one that appeared
			// since the plan, is a different authority basis, so the write is
			// refused and the caller replans (C-59, C-60).
			if failure := s.refuseMovedAuthority(ctx, object); failure != nil {
				s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultFailed)
				continue
			}
			// C-122's admission is judged again at the write: an accepted
			// install does not land on a name that became a conflict since the
			// plan read it, and an unreadable source still refuses the write.
			effective, failure := volumeNamesOfObject(object.Object)
			if failure == nil {
				failure = s.refuseVolumeConflicts(ctx, object.Object, explicitVolumeNames(effective, object.materialized), object.materialized)
			}
			if failure != nil {
				s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultFailed)
				continue
			}
			if failure := s.judgeReferences(ctx, object.Object, nil); failure != nil {
				s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultFailed)
				continue
			}
			uid, created, failure := s.createTracked(objectCtx, object)
			if failure != nil {
				s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultFailed)
				continue
			}
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultAccepted)
			if created {
				s.recordDesktopEntryOwnership(ctx, actor, grant, object, string(uid))
			}
			continue
		}
		if lease != nil {
			record, found, readErr := lease.Current(objectCtx)
			if readErr == nil && found && (record.FinishedAt != nil || record.Stage == UserWriteStageFailedConfirmed) {
				s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultAccepted)
				continue
			}
			if readErr == nil && found && (record.Stage == UserWriteStageFormalizationIntent ||
				record.Stage == UserWriteStageFormalizationConfirmed || record.Stage == UserWriteStageOwnershipConfirmed) {
				if _, err := s.settleSuccessfulUserWrite(objectCtx, lease, firstNonEmpty(record.ResultUID, record.PlaceholderUID)); err != nil {
					s.log.Error("settle admitted create ownership evidence", "object", object.Ref.String(), "error", err)
				}
				s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultAccepted)
				continue
			}
		}
		uid, ok := staged[object.Ref.String()]
		if !ok {
			// The name was taken by a formal object, so this request has no
			// staging state to turn into its own; the object is left untouched.
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultFailed)
			continue
		}
		// The request was accepted before the target moved, so the basis is judged
		// again at the write: an accepted write does not land on a stale basis
		// (C-97).
		if failure := s.judgeReferences(ctx, object.Object, nil); failure != nil {
			if lease != nil && failure.SideEffects != SideEffectsUnknown {
				s.failCreateAtPlaceholder(objectCtx, lease, object, failure)
			} else {
				s.recordFailure(ctx, object, uid, failure)
			}
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultFailed)
			continue
		}
		formalUID, created, failure := s.materializePlaceholderTracked(objectCtx, object, uid)
		if failure != nil {
			if lease == nil {
				s.recordFailure(ctx, object, uid, failure)
			}
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultFailed)
			continue
		}
		if lease != nil {
			if _, err := s.settleSuccessfulUserWrite(objectCtx, lease, string(formalUID)); err != nil {
				s.log.Error("settle admitted create ownership evidence", "object", object.Ref.String(), "error", err)
			}
		} else if created {
			s.recordDesktopEntryOwnership(ctx, actor, grant, object, string(formalUID))
		}
		s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbCreate), ResultAccepted)
	}
	for _, planned := range plan.Update {
		object := byRef[planned.Ref.String()]
		lease := leaseFor(object.Ref)
		objectCtx := withUserWriteLease(ctx, lease)
		grant := grants[planned.Ref.String()]
		actor := s.actorOfGrant(ctx, grant)
		current, err := resourceOf(s.dynamic, object.Type, object.Ref.Namespace).Get(ctx, object.Ref.Name, metav1.GetOptions{})
		if err != nil {
			s.abandonUnplannedUserWrite(objectCtx, lease)
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
			continue
		}
		if lease != nil {
			meta := stageMetaForGrant(identity, grant)
			meta.AnchorUID = string(current.GetUID())
			meta.AnchorResourceVersion = current.GetResourceVersion()
			objectCtx = withUserWriteStageMeta(objectCtx, meta)
		}
		if failure := s.judgeReferences(ctx, object.Object, current); failure != nil {
			s.failLocalAdmittedWrite(objectCtx, lease, object, current.GetUID(), current.GetResourceVersion(), failure)
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
			continue
		}
		// The stored set is re-read here, so a volume another writer added after
		// the plan stays on the object instead of being replaced (C-05, C-12).
		// That merge can name a volume the plan's decision never judged, and a
		// version constraint protects only what moved after this read, so a
		// final set that differs from the decided one is a stale plan: the
		// write is refused and the caller replans, which judges the union
		// (C-59, C-60). A change this merge does not touch still lands with the
		// version just read.
		decided, failure := volumeNamesOfObject(object.Object)
		if failure != nil {
			s.failLocalAdmittedWrite(objectCtx, lease, object, current.GetUID(), current.GetResourceVersion(), failure)
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
			continue
		}
		if failure := mergeStoredApplicationVolumes(object.Object, current.Object); failure != nil {
			s.failLocalAdmittedWrite(objectCtx, lease, object, current.GetUID(), current.GetResourceVersion(), failure)
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
			continue
		}
		effective, failure := volumeNamesOfObject(object.Object)
		if failure != nil {
			s.failLocalAdmittedWrite(objectCtx, lease, object, current.GetUID(), current.GetResourceVersion(), failure)
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
			continue
		}
		if !slices.Equal(decided, effective) {
			s.failLocalAdmittedWrite(objectCtx, lease, object, current.GetUID(), current.GetResourceVersion(), (&Error{
				Code:      CodeConflict,
				Message:   "对象 " + object.Ref.String() + " 在计划后新增了未经判定的卷引用，需重新计划",
				Stage:     StageApply,
				Retryable: true,
			}).about(object.Ref))
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
			continue
		}
		// C-05: a field this request writes that another writer changed after
		// the plan read the object is a conflict. The request is refused whole
		// instead of overwriting that change; a disjoint change is carried into
		// the write instead of being lost.
		if object.stored != nil {
			if path, shared := firstSharedChange(object.stored.Object, object.Object.Object, current.Object); shared {
				s.failLocalAdmittedWrite(objectCtx, lease, object, current.GetUID(), current.GetResourceVersion(), stalePlanConflict(object, path))
				s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
				continue
			}
			object = mergeConcurrentFields(object, current)
		}
		if _, failure := s.updateAt(objectCtx, object, current, current.GetResourceVersion()); failure != nil {
			if lease != nil {
				s.failDispatchStage(objectCtx, lease, object, current.GetUID(), current.GetResourceVersion(), failure)
			} else {
				s.recordFailure(ctx, object, current.GetUID(), failure)
			}
			s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultFailed)
			continue
		}
		if lease != nil {
			if _, err := s.settleSuccessfulUserWrite(objectCtx, lease, string(current.GetUID())); err != nil {
				s.log.Error("settle admitted update", "object", object.Ref.String(), "error", err)
			}
		}
		s.audit(ctx, actor, grant.Extension, object.Ref, string(VerbUpdate), ResultAccepted)
	}
	for _, planned := range plan.Delete {
		lease := leaseFor(planned.Ref)
		objectCtx := withUserWriteLease(ctx, lease)
		grant := grants[planned.Ref.String()]
		actor := s.actorOfGrant(ctx, grant)
		current, err := s.authoritativeGet(ctx, planned.objectType, planned.Ref)
		if apierrors.IsNotFound(err) {
			s.abandonUnplannedUserWrite(objectCtx, lease)
			s.audit(ctx, actor, grant.Extension, planned.Ref, string(VerbDelete), ResultAccepted)
			continue
		}
		if err != nil {
			s.abandonUnplannedUserWrite(objectCtx, lease)
			s.audit(ctx, actor, grant.Extension, planned.Ref, string(VerbDelete), ResultFailed)
			continue
		}
		if lease != nil {
			meta := stageMetaForGrant(identity, grant)
			meta.AnchorUID = string(current.GetUID())
			meta.AnchorResourceVersion = current.GetResourceVersion()
			objectCtx = withUserWriteStageMeta(objectCtx, meta)
		}
		if failure := s.delete(objectCtx, planned.objectType, planned.Ref, current.GetResourceVersion()); failure != nil {
			if lease != nil {
				s.failDispatchStage(objectCtx, lease, desiredObject{Ref: planned.Ref, Type: planned.objectType}, current.GetUID(), current.GetResourceVersion(), failure)
			} else {
				s.recordFailure(ctx, desiredObject{Ref: planned.Ref, Type: planned.objectType}, current.GetUID(), failure)
			}
			s.audit(ctx, actor, grant.Extension, planned.Ref, string(VerbDelete), ResultFailed)
			continue
		}
		if lease != nil {
			if _, err := s.settleSuccessfulUserWrite(objectCtx, lease, string(current.GetUID())); err != nil {
				s.log.Error("settle admitted delete", "object", planned.Ref.String(), "error", err)
			}
		}
		s.audit(ctx, actor, grant.Extension, planned.Ref, string(VerbDelete), ResultAccepted)
	}
}

// refuseMovedAuthority refuses a create whose volume references no longer match
// the authority its plan was decided on (C-59, C-60). The plan's grant is not
// reused when the objects behind it changed; the caller replans, which judges
// the current owners.
func (s *Server) refuseMovedAuthority(ctx context.Context, object desiredObject) *Error {
	if object.authority == nil {
		return nil
	}
	current, failure := s.volumeAuthority(ctx, object.Object)
	if failure != nil {
		return failure
	}
	if !maps.Equal(object.authority, current) {
		return (&Error{
			Code:      CodeConflict,
			Message:   "对象 " + object.Ref.String() + " 的卷权限依据在计划后变化，需重新计划",
			Stage:     StageApply,
			Retryable: true,
		}).about(object.Ref)
	}
	return nil
}

// applyDesired replaces the client-owned fields of an object with the desired
// state, leaving status and server-assigned metadata untouched (C-03).
func applyDesired(current *unstructured.Unstructured, desired *unstructured.Unstructured) *unstructured.Unstructured {
	updated := current.DeepCopy()
	metadata, _ := desired.Object["metadata"].(map[string]any)
	for _, key := range []string{"labels", "annotations"} {
		if value, ok := metadata[key].(map[string]any); ok && len(value) > 0 {
			_ = unstructured.SetNestedMap(updated.Object, value, "metadata", key)
			continue
		}
		unstructured.RemoveNestedField(updated.Object, "metadata", key)
	}
	if spec, ok := desired.Object["spec"]; ok {
		updated.Object["spec"] = spec
	} else {
		delete(updated.Object, "spec")
	}
	return updated
}

// hasLabel reports whether an object carries a non-empty label.
func hasLabel(object *unstructured.Unstructured, key string) bool {
	return object.GetLabels()[key] != ""
}

// labelOf reads one label of a raw object.
func labelOf(object map[string]any, key string) any {
	metadata, _ := object["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	return labels[key]
}
