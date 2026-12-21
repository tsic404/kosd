package panel

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
)

// applicationObjectType is the Application class the row projector reads to
// verify that a row's target is the instance the page names (APPSTORE-C-87).
var applicationObjectType = controlplane.ObjectType{
	Group: api.Group, Version: "v1beta1", Kind: "Application", Resource: "applications", Namespaced: true,
}

// definitionObjectType is the ApplicationDefinition class an upgrade candidate
// snapshot is read from (KOSD-C-141).
var definitionObjectType = controlplane.ObjectType{
	Group: api.Group, Version: "v1beta1", Kind: "ApplicationDefinition", Resource: "applicationdefinitions",
}

// AppCenterInstanceActions reports whether this process serves the
// preview-confirm-v1 projection of the app-center page. Readiness is the
// declaration plus the six v1 routes this build registered; it never consults
// role, row count or a transient dependency (APPSTORE-C-87).
type AppCenterInstanceActions struct {
	// Routes holds the registered v1 action routes, keyed as method plus path.
	Routes map[string]bool
}

// Ready implements pages.InstanceActions.
func (a AppCenterInstanceActions) Ready(page extension.Page) bool {
	if _, problems := extension.DeclaredInstanceActionProtocol(page); len(problems) > 0 {
		return false
	}
	for _, route := range extension.InstanceActionRoutePrototypes() {
		if !a.Routes[route] {
			return false
		}
	}
	return true
}

// blockSensitiveParametersUnknown is the C-81 business-block code for an
// instance whose sensitive parameters cannot be judged.
const blockSensitiveParametersUnknown = "sensitiveParametersUnknown"

// writeDecision is the three-state target write judgement of one action
// (KOSD-C-53): explicitly allowed, explicitly refused or not decidable now.
type writeDecision int

const (
	writeUnknown writeDecision = iota
	writeAllowed
	writeDenied
)

// candidateState is the outcome of resolving one row's published catalogue
// upgrade candidate (APPSTORE-C-87). A dependency that cannot answer is
// distinct from an instance that has no executable candidate.
type candidateState int

const (
	candidateUnknown candidateState = iota
	candidateUnavailable
	candidateAvailable
)

// rowBlock is the C-81 business-block descriptor projected into one row.
type rowBlock struct {
	Code    string
	Message string
}

// AppCenterRowProjector projects one domain row of the app-center installed
// item (APPSTORE-C-87). It clears the earlier projection's write fields, then
// rebuilds the row's update entry, auxiliary link group and business block from
// authoritative target facts, per-action write rights and the published
// catalogue candidate.
type AppCenterRowProjector struct {
	// Source reads the Application each row names and the candidate snapshot;
	// nil makes the row binding invalid.
	Source controlplane.ObjectSource
	// Authorizer judges each action's write right for the reading session; nil
	// leaves the right unknown.
	Authorizer controlplane.Authorizer
	// Offers reads the published catalogue candidate; nil leaves the candidate
	// unknown.
	Offers change.OfferStore
}

// ProjectRow implements pages.RowProjector.
func (p AppCenterRowProjector) ProjectRow(ctx context.Context, session identity.Session, _ extension.Page, _ extension.PageItem, row pages.Row, protocolReady bool, admitted []string) pages.RowProjection {
	value := normalizeValue(row.Value)
	delete(value, "entry")
	delete(value, "links")
	update := nestedObject(value, "update")
	if update == nil {
		update = map[string]any{}
	}
	domainBlock := domainBusinessBlock(update)
	delete(update, "blockedReason")
	value["update"] = update

	projection := pages.RowProjection{Value: value, Writable: false}
	namespace := textOf(value, "namespace")
	name := textOf(value, "name")
	observed, reason, ok := p.bindInstance(ctx, namespace, name, value)
	if !ok {
		projection.Reason = reason
		return projection
	}

	ref := controlplane.ObjectRef{Group: api.Group, Kind: "Application", Namespace: namespace, Name: name}
	updateRight := p.writeRight(ctx, session, controlplane.VerbUpdate, ref, observed)
	rollbackRight := p.writeRight(ctx, session, controlplane.VerbUpdate, ref, observed)
	uninstallRight := p.writeRight(ctx, session, controlplane.VerbDelete, ref, observed)

	admittedOf := make(map[string]bool, len(admitted))
	for _, action := range admitted {
		admittedOf[action] = true
	}

	// The two auxiliary actions are judged independently of the main upgrade
	// entry: a blocked or unbound upgrade does not withdraw valid links, but
	// either auxiliary action failing omits the whole group (APPSTORE-C-87).
	rollbackOK := protocolReady && admittedOf[extension.InstanceActionRollback] && rollbackRight == writeAllowed
	uninstallOK := protocolReady && admittedOf[extension.InstanceActionUninstall] && uninstallRight == writeAllowed
	if rollbackOK && uninstallOK {
		value["links"] = map[string]any{
			"rollbackPreflight":  instanceActionPath(namespace, name, extension.InstanceActionRollback, "preflight"),
			"uninstallPreflight": instanceActionPath(namespace, name, extension.InstanceActionUninstall, "preflight"),
			"changes":            instanceActionPath(namespace, name, "", "changes"),
		}
	}

	candidateDigest, candidate, candidateReason, candidateBindingInvalid := p.updateCandidate(ctx, observed)

	var blocked *rowBlock
	if domainBlock != nil {
		blocked = domainBlock
	}
	if candidate == candidateUnavailable && blocked == nil {
		blocked = &rowBlock{
			Code:    app.UpgradeRefusedTargetUnavailable,
			Message: "该实例当前没有可提交的升级目标",
		}
	}

	// A business block projects only when the page, role and target write
	// right all allow the main action and the main action binding is valid
	// (APPSTORE-C-81, APPSTORE-C-87). The block does not require an executable
	// update digest, but a failed binding still clears it.
	canProjectBlock := protocolReady && admittedOf[extension.InstanceActionUpgrade] &&
		updateRight == writeAllowed && !candidateBindingInvalid
	if canProjectBlock && blocked != nil {
		update["blockedReason"] = map[string]any{"code": blocked.Code, "message": blocked.Message}
		value["update"] = update
	}

	switch {
	case !protocolReady:
		projection.Reason = "当前部署不支持实例操作"
	case !admittedOf[extension.InstanceActionUpgrade]:
		projection.Reason = "该动作对当前角色没有修改入口"
	case updateRight == writeDenied:
		projection.Reason = "当前会话无权修改该目标"
	case updateRight == writeUnknown:
		projection.Reason = "暂无法确认目标写权限"
	case candidateBindingInvalid:
		projection.Reason = firstText(candidateReason, "暂无法确定目标写入口")
	case blocked != nil && canProjectBlock:
		projection.Reason = blocked.Message
	case candidate == candidateUnknown:
		projection.Reason = firstText(candidateReason, "暂无法确认可用的更新目标")
	case candidate == candidateUnavailable:
		projection.Reason = firstText(candidateReason, "该实例当前没有可提交的升级目标")
	default:
		projection.Writable = true
		projection.Reason = ""
		projection.Entry = &pages.Entry{
			Method: "POST",
			Path:   instanceActionPath(namespace, name, extension.InstanceActionUpgrade, "confirmation"),
			Action: extension.InstanceActionUpgrade,
			Preflight: &pages.Preflight{
				Method: "POST",
				Path:   instanceActionPath(namespace, name, extension.InstanceActionUpgrade, "preflight"),
				Body:   map[string]any{"targetDigest": candidateDigest},
			},
		}
	}
	return projection
}

// bindInstance verifies that a row's target is the authoritative instance the
// row names and returns the observed object. The row must already carry the
// UID observed in the same read that produced it; a later read by the same
// name never replaces that UID, so a recreated instance cannot be bound to an
// old row's display value (APPSTORE-C-87).
func (p AppCenterRowProjector) bindInstance(ctx context.Context, namespace, name string, value map[string]any) (map[string]any, string, bool) {
	if namespace == "" || name == "" {
		return nil, "行目标缺少命名空间或名称，实例绑定无效", false
	}
	declared := textOf(value, "uid")
	if declared == "" {
		return nil, "行目标缺少读取时实例标识，实例绑定无效", false
	}
	if p.Source == nil {
		return nil, "无法读取行目标实例，实例绑定无效", false
	}
	observed, err := p.Source.Get(ctx, applicationObjectType, namespace, name)
	if err != nil {
		return nil, "无法读取行目标实例，实例绑定无效", false
	}
	actual, _, _ := unstructured.NestedString(observed.Object, "metadata", "uid")
	if actual == "" {
		return nil, "行目标缺少权威实例标识，实例绑定无效", false
	}
	if declared != actual {
		return nil, "行目标实例标识与页面目标不一致，实例绑定无效", false
	}
	value["uid"] = declared
	return observed.Object, "", true
}

// writeRight judges one action's target write right for the reading session.
func (p AppCenterRowProjector) writeRight(ctx context.Context, session identity.Session, verb controlplane.Verb, ref controlplane.ObjectRef, observed map[string]any) writeDecision {
	if p.Authorizer == nil {
		return writeUnknown
	}
	request := controlplane.Request{Verb: verb, Ref: ref, Current: observed}
	if verb != controlplane.VerbDelete {
		request.Object = observed
	}
	_, err := p.Authorizer.Decide(identity.WithSession(ctx, session), request)
	switch {
	case err == nil:
		return writeAllowed
	case errors.Is(err, controlplane.ErrUnavailable):
		return writeUnknown
	default:
		return writeDenied
	}
}

// updateCandidate resolves the single published catalogue candidate of one
// instance from authoritative facts (APPSTORE-C-87, KOSD-C-141). The returned
// digest is the published offer digest, never the row's display value.
func (p AppCenterRowProjector) updateCandidate(ctx context.Context, observed map[string]any) (string, candidateState, string, bool) {
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(observed, application); err != nil {
		return "", candidateUnknown, "无法读取实例状态，暂无法确认更新候选", false
	}
	if application.Status.Applied == nil {
		return "", candidateUnavailable, "", false
	}
	appliedDigest := application.Status.Applied.DefinitionDigest
	if appliedDigest == "" {
		return "", candidateUnknown, "无法确认实例已应用基线，暂无法确认更新候选", false
	}
	baseline, err := p.resolveBaseline(ctx, application)
	if err != nil {
		return "", candidateUnknown, "无法确认实例的目录归属或已应用基线，暂无法确认更新候选", false
	}
	if baseline == nil {
		return "", candidateUnavailable, "", false
	}
	source, entry := baseline.Source, baseline.Entry
	if p.Offers == nil {
		return "", candidateUnknown, "目录发布记录不可用，暂无法确认更新候选", false
	}
	offer, err := p.Offers.Get(ctx, source, entry)
	if err != nil {
		return "", candidateUnknown, "目录发布记录不可用，暂无法确认更新候选", false
	}
	if offer == nil || !offer.Published || offer.Digest == "" || offer.Digest == appliedDigest {
		return "", candidateUnavailable, "", false
	}
	if offer.SnapshotName == "" || offer.SnapshotUID == "" {
		return "", candidateUnknown, "已发布候选缺少快照绑定，升级入口绑定无效", true
	}
	if p.Source == nil {
		return "", candidateUnknown, "无法读取目录候选快照，升级入口绑定无效", true
	}
	snapshot, err := p.Source.Get(ctx, definitionObjectType, "", offer.SnapshotName)
	if err != nil {
		return "", candidateUnknown, "目录候选快照不可读，暂无法确认更新候选", false
	}
	uid, _, _ := unstructured.NestedString(snapshot.Object, "metadata", "uid")
	labels, _, _ := unstructured.NestedStringMap(snapshot.Object, "metadata", "labels")
	digest, _, _ := unstructured.NestedString(snapshot.Object, "spec", "package", "digest")
	candidateVersion, _, _ := unstructured.NestedString(snapshot.Object, "spec", "package", "version")
	if uid != offer.SnapshotUID || labels[catalogue.SourceLabel] != source ||
		labels[catalogue.EntryLabel] != entry || digest != offer.Digest {
		return "", candidateUnknown, "目录候选与已发布快照不一致，升级入口绑定无效", true
	}
	appliedVersion := application.Status.Applied.DefinitionVersion
	if appliedVersion == "" {
		appliedVersion = baseline.Version
	}
	if !app.UpgradeTargetEligible(appliedVersion, candidateVersion, appliedDigest, offer.Digest) {
		return "", candidateUnavailable, "", false
	}
	return offer.Digest, candidateAvailable, "", false
}

// resolveBaseline resolves the verified applied baseline through the same
// KOSD-C-141 rule the v1 upgrade preflight uses, so the row never offers the
// upgrade entry for a baseline the preflight would refuse.
func (p AppCenterRowProjector) resolveBaseline(ctx context.Context, application *v1beta1.Application) (*catalogue.Baseline, error) {
	if p.Source == nil {
		return nil, errors.New("panel: the definition source is not configured")
	}
	return catalogue.ResolveBaseline(application, func(name string) (*v1beta1.ApplicationDefinition, bool, error) {
		observed, err := p.Source.Get(ctx, definitionObjectType, "", name)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil
			}
			return nil, false, err
		}
		definition := &v1beta1.ApplicationDefinition{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(observed.Object, definition); err != nil {
			return nil, false, err
		}
		return definition, true, nil
	})
}

// domainBusinessBlock reads the C-81 business-block descriptor a domain read
// may carry on the update sub-object. Only the three C-81 codes are accepted.
func domainBusinessBlock(update map[string]any) *rowBlock {
	if update == nil {
		return nil
	}
	raw, ok := update["blockedReason"].(map[string]any)
	if !ok {
		return nil
	}
	code, _ := raw["code"].(string)
	message, _ := raw["message"].(string)
	if code == "" || message == "" {
		return nil
	}
	switch code {
	case app.UpgradeRefusedSensitive, blockSensitiveParametersUnknown, app.UpgradeRefusedTargetUnavailable:
		return &rowBlock{Code: code, Message: message}
	default:
		return nil
	}
}

// instanceActionPath renders one C-84 route of one instance action with the
// target's namespace and name encoded as single path segments.
func instanceActionPath(namespace, name, action, step string) string {
	base := "/api/v1/instances/" + url.PathEscape(namespace) + "/" + url.PathEscape(name)
	switch {
	case action == "" && step == "changes":
		return base + "/changes"
	case step == "preflight":
		return base + "/" + action + "-preflight"
	default:
		return base + "/" + action
	}
}

// normalizeValue decodes one row value through the JSON boundary so typed reader
// values and test maps project the same way.
func normalizeValue(value any) map[string]any {
	if value == nil {
		return map[string]any{}
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return map[string]any{}
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil || decoded == nil {
		return map[string]any{}
	}
	return decoded
}

// nestedObject returns the named sub-object of one decoded row value, or nil.
func nestedObject(value map[string]any, key string) map[string]any {
	object, _ := value[key].(map[string]any)
	return object
}

// textOf reads a string field of one decoded row value.
func textOf(value map[string]any, key string) string {
	text, _ := value[key].(string)
	return text
}

// firstText returns the first non-empty value.
func firstText(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
