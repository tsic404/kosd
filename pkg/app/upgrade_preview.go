package app

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"github.com/tsic404/kosd/api/v1beta1"
)

// Upgrade refusal codes of the APPSTORE-C-84 upgrade preflight, in the
// priority order C-84 fixes.
const (
	// UpgradeRefusedSensitive marks an instance with a sensitive parameter
	// already set (APPSTORE-C-81).
	UpgradeRefusedSensitive = "sensitiveParametersSet"
	// UpgradeRefusedConflict marks an instance that is changing, has a pending
	// external-change confirmation, or whose spec already names the candidate
	// without a completed rollback fact (KOSD-C-141).
	UpgradeRefusedConflict = "conflictingChange"
	// UpgradeRefusedTargetUnavailable marks a target digest the catalogue no
	// longer offers, or a target version that is not strictly higher
	// (KOSD-C-141).
	UpgradeRefusedTargetUnavailable = "updateTargetUnavailable"
	// UpgradeRefusedInvalidConfig marks a target whose validation or defaults
	// would drop or replace an existing config value (KOSD-C-141).
	UpgradeRefusedInvalidConfig = "invalidUpgradeConfig"
	// UpgradeRefusedIrreversible marks a target with an irreversible item
	// (C-34).
	UpgradeRefusedIrreversible = "irreversibleChange"
)

// UpgradePreview is the C-84 upgrade preflight plan: the current and target
// versions and digests, the redacted config and render differences, and the
// irreversible items and warnings.
type UpgradePreview struct {
	CurrentVersion string                     `json:"currentVersion"`
	TargetVersion  string                     `json:"targetVersion"`
	TargetDigest   string                     `json:"targetDigest"`
	ConfigChanges  []v1beta1.ConfigChange     `json:"configChanges"`
	RenderChanges  []v1beta1.RenderChange     `json:"renderChanges"`
	Irreversible   []v1beta1.IrreversibleItem `json:"irreversible"`
	Warnings       []PlanWarning              `json:"warnings"`
}

// UpgradeRefusal is one classified reason an upgrade may not be confirmed.
type UpgradeRefusal struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// PlanUpgrade computes the app-center upgrade preflight of one instance
// against a candidate definition without writing anything (APPSTORE-C-84,
// KOSD-C-141). The returned refusal follows C-84's priority order; a refusal
// carries the safe plan computed so far, so the reader learns why and what the
// change would do (C-62).
func PlanUpgrade(application *v1beta1.Application, current, candidate *v1beta1.ApplicationDefinition) (UpgradePreview, *UpgradeRefusal, error) {
	applied := application.Status.Applied
	preview := UpgradePreview{
		TargetVersion: candidate.Spec.Package.Version,
		TargetDigest:  candidate.Spec.Package.Digest,
		ConfigChanges: []v1beta1.ConfigChange{},
		RenderChanges: []v1beta1.RenderChange{},
		Irreversible:  []v1beta1.IrreversibleItem{},
		Warnings:      []PlanWarning{},
	}
	if applied != nil {
		preview.CurrentVersion = applied.DefinitionVersion
		if preview.CurrentVersion == "" && current != nil {
			preview.CurrentVersion = current.Spec.Package.Version
		}
	}
	if applied == nil {
		return preview, &UpgradeRefusal{
			Code:    UpgradeRefusedSensitive,
			Message: "实例没有生效基线，无法确定升级差异",
		}, nil
	}

	// 1. A sensitive parameter already set blocks the upgrade (APPSTORE-C-81).
	currentConfig, err := decodeConfigValues(applied.Config)
	if err != nil {
		return preview, &UpgradeRefusal{
			Code:    UpgradeRefusedInvalidConfig,
			Message: "当前生效配置无法读取",
		}, nil
	}
	sensitive := sensitiveFields(current)
	for _, field := range candidate.Spec.Config {
		if field.Sensitive {
			sensitive[field.Name] = true
		}
	}
	if set := sensitiveValues(currentConfig, sensitive); len(set) > 0 {
		return preview, &UpgradeRefusal{
			Code:    UpgradeRefusedSensitive,
			Message: "实例已设置敏感参数（" + strings.Join(set, "、") + "），不能在应用中心升级",
		}, nil
	}

	// 2. An instance that is changing or has a pending external confirmation
	// cannot start another upgrade (KOSD-C-141).
	if conflict := upgradeConflict(application, candidate); conflict != "" {
		return preview, &UpgradeRefusal{Code: UpgradeRefusedConflict, Message: conflict}, nil
	}

	// 3. The target must be still offered, strictly higher and a different
	// digest (KOSD-C-141).
	if !UpgradeTargetEligible(preview.CurrentVersion, candidate.Spec.Package.Version, applied.DefinitionDigest, candidate.Spec.Package.Digest) {
		return preview, &UpgradeRefusal{
			Code:    UpgradeRefusedTargetUnavailable,
			Message: "所选更新目标不再提供，或版本不高于当前生效版本",
		}, nil
	}

	// 4. The target defaults must not drop or replace an existing config value
	// (KOSD-C-141).
	targetConfig, configErr := targetConfigValues(application, candidate, currentConfig)
	if configErr != nil {
		return preview, &UpgradeRefusal{
			Code:    UpgradeRefusedInvalidConfig,
			Message: "目标配置校验未通过，现有配置值会被丢弃或替换",
		}, nil
	}

	// Config differences are redacted for sensitive fields so the preview never
	// returns a sensitive value (C-14).
	targetRaw, err := encodeConfig(targetConfig)
	if err != nil {
		return preview, &UpgradeRefusal{Code: UpgradeRefusedInvalidConfig, Message: "目标配置无法编码"}, nil
	}
	configChanges, err := configDiff(applied.Config, targetRaw)
	if err != nil {
		return preview, &UpgradeRefusal{Code: UpgradeRefusedInvalidConfig, Message: "配置差异无法计算"}, nil
	}
	redacted := false
	for index := range configChanges {
		if sensitive[configChanges[index].Field] {
			configChanges[index].From = ""
			configChanges[index].To = ""
			redacted = true
		}
	}
	preview.ConfigChanges = configChanges

	// Render differences compare the applied baseline with the candidate's
	// render, converged to the same lifecycle facts (C-34, KOSD-C-141).
	next := &target{
		definition: candidate,
		applied: &v1beta1.AppliedState{
			DefinitionDigest: candidate.Spec.Package.Digest,
			DataFormat:       candidate.Spec.Package.DataFormat,
			Volumes:          append([]string(nil), application.Spec.Volumes...),
		},
	}
	nextObjects, err := Render(candidate.Spec, renderInput(application, targetConfig, applied.Claims))
	if err != nil {
		return preview, &UpgradeRefusal{Code: UpgradeRefusedInvalidConfig, Message: "目标包无法渲染"}, nil
	}
	previousObjects, err := convergeApplied(applied)
	if err != nil {
		return preview, nil, err
	}
	previousManifests, err := encodeManifests(previousObjects)
	if err != nil {
		return preview, nil, err
	}
	renderChanges, err := manifestDiff(previousManifests, nextObjects)
	if err != nil {
		return preview, nil, err
	}
	preview.RenderChanges = renderChanges

	// Irreversible items: data format change and volume shrink/drop (C-34).
	preview.Irreversible = append(preview.Irreversible, dataFormatItem(applied, next)...)
	volumes, err := volumeItems(context.Background(), nil, application, applied.Volumes, next.applied.Volumes)
	if err != nil {
		return preview, nil, err
	}
	preview.Irreversible = append(preview.Irreversible, volumes.Irreversible...)

	preview.Warnings = append(preview.Warnings, PlanWarning{
		Code:    "data-kept",
		Message: "升级只替换对象与配置，卷、文件或数据库内容不会随版本迁移",
	})
	if redacted {
		preview.Warnings = append(preview.Warnings, PlanWarning{
			Code:    "redacted",
			Message: "预检不回读敏感配置值；相关字段只给出字段名",
		})
	}
	if len(preview.Irreversible) > 0 {
		return preview, &UpgradeRefusal{
			Code:    UpgradeRefusedIrreversible,
			Message: "升级涉及不可逆项：" + describeIrreversible(preview.Irreversible),
		}, nil
	}
	return preview, nil, nil
}

// sensitiveValues lists the sensitive config fields that carry a non-empty
// value. An unset or empty value is not a set sensitive parameter.
func sensitiveValues(config map[string]any, sensitive map[string]bool) []string {
	set := make([]string, 0)
	for field := range sensitive {
		value, present := config[field]
		if !present {
			continue
		}
		if text, ok := value.(string); !ok || strings.TrimSpace(text) != "" {
			set = append(set, field)
		}
	}
	sort.Strings(set)
	return set
}

// upgradeConflict reports why an instance cannot start a new upgrade, or an
// empty string when it can.
func upgradeConflict(application *v1beta1.Application, candidate *v1beta1.ApplicationDefinition) string {
	if application.Status.Phase != PhaseReady {
		return "实例当前不在就绪状态，正在进行的变更会与升级冲突"
	}
	if application.Status.Upgrade != nil {
		return "实例已有升级在执行或等待确认"
	}
	if len(application.Status.Drift) > 0 {
		return "实例存在待确认的外部改动，升级会与之冲突"
	}
	// A spec that already names the candidate digest without a completed
	// rollback hold is a same-value update, not a new upgrade (KOSD-C-141).
	if application.Spec.DefinitionRef == candidate.GetName() && application.Status.UpgradeHold == nil {
		return "期望定义引用已经是所选候选，不需要再次升级"
	}
	return ""
}

// targetConfigValues resolves the candidate config over the current user spec
// and rejects a target that would drop or replace an existing effective value
// (KOSD-C-141). It returns the resolved target config.
func targetConfigValues(application *v1beta1.Application, candidate *v1beta1.ApplicationDefinition, currentConfig map[string]any) (map[string]any, error) {
	submitted := map[string]any{}
	if len(application.Spec.Config.Raw) > 0 {
		if err := json.Unmarshal(application.Spec.Config.Raw, &submitted); err != nil {
			return nil, err
		}
	}
	resolved, err := Resolve(candidate.Spec.Config, submitted)
	if err != nil {
		return nil, err
	}
	// Any field the current effective config carries must survive with the same
	// value: a target that drops it or replaces it with a new default is
	// refused (KOSD-C-141, "含当前已生效默认值").
	for field, current := range currentConfig {
		next, present := resolved[field]
		if !present || !valuesEqual(current, next) {
			return nil, &InvalidPackage{Reason: "the target config drops or replaces the field " + field}
		}
	}
	return resolved, nil
}

// UpgradeTargetEligible reports whether a catalogue candidate is eligible as an
// upgrade target: a non-empty digest different from the applied baseline and a
// strictly higher semantic version (KOSD-C-141). The preflight and the
// app-center row projection share this predicate so the row entry and the
// preflight judge the same baseline version.
func UpgradeTargetEligible(currentVersion, candidateVersion, appliedDigest, candidateDigest string) bool {
	if candidateDigest == "" || candidateDigest == appliedDigest {
		return false
	}
	comparison, ok := compareSemver(candidateVersion, currentVersion)
	return ok && comparison > 0
}

// compareSemver orders two semantic versions by precedence, ignoring build
// metadata (KOSD-C-141). A version that is not a dotted semver is rejected.
func compareSemver(left, right string) (int, bool) {
	leftCore, leftPre, leftOK := parseSemver(left)
	rightCore, rightPre, rightOK := parseSemver(right)
	if !leftOK || !rightOK {
		return 0, false
	}
	length := len(leftCore)
	if len(rightCore) > length {
		length = len(rightCore)
	}
	for index := 0; index < length; index++ {
		leftPart := intPart(leftCore, index)
		rightPart := intPart(rightCore, index)
		switch {
		case leftPart > rightPart:
			return 1, true
		case leftPart < rightPart:
			return -1, true
		}
	}
	return comparePrerelease(leftPre, rightPre), true
}

// parseSemver splits one semver into its numeric core and pre-release
// identifiers, ignoring build metadata. It accepts a `v` prefix.
func parseSemver(version string) ([]int, []string, bool) {
	text := strings.TrimSpace(version)
	text = strings.TrimPrefix(text, "v")
	if before, _, found := strings.Cut(text, "+"); found {
		text = before
	}
	coreText := text
	pre := []string{}
	if before, after, found := strings.Cut(text, "-"); found {
		coreText = before
		if after == "" {
			return nil, nil, false
		}
		pre = strings.Split(after, ".")
		for _, identifier := range pre {
			if !validSemverIdentifier(identifier) {
				return nil, nil, false
			}
		}
	}
	parts := strings.Split(coreText, ".")
	if len(parts) != 3 {
		return nil, nil, false
	}
	core := make([]int, 0, len(parts))
	for _, part := range parts {
		if !validNumericIdentifier(part) {
			return nil, nil, false
		}
		value, err := strconv.Atoi(part)
		if err != nil || value < 0 {
			return nil, nil, false
		}
		core = append(core, value)
	}
	return core, pre, true
}

// validNumericIdentifier accepts a non-negative decimal without leading zeros.
func validNumericIdentifier(identifier string) bool {
	if identifier == "" {
		return false
	}
	for _, character := range identifier {
		if character < '0' || character > '9' {
			return false
		}
	}
	return len(identifier) == 1 || identifier[0] != '0'
}

// validSemverIdentifier accepts one non-empty pre-release identifier; an
// all-numeric identifier must not carry a leading zero.
func validSemverIdentifier(identifier string) bool {
	if identifier == "" {
		return false
	}
	numeric := true
	for _, character := range identifier {
		switch {
		case character >= '0' && character <= '9':
		case (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z') || character == '-':
			numeric = false
		default:
			return false
		}
	}
	return !numeric || validNumericIdentifier(identifier)
}

// intPart reads one core segment, treating a missing segment as zero.
func intPart(core []int, index int) int {
	if index < len(core) {
		return core[index]
	}
	return 0
}

// comparePrerelease orders two pre-release identifier sets per SemVer: a
// pre-release sorts below the associated normal version, numeric identifiers
// compare numerically, and a shorter set sorts below a longer one with the same
// prefix (KOSD-C-141).
func comparePrerelease(left, right []string) int {
	if len(left) == 0 && len(right) == 0 {
		return 0
	}
	if len(left) == 0 {
		return 1
	}
	if len(right) == 0 {
		return -1
	}
	length := len(left)
	if len(right) > length {
		length = len(right)
	}
	for index := 0; index < length; index++ {
		if index >= len(left) {
			return -1
		}
		if index >= len(right) {
			return 1
		}
		if order := compareIdentifier(left[index], right[index]); order != 0 {
			return order
		}
	}
	return 0
}

// compareIdentifier orders one pair of pre-release identifiers.
func compareIdentifier(left, right string) int {
	leftNumber, leftErr := strconv.Atoi(left)
	rightNumber, rightErr := strconv.Atoi(right)
	switch {
	case leftErr == nil && rightErr == nil:
		switch {
		case leftNumber > rightNumber:
			return 1
		case leftNumber < rightNumber:
			return -1
		}
		return 0
	case leftErr == nil:
		return -1
	case rightErr == nil:
		return 1
	case left > right:
		return 1
	case left < right:
		return -1
	}
	return 0
}
