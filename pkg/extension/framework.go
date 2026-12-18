package extension

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// FrameworkVersion is the framework API version the extension declaration was
// first served under (C-16). A declaration whose target range admits none of the
// served versions is incompatible.
const FrameworkVersion = "1.1"

// FrameworkVersionPageActions is the framework API version that first carries
// the exact action role set, which is the floor a package declaring
// requiredRoles must target (KOSD-C-16).
const FrameworkVersionPageActions = "1.2"

// FrameworkVersionSharedClassDelete is the framework API version that first
// supports controller runtime.sharedClassDelete and reference matchTargetUID
// (KOSD-C-16).
const FrameworkVersionSharedClassDelete = "1.3"

// SupportedFrameworks returns the served framework API version set. It returns
// a fresh slice, so a caller that sorts or edits it cannot race another reader.
func SupportedFrameworks() []string {
	return []string{FrameworkVersion, FrameworkVersionPageActions, FrameworkVersionSharedClassDelete}
}

// pageActionProjection reports whether a declared range leaves the 1.1 framework
// out, which is what "migrated to the API 1.2 projection" means for a package
// that carries no role set (KOSD-C-18). An empty or unreadable range admits the
// earlier projection.
func pageActionProjection(target string) bool {
	constraint, err := ParseConstraint(strings.TrimSpace(target))
	if err != nil {
		return false
	}
	return !constraint.Allows(FrameworkVersion)
}

// compatiblePageActions reports why a declared range cannot carry the exact
// role set (KOSD-C-16): such a package must name a present, readable and
// satisfiable range whose major.minor floor is 1.2, because that is the first
// framework API version serving the field. Every refusal names the submitted
// range and the 1.2 floor.
func compatiblePageActions(target string) (bool, string) {
	return compatibleFieldFloor(target, version{1, 2}, FrameworkVersionPageActions, "requiredRoles")
}

// compatibleSharedClassDelete reports why a declared range cannot carry the
// controller shared class delete or UID reference field (KOSD-C-16): such a
// package must name a present, readable and satisfiable range whose
// major.minor floor is 1.3. Every refusal names the submitted range and the
// 1.3 floor.
func compatibleSharedClassDelete(target string) (bool, string) {
	return compatibleFieldFloor(target, version{1, 3}, FrameworkVersionSharedClassDelete,
		"runtime.sharedClassDelete 与 matchTargetUID")
}

// compatibleFieldFloor reports why a declared range cannot carry a field first
// served at floor. The range must be present, readable and satisfiable and its
// major.minor floor must admit no version below floor (KOSD-C-16).
func compatibleFieldFloor(target string, floorVersion version, floorText, field string) (bool, string) {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return false, "声明没有给出框架版本范围，" + field + " 要求最低 " + floorText
	}
	constraint, err := ParseConstraint(trimmed)
	if err != nil {
		return false, "目标框架版本 " + trimmed + " 无法解析：" + err.Error() +
			"；" + field + " 要求最低 " + floorText
	}
	bounds := constraint.bounds()
	if !bounds.satisfiable() {
		return false, "目标框架版本 " + trimmed + " 不包含任何版本；" + field + " 要求最低 " + floorText
	}
	// The range must admit a version on the major.minor axis at or above the
	// floor. A range can start above an earlier floor and still stop inside its
	// line, as >1.1 <1.2 does: it is not empty, but the axis has no version left
	// in it, so the field's first served version is never admitted (KOSD-C-16).
	floor, bounded := bounds.pageActionFloor()
	if !bounded || compareVersions(floor, floorVersion) < 0 {
		return false, "目标框架版本 " + trimmed + " 允许低于 " + floorText +
			" 的版本，" + field + " 要求最低 " + floorText
	}
	// A range can start above an earlier floor and still stop inside its line,
	// as >1.1 <1.2 does: it is not empty, yet the major.minor axis has no
	// version left in it, so the field's first served version is never admitted.
	// The diagnosis has to name the floor instead of leaving it to the plain
	// served-versions intersection (KOSD-C-16).
	if !constraint.Allows(floor.text()) {
		return false, "目标框架版本 " + trimmed + " 在框架 API 主次版本轴上没有 " +
			floorText + " 及以上的可选版本，" + field + " 要求最低 " + floorText
	}
	return true, ""
}

// IsFrameworkVersion reports whether text names one framework API version as
// C-16 writes it: a dot-separated number sequence with an optional v prefix.
// A range or an empty string is not one version.
func IsFrameworkVersion(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" || strings.ContainsAny(trimmed, "<>= \t") {
		return false
	}
	_, err := parseVersion(trimmed)
	return err == nil
}

// ReasonCompatible is the reason of FrameworkCompatible=True.
const ReasonCompatible = "Compatible"

// compatibleFramework reports whether a declared target range is served by at
// least one supported framework version (C-16). An empty range admits every
// version.
func compatibleFramework(target string, supported []string) (bool, []string) {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return true, nil
	}
	constraint, err := ParseConstraint(trimmed)
	if err != nil {
		return false, []string{"目标框架版本 " + trimmed + " 无法解析：" + err.Error()}
	}
	for _, version := range supported {
		if constraint.Allows(version) {
			return true, nil
		}
	}
	return false, []string{"目标框架版本 " + trimmed + " 与内核支持的版本 " + strings.Join(supported, ", ") + " 不兼容"}
}

// frameworkMessage renders the incompatible target list.
func frameworkMessage(incompatible []string) string {
	return "框架版本不兼容：" + strings.Join(incompatible, "; ")
}

// FrameworkDeclaration is one installed extension's framework target, as the
// upgrade preflight reads it (C-16).
type FrameworkDeclaration struct {
	// Component is the system component object name.
	Component string
	// Identifier is the extension identifier.
	Identifier string
	// FrameworkVersion is the declared target range.
	FrameworkVersion string
}

// FrameworkDependent is one installed extension the upgrade would strand.
type FrameworkDependent struct {
	Component        string
	Identifier       string
	FrameworkVersion string
}

// FrameworkPreflight is the outcome of a kernel upgrade preflight (C-16,
// C-55): the versions being removed, the extensions that depend on them and
// whether the upgrade is blocked.
type FrameworkPreflight struct {
	Target     []string
	Removed    []string
	Dependents []FrameworkDependent
	IsBlocked  bool
}

// PreflightUpgrade runs the preflight against the kernel's own framework
// versions.
func PreflightUpgrade(target []string, installed []FrameworkDeclaration) (FrameworkPreflight, error) {
	return PreflightUpgradeFrom(SupportedFrameworks(), target, installed)
}

// PreflightUpgradeFrom runs the preflight from an explicit current framework
// version set. An extension strands the upgrade when its target range admits a
// removed version and admits no target version; an extension that also runs on
// a target version does not block (C-16).
func PreflightUpgradeFrom(current, target []string, installed []FrameworkDeclaration) (FrameworkPreflight, error) {
	if len(target) == 0 {
		return FrameworkPreflight{}, errors.New("框架升级至少要给出一个目标版本")
	}
	for _, text := range target {
		if _, err := parseVersion(text); err != nil {
			return FrameworkPreflight{}, fmt.Errorf("目标框架版本 %q 无法解析：%w", text, err)
		}
	}
	preflight := FrameworkPreflight{
		Target:  append([]string(nil), target...),
		Removed: removedVersions(current, target),
	}
	if len(preflight.Removed) == 0 {
		return preflight, nil
	}
	for _, declaration := range installed {
		if !dependsOnRemovedFramework(declaration.FrameworkVersion, preflight.Removed, target) {
			continue
		}
		preflight.Dependents = append(preflight.Dependents, FrameworkDependent{
			Component:        declaration.Component,
			Identifier:       declaration.Identifier,
			FrameworkVersion: declaration.FrameworkVersion,
		})
	}
	sort.SliceStable(preflight.Dependents, func(left, right int) bool {
		return preflight.Dependents[left].Component < preflight.Dependents[right].Component
	})
	preflight.IsBlocked = len(preflight.Dependents) > 0
	return preflight, nil
}

// SameFrameworkVersion reports whether two spellings name one framework API
// version (C-16): a leading v and trailing zero segments are spelling, so v1.1,
// 1.1 and 1.1.0 are the same version. Text that names no version matches only
// itself.
func SameFrameworkVersion(left, right string) bool {
	if left == right {
		return true
	}
	leftVersion, leftErr := parseVersion(left)
	rightVersion, rightErr := parseVersion(right)
	if leftErr != nil || rightErr != nil {
		return false
	}
	return compareVersions(leftVersion, rightVersion) == 0
}

// removedVersions lists the served versions the upgrade drops. A target set
// retains a served version under any of its spellings, so a target written
// v1.1 or 1.1.0 keeps the served 1.1 (C-16).
func removedVersions(current, target []string) []string {
	removed := make([]string, 0, len(current))
	for _, served := range current {
		retained := false
		for _, candidate := range target {
			if SameFrameworkVersion(served, candidate) {
				retained = true
				break
			}
		}
		if !retained {
			removed = append(removed, served)
		}
	}
	return removed
}

// dependsOnRemovedFramework reports whether one target range only runs on the
// versions the upgrade removes. An empty range admits every version, and a
// range that also admits a target version survives the upgrade (C-16).
func dependsOnRemovedFramework(target string, removed, retained []string) bool {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return false
	}
	constraint, err := ParseConstraint(trimmed)
	if err != nil {
		// An unreadable range cannot prove the extension survives.
		return true
	}
	isRemoved := false
	for _, version := range removed {
		if constraint.Allows(version) {
			isRemoved = true
			break
		}
	}
	if !isRemoved {
		return false
	}
	for _, version := range retained {
		if constraint.Allows(version) {
			return false
		}
	}
	return true
}
