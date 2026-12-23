package app

import (
	"testing"

	"github.com/tsic404/kosd/api/v1beta1"
)

// upgradePreviewImage is a package template whose v2 render differs from the
// same package's v1 render, so a preview reports a render change.
const upgradePreviewImage = `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
data:
  mode: "{{ .Config.mode }}"
  release: "v2"
`

// upgradePreviewFixture builds one installed instance of old and the candidate
// the upgrade preflight judges, with the effective baseline resolved from the
// old definition's config structure (KOSD-C-141).
func upgradePreviewFixture(t *testing.T, oldFields, candidateFields []v1beta1.ConfigField,
	submitted map[string]any, adjustOld, adjustCandidate func(*v1beta1.ApplicationDefinitionSpec)) (*v1beta1.Application, *v1beta1.ApplicationDefinition, *v1beta1.ApplicationDefinition) {
	t.Helper()
	old := definitionWithConfig(t, oldFields, flowTemplate, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Package.Version = "1.0.0"
		spec.Package.DataFormat = "1"
		if adjustOld != nil {
			adjustOld(spec)
		}
	}, "web")
	candidate := definitionWithConfig(t, candidateFields, upgradePreviewImage, func(spec *v1beta1.ApplicationDefinitionSpec) {
		spec.Package.Version = "2.0.0"
		spec.Package.DataFormat = "1"
		if adjustCandidate != nil {
			adjustCandidate(spec)
		}
	}, "upgrade-b")
	application := flowApplication(t, submitted)
	resolved, err := Resolve(old.Spec.Config, submitted)
	if err != nil {
		t.Fatalf("resolve the old config: %v", err)
	}
	baseline := targetFor(t, application, old, resolved)
	application.Status = v1beta1.ApplicationStatus{
		ObjectStatus: v1beta1.ObjectStatus{Phase: PhaseReady},
		Applied:      baseline.applied,
	}
	return application, old, candidate
}

// TestPlanUpgradeRefusesASetSensitiveParameterFirst covers APPSTORE-C-84 /
// KOSD-C-141: a sensitive parameter already set outranks a pending conflict and
// a stale target in the refusal order.
func TestPlanUpgradeRefusesASetSensitiveParameterFirst(t *testing.T) {
	fields := []v1beta1.ConfigField{
		{Name: "mode", Type: TypeString, Default: new("desired")},
		{Name: "password", Type: TypeString, Sensitive: true},
	}
	application, old, candidate := upgradePreviewFixture(t, fields, fields,
		map[string]any{"mode": "desired", "password": "secret"}, nil,
		func(spec *v1beta1.ApplicationDefinitionSpec) { spec.Package.Version = "1.0.0" })
	application.Status.Phase = PhaseUpgrading

	preview, refusal, err := PlanUpgrade(application, old, candidate)
	if err != nil {
		t.Fatalf("plan upgrade: %v", err)
	}
	if refusal == nil || refusal.Code != UpgradeRefusedSensitive {
		t.Fatalf("refusal = %+v, want %q", refusal, UpgradeRefusedSensitive)
	}
	if preview.TargetVersion != "1.0.0" || preview.TargetDigest != candidate.Spec.Package.Digest {
		t.Fatalf("preview = %+v, want the candidate version and digest", preview)
	}
}

// TestPlanUpgradeRefusesAConflictingChange covers APPSTORE-C-84 / KOSD-C-141:
// an instance that is changing, has a pending external change or already names
// the candidate without a rollback hold is refused before the target is judged.
func TestPlanUpgradeRefusesAConflictingChange(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*v1beta1.Application)
	}{
		{name: "not ready", mutate: func(application *v1beta1.Application) { application.Status.Phase = PhaseInstalling }},
		{name: "upgrade in flight", mutate: func(application *v1beta1.Application) {
			application.Status.Upgrade = &v1beta1.UpgradeStatus{Target: "sha256:other"}
		}},
		{name: "external change pending", mutate: func(application *v1beta1.Application) {
			application.Status.Drift = flowDrift()
		}},
		{name: "spec already names the candidate", mutate: func(application *v1beta1.Application) {
			application.Spec.DefinitionRef = "upgrade-b"
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			application, old, candidate := upgradePreviewFixture(t, flowFields(), flowFields(),
				map[string]any{"mode": "desired"}, nil,
				func(spec *v1beta1.ApplicationDefinitionSpec) { spec.Package.Version = "1.0.0" })
			testCase.mutate(application)
			_, refusal, err := PlanUpgrade(application, old, candidate)
			if err != nil {
				t.Fatalf("plan upgrade: %v", err)
			}
			if refusal == nil || refusal.Code != UpgradeRefusedConflict {
				t.Fatalf("refusal = %+v, want %q", refusal, UpgradeRefusedConflict)
			}
		})
	}
}

// TestPlanUpgradeRefusesATargetThatIsNotStrictlyHigher covers KOSD-C-141: a
// target version that is not strictly higher, or whose digest is the current
// one, is unavailable even when the candidate's config structure would also be
// invalid.
func TestPlanUpgradeRefusesATargetThatIsNotStrictlyHigher(t *testing.T) {
	application, old, candidate := upgradePreviewFixture(t, flowFields(), nil,
		map[string]any{"mode": "desired"}, nil,
		func(spec *v1beta1.ApplicationDefinitionSpec) { spec.Package.Version = "1.0.0" })
	_, refusal, err := PlanUpgrade(application, old, candidate)
	if err != nil {
		t.Fatalf("plan upgrade: %v", err)
	}
	if refusal == nil || refusal.Code != UpgradeRefusedTargetUnavailable {
		t.Fatalf("refusal = %+v, want %q", refusal, UpgradeRefusedTargetUnavailable)
	}

	application, old, candidate = upgradePreviewFixture(t, flowFields(), flowFields(),
		map[string]any{"mode": "desired"}, nil, nil)
	candidate.Spec.Package.Digest = application.Status.Applied.DefinitionDigest
	_, refusal, err = PlanUpgrade(application, old, candidate)
	if err != nil {
		t.Fatalf("plan upgrade with the applied digest: %v", err)
	}
	if refusal == nil || refusal.Code != UpgradeRefusedTargetUnavailable {
		t.Fatalf("refusal = %+v, want %q for the same digest", refusal, UpgradeRefusedTargetUnavailable)
	}
}

// TestPlanUpgradeRefusesAConfigValueTheTargetReplacesOrDrops covers KOSD-C-141:
// a target that replaces an effective default or drops a field the effective
// config carries is refused as invalidUpgradeConfig, so no existing value is
// silently lost.
func TestPlanUpgradeRefusesAConfigValueTheTargetReplacesOrDrops(t *testing.T) {
	cases := []struct {
		name            string
		candidateFields []v1beta1.ConfigField
	}{
		{
			name:            "replaced default",
			candidateFields: []v1beta1.ConfigField{{Name: "mode", Type: TypeString, Default: new("replacement")}},
		},
		{
			name:            "dropped field",
			candidateFields: nil,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			application, old, candidate := upgradePreviewFixture(t, flowFields(), testCase.candidateFields,
				map[string]any{}, nil, nil)
			_, refusal, err := PlanUpgrade(application, old, candidate)
			if err != nil {
				t.Fatalf("plan upgrade: %v", err)
			}
			if refusal == nil || refusal.Code != UpgradeRefusedInvalidConfig {
				t.Fatalf("refusal = %+v, want %q", refusal, UpgradeRefusedInvalidConfig)
			}
		})
	}
}

// TestPlanUpgradeRefusesAnIrreversibleDataFormat covers KOSD-C-141: a data
// format change is reported in the plan and refused as irreversibleChange.
func TestPlanUpgradeRefusesAnIrreversibleDataFormat(t *testing.T) {
	application, old, candidate := upgradePreviewFixture(t, flowFields(), flowFields(),
		map[string]any{"mode": "desired"}, nil,
		func(spec *v1beta1.ApplicationDefinitionSpec) { spec.Package.DataFormat = "2" })
	preview, refusal, err := PlanUpgrade(application, old, candidate)
	if err != nil {
		t.Fatalf("plan upgrade: %v", err)
	}
	if refusal == nil || refusal.Code != UpgradeRefusedIrreversible {
		t.Fatalf("refusal = %+v, want %q", refusal, UpgradeRefusedIrreversible)
	}
	if len(preview.Irreversible) != 1 || preview.Irreversible[0].Kind != v1beta1.IrreversibleDataFormat {
		t.Fatalf("irreversible = %+v, want the data format item", preview.Irreversible)
	}
}

// TestPlanUpgradeReportsAnExecutableUpgrade covers KOSD-C-141: an upgrade to a
// higher version with unchanged config reports the candidate, the render
// difference and the data-kept warning without a refusal.
func TestPlanUpgradeReportsAnExecutableUpgrade(t *testing.T) {
	application, old, candidate := upgradePreviewFixture(t, flowFields(), flowFields(),
		map[string]any{"mode": "desired"}, nil, nil)
	preview, refusal, err := PlanUpgrade(application, old, candidate)
	if err != nil {
		t.Fatalf("plan upgrade: %v", err)
	}
	if refusal != nil {
		t.Fatalf("refusal = %+v, want the upgrade executable", refusal)
	}
	if preview.CurrentVersion != "1.0.0" || preview.TargetVersion != "2.0.0" ||
		preview.TargetDigest != candidate.Spec.Package.Digest {
		t.Fatalf("preview = %+v, want the current and target versions and digest", preview)
	}
	if len(preview.RenderChanges) == 0 {
		t.Fatalf("renderChanges = %+v, want the v2 render difference", preview.RenderChanges)
	}
	found := false
	for _, warning := range preview.Warnings {
		found = found || warning.Code == "data-kept"
	}
	if !found {
		t.Fatalf("warnings = %+v, want the data-kept warning", preview.Warnings)
	}
}

// TestCompareSemverFollowsSemverPrecedence covers KOSD-C-141: the target
// version comparison follows SemVer precedence, including pre-release ordering,
// and ignores build metadata.
func TestCompareSemverFollowsSemverPrecedence(t *testing.T) {
	ordered := []string{
		"1.0.0-alpha",
		"1.0.0-alpha.1",
		"1.0.0-alpha.beta",
		"1.0.0-beta",
		"1.0.0-beta.2",
		"1.0.0-beta.11",
		"1.0.0-rc.1",
		"1.0.0",
		"1.0.1",
		"1.1.0",
		"2.0.0",
	}
	for index := 0; index+1 < len(ordered); index++ {
		left, right := ordered[index], ordered[index+1]
		if got, ok := compareSemver(left, right); !ok || got != -1 {
			t.Errorf("compareSemver(%q, %q) = (%d, %v), want -1", left, right, got, ok)
		}
		if got, ok := compareSemver(right, left); !ok || got != 1 {
			t.Errorf("compareSemver(%q, %q) = (%d, %v), want 1", right, left, got, ok)
		}
	}
	for _, pair := range [][2]string{
		{"1.0.0", "1.0.0+build.1"},
		{"v1.2.3", "1.2.3"},
		{"1.2.3-rc.1+one", "1.2.3-rc.1+two"},
	} {
		if got, ok := compareSemver(pair[0], pair[1]); !ok || got != 0 {
			t.Errorf("compareSemver(%q, %q) = (%d, %v), want equal", pair[0], pair[1], got, ok)
		}
	}
	for _, invalid := range []string{"", "1", "1.0.0.0", "1.0.0-", "1.x.0", "-1.0.0"} {
		if _, ok := compareSemver(invalid, "1.0.0"); ok {
			t.Errorf("compareSemver(%q, 1.0.0) accepted an invalid version", invalid)
		}
	}
}
