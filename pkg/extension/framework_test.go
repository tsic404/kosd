package extension

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api"
)

// TestCompatibleFramework checks the target range against the served set
// (C-16): an empty range admits every version, a range that covers a served
// version installs, and a range outside the set is named.
func TestCompatibleFramework(t *testing.T) {
	cases := []struct {
		name         string
		target       string
		supported    []string
		compatible   bool
		wantsMessage string
	}{
		{name: "omitted", target: "", supported: []string{"1.1"}, compatible: true},
		{name: "covered", target: ">=1.0 <2.0", supported: []string{"1.1"}, compatible: true},
		{name: "exact", target: "1.1", supported: []string{"1.1"}, compatible: true},
		{name: "ahead", target: ">=2.0", supported: []string{"1.1"}, compatible: false, wantsMessage: ">=2.0"},
		{name: "behind", target: "<1.0", supported: []string{"1.1"}, compatible: false, wantsMessage: "<1.0"},
		{name: "malformed", target: "~>1", supported: []string{"1.1"}, compatible: false, wantsMessage: "~>1"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			compatible, problems := compatibleFramework(test.target, test.supported)
			if compatible != test.compatible {
				t.Fatalf("compatible = %v, want %v (problems %v)", compatible, test.compatible, problems)
			}
			if test.compatible {
				if len(problems) != 0 {
					t.Fatalf("a compatible target listed %v", problems)
				}
				return
			}
			if len(problems) == 0 || !strings.Contains(problems[0], test.wantsMessage) {
				t.Fatalf("problems = %v, want a message naming %q", problems, test.wantsMessage)
			}
		})
	}
}

// TestPreflightUpgradeBlocksOnlyStrandedExtensions checks C-16: an extension
// that runs on a target version does not block, one that only runs on a removed
// version does, and removing it clears the block.
func TestPreflightUpgradeBlocksOnlyStrandedExtensions(t *testing.T) {
	installed := []FrameworkDeclaration{
		{Component: "old-only", Identifier: "demo.old", FrameworkVersion: ">=1.0 <2.0"},
		{Component: "both", Identifier: "demo.both", FrameworkVersion: ">=1.0"},
		{Component: "new-only", Identifier: "demo.new", FrameworkVersion: ">=2.0"},
		{Component: "unbounded", Identifier: "demo.any"},
	}
	preflight, err := PreflightUpgradeFrom([]string{"1.1"}, []string{"2.0"}, installed)
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	if len(preflight.Removed) != 1 || preflight.Removed[0] != "1.1" {
		t.Fatalf("removed = %v, want [1.1]", preflight.Removed)
	}
	if !preflight.IsBlocked || len(preflight.Dependents) != 1 || preflight.Dependents[0].Component != "old-only" {
		t.Fatalf("dependents = %v, blocked = %v", preflight.Dependents, preflight.IsBlocked)
	}

	cleared, err := PreflightUpgradeFrom([]string{"1.1"}, []string{"2.0"}, []FrameworkDeclaration{
		{Component: "both", Identifier: "demo.both", FrameworkVersion: ">=1.0"},
	})
	if err != nil {
		t.Fatalf("preflight after the dependency left: %v", err)
	}
	if cleared.IsBlocked || len(cleared.Dependents) != 0 {
		t.Fatalf("preflight still blocked: %+v", cleared)
	}

	noop, err := PreflightUpgradeFrom([]string{"1.0", "1.1"}, []string{"1.0", "1.1"}, installed)
	if err != nil {
		t.Fatalf("preflight without a removal: %v", err)
	}
	if noop.IsBlocked || len(noop.Removed) != 0 {
		t.Fatalf("a preflight that removes nothing = %+v", noop)
	}
	if _, err := PreflightUpgradeFrom([]string{"1.1"}, nil, installed); err == nil {
		t.Fatal("a preflight with no target version passed")
	}
}

// TestPreflightUpgradeComparesVersionSpellingsAsOneVersion pins C-16's version
// equality: a target written v1.1 or 1.1.0 keeps the served 1.1, so nothing is
// removed, while a real move still removes it.
func TestPreflightUpgradeComparesVersionSpellingsAsOneVersion(t *testing.T) {
	cases := []struct {
		name   string
		target []string
		remove []string
	}{
		{name: "v prefix", target: []string{"v1.1"}, remove: []string{}},
		{name: "trailing zero", target: []string{"1.1.0"}, remove: []string{}},
		{name: "short spelling", target: []string{"1.1.0.0"}, remove: []string{}},
		{name: "moved", target: []string{"2.0"}, remove: []string{"1.1"}},
		{name: "moved with a v prefix", target: []string{"v2.0"}, remove: []string{"1.1"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			preflight, err := PreflightUpgradeFrom([]string{"1.1"}, test.target, nil)
			if err != nil {
				t.Fatalf("preflight: %v", err)
			}
			if !reflect.DeepEqual(preflight.Removed, test.remove) {
				t.Fatalf("removed = %v, want %v", preflight.Removed, test.remove)
			}
		})
	}
	if _, err := PreflightUpgradeFrom([]string{"1.1"}, []string{"2.0.0-beta"}, nil); err == nil {
		t.Fatal("a target that is not a version was accepted")
	}
}

// TestEvaluateFrameworkIncompatibleActivatessNothing checks that an
// incompatible target rejects the install without contributing anything (C-16,
// C-28).
func TestEvaluateFrameworkIncompatibleActivatesNothing(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.FrameworkVersion = ">=2.0"
	assessment := Evaluate([]Request{packageRequest(t, "widgets", declaration, time.Now())})
	result := assessment.Components[0]
	if result.Phase != PhaseIncompatible || result.Reason != ReasonIncompatibleFramework {
		t.Fatalf("result = %s/%s, want incompatible", result.Phase, result.Reason)
	}
	if len(result.Incompatible) == 0 || !strings.Contains(result.Incompatible[0], ">=2.0") {
		t.Fatalf("incompatible items = %v", result.Incompatible)
	}
	if len(assessment.Registry.ObjectClasses()) != 0 || len(assessment.Registry.Pages()) != 0 ||
		len(assessment.Registry.ExtensionCapabilities()) != 0 {
		t.Fatal("an incompatible component contributed something")
	}
	status := StatusFor(result, nil)
	if status.Phase != PhaseIncompatible || status.Health.State != "Unavailable" {
		t.Fatalf("status = %+v", status)
	}
	found := false
	for _, condition := range status.Conditions {
		if condition.Type == ConditionFrameworkCompatible {
			found = condition.Status != "True" && condition.Reason == ReasonIncompatibleFramework
		}
	}
	if !found {
		t.Fatalf("no FrameworkCompatible=False condition: %+v", status.Conditions)
	}
}

// TestEvaluateDisableRespectsDependents checks C-28: a dependent keeps a
// disable request from taking effect and is named; without one the component's
// contributions disappear and its phase is Disabled.
func TestEvaluateDisableRespectsDependents(t *testing.T) {
	start := time.Now()
	target := fullDeclaration("demo.base")
	consumer := Declaration{
		Identifier: "demo.consumer",
		Version:    "1.0.0",
		Contributions: Contributions{
			Pages: []Page{{ID: "consumer", Title: "Consumer"}},
		},
		Dependencies: Dependencies{
			Components: []ComponentRequirement{{Identifier: "demo.base"}},
		},
	}
	blockedRequest := packageRequest(t, "base", target, start)
	blockedRequest.IsDisabled = true
	assessment := Evaluate([]Request{
		blockedRequest,
		packageRequest(t, "consumer", consumer, start.Add(time.Second)),
	})
	base := indexResults(assessment)["base"]
	if base.Phase != PhaseReady {
		t.Fatalf("base = %s, want the active phase while a dependent holds it", base.Phase)
	}
	if len(base.DisableBlockedBy) != 1 || base.DisableBlockedBy[0] != "demo.consumer" {
		t.Fatalf("DisableBlockedBy = %v", base.DisableBlockedBy)
	}
	if !assessment.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the blocked disable withdrew the contributions anyway")
	}
	status := StatusFor(base, nil)
	condition, found := conditionOfType(status.Conditions, ConditionDisableBlocked)
	if !found || condition.Status != metav1.ConditionTrue || !strings.Contains(condition.Message, "demo.consumer") {
		t.Fatalf("DisableBlocked condition = %+v", condition)
	}

	alone := packageRequest(t, "base", target, start)
	alone.IsDisabled = true
	disabled := Evaluate([]Request{alone})
	result := disabled.Components[0]
	if result.Phase != PhaseDisabled || result.Reason != ReasonDisabled {
		t.Fatalf("disabled result = %s/%s", result.Phase, result.Reason)
	}
	if len(disabled.Registry.ObjectClasses()) != 0 || len(disabled.Registry.Pages()) != 0 ||
		len(disabled.Registry.ExtensionCapabilities()) != 0 {
		t.Fatal("a disabled component still contributes")
	}
	if status := StatusFor(result, nil); status.Phase != PhaseDisabled || status.Health.State != "Unavailable" {
		t.Fatalf("disabled status = %+v", status)
	}
}

// TestEvaluateLifecycleStates checks the remaining C-28 phases: an installed
// extension with nothing to activate, and a component whose deletion is under
// way.
func TestEvaluateLifecycleStates(t *testing.T) {
	empty := Declaration{Identifier: "demo.anchor", Version: "1.0.0"}
	installed := Evaluate([]Request{packageRequest(t, "anchor", empty, time.Now())})
	if result := installed.Components[0]; result.Phase != PhaseInstalled || result.Reason != ReasonInstalled {
		t.Fatalf("installed result = %s/%s", result.Phase, result.Reason)
	}
	if _, found := installed.Registry.PreferenceKeys("demo.anchor"); found {
		t.Fatal("an installed anchor contributes a preference domain")
	}

	terminatingRequest := packageRequest(t, "anchor", fullDeclaration("demo.anchor"), time.Now())
	terminatingRequest.IsTerminating = true
	terminating := Evaluate([]Request{terminatingRequest})
	result := terminating.Components[0]
	if result.Phase != PhaseTerminating || result.Reason != ReasonTerminating {
		t.Fatalf("terminating result = %s/%s", result.Phase, result.Reason)
	}
	// A held deletion keeps the contributions serving until the dependents that
	// hold it are gone (C-28, C-29).
	if !terminating.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("a held uninstall withdrew its class while a dependent holds it")
	}
}

// TestCompatibleSharedClassDelete__requires_the_13_floor pins the range a
// package carrying runtime.sharedClassDelete or matchTargetUID must declare
// (KOSD-C-16): it must name a satisfiable range whose major.minor floor is
// 1.3, so a range that admits 1.2 is refused even when the kernel serves 1.3.
func TestCompatibleSharedClassDelete__requires_the_13_floor(t *testing.T) {
	cases := map[string]bool{
		"1.3":         true,
		"1.3.0":       true,
		">=1.3 <2.0":  true,
		">1.2 <2.0":   true,
		">=1.2 <2.0":  false,
		">=1.0 <2.0":  false,
		">1.1 <1.2":   false,
		">=1.3 <1.3":  false,
		"":            false,
		"not a range": false,
	}
	for target, want := range cases {
		got, problem := compatibleSharedClassDelete(target)
		if got != want {
			t.Fatalf("compatibleSharedClassDelete(%q) = %v (%q), want %v", target, got, problem, want)
		}
	}
}

// TestEvaluate__judges_the_13_fields_at_load pins the two framework 1.3 fields:
// a package that declares either with a range admitting 1.2 is rejected even
// when this kernel serves 1.3, while the same package targeting 1.3 loads
// (KOSD-C-16, KOSD-C-28).
func TestEvaluate__judges_the_13_fields_at_load(t *testing.T) {
	matchUID := func(target string) Declaration {
		declaration := fullDeclaration("demo.uid")
		declaration.FrameworkVersion = target
		declaration.Contributions.ObjectClasses[0].References = []Reference{{
			Path: "spec.applicationRef", Group: api.Group, Kind: "Application", MatchTargetUID: true,
		}}
		return declaration
	}
	sharedDelete := func(target string) Declaration {
		declaration := fullDeclaration("demo.delete")
		declaration.FrameworkVersion = target
		declaration.Contributions.Controllers[0].Runtime = &ControllerRuntime{
			Image: "registry.example.test/demo@sha256:" + strings.Repeat("a", 64),
			SharedClassDelete: []SharedClassDelete{{
				Group: declaration.Contributions.ObjectClasses[0].Group, Resource: declaration.Contributions.ObjectClasses[0].Resource,
			}},
		}
		return declaration
	}
	for name, build := range map[string]func(string) Declaration{"uid": matchUID, "shared-delete": sharedDelete} {
		low := Evaluate([]Request{packageRequest(t, name, build(">=1.2 <2.0"), time.Now())})
		result := low.Components[0]
		if result.Phase != PhaseIncompatible || result.Reason != ReasonIncompatibleFramework {
			t.Fatalf("%s below the floor = %s/%s, want %s/%s", name, result.Phase, result.Reason, PhaseIncompatible, ReasonIncompatibleFramework)
		}
		if !strings.Contains(result.Message, FrameworkVersionSharedClassDelete) {
			t.Fatalf("%s diagnosis %q does not name the 1.3 floor", name, result.Message)
		}
		high := Evaluate([]Request{packageRequest(t, name, build(">=1.3 <2.0"), time.Now())})
		if got := high.Components[0]; got.Phase != PhaseReady && got.Phase != PhaseDegraded {
			t.Fatalf("%s at 1.3 = %s/%s, want the package to load", name, got.Phase, got.Reason)
		}
		// A framework that only serves 1.1 and 1.2 rejects the same compliant
		// 1.3 package (KOSD-TC-205).
		old := EvaluateWith([]Request{packageRequest(t, name+"-old", build(">=1.3 <2.0"), time.Now())}, []string{"1.1", "1.2"})
		if got := old.Components[0]; got.Phase != PhaseIncompatible || got.Reason != ReasonIncompatibleFramework {
			t.Fatalf("%s on an old framework = %s/%s, want incompatible", name, got.Phase, got.Reason)
		}
	}
	// The served set itself now includes 1.3, so a package that needs it is not
	// refused by the served-versions intersection alone.
	if !slices.Contains(SupportedFrameworks(), FrameworkVersionSharedClassDelete) {
		t.Fatalf("supported frameworks = %v, want 1.3", SupportedFrameworks())
	}
}

// conditionOfType finds one condition by type.
func conditionOfType(conditions []metav1.Condition, conditionType string) (metav1.Condition, bool) {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition, true
		}
	}
	return metav1.Condition{}, false
}
