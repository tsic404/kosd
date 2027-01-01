package extension

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/state"
)

// packageRequest builds an install request carrying a verified package.
func packageRequest(t *testing.T, name string, declaration Declaration, created time.Time) Request {
	t.Helper()
	content, digest, err := Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack declaration: %v", err)
	}
	return Request{
		Name:    name,
		Created: created,
		Package: &Package{Reference: name, Digest: digest, Content: content},
	}
}

// TestEvaluateRejectsDigestMismatch checks that a package whose artifact does
// not match the named digest installs nothing (C-17).
func TestEvaluateRejectsDigestMismatch(t *testing.T) {
	content, _, err := Pack(fullDeclaration("demo.widgets"), nil)
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	request := Request{
		Name:    "widgets",
		Package: &Package{Reference: "widgets", Digest: "sha256:" + strings.Repeat("0", 64), Content: content},
	}
	assessment := Evaluate([]Request{request})
	result := assessment.Components[0]
	if result.Phase != PhaseUnavailable || result.Reason != ReasonDigestMismatch {
		t.Fatalf("result = %s/%s, want unavailable on a digest mismatch", result.Phase, result.Reason)
	}
	if len(result.Contributions.ObjectClasses) != 0 || len(assessment.Registry.ObjectClasses()) != 0 {
		t.Fatal("a rejected package contributed an object class")
	}
	if len(assessment.DeclaredObjectClasses) != 0 {
		t.Fatal("a rejected package declared an object class")
	}
	if len(assessment.Registry.Pages()) != 0 || len(assessment.Registry.Settings()) != 0 {
		t.Fatal("a rejected package contributed a page or a setting")
	}
	if len(assessment.Registry.ExtensionCapabilities()) != 0 {
		t.Fatal("a rejected package contributed a capability")
	}
}

// TestEvaluateCarriesComponentUID pins KOSD-C-127's input to the kernel: the
// evaluation result names the SystemComponent object it judged, so a same-name
// rebuild with a new UID is distinguishable from the old enablement.
func TestEvaluateCarriesComponentUID(t *testing.T) {
	request := packageRequest(t, "widgets", fullDeclaration("demo.widgets"), time.Now())
	request.UID = "uid-widgets-rebuilt"
	assessment := Evaluate([]Request{request})
	if len(assessment.Components) != 1 || assessment.Components[0].UID != "uid-widgets-rebuilt" {
		t.Fatalf("component result = %+v, want UID uid-widgets-rebuilt", assessment.Components)
	}
}

// TestEvaluateKeepsOneVersionPerIdentifier checks C-17: the earlier install keeps
// a contested identifier and the later one is unavailable.
func TestEvaluateKeepsOneVersionPerIdentifier(t *testing.T) {
	start := time.Now()
	first := fullDeclaration("demo.widgets")
	first.Version = "1.0.0"
	second := fullDeclaration("demo.widgets")
	second.Version = "2.0.0"
	assessment := Evaluate([]Request{
		packageRequest(t, "older", first, start),
		packageRequest(t, "newer", second, start.Add(time.Minute)),
	})
	byName := indexResults(assessment)
	if byName["older"].Phase != PhaseReady {
		t.Fatalf("older = %s, want ready", byName["older"].Phase)
	}
	if byName["newer"].Phase != PhaseUnavailable || byName["newer"].Reason != ReasonDuplicateIdentifier {
		t.Fatalf("newer = %s/%s, want unavailable on a duplicate identifier", byName["newer"].Phase, byName["newer"].Reason)
	}
	if got := assessment.Registry.ExtensionCapabilities(); len(got) != 1 || got[0].Version != "v1" {
		t.Fatalf("capabilities = %v, want only the installed version", got)
	}
}

// TestEvaluateMissingDependencyActivatesNothing checks C-28: an unmet edge makes
// the component unavailable, lists the edge and activates no contribution.
func TestEvaluateMissingDependencyActivatesNothing(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Dependencies = Dependencies{
		Capabilities: []CapabilityRequirement{{Name: "demo.other/api", Versions: ">=v2"}},
		Components:   []ComponentRequirement{{Identifier: "demo.base", Versions: "v1"}},
	}
	assessment := Evaluate([]Request{packageRequest(t, "widgets", declaration, time.Now())})
	result := assessment.Components[0]
	if result.Phase != PhaseUnavailable || result.Reason != ReasonDependencyMissing {
		t.Fatalf("result = %s/%s", result.Phase, result.Reason)
	}
	want := []string{"capability demo.other/api >=v2", "component demo.base v1"}
	if !reflect.DeepEqual(result.Missing, want) {
		t.Fatalf("missing = %v, want %v", result.Missing, want)
	}
	if len(result.Contributions.ObjectClasses) != 0 || result.HasMetDependencies {
		t.Fatalf("contributions = %+v", result.Contributions)
	}
	registry := assessment.Registry
	if registry.IsServing("widgets.example.test", "Widget") || len(registry.Pages()) != 0 ||
		len(registry.Settings()) != 0 || len(registry.ExtensionCapabilities()) != 0 ||
		len(registry.CatalogueSources()) != 0 || len(registry.DiagnosticAdapters()) != 0 {
		t.Fatal("a component with an unmet dependency activated a contribution")
	}
	if len(assessment.DeclaredObjectClasses) != 1 ||
		assessment.DeclaredObjectClasses[0].GroupKind().String() != "widgets.example.test/Widget" {
		t.Fatalf("declared classes = %+v, want the class the package declares", assessment.DeclaredObjectClasses)
	}
}

// TestEvaluateDependencyOrderDoesNotMatter checks the fixpoint: a consumer
// listed before the provider still activates once the provider does.
func TestEvaluateDependencyOrderDoesNotMatter(t *testing.T) {
	provider := Declaration{
		Identifier: "demo.base",
		Version:    "1.0.0",
		Contributions: Contributions{
			Capabilities: CapabilityContributions{Items: []Capability{{Name: "demo.base/api", Version: "v2"}}},
		},
	}
	consumer := fullDeclaration("demo.widgets")
	consumer.Dependencies = Dependencies{
		Capabilities: []CapabilityRequirement{{Name: "demo.base/api", Versions: ">=v2"}},
		Components:   []ComponentRequirement{{Identifier: "demo.base"}},
	}
	start := time.Now()
	assessment := Evaluate([]Request{
		packageRequest(t, "widgets", consumer, start),
		packageRequest(t, "base", provider, start.Add(time.Second)),
	})
	byName := indexResults(assessment)
	if byName["widgets"].Phase != PhaseReady || byName["base"].Phase != PhaseReady {
		t.Fatalf("phases: widgets=%s base=%s", byName["widgets"].Phase, byName["base"].Phase)
	}
	if !assessment.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("the consumer's object class is not served")
	}
}

// TestEvaluateDegradesOneClassOnly checks C-28's class isolation: an invalid
// page leaves the object class, the setting and the capability active.
func TestEvaluateDegradesOneClassOnly(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Contributions.Pages = append(declaration.Contributions.Pages,
		Page{ID: "broken", Title: "Broken", Location: "panel", RequiredRole: "admin",
			Items: []PageItem{{ID: "broken", Label: "Broken", Source: PageSourceLocal, Store: "broken", Reason: "只读展示"}}})
	assessment := Evaluate([]Request{packageRequest(t, "widgets", declaration, time.Now())})
	result := assessment.Components[0]
	if result.Phase != PhaseDegraded || result.Reason != ReasonContributionFailed {
		t.Fatalf("result = %s/%s, want degraded on a failed class", result.Phase, result.Reason)
	}
	if len(result.Problems) != 1 || result.Problems[0].Class != ClassPages {
		t.Fatalf("problems = %v", result.Problems)
	}
	if !assessment.Registry.IsServing("widgets.example.test", "Widget") {
		t.Fatal("a failed page class took the object class down")
	}
	if len(assessment.Registry.Settings()) != 1 || len(assessment.Registry.ExtensionCapabilities()) != 1 {
		t.Fatal("a failed page class took other classes down")
	}
	if _, found := assessment.Registry.PageFor("broken", "Owner"); found {
		t.Fatal("the invalid page is visible")
	}
}

// TestEvaluateKeepsTheFirstClaimOnAClass checks that two components cannot serve
// one class: the later one loses that class and becomes degraded.
func TestEvaluateKeepsTheFirstClaimOnAClass(t *testing.T) {
	first := fullDeclaration("demo.first")
	second := fullDeclaration("demo.second")
	start := time.Now()
	assessment := Evaluate([]Request{
		packageRequest(t, "first", first, start),
		packageRequest(t, "second", second, start.Add(time.Second)),
	})
	byName := indexResults(assessment)
	if byName["first"].Phase != PhaseReady {
		t.Fatalf("first = %s", byName["first"].Phase)
	}
	if byName["second"].Phase != PhaseDegraded {
		t.Fatalf("second = %s, want degraded on the class conflict", byName["second"].Phase)
	}
	if len(byName["second"].Contributions.ObjectClasses) != 0 {
		t.Fatal("the conflicting class stayed with the later component")
	}
	if len(byName["second"].Contributions.Settings) != 1 {
		t.Fatal("the later component lost an unrelated contribution")
	}
	if got := len(assessment.Registry.ObjectClasses()); got != 1 {
		t.Fatalf("served classes = %d, want 1", got)
	}
}

// TestEvaluateKeepsTheFirstCatalogueEntry checks that two sources cannot offer
// one entry identity: the entry names a cluster-scoped definition, so a later
// claim is a contribution conflict rather than a second writer of that
// definition (C-24).
func TestEvaluateKeepsTheFirstCatalogueEntry(t *testing.T) {
	entry := func(name string) CatalogueEntry {
		return CatalogueEntry{ID: "blog", Display: CatalogueDisplay{Name: name}}
	}
	first := fullDeclaration("demo.first")
	first.Contributions.CatalogueSources = []CatalogueSource{{ID: "first-source", Sync: "pull", Entries: []CatalogueEntry{entry("First Blog")}}}
	second := fullDeclaration("demo.second")
	second.Contributions.CatalogueSources = []CatalogueSource{{ID: "second-source", Sync: "pull", Entries: []CatalogueEntry{entry("Second Blog")}}}
	start := time.Now()
	assessment := Evaluate([]Request{
		packageRequest(t, "first", first, start),
		packageRequest(t, "second", second, start.Add(time.Second)),
	})
	byName := indexResults(assessment)
	if byName["second"].Phase != PhaseDegraded || !hasClassProblem(byName["second"], ClassCatalogueSources) {
		t.Fatalf("second = %s with %v, want a catalogue conflict", byName["second"].Phase, byName["second"].Problems)
	}
	if len(byName["second"].Contributions.CatalogueSources) != 1 ||
		len(byName["second"].Contributions.CatalogueSources[0].Entries) != 0 {
		t.Fatal("the contested entry stayed with the later component")
	}
	offered := 0
	for _, source := range assessment.Registry.CatalogueSources() {
		for range source.Entries {
			offered++
		}
	}
	if offered != 1 {
		t.Fatalf("offered entries = %d, want the one the first component declared", offered)
	}
	for _, source := range assessment.Registry.CatalogueSources() {
		if source.ID == "first-source" && (len(source.Entries) != 1 || source.Entries[0].Display.Name != "First Blog") {
			t.Fatalf("source %s entries = %v, want the first declaration", source.ID, source.Entries)
		}
	}
}

// hasClassProblem reports whether one result failed the named contribution
// class.
func hasClassProblem(result ComponentResult, class string) bool {
	for _, problem := range result.Problems {
		if problem.Class == class {
			return true
		}
	}
	return false
}

// TestEvaluateAdoptedContributesNothing checks C-17: an adopted component
// installs no package and contributes no object class, page or controller.
func TestEvaluateAdoptedContributesNothing(t *testing.T) {
	assessment := Evaluate([]Request{{Name: "adopted", IsAdopted: true}})
	result := assessment.Components[0]
	if result.Phase != PhaseReady || result.Reason != ReasonAdopted {
		t.Fatalf("result = %s/%s", result.Phase, result.Reason)
	}
	if len(assessment.Registry.ObjectClasses()) != 0 || len(assessment.Registry.Pages()) != 0 ||
		len(assessment.Registry.Controllers()) != 0 {
		t.Fatal("an adopted component contributed an installed-only class")
	}
}

// TestStatusForIsStableAcrossRounds checks that re-evaluating an unchanged
// component produces the same status document (C-06).
func TestStatusForIsStableAcrossRounds(t *testing.T) {
	declaration := fullDeclaration("demo.widgets")
	declaration.Dependencies = Dependencies{Capabilities: []CapabilityRequirement{{Name: "absent/api", Versions: "v1"}}}
	assessment := Evaluate([]Request{packageRequest(t, "widgets", declaration, time.Now())})
	first := StatusFor(assessment.Components[0], nil)
	second := StatusFor(assessment.Components[0], first.Conditions)
	if !sameJSON(mustDocument(t, first), mustDocument(t, second)) {
		t.Fatalf("status changed between identical rounds:\n%v\n%v", mustDocument(t, first), mustDocument(t, second))
	}
	if second.Phase != PhaseUnavailable || second.Health.State != "Unavailable" {
		t.Fatalf("status = %+v", second)
	}
}

// indexResults maps component names to their results.
func indexResults(assessment Assessment) map[string]ComponentResult {
	byName := make(map[string]ComponentResult, len(assessment.Components))
	for _, result := range assessment.Components {
		byName[result.Name] = result
	}
	return byName
}

// mustDocument renders one status for comparison.
func mustDocument(t *testing.T, status v1beta1.ObjectStatus) map[string]any {
	t.Helper()
	document, err := statusDocument(status)
	if err != nil {
		t.Fatalf("render status: %v", err)
	}
	return document
}

// TestEvaluateExposesDeclaredClassesAfterWithdrawal pins KOSD-C-19 and
// KOSD-C-29: a disabled component serves no class, but its objects stay
// stored, so the control plane's read grant must keep covering the declared
// group for cleanup and retention.
func TestEvaluateExposesDeclaredClassesAfterWithdrawal(t *testing.T) {
	request := packageRequest(t, "widgets", fullDeclaration("demo.widgets"), time.Now())
	request.IsDisabled = true
	request.WasDisabled = true
	assessment := Evaluate([]Request{request})
	result := assessment.Components[0]
	if result.Phase != PhaseDisabled {
		t.Fatalf("phase = %s, want %s", result.Phase, PhaseDisabled)
	}
	if result.Identifier == "" || assessment.Registry.ExtensionPhase(result.Identifier) != PhaseDisabled {
		t.Fatalf("registry phase = %q (identifier %q), want %s", assessment.Registry.ExtensionPhase(result.Identifier), result.Identifier, PhaseDisabled)
	}
	if len(result.Contributions.ObjectClasses) != 0 {
		t.Fatalf("contributions = %+v, want the disabled component to serve nothing", result.Contributions)
	}
	if len(assessment.DeclaredObjectClasses) != 1 ||
		assessment.DeclaredObjectClasses[0].GroupKind().String() != "widgets.example.test/Widget" {
		t.Fatalf("declared classes = %+v, want the withdrawn component's class", assessment.DeclaredObjectClasses)
	}

	installation := &Installation{declared: assessment.DeclaredObjectClasses}
	classes := installation.ReadClasses()
	classes[0].Group = "changed.example.test"
	if got := installation.ReadClasses()[0].Group; got != "widgets.example.test" {
		t.Fatalf("ReadClasses exposed its backing slice: group = %q", got)
	}
}

// TestStatusForWritesAndRemovesControllerReady pins KOSD-C-110's condition
// carrier: the computed readiness reaches the stored status, and a component
// that declares no controller drops a stale condition.
func TestStatusForWritesAndRemovesControllerReady(t *testing.T) {
	result := ComponentResult{
		Name:       "demo",
		Generation: 4,
		Phase:      PhaseReady,
		Health:     v1beta1.HealthStateHealthy,
		Contributions: Contributions{
			Controllers: []Controller{{ID: "widget"}},
		},
		ControllerReady: &metav1.Condition{
			Status:  metav1.ConditionFalse,
			Reason:  ReasonControllerStarting,
			Message: "等待控制器运行实例就绪",
		},
	}
	status := StatusFor(result, nil)
	condition, found := state.Find(status.Conditions, ConditionControllerReady)
	if !found {
		t.Fatal("status has no ControllerReady condition")
	}
	if condition.Status != metav1.ConditionFalse || condition.Reason != ReasonControllerStarting {
		t.Fatalf("ControllerReady = %s/%s, want False/%s", condition.Status, condition.Reason, ReasonControllerStarting)
	}
	if condition.ObservedGeneration != 4 {
		t.Fatalf("observed generation = %d, want 4", condition.ObservedGeneration)
	}

	result.Contributions.Controllers = nil
	result.ControllerReady = nil
	status = StatusFor(result, status.Conditions)
	if stale, found := state.Find(status.Conditions, ConditionControllerReady); found {
		t.Fatalf("a controller-less component kept the stale condition: %+v", stale)
	}
}

// staticReadiness returns one fixed condition, standing in for the kernel's
// runtime manager.
type staticReadiness struct {
	condition *metav1.Condition
}

// ControllerReady implements ControllerReadiness.
func (s staticReadiness) ControllerReady(context.Context, ComponentResult) *metav1.Condition {
	return s.condition
}

// TestInstallerReadinessDegradesAnActiveContribution pins KOSD-C-110: a
// declared controller whose backend is not ready degrades the component while
// keeping its contributions active, and records the reason.
func TestInstallerReadinessDegradesAnActiveContribution(t *testing.T) {
	assessment := Assessment{Components: []ComponentResult{{
		Name:       "demo",
		Generation: 2,
		Phase:      PhaseReady,
		Health:     v1beta1.HealthStateHealthy,
		Contributions: Contributions{
			Controllers: []Controller{{ID: "widget"}},
		},
	}}}
	installer := &Installer{Readiness: staticReadiness{condition: &metav1.Condition{
		Status:  metav1.ConditionFalse,
		Reason:  ReasonControllerUnavailable,
		Message: "控制器调和入口不可达",
	}}}
	installer.applyControllerReadiness(context.Background(), &assessment)
	result := assessment.Components[0]
	if result.Phase != PhaseDegraded || result.Health != v1beta1.HealthStateDegraded {
		t.Fatalf("degraded result = %s/%s", result.Phase, result.Health)
	}
	if result.ControllerReady == nil || result.ControllerReady.Reason != ReasonControllerUnavailable {
		t.Fatalf("readiness = %+v", result.ControllerReady)
	}
	status := StatusFor(result, nil)
	condition, found := state.Find(status.Conditions, ConditionControllerReady)
	if !found || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonControllerUnavailable {
		t.Fatalf("stored ControllerReady = %+v (found %v)", condition, found)
	}
}

// TestInstallerReadinessReportsAStoppedController pins KOSD-C-111: a disabled
// component still writes its controller stopped; the previous condition must
// not survive a stop.
func TestInstallerReadinessReportsAStoppedController(t *testing.T) {
	assessment := Assessment{Components: []ComponentResult{{
		Name:       "demo",
		Generation: 3,
		Phase:      PhaseDisabled,
		Health:     v1beta1.HealthStateUnavailable,
		Contributions: Contributions{
			Controllers: []Controller{{ID: "widget"}},
		},
	}}}
	installer := &Installer{Readiness: staticReadiness{condition: &metav1.Condition{
		Status:  metav1.ConditionFalse,
		Reason:  ReasonControllerStopped,
		Message: "控制器已停用，不再派发轮次",
	}}}
	installer.applyControllerReadiness(context.Background(), &assessment)
	result := assessment.Components[0]
	if result.Phase != PhaseDisabled {
		t.Fatalf("stopped component phase = %s, want Disabled", result.Phase)
	}
	status := StatusFor(result, nil)
	condition, found := state.Find(status.Conditions, ConditionControllerReady)
	if !found || condition.Status != metav1.ConditionFalse || condition.Reason != ReasonControllerStopped {
		t.Fatalf("stored ControllerReady = %+v (found %v), want False/%s", condition, found, ReasonControllerStopped)
	}
}
