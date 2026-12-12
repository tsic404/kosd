package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/endpoint"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// programReadTime is the clock every launch projection case reads on.
var programReadTime = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// programApplication builds one stored Application with the lifecycle facts the
// launch projection reads. A serving instance reports Healthy unless a case
// overrides it with programHealth.
func programApplication(namespace, name, phase string, applied bool) map[string]any {
	object := object("Application", namespace, name, nil, nil)
	metadata := object["metadata"].(map[string]any)
	metadata["uid"] = name + "-" + namespace + "-uid"
	object["spec"] = map[string]any{
		"namespace": namespace,
		"owner":     "alice",
		"visibility": map[string]any{
			"members": []any{"alice"},
		},
	}
	status := map[string]any{
		"phase":  phase,
		"health": map[string]any{"state": string(v1beta1.HealthStateHealthy)},
	}
	if applied {
		status["applied"] = map[string]any{"specDigest": "sha256:applied"}
	}
	object["status"] = status
	return object
}

// programHealth replaces the health state of one stored Application.
func programHealth(application map[string]any, state v1beta1.HealthState) map[string]any {
	application["status"].(map[string]any)["health"] = map[string]any{"state": string(state)}
	return application
}

// programEndpoint builds one stored Endpoint with the observed conditions the
// launch projection reads.
func programEndpoint(namespace, name, targetApp string, kind v1beta1.EndpointKind, host, path string, tls bool, conditions ...metav1.Condition) map[string]any {
	object := object("Endpoint", namespace, name, nil, nil)
	spec := map[string]any{"kind": string(kind), "targetApp": targetApp}
	if host != "" {
		spec["host"] = host
	}
	if path != "" {
		spec["path"] = path
	}
	if tls {
		spec["tls"] = map[string]any{}
	}
	object["spec"] = spec
	observed := make([]any, 0, len(conditions))
	for _, condition := range conditions {
		observed = append(observed, map[string]any{
			"type":               condition.Type,
			"status":             string(condition.Status),
			"reason":             condition.Reason,
			"message":            condition.Message,
			"lastTransitionTime": programReadTime.Format(time.RFC3339),
		})
	}
	if len(observed) > 0 {
		object["status"] = map[string]any{"conditions": observed}
	}
	return object
}

// admittedEndpoint is the condition of an entry KOSD-C-43 admitted.
func admittedEndpoint() metav1.Condition {
	return metav1.Condition{
		Type: api.ConditionReconciled, Status: metav1.ConditionTrue,
		Reason: "Applied", Message: "endpoint admitted",
	}
}

// pausedEndpoint is the C-66 condition of an entry whose target is stopped.
func pausedEndpoint() metav1.Condition {
	return metav1.Condition{
		Type: endpoint.ConditionApplicationPaused, Status: metav1.ConditionTrue,
		Reason: endpoint.ReasonApplicationPaused, Message: "应用已暂停",
	}
}

// certificateCondition is C-46's observed certificate state.
func certificateCondition(ready bool, message string) metav1.Condition {
	status := metav1.ConditionFalse
	if ready {
		status = metav1.ConditionTrue
	}
	return metav1.Condition{
		Type: endpoint.ConditionCertificateReady, Status: status,
		Reason: endpoint.ReasonCertificateServed, Message: message,
	}
}

// programHider hides the objects a case names from the read predicate (C-59).
type programHider struct {
	hidden map[ObjectRef]bool
}

// Decide implements Authorizer.
func (h programHider) Decide(_ context.Context, request Request) (Grant, error) {
	if h.hidden[request.Ref] {
		return Grant{}, ErrHidden
	}
	return Grant{}, nil
}

// programRefuser refuses every request with one seam answer, so a case can
// check what the route does when the identity is not admitted.
type programRefuser struct {
	err error
}

// Decide implements Authorizer.
func (r programRefuser) Decide(context.Context, Request) (Grant, error) {
	return Grant{}, r.err
}

// programSource serves one case's objects and can fail a single class, which
// keeps a half-read projection from looking like a complete one.
type programSource struct {
	objects  []ObservedObject
	failKind string
}

// List implements ObjectSource.
func (s programSource) List(_ context.Context, objectType ObjectType, namespace string) ([]ObservedObject, error) {
	if objectType.Kind == s.failKind {
		return nil, errors.New("the cluster API is unreachable")
	}
	matched := make([]ObservedObject, 0, len(s.objects))
	for _, object := range s.objects {
		if text(object.Object["kind"]) != objectType.Kind {
			continue
		}
		if namespace != "" && nestedText(object.Object, "metadata", "namespace") != namespace {
			continue
		}
		matched = append(matched, object)
	}
	return matched, nil
}

// Get implements ObjectSource.
func (s programSource) Get(_ context.Context, objectType ObjectType, namespace, name string) (ObservedObject, error) {
	for _, object := range s.objects {
		if text(object.Object["kind"]) != objectType.Kind || nestedText(object.Object, "metadata", "name") != name {
			continue
		}
		if namespace != "" && nestedText(object.Object, "metadata", "namespace") != namespace {
			continue
		}
		return object, nil
	}
	return ObservedObject{}, errors.New("object not found")
}

// storedAt wraps one object with its observation time.
func storedAt(object map[string]any, observedAt time.Time) ObservedObject {
	return ObservedObject{Object: object, ObservedAt: observedAt}
}

// programServer builds the API over the given source and authorization seam.
func programServer(t *testing.T, source ObjectSource, authorizer Authorizer) *Server {
	t.Helper()
	server, err := New(Config{
		Dynamic:    seededDynamic(t),
		Source:     source,
		Authorizer: authorizer,
		Now:        func() time.Time { return programReadTime },
	})
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

// launchProjection reads the launch projection through the route.
func launchProjection(t *testing.T, server *Server) programListResponse {
	t.Helper()
	recorder := routingCall(t, server, http.MethodGet, "/api/v1/programs", nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	answer := programListResponse{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the launch projection %q: %v", recorder.Body, err)
	}
	return answer
}

// programNamed returns the projected instance of one namespace and name.
func programNamed(t *testing.T, answer programListResponse, namespace, name string) ProgramProjection {
	t.Helper()
	for _, item := range answer.Items {
		if item.Namespace == namespace && item.Name == name {
			return item
		}
	}
	t.Fatalf("the projection carries no instance %s/%s: %+v", namespace, name, answer.Items)
	return ProgramProjection{}
}

// TestProgramsProjection__listsOnlyInstancesThatReachedReady covers KOSD-C-119:
// a catalogue entry or an accepted install that never became Ready is not an
// installed program, while a completed install is.
func TestProgramsProjection__listsOnlyInstancesThatReachedReady(t *testing.T) {
	placeholder := programApplication("apps", "accepted", "Ready", true)
	placeholder["metadata"].(map[string]any)["labels"] = map[string]any{PlaceholderLabel: "accepted"}
	placeholderEntry := programEndpoint("apps", "accepted-web", "accepted", v1beta1.EndpointKindHTTPHost, "accepted.apps.test", "", false, admittedEndpoint())
	placeholderEntry["metadata"].(map[string]any)["labels"] = map[string]any{PlaceholderLabel: "accepted"}
	source := &programSource{objects: []ObservedObject{
		storedAt(placeholder, programReadTime),
		storedAt(placeholderEntry, programReadTime),
		storedAt(programApplication("apps", "blog", "Ready", true), programReadTime),
		storedAt(programApplication("apps", "installing", "Installing", false), programReadTime),
		storedAt(programApplication("apps", "queued", "Pending", false), programReadTime),
		storedAt(programApplication("apps", "broken", "Failed", false), programReadTime),
	}}
	answer := launchProjection(t, programServer(t, source, AllowAll{}))

	if len(answer.Items) != 1 {
		t.Fatalf("items = %+v, want only the ready instance", answer.Items)
	}
	item := answer.Items[0]
	if item.Ref.Kind != "Application" || item.Ref.Namespace != "apps" || item.Ref.Name != "blog" {
		t.Fatalf("ref = %+v, want the ready instance", item.Ref)
	}
	if item.UID != "blog-apps-uid" || item.Name != "blog" || item.Namespace != "apps" {
		t.Fatalf("item = %+v, want the stable instance identity", item)
	}
	if item.Phase != "Ready" {
		t.Fatalf("phase = %q, want Ready", item.Phase)
	}
	if item.SourceType != ProgramSourceType {
		t.Fatalf("sourceType = %q, want %q", item.SourceType, ProgramSourceType)
	}
	if !item.ObservedAt.Equal(programReadTime) || item.Stale {
		t.Fatalf("observedAt = %v stale = %v, want the fresh observation", item.ObservedAt, item.Stale)
	}
	if item.Web.State != ProgramWebUnpublished || len(item.Web.Entries) != 0 || item.Web.Reason == "" {
		t.Fatalf("web = %+v, want an unpublished instance with a reason", item.Web)
	}
}

// TestProgramsProjection__keepsInstancesThroughUpgradeAndUninstallWindows
// covers KOSD-C-119: upgrading, rolling back and uninstalling keep the instance
// and its phase, and the instance leaves once its object is gone.
func TestProgramsProjection__keepsInstancesThroughUpgradeAndUninstallWindows(t *testing.T) {
	source := &programSource{objects: []ObservedObject{
		storedAt(programApplication("apps", "rolling", "Upgrading", true), programReadTime),
		storedAt(programApplication("apps", "removing", "Uninstalling", true), programReadTime),
		storedAt(programApplication("apps", "legacy-removal", "Uninstalling", false), programReadTime),
	}}
	answer := launchProjection(t, programServer(t, source, AllowAll{}))

	if len(answer.Items) != 3 {
		t.Fatalf("items = %+v, want the three retained instances", answer.Items)
	}
	for name, phase := range map[string]string{
		"rolling": "Upgrading", "removing": "Uninstalling", "legacy-removal": "Uninstalling",
	} {
		item := programNamed(t, answer, "apps", name)
		if item.Phase != phase {
			t.Fatalf("%s phase = %q, want %q", name, item.Phase, phase)
		}
	}

	// The uninstall finished: the object is gone, so the next read no longer
	// returns it while the other instance stays (KOSD-C-119).
	source.objects = source.objects[:1]
	after := launchProjection(t, programServer(t, source, AllowAll{}))
	if len(after.Items) != 1 || after.Items[0].Name != "rolling" {
		t.Fatalf("items after the uninstall completed = %+v, want only the surviving instance", after.Items)
	}
}

// TestProgramsProjection__returnsSameNameInstancesSeparately covers KOSD-C-119:
// two instances of one program stay distinct and each resolves its own entry,
// including an endpoint that targets another instance or lives elsewhere.
func TestProgramsProjection__returnsSameNameInstancesSeparately(t *testing.T) {
	source := &programSource{objects: []ObservedObject{
		storedAt(programApplication("team-a", "immich", "Ready", true), programReadTime),
		storedAt(programApplication("team-b", "immich", "Ready", true), programReadTime),
		storedAt(programEndpoint("team-a", "immich-web", "immich", v1beta1.EndpointKindHTTPHost, "immich-a.apps.test", "", false, admittedEndpoint()), programReadTime),
		storedAt(programEndpoint("team-b", "immich-web", "immich", v1beta1.EndpointKindHTTPHost, "immich-b.apps.test", "", false, admittedEndpoint()), programReadTime),
		storedAt(programEndpoint("team-a", "other-web", "other", v1beta1.EndpointKindHTTPHost, "other.apps.test", "", false, admittedEndpoint()), programReadTime),
		storedAt(programEndpoint("team-c", "elsewhere", "immich", v1beta1.EndpointKindHTTPHost, "elsewhere.apps.test", "", false, admittedEndpoint()), programReadTime),
	}}
	answer := launchProjection(t, programServer(t, source, AllowAll{}))

	if len(answer.Items) != 2 {
		t.Fatalf("items = %+v, want the two instances of one name", answer.Items)
	}
	first := programNamed(t, answer, "team-a", "immich")
	second := programNamed(t, answer, "team-b", "immich")
	if first.Ref == second.Ref {
		t.Fatalf("refs = %+v, want distinct instance references", first.Ref)
	}
	if len(first.Web.Entries) != 1 || first.Web.Entries[0].URL != "http://immich-a.apps.test/" {
		t.Fatalf("team-a entries = %+v, want only its own endpoint", first.Web.Entries)
	}
	if len(second.Web.Entries) != 1 || second.Web.Entries[0].URL != "http://immich-b.apps.test/" {
		t.Fatalf("team-b entries = %+v, want only its own endpoint", second.Web.Entries)
	}
}

// TestProgramsProjection__dropsInstancesTheSessionMayNotSee covers KOSD-C-59:
// a hidden instance and its entries never appear, while a visible one and its
// entries stay.
func TestProgramsProjection__dropsInstancesTheSessionMayNotSee(t *testing.T) {
	hidden := ObjectRef{Group: api.Group, Kind: "Application", Namespace: "apps", Name: "private"}
	source := &programSource{objects: []ObservedObject{
		storedAt(programApplication("apps", "public", "Ready", true), programReadTime),
		storedAt(programApplication("apps", "private", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "public-web", "public", v1beta1.EndpointKindHTTPHost, "public.apps.test", "", false, admittedEndpoint()), programReadTime),
		storedAt(programEndpoint("apps", "private-web", "private", v1beta1.EndpointKindHTTPHost, "private.apps.test", "", false, admittedEndpoint()), programReadTime),
	}}
	answer := launchProjection(t, programServer(t, source, programHider{hidden: map[ObjectRef]bool{hidden: true}}))

	if len(answer.Items) != 1 || answer.Items[0].Name != "public" {
		t.Fatalf("items = %+v, want only the visible instance", answer.Items)
	}
	if len(answer.Items[0].Web.Entries) != 1 || answer.Items[0].Web.Entries[0].URL != "http://public.apps.test/" {
		t.Fatalf("entries = %+v, want only the visible instance's entry", answer.Items[0].Web.Entries)
	}
}

// TestProgramsProjection__answersTheWebEntryStateOfEachInstance covers
// KOSD-C-119: an instance with no published HTTP(S) entry is unpublished, a
// paused or certificate-less entry is unavailable, and a healthy entry is
// reachable.
func TestProgramsProjection__answersTheWebEntryStateOfEachInstance(t *testing.T) {
	source := &programSource{objects: []ObservedObject{
		storedAt(programApplication("apps", "noportal", "Ready", true), programReadTime),
		storedAt(programApplication("apps", "draft", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "draft-web", "draft", v1beta1.EndpointKindHTTPHost, "draft.apps.test", "", false), programReadTime),
		storedAt(programApplication("apps", "l4only", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "l4only-web", "l4only", v1beta1.EndpointKindTCP, "", "", false), programReadTime),
		storedAt(programApplication("apps", "files", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "files-web", "files", v1beta1.EndpointKindHTTPHost, "files.apps.test", "", false, admittedEndpoint()), programReadTime),
		storedAt(programApplication("apps", "docs", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "docs-web", "docs", v1beta1.EndpointKindHTTPPath, "docs.apps.test", "/ui", true,
			admittedEndpoint(), certificateCondition(true, "证书由 kos 签发")), programReadTime),
		storedAt(programApplication("apps", "stopped", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "stopped-web", "stopped", v1beta1.EndpointKindHTTPHost, "stopped.apps.test", "", false,
			admittedEndpoint(), pausedEndpoint()), programReadTime),
		storedAt(programApplication("apps", "waiting", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "waiting-web", "waiting", v1beta1.EndpointKindHTTPHost, "waiting.apps.test", "", true,
			admittedEndpoint(), certificateCondition(false, "证书未就绪：CertificateMissing")), programReadTime),
		storedAt(programHealth(programApplication("apps", "failed", "Failed", true), v1beta1.HealthStateUnavailable), programReadTime),
		storedAt(programEndpoint("apps", "failed-web", "failed", v1beta1.EndpointKindHTTPHost, "failed.apps.test", "", false,
			admittedEndpoint()), programReadTime),
		storedAt(programHealth(programApplication("apps", "sick", "Ready", true), v1beta1.HealthStateUnavailable), programReadTime),
		storedAt(programEndpoint("apps", "sick-web", "sick", v1beta1.EndpointKindHTTPHost, "sick.apps.test", "", false,
			admittedEndpoint()), programReadTime),
		storedAt(programHealth(programApplication("apps", "unobserved", "Ready", true), v1beta1.HealthStateUnknown), programReadTime),
		storedAt(programEndpoint("apps", "unobserved-web", "unobserved", v1beta1.EndpointKindHTTPHost, "unobserved.apps.test", "", false,
			admittedEndpoint()), programReadTime),
		storedAt(programHealth(programApplication("apps", "degraded", "Ready", true), v1beta1.HealthStateDegraded), programReadTime),
		storedAt(programEndpoint("apps", "degraded-web", "degraded", v1beta1.EndpointKindHTTPHost, "degraded.apps.test", "", false,
			admittedEndpoint()), programReadTime),
		storedAt(programApplication("apps", "mixed", "Ready", true), programReadTime),
		storedAt(programEndpoint("apps", "mixed-paused", "mixed", v1beta1.EndpointKindHTTPHost, "mixed-a.apps.test", "", false,
			admittedEndpoint(), pausedEndpoint()), programReadTime),
		storedAt(programEndpoint("apps", "mixed-ready", "mixed", v1beta1.EndpointKindHTTPPath, "mixed.apps.test", "/ready", false,
			admittedEndpoint()), programReadTime),
	}}
	answer := launchProjection(t, programServer(t, source, AllowAll{}))

	for name, want := range map[string]string{
		"noportal":   ProgramWebUnpublished,
		"draft":      ProgramWebUnpublished,
		"l4only":     ProgramWebUnpublished,
		"files":      ProgramWebReachable,
		"docs":       ProgramWebReachable,
		"stopped":    ProgramWebUnavailable,
		"waiting":    ProgramWebUnavailable,
		"mixed":      ProgramWebReachable,
		"failed":     ProgramWebUnavailable,
		"sick":       ProgramWebUnavailable,
		"unobserved": ProgramWebUnavailable,
		"degraded":   ProgramWebReachable,
	} {
		item := programNamed(t, answer, "apps", name)
		if item.Web.State != want {
			t.Fatalf("%s web state = %q, want %q", name, item.Web.State, want)
		}
	}

	files := programNamed(t, answer, "apps", "files")
	if len(files.Web.Entries) != 1 || files.Web.Entries[0].URL != "http://files.apps.test/" ||
		files.Web.Entries[0].State != ProgramWebReachable || files.Web.Entries[0].Reason != "" {
		t.Fatalf("files entry = %+v, want the reachable HTTP entry", files.Web.Entries)
	}
	docs := programNamed(t, answer, "apps", "docs")
	if len(docs.Web.Entries) != 1 || docs.Web.Entries[0].URL != "https://docs.apps.test/ui" ||
		docs.Web.Entries[0].State != ProgramWebReachable {
		t.Fatalf("docs entry = %+v, want the reachable HTTPS path entry", docs.Web.Entries)
	}
	stopped := programNamed(t, answer, "apps", "stopped")
	if len(stopped.Web.Entries) != 1 || !strings.Contains(stopped.Web.Entries[0].Reason, "暂停") ||
		!strings.Contains(stopped.Web.Reason, "暂停") {
		t.Fatalf("stopped web = %+v, want the paused reason", stopped.Web)
	}
	waiting := programNamed(t, answer, "apps", "waiting")
	if len(waiting.Web.Entries) != 1 || !strings.Contains(waiting.Web.Entries[0].Reason, "证书未就绪") {
		t.Fatalf("waiting web = %+v, want the certificate reason", waiting.Web)
	}
	for name, want := range map[string]string{
		"failed": "Failed", "sick": "不可用", "unobserved": "未知",
	} {
		item := programNamed(t, answer, "apps", name)
		if len(item.Web.Entries) != 1 || !strings.Contains(item.Web.Entries[0].Reason, want) ||
			!strings.Contains(item.Web.Reason, want) {
			t.Fatalf("%s web = %+v, want the target reason %q", name, item.Web, want)
		}
	}
	mixed := programNamed(t, answer, "apps", "mixed")
	if len(mixed.Web.Entries) != 2 {
		t.Fatalf("mixed entries = %+v, want both published entries", mixed.Web.Entries)
	}
	reachable := 0
	for _, entry := range mixed.Web.Entries {
		if entry.State == ProgramWebReachable {
			reachable++
		}
	}
	if reachable != 1 {
		t.Fatalf("mixed reachable entries = %d, want one", reachable)
	}
}

// TestProgramsProjection__marksAPublishedEntryUnavailableWhenTheTargetFailed
// covers KOSD-C-119: a failed upgrade rollback keeps status.applied, and the
// endpoint it published can still report Reconciled=True with a ready
// certificate, but the target application cannot serve. The entry must be
// Unavailable with the target's reason instead of Reachable.
func TestProgramsProjection__marksAPublishedEntryUnavailableWhenTheTargetFailed(t *testing.T) {
	failed := programHealth(programApplication("apps", "shop", "Failed", true), v1beta1.HealthStateUnavailable)
	source := &programSource{objects: []ObservedObject{
		storedAt(failed, programReadTime),
		storedAt(programEndpoint("apps", "shop-web", "shop", v1beta1.EndpointKindHTTPHost, "shop.apps.test", "", true,
			admittedEndpoint(), certificateCondition(true, "证书由 kos 签发")), programReadTime),
	}}
	item := programNamed(t, launchProjection(t, programServer(t, source, AllowAll{})), "apps", "shop")

	if item.Phase != "Failed" {
		t.Fatalf("phase = %q, want the failed phase", item.Phase)
	}
	if item.Web.State != ProgramWebUnavailable {
		t.Fatalf("web state = %q, want %q", item.Web.State, ProgramWebUnavailable)
	}
	if len(item.Web.Entries) != 1 {
		t.Fatalf("entries = %+v, want the published entry kept as unavailable", item.Web.Entries)
	}
	entry := item.Web.Entries[0]
	if entry.State != ProgramWebUnavailable || !strings.Contains(entry.Reason, "Failed") {
		t.Fatalf("entry = %+v, want an unavailable entry with the target's reason", entry)
	}
}

// TestProgramsProjection__answersAReadFailureWithTheEnvelope covers KOSD-C-12
// and KOSD-C-119: a cluster read that fails explains itself, and a half-read
// projection fails instead of reporting every instance as unpublished.
func TestProgramsProjection__answersAReadFailureWithTheEnvelope(t *testing.T) {
	for name, failure := range map[string]string{
		"applications": "Application",
		"endpoints":    "Endpoint",
	} {
		t.Run(name, func(t *testing.T) {
			source := &programSource{
				failKind: failure,
				objects: []ObservedObject{
					storedAt(programApplication("apps", "files", "Ready", true), programReadTime),
					storedAt(programEndpoint("apps", "files-web", "files", v1beta1.EndpointKindHTTPHost, "files.apps.test", "", false, admittedEndpoint()), programReadTime),
				},
			}
			recorder := routingCall(t, programServer(t, source, AllowAll{}), http.MethodGet, "/api/v1/programs", nil)
			if recorder.Code != http.StatusBadGateway {
				t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadGateway, recorder.Body)
			}
			failure := routingFailure(t, recorder)
			if failure.Code != CodeClusterUnavailable || failure.Stage != StageRead || !failure.Retryable {
				t.Fatalf("failure = %+v, want the cluster read failure", failure)
			}
			if strings.Contains(recorder.Body.String(), `"items"`) {
				t.Fatalf("the failure carries a projection: %s", recorder.Body)
			}
		})
	}
}

// TestProgramsProjection__marksAnOldObservationStale covers KOSD-C-13: the item
// keeps the observation time and carries the stale marker past the threshold.
func TestProgramsProjection__marksAnOldObservationStale(t *testing.T) {
	source := &programSource{objects: []ObservedObject{
		storedAt(programApplication("apps", "blog", "Ready", true), programReadTime.Add(-StaleThreshold-time.Second)),
	}}
	item := programNamed(t, launchProjection(t, programServer(t, source, AllowAll{})), "apps", "blog")
	if !item.Stale {
		t.Fatalf("stale = false, want the stale marker")
	}
	if !item.ObservedAt.Equal(programReadTime.Add(-StaleThreshold - time.Second)) {
		t.Fatalf("observedAt = %v, want the source's observation", item.ObservedAt)
	}
}

// TestProgramsProjection__failsOnAnUnreadableEntry covers KOSD-C-119: an entry
// the projection cannot decode is a read failure with a reason, not a silently
// unpublished instance.
func TestProgramsProjection__failsOnAnUnreadableEntry(t *testing.T) {
	broken := programEndpoint("apps", "broken-web", "files", v1beta1.EndpointKindHTTPHost, "files.apps.test", "", false, admittedEndpoint())
	broken["status"] = map[string]any{"conditions": "not-a-condition-list"}
	source := &programSource{objects: []ObservedObject{
		storedAt(programApplication("apps", "files", "Ready", true), programReadTime),
		storedAt(broken, programReadTime),
	}}
	recorder := routingCall(t, programServer(t, source, AllowAll{}), http.MethodGet, "/api/v1/programs", nil)
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusInternalServerError, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInternal || failure.Stage != StageRead {
		t.Fatalf("failure = %+v, want the internal read failure", failure)
	}
}

// TestProgramsProjection__failsOnAnUnreadableInstance covers KOSD-C-119: an
// instance whose status the projection cannot decode fails the read with a
// reason instead of disappearing as if it were never installed.
func TestProgramsProjection__failsOnAnUnreadableInstance(t *testing.T) {
	broken := programApplication("apps", "files", "Ready", true)
	broken["status"] = map[string]any{"phase": map[string]any{}}
	source := &programSource{objects: []ObservedObject{
		storedAt(broken, programReadTime),
	}}
	recorder := routingCall(t, programServer(t, source, AllowAll{}), http.MethodGet, "/api/v1/programs", nil)
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusInternalServerError, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInternal || failure.Stage != StageRead {
		t.Fatalf("failure = %+v, want the internal read failure", failure)
	}
}

// TestProgramsProjection__refusesAnIdentityTheSeamRejects covers KOSD-C-59 and
// KOSD-C-12: an identity the authorization seam refuses answers with the
// failure envelope, and an empty projection never stands in for it.
func TestProgramsProjection__refusesAnIdentityTheSeamRejects(t *testing.T) {
	source := &programSource{objects: []ObservedObject{
		storedAt(programApplication("apps", "blog", "Ready", true), programReadTime),
	}}
	recorder := routingCall(t, programServer(t, source, programRefuser{err: errors.New("no role")}),
		http.MethodGet, "/api/v1/programs", nil)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusForbidden, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodePermissionDenied || failure.Stage != StageAuthorize {
		t.Fatalf("failure = %+v, want the authorization failure", failure)
	}
	if strings.Contains(recorder.Body.String(), `"items"`) {
		t.Fatalf("the refusal carries a projection: %s", recorder.Body)
	}
}
