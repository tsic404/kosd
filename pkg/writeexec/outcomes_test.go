package writeexec

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

func outcomeClient(url string) *Client {
	return &Client{
		URL: url, CallerToken: "caller",
		Session: func(context.Context) (string, string, string, bool) {
			return "owner", string(write.RoleOwner), testToken, true
		},
	}
}

func ordinaryOutcomeWrite() controlplane.ExtensionWrite {
	writeValue := extensionWrite()
	writeValue.InstallUID = "component-uid-1"
	return writeValue
}

// registerForTest performs the explicit pre-dispatch ledger registration the
// control plane commits a dispatch permit for (KOSD-C-105, KOSD-C-128).
func registerForTest(t *testing.T, client *Client, write *controlplane.ExtensionWrite) {
	t.Helper()
	generation, err := client.RegisterWrite(context.Background(), *write, 0)
	if err != nil {
		t.Fatalf("register write: %v", err)
	}
	write.Generation = generation
}

// TestWriteOutcome__RecordedWriteSurvivesExecutorReplacement covers
// KOSD-C-128: an ordinary bound write's answer is retained under its write ID
// and can be read back by a replacement executor with the same binding,
// without resubmitting the write.
func TestWriteOutcome__RecordedWriteSurvivesExecutorReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	outcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open outcome store: %v", err)
	}
	original, dynamicClient := testServer(t, desktopComponent())
	original.Outcomes = outcomes
	gateway := httptest.NewServer(original)
	defer gateway.Close()

	writeValue := ordinaryOutcomeWrite()
	writeValue.WriteID = "write-outcome-1"
	registerForTest(t, outcomeClient(gateway.URL), &writeValue)
	uid, failure := outcomeClient(gateway.URL).Submit(context.Background(), writeValue)
	if failure != nil {
		t.Fatalf("submit create: %v", failure.Message)
	}
	if stored := storedEntry(t, dynamicClient, "entry-one"); uid != stored.GetUID() {
		t.Fatalf("created UID = %q, want %q", uid, stored.GetUID())
	}

	reloaded, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("reload outcome store: %v", err)
	}
	replacement, _ := testServer(t, desktopComponent())
	replacement.Outcomes = reloaded
	replacementGateway := httptest.NewServer(replacement)
	defer replacementGateway.Close()
	recoveryClient := outcomeClient(replacementGateway.URL)

	recoveredUID, recoverFailure, found := recoveryClient.RecoverWrite(context.Background(), writeValue)
	if !found || recoverFailure != nil || recoveredUID != uid {
		t.Fatalf("recover write = (%q, %v, %v), want (%q, nil, true)",
			recoveredUID, recoverFailure, found, uid)
	}
	wrongName := writeValue
	wrongName.Ref.Name = "entry-other"
	if _, _, found := recoveryClient.RecoverWrite(context.Background(), wrongName); found {
		t.Fatal("recovery matched a different object binding")
	}
	wrongVerb := writeValue
	wrongVerb.Verb = controlplane.VerbUpdate
	if _, _, found := recoveryClient.RecoverWrite(context.Background(), wrongVerb); found {
		t.Fatal("recovery matched a different operation")
	}
}

// TestWriteOutcome__OverlappingExecutorsShareAtomicOutcomeFile covers
// KOSD-C-138: two executor instances opened on the same outcome path before
// either records must each see the other's records, so an overlapping handoff
// neither loses the old delete answer nor overwrites it with a new one.
func TestWriteOutcome__OverlappingExecutorsShareAtomicOutcomeFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	first, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open first outcome store: %v", err)
	}
	second, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open overlapping outcome store: %v", err)
	}
	recordA := OutcomeRecord{
		Key: "delete-a", Verb: VerbDelete, Outcome: "deleted",
		Namespace: "kos-system", Name: "legacy-a", TargetUID: "uid-a",
	}
	recordB := OutcomeRecord{
		Key: "create-b", Verb: VerbCreate, Outcome: "succeeded",
		Namespace: "kos-system", Name: "entry-b", WriteID: "write-b",
	}
	if err := first.Record(context.Background(), recordA); err != nil {
		t.Fatalf("record A through first executor: %v", err)
	}
	got, found, err := second.Lookup(context.Background(), "delete-a")
	if err != nil || !found || got != recordA {
		t.Fatalf("overlapping executor lookup A = (%+v, %v, %v), want %+v", got, found, err, recordA)
	}
	if err := second.Record(context.Background(), recordB); err != nil {
		t.Fatalf("record B through overlapping executor: %v", err)
	}
	reloaded, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("reload outcome store: %v", err)
	}
	for _, want := range []OutcomeRecord{recordA, recordB} {
		got, found, err := reloaded.Lookup(context.Background(), want.Key)
		if err != nil || !found || got != want {
			t.Fatalf("reloaded lookup %s = (%+v, %v, %v), want %+v", want.Key, got, found, err, want)
		}
	}
}

// TestWriteOutcome__RetainsUnknownAndRefusedAnswers covers KOSD-C-128: the
// executor retains an unconfirmed answer as unknown side effects and a
// confirmed refusal as no side effects, so recovery keeps or finishes the
// admitted write's drain lease accordingly.
func TestWriteOutcome__RetainsUnknownAndRefusedAnswers(t *testing.T) {
	unknownServer, dynamicClient := testServer(t, desktopComponent())
	unknownServer.Outcomes, _ = NewFileOutcomeStore(filepath.Join(t.TempDir(), "unknown.json"))
	dynamicClient.PrependReactor("create", testResource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("storage timeout")
	})
	unknownGateway := httptest.NewServer(unknownServer)
	defer unknownGateway.Close()
	unknownWrite := ordinaryOutcomeWrite()
	unknownWrite.WriteID = "write-unknown"
	registerForTest(t, outcomeClient(unknownGateway.URL), &unknownWrite)
	_, failure := outcomeClient(unknownGateway.URL).Submit(context.Background(), unknownWrite)
	if failure == nil || failure.SideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("unknown submit failure = %+v, want unknown side effects", failure)
	}
	_, recoverFailure, found := outcomeClient(unknownGateway.URL).RecoverWrite(context.Background(), unknownWrite)
	if !found || recoverFailure == nil || recoverFailure.SideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("recover unknown = (%v, %v), want found with unknown side effects", recoverFailure, found)
	}

	refusedServer, _ := testServer(t, desktopComponent())
	refusedServer.Outcomes, _ = NewFileOutcomeStore(filepath.Join(t.TempDir(), "refused.json"))
	refusedGateway := httptest.NewServer(refusedServer)
	defer refusedGateway.Close()
	refusedClient := outcomeClient(refusedGateway.URL)
	first := ordinaryOutcomeWrite()
	first.WriteID = "write-first"
	registerForTest(t, refusedClient, &first)
	if _, failure := refusedClient.Submit(context.Background(), first); failure != nil {
		t.Fatalf("first create: %v", failure.Message)
	}
	second := ordinaryOutcomeWrite()
	second.WriteID = "write-conflict"
	registerForTest(t, refusedClient, &second)
	_, failure = refusedClient.Submit(context.Background(), second)
	if failure == nil || failure.Code != controlplane.CodeConflict || failure.SideEffects != controlplane.SideEffectsNone {
		t.Fatalf("conflict submit failure = %+v, want a confirmed conflict", failure)
	}
	_, recoverFailure, found = refusedClient.RecoverWrite(context.Background(), second)
	if !found || recoverFailure == nil || recoverFailure.Code != controlplane.CodeConflict ||
		recoverFailure.SideEffects != controlplane.SideEffectsNone {
		t.Fatalf("recover conflict = (%v, %v), want found with a confirmed conflict", recoverFailure, found)
	}
}
