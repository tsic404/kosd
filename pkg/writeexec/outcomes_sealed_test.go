package writeexec

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/legacyremoval"
	"github.com/tsic404/kosd/pkg/write"
)

// fixedSessions serves one fixed session record.
type fixedSessions struct{ stored identity.StoredSession }

func (s fixedSessions) Session(context.Context, string) (identity.StoredSession, error) {
	return s.stored, nil
}

// expireAfterFirstCheckSessions passes the first admission check and reports
// an expired session to the claim-time recheck.
type expireAfterFirstCheckSessions struct {
	stored identity.StoredSession
	mu     sync.Mutex
	calls  int
}

func (s *expireAfterFirstCheckSessions) Session(context.Context, string) (identity.StoredSession, error) {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	if call == 1 {
		return s.stored, nil
	}
	expired := s.stored
	expired.IdleExpiresAt = time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	return expired, nil
}

// countingRevokeSessions passes the first check and returns a disabled session
// to every later check.
type countingRevokeSessions struct {
	stored identity.StoredSession
	mu     sync.Mutex
	calls  int
}

func (s *countingRevokeSessions) Session(context.Context, string) (identity.StoredSession, error) {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	if call == 1 {
		return s.stored, nil
	}
	disabled := s.stored
	disabled.Disabled = true
	return disabled, nil
}

// staleRegisteredStore returns the row it just read even after another
// executor seals it, modelling the stale registered snapshot a racing replica
// holds before its own local refusal.
type staleRegisteredStore struct {
	*FileOutcomeStore
	key         string
	once        sync.Once
	afterLookup func()
}

func (s *staleRegisteredStore) Lookup(ctx context.Context, key string) (OutcomeRecord, bool, error) {
	record, found, err := s.FileOutcomeStore.Lookup(ctx, key)
	if err == nil && found && key == s.key {
		s.once.Do(func() {
			if s.afterLookup != nil {
				s.afterLookup()
			}
		})
	}
	return record, found, err
}

// TestOutcomeSeal__AlreadySealedKeepsOriginalEvidence covers KOSD-C-128: Seal
// reports whether this call completed registered -> sealed and never replaces
// the original refusal evidence when another call already sealed the row.
func TestOutcomeSeal__AlreadySealedKeepsOriginalEvidence(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	first, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open first outcome store: %v", err)
	}
	second, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open second outcome store: %v", err)
	}
	record := OutcomeRecord{Key: "write-seal-evidence", Verb: VerbUpdate, Binding: "binding", OperationBinding: "op"}
	if _, _, err := first.Register(ctx, record); err != nil {
		t.Fatalf("register write: %v", err)
	}
	firstSeal, err := first.Seal(ctx, record.Key, "binding", "op",
		OutcomeRefusal{Status: 403, Code: "permission_denied", Message: "first refusal"})
	if err != nil || !firstSeal.Sealed || firstSeal.Record.RefusalStatus != 403 ||
		firstSeal.Record.RefusalCode != "permission_denied" || firstSeal.Record.RefusalMessage != "first refusal" {
		t.Fatalf("first seal = (%+v, %v), want the persisted first refusal", firstSeal, err)
	}
	secondSeal, err := second.Seal(ctx, record.Key, "binding", "op",
		OutcomeRefusal{Status: 401, Code: "unauthenticated", Message: "second refusal"})
	if err != nil || !secondSeal.Sealed {
		t.Fatalf("second seal = (%+v, %v), want the existing seal", secondSeal, err)
	}
	if secondSeal.Record.RefusalStatus != 403 || secondSeal.Record.RefusalCode != "permission_denied" ||
		secondSeal.Record.RefusalMessage != "first refusal" {
		t.Fatalf("second seal record = %+v, want the original refusal evidence", secondSeal.Record)
	}
	reloaded, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("reopen outcome store: %v", err)
	}
	got, found, err := reloaded.Lookup(ctx, record.Key)
	if err != nil || !found || got.RefusalStatus != 403 ||
		got.RefusalCode != "permission_denied" || got.RefusalMessage != "first refusal" {
		t.Fatalf("reloaded sealed row = (%+v, %v, %v), want the original refusal evidence", got, found, err)
	}

	claimedKey := "write-seal-claimed"
	registeredClaim, _, err := second.Register(ctx, OutcomeRecord{Key: claimedKey, Verb: VerbUpdate, OperationBinding: "op-claimed"})
	if err != nil {
		t.Fatalf("register claimed row: %v", err)
	}
	if _, won, err := second.Claim(ctx, OutcomeRecord{
		Key: claimedKey, Verb: VerbUpdate, OperationBinding: "op-claimed",
		Generation: registeredClaim.Generation, State: OutcomeStateClaimed, Outcome: OutcomePending,
	}); err != nil || !won {
		t.Fatalf("claim row = (%v, %v), want claimed", won, err)
	}
	claimedSeal, err := first.Seal(ctx, claimedKey, "", "op-claimed",
		OutcomeRefusal{Status: 403, Code: "permission_denied", Message: "must not seal"})
	if err != nil || claimedSeal.Sealed {
		t.Fatalf("claimed row seal = (%+v, %v), want not sealed", claimedSeal, err)
	}
}

// TestWriteOutcome__SealedRefusalReplaysOriginalEvidence covers KOSD-C-105 /
// KOSD-C-128: once a row is sealed, every later local refusal with the same
// binding replays the original persisted evidence (or stays pending when the
// evidence is missing) and never calls storage.
func TestWriteOutcome__SealedRefusalReplaysOriginalEvidence(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	storeA, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open first outcome store: %v", err)
	}
	storeB, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open second outcome store: %v", err)
	}
	storeC, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open third outcome store: %v", err)
	}
	const (
		firstRefusalCode    = controlplane.CodePermissionDenied
		firstRefusalMessage = "账号不能提交扩展写入"
	)

	first, dynamicClient := testServer(t, desktopComponent())
	first.Outcomes = storeA
	firstSessions := &revokeAfterFirstCheckSessions{
		stored:  ownerSession(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	first.Sessions = firstSessions
	firstGateway := httptest.NewServer(first)
	defer firstGateway.Close()

	expired := ownerSession()
	expired.IdleExpiresAt = time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	second, _ := testServer(t, desktopComponent())
	second.Dynamic = dynamicClient
	second.Outcomes = storeB
	second.Sessions = fixedSessions{stored: expired}
	secondGateway := httptest.NewServer(second)
	defer secondGateway.Close()

	type answer struct {
		uid     string
		failure *controlplane.Error
	}
	writeValue := ordinaryOutcomeWrite()
	writeValue.WriteID = "write-seal-replay"
	registerForTest(t, outcomeClient(firstGateway.URL), &writeValue)

	sealed := make(chan answer, 1)
	go func() {
		uid, failure := outcomeClient(firstGateway.URL).Submit(ctx, writeValue)
		sealed <- answer{uid: string(uid), failure: failure}
	}()
	<-firstSessions.entered
	close(firstSessions.release)
	firstAnswer := <-sealed
	if firstAnswer.failure == nil || firstAnswer.failure.Code != firstRefusalCode ||
		firstAnswer.failure.Message != firstRefusalMessage {
		t.Fatalf("first refusal = %+v, want %s %q", firstAnswer.failure, firstRefusalCode, firstRefusalMessage)
	}

	_, secondFailure := outcomeClient(secondGateway.URL).Submit(ctx, writeValue)
	if secondFailure == nil || secondFailure.Code != firstRefusalCode || secondFailure.Message != firstRefusalMessage {
		t.Fatalf("second refusal = %+v, want the original sealed evidence", secondFailure)
	}

	// The stale replica read registered before this seal, then reached its own
	// expired-session refusal. Seal must report the existing seal and replay
	// that evidence instead of returning this attempt's error.
	staleValue := ordinaryOutcomeWrite()
	staleValue.WriteID = "write-seal-stale"
	registerForTest(t, outcomeClient(firstGateway.URL), &staleValue)
	readRegistered := make(chan struct{})
	sealedByFirst := make(chan struct{})
	staleStore := &staleRegisteredStore{
		FileOutcomeStore: storeC,
		key:              staleValue.WriteID,
		afterLookup: func() {
			close(readRegistered)
			<-sealedByFirst
		},
	}
	third, _ := testServer(t, desktopComponent())
	third.Dynamic = dynamicClient
	third.Outcomes = staleStore
	third.Sessions = &expireAfterFirstCheckSessions{stored: ownerSession()}
	thirdGateway := httptest.NewServer(third)
	defer thirdGateway.Close()
	first.Sessions = &countingRevokeSessions{stored: ownerSession()}

	staleResult := make(chan answer, 1)
	go func() {
		uid, failure := outcomeClient(thirdGateway.URL).Submit(ctx, staleValue)
		staleResult <- answer{uid: string(uid), failure: failure}
	}()
	select {
	case <-readRegistered:
	case <-time.After(3 * time.Second):
		t.Fatal("stale executor never read the registered row")
	}
	sealAttempt := make(chan answer, 1)
	go func() {
		uid, failure := outcomeClient(firstGateway.URL).Submit(ctx, staleValue)
		sealAttempt <- answer{uid: string(uid), failure: failure}
	}()
	select {
	case got := <-sealAttempt:
		if got.failure == nil || got.failure.Code != firstRefusalCode || got.failure.Message != firstRefusalMessage {
			t.Fatalf("sealing attempt = %+v, want the first refusal", got.failure)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sealing attempt never answered")
	}
	close(sealedByFirst)
	select {
	case got := <-staleResult:
		if got.failure == nil || got.failure.Code != firstRefusalCode || got.failure.Message != firstRefusalMessage {
			t.Fatalf("stale-snapshot refusal = %+v, want the original sealed evidence", got.failure)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stale executor never answered")
	}

	// A sealed row with no persisted refusal evidence stays pending.
	missing := ordinaryOutcomeWrite()
	missing.WriteID = "write-sealed-missing"
	registerForTest(t, outcomeClient(firstGateway.URL), &missing)
	row, found, err := storeA.Lookup(ctx, missing.WriteID)
	if err != nil || !found {
		t.Fatalf("read registered row = (%v, %v), want found", found, err)
	}
	row.State = OutcomeStateSealed
	row.Outcome = "unavailable"
	row.Reason = "sealed_before_call"
	row.RefusalStatus, row.RefusalCode, row.RefusalMessage = 0, "", ""
	if err := storeA.Record(ctx, row); err != nil {
		t.Fatalf("record sealed row without evidence: %v", err)
	}
	_, missingFailure := outcomeClient(secondGateway.URL).Submit(ctx, missing)
	if missingFailure == nil || missingFailure.SideEffects != controlplane.SideEffectsUnknown ||
		missingFailure.Code == firstRefusalCode {
		t.Fatalf("sealed row without evidence = %+v, want unknown/pending", missingFailure)
	}

	// Recovery replays the same persisted refusal evidence.
	reloaded, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("reopen outcome store: %v", err)
	}
	replacement, _ := testServer(t, desktopComponent())
	replacement.Dynamic = dynamicClient
	replacement.Outcomes = reloaded
	replacementGateway := httptest.NewServer(replacement)
	defer replacementGateway.Close()
	state, err := outcomeClient(replacementGateway.URL).RecoverWriteState(ctx, writeValue)
	if err != nil || state.State != controlplane.WriteRecoverySealed || state.Failure == nil ||
		state.Failure.Code != firstRefusalCode || state.Failure.Message != firstRefusalMessage {
		t.Fatalf("sealed recovery state = (%+v, %v), want the original sealed evidence", state, err)
	}
	_, recoverFailure, found := outcomeClient(replacementGateway.URL).RecoverWrite(ctx, writeValue)
	if !found || recoverFailure == nil || recoverFailure.Code != firstRefusalCode ||
		recoverFailure.Message != firstRefusalMessage {
		t.Fatalf("sealed recovery = (%+v, %v), want the original sealed evidence", recoverFailure, found)
	}
	if creates := countCreateActions(dynamicClient); creates != 0 {
		t.Fatalf("sealed refusals created %d objects, want 0", creates)
	}
}

// TestWriteOutcome__UnverifiedCallerCannotReadRetainedResult covers KOSD-C-105:
// a caller that fails the first verification learns nothing from a completed
// dispatch, even when it names the same write ID and binding.
func TestWriteOutcome__UnverifiedCallerCannotReadRetainedResult(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	outcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open outcome store: %v", err)
	}
	good, dynamicClient := testServer(t, desktopComponent())
	good.Outcomes = outcomes
	dynamicClient.PrependReactor("create", testResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		object := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		object.SetUID("uid-retained-leak")
		object.SetResourceVersion("7")
		return false, nil, nil
	})
	goodGateway := httptest.NewServer(good)
	defer goodGateway.Close()

	writeValue := ordinaryOutcomeWrite()
	writeValue.WriteID = "write-retained-leak"
	registerForTest(t, outcomeClient(goodGateway.URL), &writeValue)
	wantUID, failure := outcomeClient(goodGateway.URL).Submit(ctx, writeValue)
	if failure != nil || wantUID != "uid-retained-leak" {
		t.Fatalf("seed submit = (%q, %+v), want the confirmed UID", wantUID, failure)
	}
	expired := ownerSession()
	expired.IdleExpiresAt = time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	unverified, _ := testServer(t, desktopComponent())
	unverified.Dynamic = dynamicClient
	unverified.Outcomes = outcomes
	unverified.Sessions = fixedSessions{stored: expired}
	unverifiedGateway := httptest.NewServer(unverified)
	defer unverifiedGateway.Close()
	gotUID, unverifiedFailure := outcomeClient(unverifiedGateway.URL).Submit(ctx, writeValue)
	if gotUID != "" || unverifiedFailure == nil || unverifiedFailure.SideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("unverified retained answer = (%q, %+v), want unknown with no retained UID", gotUID, unverifiedFailure)
	}
	if creates := countCreateActions(dynamicClient); creates != 1 {
		t.Fatalf("retained result creates = %d, want exactly 1", creates)
	}
}

// TestDeleteOutcome__SealedRefusalMapping covers KOSD-C-138: a sealed legacy
// delete is classified by its persisted refusal evidence, and a sealed row
// without evidence cannot settle the removal.
func TestDeleteOutcome__SealedRefusalMapping(t *testing.T) {
	ctx := context.Background()
	request := Request{
		Verb:             VerbDelete,
		SessionToken:     testToken,
		Username:         "owner",
		Role:             string(write.RoleOwner),
		Extension:        "kos-dashboard",
		InstallUID:       "component-uid-1",
		Declaration:      "sha256:abc",
		Group:            testGroup,
		Version:          testVersion,
		Kind:             testKind,
		Resource:         testResource,
		Namespaced:       true,
		Namespace:        "kos-system",
		Name:             "legacy-a",
		UID:              "target-uid-a",
		ResourceVersion:  "7",
		DispatchEvidence: "evidence-a",
		SessionHash:      sessionHash(testToken),
	}
	request.Seal()
	base := outcomeRecordForRequest(request, submitResult{}, nil)
	base.Verb = VerbDelete
	base.State = OutcomeStateSealed
	base.Outcome = "unavailable"
	base.Reason = "sealed_before_call"
	cases := []struct {
		name      string
		status    int
		code      string
		want      legacyremoval.DeleteOutcome
		wantFound bool
	}{
		{name: "sealed forbidden", status: 403, code: "permission_denied", want: legacyremoval.DeleteForbidden, wantFound: true},
		{name: "sealed unauthorized", status: 401, code: "unauthenticated", want: legacyremoval.DeleteForbidden, wantFound: true},
		{name: "sealed missing status", status: 0, code: "permission_denied", want: legacyremoval.DeleteUnknown, wantFound: false},
		{name: "sealed missing code", status: 403, code: "", want: legacyremoval.DeleteUnknown, wantFound: false},
		{name: "sealed non-terminal refusal", status: 503, code: codeUnavailable, want: legacyremoval.DeleteUnknown, wantFound: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store := newMemoryOutcomeStore(16)
			record := base
			record.RefusalStatus = testCase.status
			record.RefusalCode = testCase.code
			record.RefusalMessage = "persisted refusal"
			if err := store.Record(ctx, record); err != nil {
				t.Fatalf("record sealed row: %v", err)
			}
			server := &Server{Outcomes: store}
			outcome, found, err := server.lookupDeleteOutcome(ctx, request)
			if err != nil || found != testCase.wantFound || outcome != testCase.want {
				t.Fatalf("lookupDeleteOutcome = (%q, %v, %v), want (%q, %v, nil)",
					outcome, found, err, testCase.want, testCase.wantFound)
			}
		})
	}
}
