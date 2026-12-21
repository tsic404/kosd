package writeexec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/write"
)

// sealedRequestForWrite mirrors the sealed request the client sends for one
// ordinary write so a test can drive the handler with a cancelled context.
func sealedRequestForWrite(w controlplane.ExtensionWrite) Request {
	request := Request{
		Verb:                       verbOf(w.Verb),
		SessionToken:               testToken,
		Username:                   "owner",
		Role:                       string(write.RoleOwner),
		Extension:                  w.Extension,
		InstallUID:                 w.InstallUID,
		Declaration:                w.Declaration,
		Executor:                   w.Executor,
		Group:                      w.Type.Group,
		Version:                    w.Type.Version,
		Kind:                       w.Type.Kind,
		Resource:                   w.Type.Resource,
		Namespaced:                 w.Type.Namespaced,
		Namespace:                  w.Ref.Namespace,
		Name:                       w.Ref.Name,
		Object:                     w.Object,
		UID:                        w.UID,
		ResourceVersion:            w.ResourceVersion,
		Placeholder:                w.Placeholder,
		Failure:                    w.Failure,
		SessionHash:                sessionHash(testToken),
		AccountID:                  w.AccountID,
		WriteID:                    w.WriteID,
		Generation:                 w.Generation,
		PlaceholderUID:             w.PlaceholderUID,
		PlaceholderResourceVersion: w.PlaceholderResourceVersion,
	}
	request.Seal()
	return request
}

// failCompleteOnceStore keeps the claim durable and reports the result write
// as lost, modelling an executor that commits storage and then exits before
// retaining the answer (KOSD-C-105, KOSD-C-128).
type failCompleteOnceStore struct {
	OutcomeStore
	fail atomic.Bool
}

func (s *failCompleteOnceStore) Complete(ctx context.Context, record OutcomeRecord) error {
	if s.fail.CompareAndSwap(true, false) {
		return errors.New("outcome store unavailable")
	}
	return s.OutcomeStore.Complete(ctx, record)
}

func countCreateActions(client *dynamicfake.FakeDynamicClient) int {
	total := 0
	for _, action := range client.Actions() {
		if action.GetVerb() == "create" {
			total++
		}
	}
	return total
}

// TestWriteOutcome__DistinguishesUnclaimedSealedAndClaimedStates covers
// KOSD-C-105/KOSD-C-128: a missing key, a cancelled claim and a claimed write
// whose answer was never retained are three distinct executor states.
func TestWriteOutcome__DistinguishesUnclaimedSealedAndClaimedStates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	outcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open outcome store: %v", err)
	}
	server, dynamicClient := testServer(t, desktopComponent())
	server.Outcomes = outcomes
	gateway := httptest.NewServer(server)
	defer gateway.Close()
	client := outcomeClient(gateway.URL)

	unclaimed := ordinaryOutcomeWrite()
	unclaimed.WriteID = "write-unclaimed"
	state, err := client.RecoverWriteState(context.Background(), unclaimed)
	if err != nil || state.State != controlplane.WriteRecoveryUnclaimed {
		t.Fatalf("unclaimed state = (%+v, %v), want unclaimed", state, err)
	}

	// Cancel after the claim: the handler seals the claim and reports no
	// side effects, and a replacement executor reads the sealed state.
	cancelled := ordinaryOutcomeWrite()
	cancelled.WriteID = "write-sealed"
	registerForTest(t, client, &cancelled)
	request := sealedRequestForWrite(cancelled)
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode sealed request: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	httpRequest := httptest.NewRequest(http.MethodPost, Path, bytes.NewReader(body)).WithContext(ctx)
	httpRequest.Header.Set("Authorization", "Bearer caller-token")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httpRequest)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("cancelled claim status = %d (%s), want 503", recorder.Code, recorder.Body.String())
	}
	state, err = client.RecoverWriteState(context.Background(), cancelled)
	if err != nil || state.State != controlplane.WriteRecoverySealed {
		t.Fatalf("sealed state = (%+v, %v), want sealed", state, err)
	}
	_, failure, found := client.RecoverWrite(context.Background(), cancelled)
	if !found || failure == nil || failure.SideEffects != controlplane.SideEffectsNone {
		t.Fatalf("sealed recovery = (%v, %v), want found with no side effects", failure, found)
	}
	if creates := countCreateActions(dynamicClient); creates != 0 {
		t.Fatalf("sealed claim created %d objects, want 0", creates)
	}

	// Claim, commit storage, lose the retained result: the claim stays
	// claimed and a replay never sends a second storage write.
	failing := &failCompleteOnceStore{OutcomeStore: outcomes}
	failing.fail.Store(true)
	server.Outcomes = failing
	claimed := ordinaryOutcomeWrite()
	claimed.WriteID = "write-claimed"
	registerForTest(t, client, &claimed)
	if _, failure := client.Submit(context.Background(), claimed); failure == nil ||
		failure.SideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("submit with lost outcome = %+v, want unknown side effects", failure)
	}
	state, err = client.RecoverWriteState(context.Background(), claimed)
	if err != nil || state.State != controlplane.WriteRecoveryClaimed {
		t.Fatalf("claimed state = (%+v, %v), want claimed", state, err)
	}
	replacement, _ := testServer(t, desktopComponent())
	replacement.Outcomes = outcomes
	replacementGateway := httptest.NewServer(replacement)
	defer replacementGateway.Close()
	replayClient := outcomeClient(replacementGateway.URL)
	if _, failure := replayClient.Submit(context.Background(), claimed); failure == nil ||
		failure.SideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("replay of claimed write = %+v, want unknown side effects", failure)
	}
	if creates := countCreateActions(dynamicClient); creates != 1 {
		t.Fatalf("claimed write created %d objects, want exactly 1", creates)
	}
}

// TestWriteOutcome__TwoControlPlanesAndExecutorsShareOneClaim covers
// KOSD-C-105/KOSD-C-128: two control planes racing through two executors on
// the same write ID produce one storage write and one retained answer. Each
// executor opens its own FileOutcomeStore over the shared path so only the
// cross-instance claim race determines the winner, never an in-process mutex.
func TestWriteOutcome__TwoControlPlanesAndExecutorsShareOneClaim(t *testing.T) {
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	firstOutcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open first outcome store: %v", err)
	}
	secondOutcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open second outcome store: %v", err)
	}
	barrier := newClaimRaceBarrier(2)
	first, dynamicClient := testServer(t, desktopComponent())
	first.Outcomes = &claimBarrierStore{FileOutcomeStore: firstOutcomes, barrier: barrier}
	second, _ := testServer(t, desktopComponent())
	second.Dynamic = dynamicClient
	second.Outcomes = &claimBarrierStore{FileOutcomeStore: secondOutcomes, barrier: barrier}
	firstGateway := httptest.NewServer(first)
	defer firstGateway.Close()
	secondGateway := httptest.NewServer(second)
	defer secondGateway.Close()

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseStorage := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseStorage()
	var pauseOnce sync.Once
	dynamicClient.PrependReactor("create", testResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		object := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		object.SetUID("uid-shared-claim")
		object.SetResourceVersion("7")
		pauseOnce.Do(func() {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
		})
		return false, nil, nil
	})

	writeValue := ordinaryOutcomeWrite()
	writeValue.WriteID = "write-shared"
	registerForTest(t, outcomeClient(firstGateway.URL), &writeValue)
	type answer struct {
		uid     string
		failure *controlplane.Error
	}
	answers := make(chan answer, 2)
	submit := func(url string) {
		uid, failure := outcomeClient(url).Submit(context.Background(), writeValue)
		answers <- answer{uid: string(uid), failure: failure}
	}
	go submit(firstGateway.URL)
	go submit(secondGateway.URL)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("neither executor reached storage")
	}
	// While the winning executor's storage call stays paused, the contending
	// executor answers from the original claim instead of calling storage.
	var early []answer
	select {
	case got := <-answers:
		early = append(early, got)
	case <-time.After(300 * time.Millisecond):
	}
	releaseStorage()
	for len(early) < 2 {
		select {
		case got := <-answers:
			early = append(early, got)
		case <-time.After(3 * time.Second):
			t.Fatal("executor never received its answer")
		}
	}
	if creates := countCreateActions(dynamicClient); creates != 1 {
		t.Fatalf("shared claim created %d objects, want exactly 1", creates)
	}
	confirmed, unknown := 0, 0
	var winnerUID string
	for _, got := range early {
		switch {
		case got.failure == nil:
			confirmed++
			winnerUID = got.uid
		case got.failure.SideEffects == controlplane.SideEffectsUnknown:
			unknown++
		}
	}
	if confirmed != 1 || unknown != 1 || winnerUID == "" {
		t.Fatalf("shared claim answers = %+v, want one confirmed answer and one unknown", early)
	}
	reloaded, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("reopen outcome store: %v", err)
	}
	replacement, _ := testServer(t, desktopComponent())
	replacement.Dynamic = dynamicClient
	replacement.Outcomes = reloaded
	replacementGateway := httptest.NewServer(replacement)
	defer replacementGateway.Close()
	recoveredUID, recoverFailure, found := outcomeClient(replacementGateway.URL).RecoverWrite(context.Background(), writeValue)
	if !found || recoverFailure != nil || string(recoveredUID) != winnerUID {
		t.Fatalf("replacement recovery = (%q, %v, %v), want (%q, nil, true)",
			recoveredUID, recoverFailure, found, winnerUID)
	}
}

// claimRaceBarrier releases several executor Claim attempts at the same time
// so the test exercises the cross-instance file lock rather than one store's
// in-process mutex.
type claimRaceBarrier struct {
	wg sync.WaitGroup
}

func newClaimRaceBarrier(parties int) *claimRaceBarrier {
	barrier := &claimRaceBarrier{}
	barrier.wg.Add(parties)
	return barrier
}

func (b *claimRaceBarrier) wait() {
	b.wg.Done()
	b.wg.Wait()
}

type claimBarrierStore struct {
	*FileOutcomeStore
	barrier *claimRaceBarrier
}

func (s *claimBarrierStore) Claim(ctx context.Context, record OutcomeRecord) (OutcomeRecord, bool, error) {
	s.barrier.wait()
	return s.FileOutcomeStore.Claim(ctx, record)
}

// TestWriteOutcome__OperationBindingIgnoresRotatedBearerToken covers
// KOSD-C-105: the stable operation binding excludes the raw bearer token, so
// a replacement executor still finds the original write after re-authentication.
func TestWriteOutcome__OperationBindingIgnoresRotatedBearerToken(t *testing.T) {
	original := entryRequest()
	rotated := original
	rotated.SessionToken = "rotated-bearer-token"
	original.Seal()
	rotated.Seal()
	if original.OperationBinding != rotated.OperationBinding {
		t.Fatal("operation binding changed with the raw bearer token")
	}
	if original.Binding == rotated.Binding {
		t.Fatal("transport seal did not cover the raw bearer token")
	}

	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	outcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open outcome store: %v", err)
	}
	first, _ := testServer(t, desktopComponent())
	first.Outcomes = outcomes
	gateway := httptest.NewServer(first)
	defer gateway.Close()
	writeValue := ordinaryOutcomeWrite()
	writeValue.WriteID = "write-rotated"
	writeValue.SessionHash = sessionHash(testToken)
	writeValue.Username = "owner"
	writeValue.Role = string(write.RoleOwner)
	registerForTest(t, outcomeClient(gateway.URL), &writeValue)
	if _, failure := outcomeClient(gateway.URL).Submit(context.Background(), writeValue); failure != nil {
		t.Fatalf("submit: %v", failure.Message)
	}

	replacement, _ := testServer(t, desktopComponent())
	replacement.Outcomes = outcomes
	replacementGateway := httptest.NewServer(replacement)
	defer replacementGateway.Close()
	rotatedClient := &Client{
		URL: replacementGateway.URL, CallerToken: "caller",
		Session: func(context.Context) (string, string, string, bool) {
			return "owner", string(write.RoleOwner), "rotated-bearer-token", true
		},
	}
	state, err := rotatedClient.RecoverWriteState(context.Background(), writeValue)
	if err != nil || state.State != controlplane.WriteRecoveryConfirmed || state.Failure != nil {
		t.Fatalf("rotated recovery = (%+v, %v), want the confirmed original answer", state, err)
	}
}
