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
)

// revokeAfterFirstCheckSessions models a real-time role revocation between the
// executor's pre-dispatch admission check and its claim-time recheck.
type revokeAfterFirstCheckSessions struct {
	stored  identity.StoredSession
	mu      sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
}

func (s *revokeAfterFirstCheckSessions) Session(context.Context, string) (identity.StoredSession, error) {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	if call == 1 {
		return s.stored, nil
	}
	select {
	case <-s.entered:
	default:
		close(s.entered)
	}
	<-s.release
	disabled := s.stored
	disabled.Disabled = true
	return disabled, nil
}

// TestWriteOutcome__LosingSealReportsRetainedState covers KOSD-C-105/KOSD-C-128:
// when another executor replica already claimed the dispatch, a replica whose
// claim-time authorization fails cannot turn that local refusal into a
// confirmed 403. It must read the original ledger state and answer unknown so
// the committed storage call of the claim winner is never projected as failed.
func TestWriteOutcome__LosingSealReportsRetainedState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "write-outcomes.json")
	firstOutcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open first outcome store: %v", err)
	}
	secondOutcomes, err := NewFileOutcomeStore(path)
	if err != nil {
		t.Fatalf("open second outcome store: %v", err)
	}
	first, dynamicClient := testServer(t, desktopComponent())
	first.Outcomes = firstOutcomes
	second, _ := testServer(t, desktopComponent())
	second.Dynamic = dynamicClient
	second.Outcomes = secondOutcomes
	reauth := &revokeAfterFirstCheckSessions{
		stored:  ownerSession(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	second.Sessions = reauth
	firstGateway := httptest.NewServer(first)
	defer firstGateway.Close()
	secondGateway := httptest.NewServer(second)
	defer secondGateway.Close()

	writeValue := ordinaryOutcomeWrite()
	writeValue.WriteID = "write-seal-lost"
	registerForTest(t, outcomeClient(firstGateway.URL), &writeValue)

	paused := make(chan struct{})
	releaseStorage := make(chan struct{})
	var releaseOnce sync.Once
	unblockStorage := func() { releaseOnce.Do(func() { close(releaseStorage) }) }
	defer unblockStorage()
	var pausedOnce sync.Once
	dynamicClient.PrependReactor("create", testResource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		object := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		object.SetUID("uid-seal-winner")
		object.SetResourceVersion("7")
		pausedOnce.Do(func() {
			close(paused)
			<-releaseStorage
		})
		return false, nil, nil
	})

	type answer struct {
		uid     string
		failure *controlplane.Error
	}
	refused := make(chan answer, 1)
	go func() {
		uid, failure := outcomeClient(secondGateway.URL).Submit(context.Background(), writeValue)
		refused <- answer{uid: string(uid), failure: failure}
	}()
	select {
	case <-reauth.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("second executor never rechecked authorization after reading the registered row")
	}
	claimed := make(chan answer, 1)
	go func() {
		uid, failure := outcomeClient(firstGateway.URL).Submit(context.Background(), writeValue)
		claimed <- answer{uid: string(uid), failure: failure}
	}()
	select {
	case <-paused:
	case <-time.After(3 * time.Second):
		t.Fatal("first executor never reached storage")
	}
	close(reauth.release)
	var refusedAnswer answer
	select {
	case refusedAnswer = <-refused:
	case <-time.After(3 * time.Second):
		t.Fatal("second executor never answered")
	}
	if refusedAnswer.failure == nil ||
		refusedAnswer.failure.Code == controlplane.CodePermissionDenied ||
		refusedAnswer.failure.SideEffects != controlplane.SideEffectsUnknown {
		t.Fatalf("second executor refusal = %+v, want unknown with no confirmed failure", refusedAnswer.failure)
	}
	unblockStorage()
	var claimedAnswer answer
	select {
	case claimedAnswer = <-claimed:
	case <-time.After(3 * time.Second):
		t.Fatal("first executor never confirmed the write")
	}
	if claimedAnswer.failure != nil || claimedAnswer.uid == "" {
		t.Fatalf("first executor answer = %q, %+v, want a confirmed UID", claimedAnswer.uid, claimedAnswer.failure)
	}
	if creates := countCreateActions(dynamicClient); creates != 1 {
		t.Fatalf("seal-loser storage calls = %d, want exactly 1", creates)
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
	if !found || recoverFailure != nil || string(recoveredUID) != claimedAnswer.uid {
		t.Fatalf("replacement recovery = (%q, %v, %v), want (%q, nil, true)",
			recoveredUID, recoverFailure, found, claimedAnswer.uid)
	}
}
