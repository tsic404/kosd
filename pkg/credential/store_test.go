package credential

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"

	notification "github.com/tsic404/kos-notification/pkg/notification"
)

// storedRecord reads one channel's stored credential record from the fake
// cluster and decodes it the same way the store does.
func storedRecord(t *testing.T, kube *fake.Clientset, channel string) (string, int64, bool) {
	t.Helper()
	secret, err := kube.CoreV1().Secrets("kos-system").Get(context.Background(), CredentialSecret, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", 0, false
	}
	if err != nil {
		t.Fatalf("read the credential Secret: %v", err)
	}
	raw, ok := secret.Data[channel]
	if !ok || len(raw) == 0 {
		return "", 0, false
	}
	credential, revision, err := decodeCredentialRecord(raw)
	if err != nil {
		t.Fatalf("decode stored credential: %v", err)
	}
	return credential, revision, true
}

// gatedPatchKube intercepts Secret patches before the fake client takes its
// own lock, so a test can model two API requests genuinely in flight at once.
type gatedPatchKube struct {
	kubernetes.Interface
	beforePatch func(context.Context, []byte) error
}

func (k gatedPatchKube) CoreV1() coreclient.CoreV1Interface {
	return gatedCoreV1{CoreV1Interface: k.Interface.CoreV1(), beforePatch: k.beforePatch}
}

type gatedCoreV1 struct {
	coreclient.CoreV1Interface
	beforePatch func(context.Context, []byte) error
}

func (c gatedCoreV1) Secrets(namespace string) coreclient.SecretInterface {
	return gatedSecrets{SecretInterface: c.CoreV1Interface.Secrets(namespace), beforePatch: c.beforePatch}
}

type gatedSecrets struct {
	coreclient.SecretInterface
	beforePatch func(context.Context, []byte) error
}

func (s gatedSecrets) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*corev1.Secret, error) {
	if s.beforePatch != nil {
		if err := s.beforePatch(ctx, data); err != nil {
			return nil, err
		}
	}
	return s.SecretInterface.Patch(ctx, name, pt, data, opts, subresources...)
}

func TestClusterCredentials__stores_a_revisioned_record(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	revision, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"s3cr3t"}`)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if revision != 1 {
		t.Fatalf("revision = %d, want 1 for a create carrying a token", revision)
	}
	credential, storedRevision, ok := storedRecord(t, kube, "hooks")
	if !ok || credential != `{"bearerToken":"s3cr3t"}` || storedRevision != 1 {
		t.Fatalf("stored record = (%q, %d, %v), want the token at revision 1", credential, storedRevision, ok)
	}
	configured, err := store.Configured(context.Background(), "hooks")
	if err != nil || !configured {
		t.Fatalf("configured = %v (%v), want the registered channel", configured, err)
	}
}

func TestClusterCredentials__is_visible_to_the_channel_projection(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	if _, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"s3cr3t"}`); err != nil {
		t.Fatalf("put: %v", err)
	}

	channels := ClusterChannels{Kube: kube, Namespace: "kos-system"}
	value, revision, exists, err := channels.Stored(context.Background(), "hooks")
	if err != nil || !exists || revision != 1 || value != `{"bearerToken":"s3cr3t"}` {
		t.Fatalf("read credential = %q (%v), want the registered authentication object", value, err)
	}
	_, isSet, err := (SecretSource{Channels: channels}).Secret(context.Background(), "hooks")
	if err != nil || !isSet {
		t.Fatalf("credential set = %v (%v), want the registered channel reported", isSet, err)
	}
}

func TestClusterCredentials__leaves_other_channels_alone(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data: map[string][]byte{
			"hooks": []byte(`{"bearerToken":"old"}`),
			"mail":  []byte(`{"bearerToken":"mail"}`),
		},
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	if _, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"new"}`); err != nil {
		t.Fatalf("put: %v", err)
	}
	if value, _, _ := storedRecord(t, kube, "mail"); value != `{"bearerToken":"mail"}` {
		t.Fatalf("other channel = %q, want its registration untouched", value)
	}
}

func TestClusterCredentials__restores_the_record_it_replaced(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data:       map[string][]byte{"hooks": []byte(`{"bearerToken":"old"}`)},
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	_, restore, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"new"}`)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := restore(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	credential, revision, ok := storedRecord(t, kube, "hooks")
	if !ok || credential != `{"bearerToken":"old"}` || revision != 0 {
		t.Fatalf("restored record = (%q, %d, %v), want the legacy registration put back", credential, revision, ok)
	}
}

func TestClusterCredentials__removes_a_record_that_had_none_on_restore(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}

	_, restore, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"new"}`)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := restore(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if _, _, ok := storedRecord(t, kube, "hooks"); ok {
		t.Fatal("the restore left the credential a refused write registered")
	}
	configured, err := store.Configured(context.Background(), "hooks")
	if err != nil || configured {
		t.Fatalf("configured = %v (%v), want no registration", configured, err)
	}
}

// TestClusterCredentials__clearing_keeps_the_record_and_revision pins
// NOTIFY-C-10: a clear increments the revision once, keeps the record without
// a secret value, and repeating the clear does not increment again.
func TestClusterCredentials__clearing_keeps_the_record_and_revision(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	first, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"s3cr3t"}`)
	if err != nil || first != 1 {
		t.Fatalf("initial put = %d (%v), want 1", first, err)
	}
	cleared, _, err := store.PutRevision(context.Background(), "hooks", "")
	if err != nil || cleared != 2 {
		t.Fatalf("clear = %d (%v), want 2", cleared, err)
	}
	credential, revision, ok := storedRecord(t, kube, "hooks")
	if !ok || credential != "" || revision != 2 {
		t.Fatalf("cleared record = (%q, %d, %v), want the retained record at revision 2", credential, revision, ok)
	}
	if configured, err := store.Configured(context.Background(), "hooks"); err != nil || configured {
		t.Fatalf("configured after clear = %v (%v), want false", configured, err)
	}
	channels := ClusterChannels{Kube: kube, Namespace: "kos-system"}
	if credential, revision, exists, err := channels.Stored(context.Background(), "hooks"); err != nil || !exists || revision != 2 || credential != "" {
		t.Fatalf("cleared credential = %q/%d/%v (%v), want the retained revision and no value", credential, revision, exists, err)
	}
	repeated, _, err := store.PutRevision(context.Background(), "hooks", "")
	if err != nil || repeated != 2 {
		t.Fatalf("repeated clear = %d (%v), want the retained revision 2", repeated, err)
	}
}

func TestClusterCredentials__same_value_does_not_increment(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	first, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"s3cr3t"}`)
	if err != nil || first != 1 {
		t.Fatalf("first put = %d (%v), want 1", first, err)
	}
	second, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"s3cr3t"}`)
	if err != nil || second != 1 {
		t.Fatalf("same-value put = %d (%v), want 1", second, err)
	}
	changed, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"changed"}`)
	if err != nil || changed != 2 {
		t.Fatalf("changed put = %d (%v), want 2", changed, err)
	}
}

func TestClusterCredentials__create_without_token_keeps_zero_until_set(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	revision, restore, err := store.PutRevision(context.Background(), "hooks", "")
	if err != nil || revision != 0 || restore == nil {
		t.Fatalf("create without token = %d (%v), want 0", revision, err)
	}
	if _, _, ok := storedRecord(t, kube, "hooks"); ok {
		t.Fatal("a create without token wrote a credential record")
	}
	next, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"set"}`)
	if err != nil || next != 1 {
		t.Fatalf("first token after empty create = %d (%v), want 1", next, err)
	}
}

func TestClusterCredentials__keeps_a_record_a_later_write_replaced(t *testing.T) {
	kube := fake.NewSimpleClientset()
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	_, restore, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"first"}`)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"second"}`); err != nil {
		t.Fatalf("second put: %v", err)
	}
	if err := restore(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if credential, revision, _ := storedRecord(t, kube, "hooks"); credential != `{"bearerToken":"second"}` || revision != 2 {
		t.Fatalf("stored record = (%q, %d), want the later write kept", credential, revision)
	}
}

// TestClusterCredentials__reads_a_legacy_record_as_revision_zero pins the
// upgrade path: a credential stored before revisions existed is read without
// losing its value and moves to revision 1 on the next change.
func TestClusterCredentials__reads_a_legacy_record_as_revision_zero(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: CredentialSecret, Namespace: "kos-system"},
		Data:       map[string][]byte{"hooks": []byte(`{"bearerToken":"legacy"}`)},
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	credential, revision, exists, err := store.Stored(context.Background(), "hooks")
	if err != nil || !exists || credential != `{"bearerToken":"legacy"}` || revision != 0 {
		t.Fatalf("legacy record = (%q, %d, %v, %v), want value at revision 0", credential, revision, exists, err)
	}
	next, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"changed"}`)
	if err != nil || next != 1 {
		t.Fatalf("changed legacy record = %d (%v), want 1", next, err)
	}
}

// TestClusterCredentials__encodes_the_record_format pins that the stored value
// is the revision envelope rather than the raw credential.
func TestClusterCredentials__encodes_the_record_format(t *testing.T) {
	encoded, err := encodeCredentialRecord(`{"bearerToken":"x"}`, 4)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	var raw map[string]any
	if err := json.Unmarshal(encoded, &raw); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if raw["format"] != credentialRecordFormat || raw["revision"] != float64(4) || raw["credential"] != `{"bearerToken":"x"}` {
		t.Fatalf("encoded record = %v", raw)
	}
}

// TestClusterCredentials__implements_notification_store pins compatibility with
// notification.CredentialStore.
func TestClusterCredentials__implements_notification_store(t *testing.T) {
	var store notification.CredentialStore = ClusterCredentials{Kube: fake.NewSimpleClientset(), Namespace: "kos-system"}
	restore, err := store.Put(context.Background(), "hooks", notification.NewCredential(`{"bearerToken":"x"}`))
	if err != nil || restore == nil {
		t.Fatalf("notification store put = %v", err)
	}
	if configured, err := store.Configured(context.Background(), "hooks"); err != nil || !configured {
		t.Fatalf("configured = %v (%v), want true", configured, err)
	}
}

// TestClusterCredentials__conditionsThePatchOnTheReadVersionAndRetriesConflict
// pins NOTIFY-C-10's conditional write: the Secret patch carries the
// resourceVersion read with the value, and a conflict re-reads and retries.
func TestClusterCredentials__conditionsThePatchOnTheReadVersionAndRetriesConflict(t *testing.T) {
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: CredentialSecret, Namespace: "kos-system", ResourceVersion: "5",
		},
		Data: map[string][]byte{"hooks": []byte(`{"bearerToken":"legacy"}`)},
	})
	var (
		mu            sync.Mutex
		patches       int
		patchVersions []string
	)
	kube.PrependReactor("patch", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		patchAction, ok := action.(k8stesting.PatchAction)
		if !ok {
			return true, nil, errors.New("unexpected action")
		}
		var body map[string]any
		if err := json.Unmarshal(patchAction.GetPatch(), &body); err != nil {
			return true, nil, err
		}
		metadata, _ := body["metadata"].(map[string]any)
		version, _ := metadata["resourceVersion"].(string)
		mu.Lock()
		patches++
		call := patches
		patchVersions = append(patchVersions, version)
		mu.Unlock()
		if call == 1 {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, CredentialSecret,
				errors.New("the credentials changed"))
		}
		return false, nil, nil
	})
	store := ClusterCredentials{Kube: kube, Namespace: "kos-system"}
	revision, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"new"}`)
	if err != nil || revision != 1 {
		t.Fatalf("put after conflict = revision %d (%v), want 1", revision, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if patches != 2 || len(patchVersions) != 2 {
		t.Fatalf("patch attempts = %d (%v), want a retry after the conflict", patches, patchVersions)
	}
	for _, version := range patchVersions {
		if version != "5" {
			t.Fatalf("patch resourceVersions = %v, want the read version 5", patchVersions)
		}
	}
	if credential, storedRevision, ok := storedRecord(t, kube, "hooks"); !ok || credential != `{"bearerToken":"new"}` || storedRevision != 1 {
		t.Fatalf("stored record = (%q, %d, %v), want the new credential at revision 1", credential, storedRevision, ok)
	}
}

// TestClusterCredentials__serializesConcurrentWritesForTheSameChannel pins
// NOTIFY-C-10's exclusive revision assignment: two writers for one channel get
// distinct revisions and the failed first writer cannot leave a shared value.
func TestClusterCredentials__serializesConcurrentWritesForTheSameChannel(t *testing.T) {
	kube := fake.NewSimpleClientset()
	firstPatch := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()
	var (
		mu         sync.Mutex
		patchCalls int
	)
	store := ClusterCredentials{
		Kube: gatedPatchKube{Interface: kube, beforePatch: func(context.Context, []byte) error {
			mu.Lock()
			patchCalls++
			call := patchCalls
			mu.Unlock()
			if call == 1 {
				close(firstPatch)
				<-releaseFirst
			}
			return nil
		}},
		Namespace: "kos-system",
	}
	type writeResult struct {
		revision int64
		err      error
	}
	first := make(chan writeResult, 1)
	go func() {
		revision, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"first"}`)
		first <- writeResult{revision: revision, err: err}
	}()
	select {
	case <-firstPatch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the first write to store")
	}
	second := make(chan writeResult, 1)
	go func() {
		revision, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"second"}`)
		second <- writeResult{revision: revision, err: err}
	}()
	select {
	case result := <-second:
		t.Fatalf("second write = revision %d (%v) finished while the first held the channel", result.revision, result.err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	firstResult := <-first
	secondResult := <-second
	if firstResult.err != nil || secondResult.err != nil {
		t.Fatalf("writes = (%d, %v) and (%d, %v), want both to succeed",
			firstResult.revision, firstResult.err, secondResult.revision, secondResult.err)
	}
	if firstResult.revision != 1 || secondResult.revision != 2 {
		t.Fatalf("revisions = %d and %d, want 1 then 2 for two different values",
			firstResult.revision, secondResult.revision)
	}
	credential, revision, ok := storedRecord(t, kube, "hooks")
	if !ok || credential != `{"bearerToken":"second"}` || revision != 2 {
		t.Fatalf("stored record = (%q, %d, %v), want the second value at revision 2", credential, revision, ok)
	}
}

// TestClusterCredentials__restoreDoesNotOverwriteALaterWrite pins NOTIFY-C-10's
// atomic compensation: a restore that raced a later write must not clear the
// value the later write stored.
func TestClusterCredentials__restoreDoesNotOverwriteALaterWrite(t *testing.T) {
	kube := fake.NewSimpleClientset()
	secondPatch := make(chan struct{})
	releaseSecond := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseSecond) }) }
	defer release()
	var (
		mu       sync.Mutex
		blocking bool
		blocked  bool
	)
	store := ClusterCredentials{
		Kube: gatedPatchKube{Interface: kube, beforePatch: func(context.Context, []byte) error {
			mu.Lock()
			block := blocking && !blocked
			if block {
				blocked = true
			}
			mu.Unlock()
			if block {
				close(secondPatch)
				<-releaseSecond
			}
			return nil
		}},
		Namespace: "kos-system",
	}
	firstRevision, restore, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"first"}`)
	if err != nil || firstRevision != 1 || restore == nil {
		t.Fatalf("first put = revision %d restore %v (%v), want revision 1", firstRevision, restore != nil, err)
	}
	mu.Lock()
	blocking = true
	mu.Unlock()
	second := make(chan error, 1)
	go func() {
		_, _, err := store.PutRevision(context.Background(), "hooks", `{"bearerToken":"second"}`)
		second <- err
	}()
	select {
	case <-secondPatch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the second write to store")
	}
	restored := make(chan error, 1)
	go func() { restored <- restore(context.Background()) }()
	select {
	case err := <-restored:
		t.Fatalf("restore completed while a later write was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	if err := <-second; err != nil {
		t.Fatalf("second put: %v", err)
	}
	if err := <-restored; err != nil {
		t.Fatalf("restore: %v", err)
	}
	credential, revision, ok := storedRecord(t, kube, "hooks")
	if !ok || credential != `{"bearerToken":"second"}` || revision != 2 {
		t.Fatalf("stored record = (%q, %d, %v), want the later write kept at revision 2", credential, revision, ok)
	}
}
