package instance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/catalogue"
	"github.com/tsic404/kosd/pkg/change"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/state"
	"github.com/tsic404/kosd/pkg/write"
)

// memoryReceipts is an in-memory ReceiptStore that mirrors the shared ordering
// transaction the real database performs (KOSD-C-141).
type memoryReceipts struct {
	items       map[string]change.Receipt
	pending     map[string]string
	retries     map[string]bool
	offers      *memoryOffers
	storageN    int
	completeErr error
}

func newMemoryReceipts(offers *memoryOffers) *memoryReceipts {
	return &memoryReceipts{
		items:   map[string]change.Receipt{},
		pending: map[string]string{},
		retries: map[string]bool{},
		offers:  offers,
	}
}

func receiptKey(instanceUID, confirmationID string) string {
	return instanceUID + "/" + confirmationID
}

func (m *memoryReceipts) Get(_ context.Context, instanceUID, confirmationID string) (*change.Receipt, error) {
	receipt, ok := m.items[receiptKey(instanceUID, confirmationID)]
	if !ok {
		return nil, nil
	}
	copied := receipt
	return &copied, nil
}

func (m *memoryReceipts) Put(_ context.Context, receipt change.Receipt) error {
	m.items[receiptKey(receipt.InstanceUID, receipt.ConfirmationID)] = receipt
	return nil
}

func (m *memoryReceipts) ReserveClaim(_ context.Context, claim change.ReceiptClaim) (change.ClaimReservation, error) {
	key := receiptKey(claim.InstanceUID, claim.ConfirmationID)
	if receipt, ok := m.items[key]; ok {
		switch receipt.State {
		case change.ReceiptAccepted:
			if receipt.Account != claim.Account || receipt.SessionID != claim.SessionID {
				return change.ClaimReservation{}, fmt.Errorf("accepted confirmation does not match the claiming session")
			}
			copied := receipt
			return change.ClaimReservation{Replay: &copied}, nil
		case change.ReceiptPending:
			return change.ClaimReservation{}, change.ErrInstancePending
		default:
			return change.ClaimReservation{}, fmt.Errorf("unsupported receipt state %q", receipt.State)
		}
	}
	if _, busy := m.pending[claim.InstanceUID]; busy {
		return change.ClaimReservation{}, change.ErrInstancePending
	}
	if claim.RetryKey != "" && m.retries[claim.RetryKey] {
		return change.ClaimReservation{}, change.ErrRetryAccepted
	}
	if claim.Offer != nil && m.offers != nil {
		offer, err := m.offers.Get(context.Background(), claim.Offer.Source, claim.Offer.Entry)
		if err != nil || offer == nil || !offer.Published {
			return change.ClaimReservation{}, change.ErrOfferNotPublished
		}
		if offer.OfferRevision != claim.Offer.OfferRevision || offer.Digest != claim.Offer.Digest ||
			offer.SnapshotName != claim.Offer.SnapshotName || offer.SnapshotUID != claim.Offer.SnapshotUID {
			return change.ClaimReservation{}, change.ErrOfferStale
		}
		if offer.PendingKey != "" && offer.PendingKey != claim.ConfirmationID {
			return change.ClaimReservation{}, change.ErrOfferPending
		}
		offer.PendingKey = claim.ConfirmationID
		m.offers.items[offer.Source+"/"+offer.Entry] = *offer
	}
	m.storageN++
	storageKey := fmt.Sprintf("storage-key-%d", m.storageN)
	m.pending[claim.InstanceUID] = claim.ConfirmationID
	m.items[receiptKey(claim.InstanceUID, claim.ConfirmationID)] = change.Receipt{
		InstanceUID:    claim.InstanceUID,
		ConfirmationID: claim.ConfirmationID,
		Namespace:      claim.Namespace,
		Name:           claim.Name,
		Action:         claim.Action,
		Account:        claim.Account,
		SessionID:      claim.SessionID,
		State:          change.ReceiptPending,
		StorageKey:     storageKey,
		Owner:          claim.Visibility.Owner,
		Members:        append([]string(nil), claim.Visibility.Members...),
		AllowGuests:    claim.Visibility.AllowGuests,
		RetryKey:       claim.RetryKey,
		ExpiresAt:      claim.ExpiresAt,
	}
	if claim.Offer != nil {
		receipt := m.items[receiptKey(claim.InstanceUID, claim.ConfirmationID)]
		receipt.OfferSource = claim.Offer.Source
		receipt.OfferEntry = claim.Offer.Entry
		m.items[receiptKey(claim.InstanceUID, claim.ConfirmationID)] = receipt
	}
	return change.ClaimReservation{StorageKey: storageKey}, nil
}

func (m *memoryReceipts) CompleteClaim(_ context.Context, instanceUID, confirmationID, response, storageKey string, visibility change.Visibility, now time.Time) error {
	if m.completeErr != nil {
		return m.completeErr
	}
	key := receiptKey(instanceUID, confirmationID)
	receipt, ok := m.items[key]
	if !ok || receipt.State != change.ReceiptPending || receipt.StorageKey != storageKey {
		return fmt.Errorf("confirmation result is not attributable")
	}
	receipt.State = change.ReceiptAccepted
	receipt.Response = response
	receipt.Owner = visibility.Owner
	receipt.Members = append([]string(nil), visibility.Members...)
	receipt.AllowGuests = visibility.AllowGuests
	receipt.AcceptedAt = &now
	m.items[key] = receipt
	if m.pending[instanceUID] == confirmationID {
		delete(m.pending, instanceUID)
	}
	if receipt.RetryKey != "" {
		m.retries[receipt.RetryKey] = true
	}
	if receipt.OfferSource != "" && m.offers != nil {
		if offer, err := m.offers.Get(context.Background(), receipt.OfferSource, receipt.OfferEntry); err == nil && offer != nil {
			if offer.PendingKey == confirmationID {
				offer.PendingKey = ""
				m.offers.items[offer.Source+"/"+offer.Entry] = *offer
			}
		}
	}
	return nil
}

func (m *memoryReceipts) ReleaseClaim(_ context.Context, instanceUID, confirmationID, storageKey string) error {
	key := receiptKey(instanceUID, confirmationID)
	receipt, ok := m.items[key]
	if !ok || receipt.State != change.ReceiptPending || receipt.StorageKey != storageKey {
		return nil
	}
	if receipt.OfferSource != "" && m.offers != nil {
		if offer, err := m.offers.Get(context.Background(), receipt.OfferSource, receipt.OfferEntry); err == nil && offer != nil {
			if offer.PendingKey == confirmationID {
				offer.PendingKey = ""
				m.offers.items[offer.Source+"/"+offer.Entry] = *offer
			}
		}
	}
	if m.pending[instanceUID] == confirmationID {
		delete(m.pending, instanceUID)
	}
	delete(m.items, key)
	return nil
}

func (m *memoryReceipts) Pending(_ context.Context) ([]change.Receipt, error) {
	pending := make([]change.Receipt, 0)
	for _, receipt := range m.items {
		if receipt.State == change.ReceiptPending {
			pending = append(pending, receipt)
		}
	}
	return pending, nil
}

// memoryOffers is an in-memory OfferStore.
type memoryOffers struct {
	items map[string]change.Offer
}

func newMemoryOffers(offers ...change.Offer) *memoryOffers {
	store := &memoryOffers{items: map[string]change.Offer{}}
	for _, offer := range offers {
		store.items[offer.Source+"/"+offer.Entry] = offer
	}
	return store
}

func (m *memoryOffers) Get(_ context.Context, source, entry string) (*change.Offer, error) {
	offer, ok := m.items[source+"/"+entry]
	if !ok {
		return nil, nil
	}
	copied := offer
	return &copied, nil
}

func (m *memoryOffers) Put(_ context.Context, offer change.Offer, now time.Time) error {
	key := offer.Source + "/" + offer.Entry
	stored, ok := m.items[key]
	if !ok || stored.OfferRevision < offer.OfferRevision {
		// Tests set the revision explicitly; keep a monotonic bump only when
		// the caller did not carry one.
		if offer.OfferRevision == 0 {
			offer.OfferRevision = stored.OfferRevision + 1
		}
	}
	offer.UpdatedAt = now
	m.items[key] = offer
	return nil
}

func (m *memoryOffers) Withdraw(_ context.Context, source, entry string, now time.Time) error {
	key := source + "/" + entry
	offer, ok := m.items[key]
	if !ok || !offer.Published {
		return change.ErrOfferNotPublished
	}
	if offer.PendingKey != "" {
		return change.ErrOfferPending
	}
	offer.Published = false
	offer.OfferRevision++
	offer.UpdatedAt = now
	m.items[key] = offer
	return nil
}

func (m *memoryOffers) List(context.Context) ([]change.Offer, error) {
	list := make([]change.Offer, 0, len(m.items))
	for _, offer := range m.items {
		list = append(list, offer)
	}
	return list, nil
}

// v1Identity builds one owner session and one unrelated member session over
// the real identity service, so the confirmation path sees non-empty token
// hashes and distinct accounts. The database is shared across tests because
// the sessions are only read here.
var (
	v1IdentityOnce  sync.Once
	v1IdentityOwner identity.Session
	v1IdentityOther identity.Session
	v1IdentityErr   error
)

func v1Identity(t *testing.T) (identity.Session, identity.Session) {
	t.Helper()
	v1IdentityOnce.Do(func() {
		ctx := context.Background()
		dir, err := os.MkdirTemp("", "kosd-instance-identity-")
		if err != nil {
			v1IdentityErr = err
			return
		}
		store, err := identity.Open(ctx, identity.OpenOptions{Path: filepath.Join(dir, "kos.db")})
		if err != nil {
			v1IdentityErr = err
			return
		}
		accounts := identity.New(store, identity.Config{})
		bootstrap, err := accounts.BootstrapOwner(ctx, "owner")
		if err != nil {
			v1IdentityErr = err
			return
		}
		ownerLogin, err := accounts.Login(ctx, "owner", bootstrap.OneTimePassword)
		if err != nil {
			v1IdentityErr = err
			return
		}
		if err := accounts.ChangePassword(ctx, ownerLogin.Token, bootstrap.OneTimePassword, "owner-password-1"); err != nil {
			v1IdentityErr = err
			return
		}
		ownerLogin, err = accounts.Login(ctx, "owner", "owner-password-1")
		if err != nil {
			v1IdentityErr = err
			return
		}
		owner, err := accounts.Authenticate(ctx, ownerLogin.Token)
		if err != nil {
			v1IdentityErr = err
			return
		}
		if _, err := accounts.CreateAccount(ctx, owner, identity.NewAccount{
			Username: "bob", Role: write.RoleMember, OneTimePassword: "bob-password-1",
		}); err != nil {
			v1IdentityErr = err
			return
		}
		memberLogin, err := accounts.Login(ctx, "bob", "bob-password-1")
		if err != nil {
			v1IdentityErr = err
			return
		}
		member, err := accounts.Authenticate(ctx, memberLogin.Token)
		if err != nil {
			v1IdentityErr = err
			return
		}
		v1IdentityOwner = owner
		v1IdentityOther = member
	})
	if v1IdentityErr != nil {
		t.Fatalf("prepare identity sessions: %v", v1IdentityErr)
	}
	return v1IdentityOwner, v1IdentityOther
}

// v1KeySource serves a fixed valid key ring without touching a cluster.
type v1KeySource struct {
	ring PreviewKeyring
	err  error
}

func (s v1KeySource) Read(context.Context) (PreviewKeyring, error) {
	if s.err != nil {
		return PreviewKeyring{}, s.err
	}
	return s.ring, nil
}

func v1Keyring() PreviewKeyring {
	return PreviewKeyring{
		Active:   "k1",
		Keys:     map[string][]byte{"k1": []byte("0123456789abcdef0123456789abcdef")},
		Retiring: map[string]*time.Time{},
	}
}

// v1Definition builds one package definition.
func v1Definition(t *testing.T, name, version, digest, template string) *v1beta1.ApplicationDefinition {
	t.Helper()
	definition := &v1beta1.ApplicationDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "ApplicationDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1beta1.ApplicationDefinitionSpec{
			Package: v1beta1.PackageIdentity{Version: version, Digest: digest, DataFormat: "1"},
			Config: []v1beta1.ConfigField{
				{Name: "mode", Type: "string", Default: stringPointer("new")},
			},
			Template: template,
		},
	}
	return definition
}

func stringPointer(value string) *string { return &value }

// v1CatalogueDefinition labels one definition with its catalogue attribution
// and assigns its object UID so snapshot bindings can be verified (KOSD-C-141).
func v1CatalogueDefinition(t *testing.T, definition *v1beta1.ApplicationDefinition, source, entry, uid string) *v1beta1.ApplicationDefinition {
	t.Helper()
	definition.Labels = map[string]string{
		catalogue.SourceLabel: source,
		catalogue.EntryLabel:  entry,
	}
	if uid != "" {
		definition.UID = types.UID(uid)
	}
	return definition
}

func v1DefinitionObject(t *testing.T, definition *v1beta1.ApplicationDefinition) map[string]any {
	t.Helper()
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		t.Fatalf("encode definition: %v", err)
	}
	return object
}

const v1Template = `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
data:
  mode: "{{ .Config.mode }}"
`

func v1UpgradeApplication(t *testing.T, now time.Time, uid, definitionRef string) map[string]any {
	t.Helper()
	manifests := []runtime.RawExtension{{Raw: []byte(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"web","namespace":"apps"},"data":{"mode":"new"}}`)}}
	application := &v1beta1.Application{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/v1beta1", Kind: "Application"},
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default", UID: types.UID(uid), ResourceVersion: "42"},
		Spec: v1beta1.ApplicationSpec{
			Owner:         "alice",
			DefinitionRef: definitionRef,
			Namespace:     "apps",
			Volumes:       []string{"data"},
			Config:        runtime.RawExtension{Raw: []byte(`{"mode":"new"}`)},
		},
		Status: v1beta1.ApplicationStatus{
			ObjectStatus: v1beta1.ObjectStatus{Phase: "Ready"},
			Applied: &v1beta1.AppliedState{
				RenderDigest:      "sha256:effective-render",
				DataFormat:        "1",
				DefinitionDigest:  "sha256:current",
				DefinitionVersion: "1.0.0",
				CatalogueSource:   "demo",
				CatalogueEntry:    "web",
				SpecDigest:        "sha256:spec",
				Config:            runtime.RawExtension{Raw: []byte(`{"mode":"new"}`)},
				Render:            manifests,
				Volumes:           []string{"data"},
			},
			PreviousApplied: &v1beta1.AppliedState{
				RenderDigest:     "sha256:previous-render",
				DataFormat:       "1",
				DefinitionDigest: "sha256:old-package",
				SpecDigest:       "sha256:spec",
				Config:           runtime.RawExtension{Raw: []byte(`{"mode":"old"}`)},
				Render:           manifests,
				Volumes:          []string{"data"},
			},
		},
	}
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(application)
	if err != nil {
		t.Fatalf("encode application: %v", err)
	}
	return object
}

func v1Unstructured(t *testing.T, object map[string]any) *unstructured.Unstructured {
	t.Helper()
	return &unstructured.Unstructured{Object: object}
}

type v1Harness struct {
	api        *API
	service    *Service
	source     *instanceSource
	authorizer *instanceAuthorizer
	receipts   *memoryReceipts
	offers     *memoryOffers
	terminal   *reference.MemoryTerminal
	dynamic    *dynamicfake.FakeDynamicClient
	now        *time.Time
}

func newV1Harness(t *testing.T, objects map[string]controlplane.ObservedObject, offers ...change.Offer) *v1Harness {
	t.Helper()
	return newV1HarnessInNamespace(t, api.SystemNamespace, objects, offers...)
}

func newV1HarnessInNamespace(t *testing.T, namespace string, objects map[string]controlplane.ObservedObject, offers ...change.Offer) *v1Harness {
	t.Helper()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	source := &instanceSource{objects: objects}
	authorizer := &instanceAuthorizer{}
	offerStore := newMemoryOffers(offers...)
	receipts := newMemoryReceipts(offerStore)
	apps := make([]runtime.Object, 0)
	for _, observed := range objects {
		if observed.Object["kind"] == "Application" || observed.Object["kind"] == "ApplicationDefinition" {
			apps = append(apps, v1Unstructured(t, observed.Object))
		}
	}
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		applicationType.GVR():                   "ApplicationList",
		definitionType.GVR():                    "ApplicationDefinitionList",
		{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
	}, apps...)
	previews := NewPreviewRefs(v1KeySource{ring: v1Keyring()}, namespace, func() time.Time { return now })
	terminal := &reference.MemoryTerminal{}
	service := New(Config{
		Source:       source,
		Authorizer:   authorizer,
		Changes:      &instanceChanges{},
		Receipts:     receipts,
		Offers:       offerStore,
		Terminal:     terminal,
		PreviewRefs:  previews,
		Installation: namespace,
		Dynamic:      dynamic,
		Now:          func() time.Time { return now },
	})
	return &v1Harness{
		api: NewAPI(service), service: service, source: source, authorizer: authorizer,
		receipts: receipts, offers: offerStore, terminal: terminal, dynamic: dynamic, now: &now,
	}
}

// appActionStore lets an application round consume the action records a v1
// confirmation wrote into the same fake cluster.
type appActionStore struct {
	dynamic           dynamic.Interface
	deleted           []write.Ref
	statusWrites      int
	applies           int
	beforeStatusApply func()
	statusDocuments   []*unstructured.Unstructured
}

func actionStoreResource(ref write.Ref) schema.GroupVersionResource {
	switch ref.Kind {
	case "Application":
		return applicationType.GVR()
	case "ApplicationDefinition":
		return definitionType.GVR()
	case "ConfigMap":
		return schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	default:
		return schema.GroupVersionResource{Group: ref.Group, Version: ref.Version, Resource: strings.ToLower(ref.Kind) + "s"}
	}
}

func (s *appActionStore) resource(ref write.Ref) dynamic.ResourceInterface {
	resource := s.dynamic.Resource(actionStoreResource(ref))
	if ref.Namespace == "" {
		return resource
	}
	return resource.Namespace(ref.Namespace)
}

func (s *appActionStore) Get(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	return s.resource(ref).Get(ctx, ref.Name, metav1.GetOptions{})
}

func (s *appActionStore) List(ctx context.Context, resource schema.GroupVersionResource, namespace, selector string) ([]unstructured.Unstructured, error) {
	resourceClient := s.dynamic.Resource(resource)
	var readable dynamic.ResourceInterface = resourceClient
	if namespace != "" {
		readable = resourceClient.Namespace(namespace)
	}
	list, err := readable.List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	if selector == "" {
		return list.Items, nil
	}
	parsed, err := labels.Parse(selector)
	if err != nil {
		return nil, err
	}
	filtered := make([]unstructured.Unstructured, 0, len(list.Items))
	for index := range list.Items {
		if parsed.Matches(labels.Set(list.Items[index].GetLabels())) {
			filtered = append(filtered, list.Items[index])
		}
	}
	return filtered, nil
}

func (s *appActionStore) Apply(context.Context, string, *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	s.applies++
	return nil, fmt.Errorf("unexpected apply while consuming an action record")
}

func (s *appActionStore) ApplyStatus(ctx context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if s.beforeStatusApply != nil {
		s.beforeStatusApply()
	}
	ref := write.RefOf(document)
	current, err := s.Get(ctx, ref)
	if err != nil {
		return nil, err
	}
	if uid := document.GetUID(); uid != "" && uid != current.GetUID() {
		return nil, apierrors.NewConflict(schema.GroupResource{Group: api.Group, Resource: "applications"}, current.GetName(), errors.New("the observed object was replaced"))
	}
	if version := document.GetResourceVersion(); version != "" && version != current.GetResourceVersion() {
		return nil, apierrors.NewConflict(schema.GroupResource{Group: api.Group, Resource: "applications"}, current.GetName(), errors.New("the observed object moved"))
	}
	status, found, err := unstructured.NestedMap(document.Object, "status")
	if err != nil {
		return nil, err
	}
	if !found {
		return document, nil
	}
	s.statusDocuments = append(s.statusDocuments, document.DeepCopy())
	if err := unstructured.SetNestedMap(current.Object, status, "status"); err != nil {
		return nil, err
	}
	updated, err := s.resource(ref).Update(ctx, current, metav1.UpdateOptions{})
	if err != nil {
		return nil, err
	}
	s.statusWrites++
	return updated, nil
}

func (s *appActionStore) CreateRecord(ctx context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	return s.resource(write.RefOf(document)).Create(ctx, document, metav1.CreateOptions{})
}

func (s *appActionStore) Delete(ctx context.Context, namespace string, ref write.Ref) error {
	ref.Namespace = namespace
	s.deleted = append(s.deleted, ref)
	err := s.resource(ref).Delete(ctx, ref.Name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (s *appActionStore) SetFinalizers(ctx context.Context, ref write.Ref, finalizers []string) (*unstructured.Unstructured, error) {
	current, err := s.Get(ctx, ref)
	if err != nil {
		return nil, err
	}
	current.SetFinalizers(finalizers)
	return s.resource(ref).Update(ctx, current, metav1.UpdateOptions{})
}

func (s *appActionStore) RecordEvent(context.Context, *v1beta1.Application, string, string, string, time.Time) error {
	return nil
}

func (h *v1Harness) call(t *testing.T, session identity.Session, method, target string, headers map[string][]string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	} else {
		reader = bytes.NewReader(nil)
	}
	request := httptest.NewRequest(method, target, reader)
	request = request.WithContext(identity.WithSession(request.Context(), session))
	for key, values := range headers {
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	recorder := httptest.NewRecorder()
	h.api.Handler().ServeHTTP(recorder, request)
	return recorder
}

func errorCode(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error body %q: %v", recorder.Body, err)
	}
	return envelope.Error.Code
}

func errorSideEffects(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var envelope struct {
		Error struct {
			SideEffects string `json:"sideEffects"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error body %q: %v", recorder.Body, err)
	}
	return envelope.Error.SideEffects
}

func v1Headers(values ...string) map[string][]string {
	if len(values) == 0 {
		return nil
	}
	return map[string][]string{controlplane.InstanceActionProtocolHeader: values}
}

func rawCall(t *testing.T, handler http.Handler, session identity.Session, method, target string, headers map[string][]string, body any) *httptest.ResponseRecorder {
	t.Helper()
	reader := bytes.NewReader(nil)
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request := httptest.NewRequest(method, target, reader)
	request = request.WithContext(identity.WithSession(request.Context(), session))
	for key, values := range headers {
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// TestRollbackAndUninstallPreflightNegotiationHeaderMatrix covers
// APPSTORE-C-88 / APPSTORE-TC-177: an absent header keeps the legacy shape, the
// exact v1 header returns the C-88 envelope, and empty, unknown or repeated
// headers are 409 instanceActionProtocolUnsupported.
func TestRollbackAndUninstallPreflightNegotiationHeaderMatrix(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
	}}
	service := New(Config{
		Source: source, Authorizer: &instanceAuthorizer{}, Changes: &instanceChanges{},
		PreviewRefs: NewPreviewRefs(v1KeySource{ring: v1Keyring()}, "install-1", func() time.Time { return observedNow }),
	})
	api := NewAPI(service)
	session := identity.Session{Username: "alice", Role: write.RoleMember}

	for _, testCase := range []struct {
		route  string
		action string
	}{
		{route: "rollback-preflight", action: "rollback"},
		{route: "uninstall-preflight", action: "uninstall"},
	} {
		target := "/api/v1/instances/default/web/" + testCase.route

		legacy := rawCall(t, api.Handler(), session, http.MethodPost, target, nil, nil)
		if legacy.Code != http.StatusOK {
			t.Fatalf("%s legacy status = %d, want 200; body %s", testCase.route, legacy.Code, legacy.Body)
		}
		var legacyBody map[string]any
		if err := json.Unmarshal(legacy.Body.Bytes(), &legacyBody); err != nil {
			t.Fatalf("%s decode legacy: %v", testCase.route, err)
		}
		if _, found := legacyBody["action"]; found {
			t.Fatalf("%s legacy body unexpectedly carries action", testCase.route)
		}
		if _, found := legacyBody["confirmation"]; found {
			t.Fatalf("%s legacy body unexpectedly carries confirmation", testCase.route)
		}

		v1 := rawCall(t, api.Handler(), session, http.MethodPost, target,
			v1Headers(controlplane.InstanceActionProtocolV1), nil)
		if v1.Code != http.StatusOK {
			t.Fatalf("%s v1 status = %d, want 200; body %s", testCase.route, v1.Code, v1.Body)
		}
		var envelope PreflightResponse
		if err := json.Unmarshal(v1.Body.Bytes(), &envelope); err != nil {
			t.Fatalf("%s decode v1: %v", testCase.route, err)
		}
		if envelope.Action != testCase.action || envelope.Confirmation == nil {
			t.Fatalf("%s v1 envelope = %+v, want action %q with a confirmation", testCase.route, envelope, testCase.action)
		}

		for _, header := range []struct {
			name   string
			values []string
		}{
			{name: "empty", values: []string{""}},
			{name: "unknown", values: []string{"preview-confirm-v2"}},
			{name: "repeated", values: []string{controlplane.InstanceActionProtocolV1, controlplane.InstanceActionProtocolV1}},
		} {
			recorder := rawCall(t, api.Handler(), session, http.MethodPost, target, v1Headers(header.values...), nil)
			if recorder.Code != http.StatusConflict {
				t.Fatalf("%s with %s header status = %d, want 409; body %s", testCase.route, header.name, recorder.Code, recorder.Body)
			}
			if code := errorCode(t, recorder); code != controlplane.CodeInstanceActionProtocolUnsupported {
				t.Fatalf("%s with %s header code = %q, want %q", testCase.route, header.name, code, controlplane.CodeInstanceActionProtocolUnsupported)
			}
		}
	}
}

// TestV1OnlyRoutesRequireExactNegotiationHeader covers APPSTORE-C-88: the
// upgrade preflight and every confirmation route accept only the exact v1
// header, never the legacy fallback.
func TestV1OnlyRoutesRequireExactNegotiationHeader(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{})
	session := identity.Session{Username: "alice", Role: write.RoleMember}

	routes := []string{
		"/api/v1/instances/default/web/upgrade-preflight",
		"/api/v1/instances/default/web/upgrade",
		"/api/v1/instances/default/web/rollback",
		"/api/v1/instances/default/web/uninstall",
	}
	for _, route := range routes {
		for _, headers := range []map[string][]string{
			nil,
			v1Headers(""),
			v1Headers("preview-confirm-v2"),
			v1Headers(controlplane.InstanceActionProtocolV1, controlplane.InstanceActionProtocolV1),
		} {
			recorder := rawCall(t, api.Handler(), session, http.MethodPost, route, headers, map[string]any{})
			if recorder.Code != http.StatusConflict {
				t.Fatalf("%s with headers %v status = %d, want 409; body %s", route, headers, recorder.Code, recorder.Body)
			}
			if code := errorCode(t, recorder); code != controlplane.CodeInstanceActionProtocolUnsupported {
				t.Fatalf("%s with headers %v code = %q, want %q", route, headers, code, controlplane.CodeInstanceActionProtocolUnsupported)
			}
		}
		// The exact v1 header reaches the handler instead of the protocol gate.
		recorder := rawCall(t, api.Handler(), session, http.MethodPost, route,
			v1Headers(controlplane.InstanceActionProtocolV1), map[string]any{})
		if recorder.Code == http.StatusConflict && errorCode(t, recorder) == controlplane.CodeInstanceActionProtocolUnsupported {
			t.Fatalf("%s with exact v1 header was refused as unsupported", route)
		}
	}
}

// TestV1RoutesCheckSessionAndRoleBeforeProtocolHeader covers APPSTORE-C-88:
// an unauthenticated request answers 401 and a read-only guest answers 403
// ahead of the protocol gate, so a missing or invalid negotiation header is
// never reported as the caller's error.
func TestV1RoutesCheckSessionAndRoleBeforeProtocolHeader(t *testing.T) {
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: observedNow},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{})
	guest := identity.Session{Username: "alice", Role: write.RoleGuest}

	// The six new routes have no legacy branch: no session is 401 ahead of the
	// protocol gate, and a guest is 403 whatever the header says.
	v1Only := []string{
		"/api/v1/instances/default/web/upgrade-preflight",
		"/api/v1/instances/default/web/upgrade",
		"/api/v1/instances/default/web/rollback",
		"/api/v1/instances/default/web/uninstall",
	}
	for _, route := range v1Only {
		request := httptest.NewRequest(http.MethodPost, route, bytes.NewReader(nil))
		recorder := httptest.NewRecorder()
		api.Handler().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusUnauthorized {
			t.Fatalf("%s without a session status = %d, want 401; body %s", route, recorder.Code, recorder.Body)
		}
		for _, headers := range []map[string][]string{
			nil,
			v1Headers("preview-confirm-v2"),
			v1Headers(controlplane.InstanceActionProtocolV1),
		} {
			recorder := rawCall(t, api.Handler(), guest, http.MethodPost, route, headers, map[string]any{})
			if recorder.Code != http.StatusForbidden {
				t.Fatalf("%s with guest and headers %v status = %d, want 403; body %s",
					route, headers, recorder.Code, recorder.Body)
			}
		}
	}

	// The rollback/uninstall previews keep the legacy branch only when the
	// header is absent; a present but invalid or valid header checks the
	// session and role before the protocol.
	for _, route := range []string{
		"/api/v1/instances/default/web/rollback-preflight",
		"/api/v1/instances/default/web/uninstall-preflight",
	} {
		for _, headers := range []map[string][]string{
			v1Headers(""),
			v1Headers("preview-confirm-v2"),
			v1Headers(controlplane.InstanceActionProtocolV1),
		} {
			request := httptest.NewRequest(http.MethodPost, route, bytes.NewReader(nil))
			for key, values := range headers {
				for _, value := range values {
					request.Header.Add(key, value)
				}
			}
			recorder := httptest.NewRecorder()
			api.Handler().ServeHTTP(recorder, request)
			if recorder.Code != http.StatusUnauthorized {
				t.Fatalf("%s without a session status = %d, want 401; body %s", route, recorder.Code, recorder.Body)
			}
			recorder = rawCall(t, api.Handler(), guest, http.MethodPost, route, headers, map[string]any{})
			if recorder.Code != http.StatusForbidden {
				t.Fatalf("%s with guest and headers %v status = %d, want 403; body %s",
					route, headers, recorder.Code, recorder.Body)
			}
		}
	}
}

// TestConfirmationUnavailableWhileAConfirmationIsPending covers KOSD-C-141:
// an instance still held by a pending confirmation keeps its storage result
// unknown, so a second confirmation answers 503 instanceConfirmationUnavailable
// rather than issuing another write or reporting a stale 409.
func TestConfirmationUnavailableWhileAConfirmationIsPending(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, _ := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	if envelope.Confirmation == nil {
		t.Fatalf("preflight = %+v, want a confirmation", envelope)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	harness.receipts.pending["uid-1"] = "confirmation-other"

	confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if confirm.Code != http.StatusServiceUnavailable ||
		errorCode(t, confirm) != controlplane.CodeInstanceConfirmationUnavailable {
		t.Fatalf("confirm status = %d code %q, want 503/%s; body %s",
			confirm.Code, errorCode(t, confirm), controlplane.CodeInstanceConfirmationUnavailable, confirm.Body)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 0 {
		t.Fatal("a confirmation while the instance is pending issued another write")
	}
}

// TestRollbackV1PreflightMapsLegacyRefusalToEnvelope covers APPSTORE-C-88: an
// instance without a previous version returns the C-84 envelope carrying the
// classified refusal and no confirmation.
func TestRollbackV1PreflightMapsLegacyRefusalToEnvelope(t *testing.T) {
	application := storedInstance(t, "uid-1")
	application["status"].(map[string]any)["previousApplied"] = nil
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: application, ObservedAt: observedNow},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{})
	session := identity.Session{Username: "alice", Role: write.RoleMember}

	recorder := rawCall(t, api.Handler(), session, http.MethodPost,
		"/api/v1/instances/default/web/rollback-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1), nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	var envelope PreflightResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if envelope.Action != "rollback" || envelope.Refusal == nil {
		t.Fatalf("envelope = %+v, want a rollback refusal", envelope)
	}
	if envelope.Refusal.Code != "noPreviousVersion" {
		t.Fatalf("refusal code = %q, want noPreviousVersion", envelope.Refusal.Code)
	}
	if envelope.Confirmation != nil {
		t.Fatalf("refused preflight returned a confirmation: %+v", envelope.Confirmation)
	}
}

func v1UpgradeFixture(t *testing.T, now time.Time) (*v1Harness, identity.Session, identity.Session, string) {
	t.Helper()
	owner, other := v1Identity(t)
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	current := v1CatalogueDefinition(t, v1Definition(t, "web", "1.0.0", "sha256:current", v1Template), "demo", "web", "def-current")
	candidate := v1CatalogueDefinition(t, v1Definition(t, candidateName, "2.0.0", "sha256:candidate", v1Template), "demo", "web", "snap-uid-1")
	objects := map[string]controlplane.ObservedObject{
		"Application/default/web": {
			Object:     v1UpgradeApplication(t, now, "uid-1", "web"),
			ObservedAt: now,
		},
		"ApplicationDefinition//web": {
			Object: v1DefinitionObject(t, current), ObservedAt: now,
		},
		"ApplicationDefinition//" + candidateName: {
			Object: v1DefinitionObject(t, candidate), ObservedAt: now,
		},
	}
	offer := change.Offer{
		Source: "demo", Entry: "web",
		Digest: "sha256:candidate", SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	}
	harness := newV1Harness(t, objects, offer)
	return harness, owner, other, candidateName
}

func v1RetryUpgradeFixture(t *testing.T, now time.Time) (identity.Session, map[string]controlplane.ObservedObject, change.Offer, string) {
	t.Helper()
	owner, _ := v1Identity(t)
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	current := v1CatalogueDefinition(t, v1Definition(t, "web", "1.0.0", "sha256:current", v1Template), "demo", "web", "def-current")
	candidate := v1CatalogueDefinition(t, v1Definition(t, candidateName, "2.0.0", "sha256:candidate", v1Template), "demo", "web", "snap-uid-1")
	application := v1UpgradeApplication(t, now, "uid-1", candidateName)
	application["status"].(map[string]any)["upgradeHold"] = map[string]any{
		"rollbackId":               "rb-1",
		"suppressedDefinitionRef":  candidateName,
		"suppressedDigest":         "sha256:candidate",
		"restoredDefinitionDigest": "sha256:current",
		"restoredRenderDigest":     "sha256:effective-render",
	}
	baselineName := catalogue.SnapshotName("demo", "web", "sha256:current")
	baseline := v1CatalogueDefinition(t, v1Definition(t, baselineName, "1.0.0", "sha256:current", v1Template), "demo", "web", "snap-old")
	objects := map[string]controlplane.ObservedObject{
		"Application/default/web":                 {Object: application, ObservedAt: now},
		"ApplicationDefinition//web":              {Object: v1DefinitionObject(t, current), ObservedAt: now},
		"ApplicationDefinition//" + baselineName:  {Object: v1DefinitionObject(t, baseline), ObservedAt: now},
		"ApplicationDefinition//" + candidateName: {Object: v1DefinitionObject(t, candidate), ObservedAt: now},
	}
	offer := change.Offer{
		Source: "demo", Entry: "web",
		Digest: "sha256:candidate", SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	}
	return owner, objects, offer, candidateName
}

func dynamicCount(client *dynamicfake.FakeDynamicClient, verb, resource string) int {
	count := 0
	for _, action := range client.Actions() {
		if action.GetVerb() == verb && action.GetResource().Resource == resource {
			count++
		}
	}
	return count
}

func v1ConfigMapCount(t *testing.T, client dynamic.Interface, namespace string) int {
	t.Helper()
	list, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list configmaps in %q: %v", namespace, err)
	}
	return len(list.Items)
}

// recordedCall is one dynamic client call and the storage request correlation
// its context carried.
type recordedCall struct {
	verb      string
	resource  string
	requestID string
}

// recordingDynamic wraps a dynamic client and records the request identifier
// carried by every call's context, so a case can prove only the conditional
// write is correlated with the receipt's storage key (KOSD-C-141).
type recordingDynamic struct {
	dynamic.Interface
	calls *[]recordedCall
}

func (d recordingDynamic) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &recordingNamespaced{
		NamespaceableResourceInterface: d.Interface.Resource(resource),
		calls:                          d.calls,
		resource:                       resource,
	}
}

type recordingNamespaced struct {
	dynamic.NamespaceableResourceInterface
	calls    *[]recordedCall
	resource schema.GroupVersionResource
}

func (n *recordingNamespaced) Namespace(namespace string) dynamic.ResourceInterface {
	return &recordingResource{
		ResourceInterface: n.NamespaceableResourceInterface.Namespace(namespace),
		calls:             n.calls,
		resource:          n.resource,
	}
}

func (n *recordingNamespaced) List(ctx context.Context, options metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	id, _ := reference.RequestIDFromContext(ctx)
	*n.calls = append(*n.calls, recordedCall{verb: "list", resource: n.resource.Resource, requestID: id})
	return n.NamespaceableResourceInterface.List(ctx, options)
}

type recordingResource struct {
	dynamic.ResourceInterface
	calls    *[]recordedCall
	resource schema.GroupVersionResource
}

func (r *recordingResource) record(ctx context.Context, verb string) {
	id, _ := reference.RequestIDFromContext(ctx)
	*r.calls = append(*r.calls, recordedCall{verb: verb, resource: r.resource.Resource, requestID: id})
}

func (r *recordingResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.record(ctx, "get")
	return r.ResourceInterface.Get(ctx, name, options, subresources...)
}

func (r *recordingResource) List(ctx context.Context, options metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	r.record(ctx, "list")
	return r.ResourceInterface.List(ctx, options)
}

func (r *recordingResource) Update(ctx context.Context, obj *unstructured.Unstructured, options metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.record(ctx, "update")
	return r.ResourceInterface.Update(ctx, obj, options, subresources...)
}

func (r *recordingResource) Create(ctx context.Context, obj *unstructured.Unstructured, options metav1.CreateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	r.record(ctx, "create")
	return r.ResourceInterface.Create(ctx, obj, options, subresources...)
}

func (r *recordingResource) Delete(ctx context.Context, name string, options metav1.DeleteOptions, subresources ...string) error {
	r.record(ctx, "delete")
	return r.ResourceInterface.Delete(ctx, name, options, subresources...)
}

// TestUpgradePreflightAndConfirmationUpdateDefinitionRef covers APPSTORE-C-84
// and KOSD-C-141 / KOSD-TC-241: the preflight issues a one-time preview
// reference, the confirmation conditionally updates only
// Application.spec.definitionRef, and a resubmission returns the original
// receipt without a second write.
func TestUpgradePreflightAndConfirmationUpdateDefinitionRef(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, candidateName := v1UpgradeFixture(t, now)

	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	if preflight.Code != http.StatusOK {
		t.Fatalf("preflight status = %d, want 200; body %s", preflight.Code, preflight.Body)
	}
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	if envelope.Action != "upgrade" || envelope.Refusal != nil || envelope.Confirmation == nil {
		t.Fatalf("preflight = %+v, want an executable upgrade confirmation", envelope)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	if previewRef == "" {
		t.Fatalf("confirmation body carries no previewRef: %+v", envelope.Confirmation.Body)
	}

	confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if confirm.Code != http.StatusAccepted {
		t.Fatalf("confirm status = %d, want 202; body %s", confirm.Code, confirm.Body)
	}
	var response ConfirmationResponse
	if err := json.Unmarshal(confirm.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode confirm: %v", err)
	}
	if !response.Accepted || response.Application.UID != "uid-1" {
		t.Fatalf("confirm response = %+v", response)
	}

	updated, err := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read dynamic application: %v", err)
	}
	definitionRef, _, _ := unstructured.NestedString(updated.Object, "spec", "definitionRef")
	if definitionRef != candidateName {
		t.Fatalf("spec.definitionRef = %q, want %q", definitionRef, candidateName)
	}
	ownerSpec, _, _ := unstructured.NestedString(updated.Object, "spec", "owner")
	configMap, _, _ := unstructured.NestedMap(updated.Object, "spec", "config")
	if ownerSpec != "alice" || configMap["mode"] != "new" {
		t.Fatalf("confirmation changed unrelated spec fields: owner=%q config=%v", ownerSpec, configMap)
	}
	if count := dynamicCount(harness.dynamic, "update", "applications"); count != 1 {
		t.Fatalf("application updates = %d, want 1", count)
	}

	// Resubmitting the same preview reference returns the original receipt.
	replay := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if replay.Code != http.StatusAccepted {
		t.Fatalf("replay status = %d, want 202; body %s", replay.Code, replay.Body)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 1 {
		t.Fatal("replaying the same preview reference performed a second write")
	}
}

// TestUpgradeConfirmationUnderRollbackHoldCreatesRetryRecord covers KOSD-C-141:
// when the spec already names the candidate and a rollback hold is active, the
// confirmation creates a one-shot retryUpgrade action record instead of writing
// the spec again.
func TestUpgradeConfirmationUnderRollbackHoldCreatesRetryRecord(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, objects, offer, candidateName := v1RetryUpgradeFixture(t, now)
	harness := newV1Harness(t, objects, offer)

	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	if preflight.Code != http.StatusOK {
		t.Fatalf("preflight status = %d; body %s", preflight.Code, preflight.Body)
	}
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	if envelope.Refusal != nil || envelope.Confirmation == nil {
		t.Fatalf("preflight = %+v, want a retry confirmation", envelope)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if confirm.Code != http.StatusAccepted {
		t.Fatalf("confirm status = %d, want 202; body %s", confirm.Code, confirm.Body)
	}
	recordName := app.RetryUpgradeRecordName("uid-1", "rb-1")
	record, err := harness.dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(api.SystemNamespace).Get(context.Background(), recordName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read retryUpgrade record %q: %v", recordName, err)
	}
	labels, _, _ := unstructured.NestedStringMap(record.Object, "metadata", "labels")
	if labels[app.ActionLabel] != app.ActionRetryUpgrade {
		t.Fatalf("record action label = %q, want %q", labels[app.ActionLabel], app.ActionRetryUpgrade)
	}
	data, _, _ := unstructured.NestedStringMap(record.Object, "data")
	if data[app.ActionDataKey] != "default/web" || data[app.ActionRetryRollbackKey] != "rb-1" ||
		data[app.ActionRetryDefinitionRefKey] != candidateName ||
		data[app.ActionRetryCandidateDigestKey] != "sha256:candidate" || data[app.ActionRetryConfirmationKey] == "" {
		t.Fatalf("retryUpgrade record data = %v", data)
	}
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		harness.source.objects["Application/default/web"].Object, application); err != nil {
		t.Fatalf("decode application: %v", err)
	}
	expectedBasis, err := app.RetryUpgradeBasisDigest(application, candidateName, "snap-uid-1", "sha256:candidate")
	if err != nil {
		t.Fatalf("retry upgrade basis: %v", err)
	}
	if data[app.ActionRetryBasisKey] == "" || data[app.ActionRetryBasisKey] != expectedBasis {
		t.Fatalf("retryUpgrade basis = %q, want %q", data[app.ActionRetryBasisKey], expectedBasis)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 0 {
		t.Fatal("a retryUpgrade confirmation must not rewrite the application spec")
	}
}

// TestV1RetryUpgradeRecordReachesTheApplicationReconciler covers KOSD-C-141:
// the confirmation writes the retryUpgrade record into the installation
// namespace, the application reconciler reads and consumes it once, clears the
// hold, and does not rewrite the already equal spec. Both the default and a
// non-default installation must work.
func TestV1RetryUpgradeRecordReachesTheApplicationReconciler(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	for _, namespace := range []string{api.SystemNamespace, "ops-system"} {
		t.Run(namespace, func(t *testing.T) {
			owner, objects, offer, _ := v1RetryUpgradeFixture(t, now)
			harness := newV1HarnessInNamespace(t, namespace, objects, offer)

			preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade-preflight",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"targetDigest": "sha256:candidate"})
			if preflight.Code != http.StatusOK {
				t.Fatalf("preflight status = %d; body %s", preflight.Code, preflight.Body)
			}
			var envelope PreflightResponse
			if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("decode preflight: %v", err)
			}
			if envelope.Confirmation == nil {
				t.Fatalf("preflight = %+v, want a retry confirmation", envelope)
			}
			previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
			confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": previewRef})
			if confirm.Code != http.StatusAccepted {
				t.Fatalf("confirm status = %d, want 202; body %s", confirm.Code, confirm.Body)
			}

			recordName := app.RetryUpgradeRecordName("uid-1", "rb-1")
			configMaps := harness.dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"})
			if _, err := configMaps.Namespace(namespace).Get(context.Background(), recordName, metav1.GetOptions{}); err != nil {
				t.Fatalf("read retryUpgrade record from %q: %v", namespace, err)
			}
			if namespace != api.SystemNamespace {
				if _, err := configMaps.Namespace(api.SystemNamespace).Get(context.Background(), recordName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("non-default installation wrote retryUpgrade record into %q: err=%v", api.SystemNamespace, err)
				}
			}

			before, err := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application before reconcile: %v", err)
			}
			specBefore, _, _ := unstructured.NestedMap(before.Object, "spec")
			versionBefore := before.GetResourceVersion()

			store := &appActionStore{dynamic: harness.dynamic}
			controller := app.NewController(store, app.Options{Namespace: namespace})
			if _, err := controller.Reconcile(context.Background(), reconcile.Request{
				Kind: "Application", Namespace: "default", Name: "web",
			}); err != nil {
				t.Fatalf("reconcile retryUpgrade record: %v", err)
			}

			if len(store.deleted) != 1 || store.deleted[0].Namespace != namespace || store.deleted[0].Name != recordName {
				t.Fatalf("deleted records = %+v, want one %s record in %q", store.deleted, recordName, namespace)
			}
			if store.statusWrites != 1 {
				t.Fatalf("status writes = %d, want 1", store.statusWrites)
			}
			if len(store.statusDocuments) != 1 || store.statusDocuments[0].GetUID() != "uid-1" ||
				store.statusDocuments[0].GetResourceVersion() != versionBefore {
				t.Fatalf("status write preconditions = %+v, want uid-1 at version %q", store.statusDocuments, versionBefore)
			}
			if store.applies != 0 {
				t.Fatalf("object applies = %d, want none while consuming the retry record", store.applies)
			}
			if _, err := configMaps.Namespace(namespace).Get(context.Background(), recordName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("retryUpgrade record after reconcile: err=%v, want NotFound", err)
			}

			after, err := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application after reconcile: %v", err)
			}
			specAfter, _, _ := unstructured.NestedMap(after.Object, "spec")
			if !reflect.DeepEqual(specBefore, specAfter) {
				t.Fatalf("spec changed from %v to %v", specBefore, specAfter)
			}
			application := &v1beta1.Application{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(after.Object, application); err != nil {
				t.Fatalf("decode application after reconcile: %v", err)
			}
			if application.Status.UpgradeHold != nil {
				t.Fatalf("upgradeHold = %+v, want the hold cleared by the takeover", application.Status.UpgradeHold)
			}
			if application.Status.Phase != app.PhaseReady || application.Status.Upgrade != nil {
				t.Fatalf("status = %+v, want Ready with the upgrade report cleared", application.Status)
			}
			tookOver := false
			for _, condition := range application.Status.Conditions {
				if condition.Type == api.ConditionReconciled && strings.Contains(condition.Message, "回滚保持已接管") {
					tookOver = true
				}
			}
			if !tookOver {
				t.Fatalf("conditions = %+v, want the takeover reported", application.Status.Conditions)
			}
		})
	}
}

func v1RetryConfirm(t *testing.T, harness *v1Harness, owner identity.Session) string {
	t.Helper()
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	if preflight.Code != http.StatusOK {
		t.Fatalf("preflight status = %d; body %s", preflight.Code, preflight.Body)
	}
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	if envelope.Confirmation == nil {
		t.Fatalf("preflight = %+v, want a retry confirmation", envelope)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if confirm.Code != http.StatusAccepted {
		t.Fatalf("confirm status = %d, want 202; body %s", confirm.Code, confirm.Body)
	}
	return previewRef
}

// TestV1RetryUpgradeTakeoverRefusesAChangedInstanceBasis covers KOSD-C-141:
// a retryUpgrade confirmation that changed the execution-relevant instance
// basis after the confirmation must not clear the hold or take over the target.
func TestV1RetryUpgradeTakeoverRefusesAChangedInstanceBasis(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	for _, namespace := range []string{api.SystemNamespace, "ops-system"} {
		t.Run(namespace, func(t *testing.T) {
			owner, objects, offer, _ := v1RetryUpgradeFixture(t, now)
			harness := newV1HarnessInNamespace(t, namespace, objects, offer)
			v1RetryConfirm(t, harness, owner)

			applicationResource := harness.dynamic.Resource(applicationType.GVR()).Namespace("default")
			current, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application before change: %v", err)
			}
			if err := unstructured.SetNestedField(current.Object, "changed", "spec", "config", "mode"); err != nil {
				t.Fatalf("change config: %v", err)
			}
			if _, err := applicationResource.Update(context.Background(), current, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("update application: %v", err)
			}

			store := &appActionStore{dynamic: harness.dynamic}
			controller := app.NewController(store, app.Options{Namespace: namespace})
			if _, err := controller.Reconcile(context.Background(), reconcile.Request{
				Kind: "Application", Namespace: "default", Name: "web",
			}); err != nil {
				t.Fatalf("reconcile changed retryUpgrade: %v", err)
			}

			if store.statusWrites != 1 || store.applies != 0 {
				t.Fatalf("status writes/applies = %d/%d, want 1/0", store.statusWrites, store.applies)
			}
			recordName := app.RetryUpgradeRecordName("uid-1", "rb-1")
			if _, err := harness.dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
				Namespace(namespace).Get(context.Background(), recordName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("changed retryUpgrade record after reconcile: err=%v, want NotFound", err)
			}

			after, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application after reconcile: %v", err)
			}
			application := &v1beta1.Application{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(after.Object, application); err != nil {
				t.Fatalf("decode application after reconcile: %v", err)
			}
			hold := application.Status.UpgradeHold
			if hold == nil {
				t.Fatal("the refused takeover dropped the upgrade hold")
			}
			if hold.RollbackID == "" || hold.RollbackID == "rb-1" {
				t.Fatalf("rollbackId = %q, want a fresh identity for the corrected preflight", hold.RollbackID)
			}
			if hold.TakenOverConfirmationID != "" {
				t.Fatalf("takenOver = %q, want no confirmation taken over", hold.TakenOverConfirmationID)
			}
			if hold.SuppressedDefinitionRef == "" || hold.SuppressedDigest != "sha256:candidate" ||
				hold.RestoredDefinitionDigest != "sha256:current" ||
				hold.RestoredRenderDigest != "sha256:effective-render" {
				t.Fatalf("upgradeHold = %+v, want the restored baseline facts kept", hold)
			}
			if application.Status.Applied == nil || application.Status.Applied.DefinitionDigest != "sha256:current" {
				t.Fatalf("applied = %+v, want the restored baseline kept", application.Status.Applied)
			}
			condition, found := state.Find(application.Status.Conditions, app.ConditionUpgradeFailed)
			if !found || !strings.Contains(condition.Message, "实例依据与确认绑定的预览依据不一致") {
				t.Fatalf("UpgradeFailed = %+v, want the basis mismatch reported", condition)
			}
			for _, existing := range application.Status.Conditions {
				if existing.Type == api.ConditionReconciled && strings.Contains(existing.Message, "回滚保持已接管") {
					t.Fatalf("conditions = %+v, want no takeover on a changed basis", application.Status.Conditions)
				}
			}
			mode, _, _ := unstructured.NestedString(after.Object, "spec", "config", "mode")
			if mode != "changed" {
				t.Fatalf("spec.config.mode = %q, want the reconciled spec left unchanged", mode)
			}
		})
	}
}

// TestV1RetryUpgradeTakeoverKeepsTheHoldOnAStatusConflict covers KOSD-C-141:
// the takeover status write uses the observed UID and resourceVersion as its
// precondition, so a concurrent version change leaves the hold and the record
// intact instead of reporting a takeover.
func TestV1RetryUpgradeTakeoverKeepsTheHoldOnAStatusConflict(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, objects, offer, _ := v1RetryUpgradeFixture(t, now)
	harness := newV1HarnessInNamespace(t, api.SystemNamespace, objects, offer)
	v1RetryConfirm(t, harness, owner)

	applicationResource := harness.dynamic.Resource(applicationType.GVR()).Namespace("default")
	recordName := app.RetryUpgradeRecordName("uid-1", "rb-1")
	bumped := false
	store := &appActionStore{
		dynamic: harness.dynamic,
		beforeStatusApply: func() {
			if bumped {
				return
			}
			bumped = true
			current, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application for the concurrent write: %v", err)
			}
			current.SetResourceVersion("43")
			if _, err := applicationResource.Update(context.Background(), current, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("concurrent application write: %v", err)
			}
		},
	}
	controller := app.NewController(store, app.Options{Namespace: api.SystemNamespace})
	_, reconcileErr := controller.Reconcile(context.Background(), reconcile.Request{
		Kind: "Application", Namespace: "default", Name: "web",
	})
	if reconcileErr == nil || !apierrors.IsConflict(reconcileErr) {
		t.Fatalf("reconcile error = %v, want a version conflict", reconcileErr)
	}
	if store.statusWrites != 0 || len(store.deleted) != 0 {
		t.Fatalf("status writes/deletes = %d/%d, want 0/0", store.statusWrites, len(store.deleted))
	}
	if _, err := harness.dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(api.SystemNamespace).Get(context.Background(), recordName, metav1.GetOptions{}); err != nil {
		t.Fatalf("retryUpgrade record after conflict: %v, want it kept for retry", err)
	}
	after, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read application after conflict: %v", err)
	}
	application := &v1beta1.Application{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(after.Object, application); err != nil {
		t.Fatalf("decode application after conflict: %v", err)
	}
	if application.Status.UpgradeHold == nil || application.Status.UpgradeHold.TakenOverConfirmationID != "" {
		t.Fatalf("upgradeHold = %+v, want the hold untouched by the conflicted write", application.Status.UpgradeHold)
	}
	if application.Status.Phase != app.PhaseReady {
		t.Fatalf("phase = %q, want %q", application.Status.Phase, app.PhaseReady)
	}
	for _, condition := range application.Status.Conditions {
		if condition.Type == api.ConditionReconciled && strings.Contains(condition.Message, "回滚保持已接管") {
			t.Fatalf("conditions = %+v, want no takeover on a version conflict", application.Status.Conditions)
		}
	}
}

// TestConfirmationRejectsStaleExpiredAndForeignSession covers APPSTORE-C-84:
// the confirmation binds the original session and preview basis, and an
// expired reference is 409 instancePreviewStale with no object changed.
func TestConfirmationRejectsStaleExpiredAndForeignSession(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, other, _ := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)

	foreign := rawCall(t, harness.api.Handler(), other, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if foreign.Code != http.StatusForbidden || errorCode(t, foreign) != controlplane.CodeInstanceActionForbidden {
		t.Fatalf("foreign session status = %d code %q, want 403/%s", foreign.Code, errorCode(t, foreign), controlplane.CodeInstanceActionForbidden)
	}

	expiredRef := previewRef
	*harness.now = now.Add(PreviewRefTTL)
	expired := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": expiredRef})
	if expired.Code != http.StatusConflict || errorCode(t, expired) != controlplane.CodeInstancePreviewStale {
		t.Fatalf("expired status = %d code %q, want 409/%s", expired.Code, errorCode(t, expired), controlplane.CodeInstancePreviewStale)
	}

	// A changed preview basis invalidates the reference.
	harness2, owner2, _, _ := v1UpgradeFixture(t, now)
	fresh := rawCall(t, harness2.api.Handler(), owner2, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var freshEnvelope PreflightResponse
	_ = json.Unmarshal(fresh.Body.Bytes(), &freshEnvelope)
	freshRef, _ := freshEnvelope.Confirmation.Body["previewRef"].(string)
	changed := harness2.source.objects["Application/default/web"].Object
	spec, _, _ := unstructured.NestedMap(changed, "spec")
	spec["config"] = map[string]any{"mode": "changed"}
	_ = unstructured.SetNestedMap(changed, spec, "spec")
	stale := rawCall(t, harness2.api.Handler(), owner2, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": freshRef})
	if stale.Code != http.StatusConflict || errorCode(t, stale) != controlplane.CodeInstancePreviewStale {
		t.Fatalf("changed basis status = %d code %q, want 409/%s", stale.Code, errorCode(t, stale), controlplane.CodeInstancePreviewStale)
	}
	updated, _ := harness2.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
	if ref, _, _ := unstructured.NestedString(updated.Object, "spec", "definitionRef"); ref != "web" {
		t.Fatalf("stale confirmation changed definitionRef to %q", ref)
	}
}

// TestPreflightAndConfirmationUnavailableWhenKeyringMissing covers KOSD-C-140:
// a missing key ring makes an executable preflight and a confirmation return
// their dedicated 503 codes rather than a stale 409.
func TestPreflightAndConfirmationUnavailableWhenKeyringMissing(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: now},
	}}
	offers := newMemoryOffers()
	receipts := newMemoryReceipts(offers)
	previews := NewPreviewRefs(v1KeySource{err: ErrPreviewKeyringUnavailable}, "install-1", func() time.Time { return now })
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		applicationType.GVR():                   "ApplicationList",
		{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
	}, v1Unstructured(t, storedInstance(t, "uid-1")))
	service := New(Config{
		Source: source, Authorizer: &instanceAuthorizer{}, Changes: &instanceChanges{},
		Receipts: receipts, Offers: offers, PreviewRefs: previews,
		Installation: "install-1", Dynamic: dynamic, Now: func() time.Time { return now },
	})
	api := NewAPI(service)

	preflight := rawCall(t, api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/rollback-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1), nil)
	if preflight.Code != http.StatusServiceUnavailable || errorCode(t, preflight) != controlplane.CodeInstancePreflightUnavailable {
		t.Fatalf("preflight status = %d code %q, want 503/%s", preflight.Code, errorCode(t, preflight), controlplane.CodeInstancePreflightUnavailable)
	}
	confirm := rawCall(t, api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/rollback",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": "a.b.c"})
	if confirm.Code != http.StatusServiceUnavailable || errorCode(t, confirm) != controlplane.CodeInstanceConfirmationUnavailable {
		t.Fatalf("confirm status = %d code %q, want 503/%s", confirm.Code, errorCode(t, confirm), controlplane.CodeInstanceConfirmationUnavailable)
	}
}

// TestRollbackAndUninstallConfirmationsWriteTheirTargets covers APPSTORE-C-84:
// a rollback confirmation creates the rollback action record in the
// installation namespace, the application reconciler consumes it once, and an
// uninstall confirmation deletes the Application.
func TestRollbackAndUninstallConfirmationsWriteTheirTargets(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)

	for _, namespace := range []string{api.SystemNamespace, "ops-system"} {
		t.Run("rollback/"+namespace, func(t *testing.T) {
			rollbackHarness := newV1HarnessInNamespace(t, namespace, map[string]controlplane.ObservedObject{
				"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: now},
			})
			preflight := rawCall(t, rollbackHarness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/rollback-preflight",
				v1Headers(controlplane.InstanceActionProtocolV1), nil)
			if preflight.Code != http.StatusOK {
				t.Fatalf("rollback preflight status = %d; body %s", preflight.Code, preflight.Body)
			}
			var envelope PreflightResponse
			_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
			if envelope.Confirmation == nil {
				t.Fatalf("rollback preflight = %+v, want confirmation", envelope)
			}
			previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
			confirm := rawCall(t, rollbackHarness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/rollback",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": previewRef})
			if confirm.Code != http.StatusAccepted {
				t.Fatalf("rollback confirm status = %d; body %s", confirm.Code, confirm.Body)
			}
			recordName := app.RollbackRecordName("uid-1", "sha256:previous", "sha256:effective")
			configMaps := rollbackHarness.dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"})
			record, err := configMaps.Namespace(namespace).Get(context.Background(), recordName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read rollback record %q from %q: %v", recordName, namespace, err)
			}
			labels, _, _ := unstructured.NestedStringMap(record.Object, "metadata", "labels")
			if labels[app.ActionLabel] != app.ActionRollback {
				t.Fatalf("rollback record label = %q, want %q", labels[app.ActionLabel], app.ActionRollback)
			}
			if namespace != api.SystemNamespace {
				if _, err := configMaps.Namespace(api.SystemNamespace).Get(context.Background(), recordName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("non-default installation wrote rollback record into %q: err=%v", api.SystemNamespace, err)
				}
			}

			before, err := rollbackHarness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application before reconcile: %v", err)
			}
			specBefore, _, _ := unstructured.NestedMap(before.Object, "spec")

			store := &appActionStore{dynamic: rollbackHarness.dynamic}
			controller := app.NewController(store, app.Options{Namespace: namespace})
			if _, err := controller.Reconcile(context.Background(), reconcile.Request{
				Kind: "Application", Namespace: "default", Name: "web",
			}); err != nil {
				t.Fatalf("reconcile rollback record: %v", err)
			}
			if len(store.deleted) != 1 || store.deleted[0].Namespace != namespace || store.deleted[0].Name != recordName {
				t.Fatalf("deleted records = %+v, want one %s record in %q", store.deleted, recordName, namespace)
			}
			if store.statusWrites != 1 || store.applies != 0 {
				t.Fatalf("status writes/applies = %d/%d, want 1/0", store.statusWrites, store.applies)
			}
			if _, err := configMaps.Namespace(namespace).Get(context.Background(), recordName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("rollback record after reconcile: err=%v, want NotFound", err)
			}
			after, err := rollbackHarness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application after reconcile: %v", err)
			}
			specAfter, _, _ := unstructured.NestedMap(after.Object, "spec")
			if !reflect.DeepEqual(specBefore, specAfter) {
				t.Fatalf("spec changed from %v to %v", specBefore, specAfter)
			}
			application := &v1beta1.Application{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(after.Object, application); err != nil {
				t.Fatalf("decode application after reconcile: %v", err)
			}
			if application.Status.Phase != app.PhaseUpgrading || application.Status.Rollback == nil {
				t.Fatalf("status = %+v, want an accepted rollback", application.Status)
			}
			if application.Status.Rollback.RenderDigest != "sha256:previous" ||
				application.Status.Rollback.Baseline != "sha256:effective" {
				t.Fatalf("rollback status = %+v, want target/baseline render digests", application.Status.Rollback)
			}
		})
	}

	uninstallHarness := newV1Harness(t, map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: now},
	})
	uninstallPreflight := rawCall(t, uninstallHarness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/uninstall-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1), nil)
	if uninstallPreflight.Code != http.StatusOK {
		t.Fatalf("uninstall preflight status = %d; body %s", uninstallPreflight.Code, uninstallPreflight.Body)
	}
	var uninstallEnvelope PreflightResponse
	_ = json.Unmarshal(uninstallPreflight.Body.Bytes(), &uninstallEnvelope)
	if uninstallEnvelope.Confirmation == nil {
		t.Fatalf("uninstall preflight = %+v, want confirmation", uninstallEnvelope)
	}
	uninstallRef, _ := uninstallEnvelope.Confirmation.Body["previewRef"].(string)
	uninstallConfirm := rawCall(t, uninstallHarness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/uninstall",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": uninstallRef})
	if uninstallConfirm.Code != http.StatusAccepted {
		t.Fatalf("uninstall confirm status = %d; body %s", uninstallConfirm.Code, uninstallConfirm.Body)
	}
	if _, err := uninstallHarness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{}); err == nil {
		t.Fatal("uninstall confirmation did not delete the Application")
	}
}

// TestRollbackConfirmationRejectsAChangedBaseline covers KOSD-C-141 /
// APPSTORE-C-84: the rollback preview basis binds both the effective and the
// previous successful baseline, so a confirmation whose candidate baseline
// changed after the preflight is 409 instancePreviewStale and writes no record.
func TestRollbackConfirmationRejectsAChangedBaseline(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "previous render",
			mutate: func(object map[string]any) {
				_ = unstructured.SetNestedField(object, "sha256:changed-previous", "status", "previousApplied", "renderDigest")
			},
		},
		{
			name: "previous definition",
			mutate: func(object map[string]any) {
				_ = unstructured.SetNestedField(object, "sha256:changed-previous-package", "status", "previousApplied", "definitionDigest")
			},
		},
		{
			name: "effective render",
			mutate: func(object map[string]any) {
				_ = unstructured.SetNestedField(object, "sha256:changed-effective", "status", "applied", "renderDigest")
			},
		},
	}
	for _, namespace := range []string{api.SystemNamespace, "ops-system"} {
		for _, testCase := range cases {
			t.Run(namespace+"/"+testCase.name, func(t *testing.T) {
				harness := newV1HarnessInNamespace(t, namespace, map[string]controlplane.ObservedObject{
					"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: now},
				})
				preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
					"/api/v1/instances/default/web/rollback-preflight",
					v1Headers(controlplane.InstanceActionProtocolV1), nil)
				if preflight.Code != http.StatusOK {
					t.Fatalf("rollback preflight status = %d; body %s", preflight.Code, preflight.Body)
				}
				var envelope PreflightResponse
				if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
					t.Fatalf("decode preflight: %v", err)
				}
				if envelope.Confirmation == nil {
					t.Fatalf("rollback preflight = %+v, want confirmation", envelope)
				}
				previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
				testCase.mutate(harness.source.objects["Application/default/web"].Object)

				confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
					"/api/v1/instances/default/web/rollback",
					v1Headers(controlplane.InstanceActionProtocolV1),
					map[string]any{"previewRef": previewRef})
				if confirm.Code != http.StatusConflict || errorCode(t, confirm) != controlplane.CodeInstancePreviewStale {
					t.Fatalf("changed baseline status = %d code %q, want 409/%s",
						confirm.Code, errorCode(t, confirm), controlplane.CodeInstancePreviewStale)
				}
				if count := v1ConfigMapCount(t, harness.dynamic, namespace); count != 0 {
					t.Fatalf("changed rollback baseline wrote %d configmaps into %q", count, namespace)
				}
				if namespace != api.SystemNamespace {
					if count := v1ConfigMapCount(t, harness.dynamic, api.SystemNamespace); count != 0 {
						t.Fatalf("changed rollback baseline wrote %d configmaps into %q", count, api.SystemNamespace)
					}
				}
				updated, err := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
				if err != nil {
					t.Fatalf("read application after stale rollback: %v", err)
				}
				if ref, _, _ := unstructured.NestedString(updated.Object, "spec", "definitionRef"); ref != "web" {
					t.Fatalf("stale rollback changed definitionRef to %q", ref)
				}
			})
		}
	}
}

// TestRollbackConfirmationRejectsAnInFlightRollback covers KOSD-C-120: a
// rollback confirmed against a ready instance is 409 once a rollback or other
// change is already in flight, and writes no action record.
func TestRollbackConfirmationRejectsAnInFlightRollback(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "rollback in flight",
			mutate: func(object map[string]any) {
				_ = unstructured.SetNestedField(object, "Upgrading", "status", "phase")
				_ = unstructured.SetNestedMap(object, map[string]any{
					"renderDigest": "sha256:previous",
					"baseline":     "sha256:effective",
					"acceptedAt":   "2026-12-22T10:00:00Z",
				}, "status", "rollback")
			},
		},
		{
			name: "change in flight",
			mutate: func(object map[string]any) {
				_ = unstructured.SetNestedField(object, "Upgrading", "status", "phase")
			},
		},
	}
	for _, namespace := range []string{api.SystemNamespace, "ops-system"} {
		for _, testCase := range cases {
			t.Run(namespace+"/"+testCase.name, func(t *testing.T) {
				harness := newV1HarnessInNamespace(t, namespace, map[string]controlplane.ObservedObject{
					"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: now},
				})
				preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
					"/api/v1/instances/default/web/rollback-preflight",
					v1Headers(controlplane.InstanceActionProtocolV1), nil)
				if preflight.Code != http.StatusOK {
					t.Fatalf("rollback preflight status = %d; body %s", preflight.Code, preflight.Body)
				}
				var envelope PreflightResponse
				if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
					t.Fatalf("decode preflight: %v", err)
				}
				if envelope.Confirmation == nil {
					t.Fatalf("rollback preflight = %+v, want confirmation", envelope)
				}
				previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
				testCase.mutate(harness.source.objects["Application/default/web"].Object)

				confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
					"/api/v1/instances/default/web/rollback",
					v1Headers(controlplane.InstanceActionProtocolV1),
					map[string]any{"previewRef": previewRef})
				if confirm.Code != http.StatusConflict || errorCode(t, confirm) != controlplane.CodeInstancePreviewStale {
					t.Fatalf("in-flight rollback status = %d code %q, want 409/%s",
						confirm.Code, errorCode(t, confirm), controlplane.CodeInstancePreviewStale)
				}
				if count := v1ConfigMapCount(t, harness.dynamic, namespace); count != 0 {
					t.Fatalf("in-flight rollback wrote %d configmaps into %q", count, namespace)
				}
				if namespace != api.SystemNamespace {
					if count := v1ConfigMapCount(t, harness.dynamic, api.SystemNamespace); count != 0 {
						t.Fatalf("in-flight rollback wrote %d configmaps into %q", count, api.SystemNamespace)
					}
				}
			})
		}
	}
}

// TestV1RetryUpgradeCanBeReconfirmedAfterAFailedTakeover covers KOSD-C-141: a
// refused takeover keeps the restored baseline and advances the hold identity,
// so the corrected target can be preflighted and confirmed once. The old
// confirmation reference only replays its original receipt.
func TestV1RetryUpgradeCanBeReconfirmedAfterAFailedTakeover(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	for _, namespace := range []string{api.SystemNamespace, "ops-system"} {
		t.Run(namespace, func(t *testing.T) {
			owner, objects, offer, _ := v1RetryUpgradeFixture(t, now)
			harness := newV1HarnessInNamespace(t, namespace, objects, offer)
			configMaps := harness.dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"})
			applicationResource := harness.dynamic.Resource(applicationType.GVR()).Namespace("default")

			preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade-preflight",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"targetDigest": "sha256:candidate"})
			if preflight.Code != http.StatusOK {
				t.Fatalf("preflight status = %d; body %s", preflight.Code, preflight.Body)
			}
			var envelope PreflightResponse
			if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("decode preflight: %v", err)
			}
			if envelope.Confirmation == nil {
				t.Fatalf("preflight = %+v; body %s, want a retry confirmation", envelope, preflight.Body)
			}
			firstRef, _ := envelope.Confirmation.Body["previewRef"].(string)
			first := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": firstRef})
			if first.Code != http.StatusAccepted {
				t.Fatalf("confirm status = %d, want 202; body %s", first.Code, first.Body)
			}
			oldRecordName := app.RetryUpgradeRecordName("uid-1", "rb-1")
			if _, err := configMaps.Namespace(namespace).Get(context.Background(), oldRecordName, metav1.GetOptions{}); err != nil {
				t.Fatalf("read the initial retryUpgrade record: %v", err)
			}

			current, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application: %v", err)
			}
			if err := unstructured.SetNestedField(current.Object, "changed", "spec", "config", "mode"); err != nil {
				t.Fatalf("change config: %v", err)
			}
			if _, err := applicationResource.Update(context.Background(), current, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("update application: %v", err)
			}

			store := &appActionStore{dynamic: harness.dynamic}
			controller := app.NewController(store, app.Options{Namespace: namespace})
			if _, err := controller.Reconcile(context.Background(), reconcile.Request{
				Kind: "Application", Namespace: "default", Name: "web",
			}); err != nil {
				t.Fatalf("reconcile the changed retryUpgrade: %v", err)
			}

			afterFailure, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application after failure: %v", err)
			}
			failedApplication := &v1beta1.Application{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(afterFailure.Object, failedApplication); err != nil {
				t.Fatalf("decode application after failure: %v", err)
			}
			if failedApplication.Status.UpgradeHold == nil {
				t.Fatal("the failed takeover dropped the upgrade hold")
			}
			advanced := failedApplication.Status.UpgradeHold.RollbackID
			if advanced == "" || advanced == "rb-1" {
				t.Fatalf("rollbackId = %q, want a fresh identity after the failure", advanced)
			}
			if failedApplication.Status.UpgradeHold.TakenOverConfirmationID != "" {
				t.Fatalf("takenOver = %q, want no confirmation taken over", failedApplication.Status.UpgradeHold.TakenOverConfirmationID)
			}
			if failedApplication.Status.Applied == nil || failedApplication.Status.Applied.DefinitionDigest != "sha256:current" {
				t.Fatalf("applied = %+v, want the restored baseline kept", failedApplication.Status.Applied)
			}
			if failedApplication.Status.UpgradeHold.RestoredDefinitionDigest != "sha256:current" ||
				failedApplication.Status.UpgradeHold.RestoredRenderDigest != "sha256:effective-render" {
				t.Fatalf("upgradeHold = %+v, want the restored baseline facts kept", failedApplication.Status.UpgradeHold)
			}
			if _, err := configMaps.Namespace(namespace).Get(context.Background(), oldRecordName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("refused retryUpgrade record: err=%v, want NotFound", err)
			}

			if err := unstructured.SetNestedField(afterFailure.Object, "new", "spec", "config", "mode"); err != nil {
				t.Fatalf("correct config: %v", err)
			}
			corrected, err := applicationResource.Update(context.Background(), afterFailure, metav1.UpdateOptions{})
			if err != nil {
				t.Fatalf("update corrected application: %v", err)
			}
			harness.source.objects["Application/default/web"] = controlplane.ObservedObject{
				Object: corrected.DeepCopy().Object, ObservedAt: now,
			}

			v1RetryConfirm(t, harness, owner)
			newRecordName := app.RetryUpgradeRecordName("uid-1", advanced)
			if _, err := configMaps.Namespace(namespace).Get(context.Background(), newRecordName, metav1.GetOptions{}); err != nil {
				t.Fatalf("read the corrected retryUpgrade record: %v", err)
			}
			if _, err := configMaps.Namespace(namespace).Get(context.Background(), oldRecordName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("old retryUpgrade record after reconfirm: err=%v, want NotFound", err)
			}

			beforeTakeover, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application before the corrected takeover: %v", err)
			}
			specBefore, _, _ := unstructured.NestedMap(beforeTakeover.Object, "spec")
			secondStore := &appActionStore{dynamic: harness.dynamic}
			secondController := app.NewController(secondStore, app.Options{Namespace: namespace})
			if _, err := secondController.Reconcile(context.Background(), reconcile.Request{
				Kind: "Application", Namespace: "default", Name: "web",
			}); err != nil {
				t.Fatalf("reconcile the corrected retryUpgrade: %v", err)
			}
			afterTakeover, err := applicationResource.Get(context.Background(), "web", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read application after the corrected takeover: %v", err)
			}
			specAfter, _, _ := unstructured.NestedMap(afterTakeover.Object, "spec")
			if !reflect.DeepEqual(specBefore, specAfter) {
				t.Fatalf("spec changed from %v to %v", specBefore, specAfter)
			}
			tookOver := &v1beta1.Application{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(afterTakeover.Object, tookOver); err != nil {
				t.Fatalf("decode application after the corrected takeover: %v", err)
			}
			if tookOver.Status.UpgradeHold != nil || tookOver.Status.Phase != app.PhaseReady || tookOver.Status.Upgrade != nil {
				t.Fatalf("status = %+v, want the hold cleared and the instance Ready", tookOver.Status)
			}
			if len(secondStore.deleted) != 1 || secondStore.deleted[0].Name != newRecordName {
				t.Fatalf("deleted = %+v, want the corrected record consumed", secondStore.deleted)
			}

			countBeforeReplay := v1ConfigMapCount(t, harness.dynamic, namespace)
			replay := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": firstRef})
			if replay.Code != http.StatusAccepted || replay.Body.String() != first.Body.String() {
				t.Fatalf("old reference replay = %d %s, want the original 202 %s", replay.Code, replay.Body, first.Body)
			}
			if count := v1ConfigMapCount(t, harness.dynamic, namespace); count != countBeforeReplay {
				t.Fatalf("old reference replay wrote %d configmaps, want none", count-countBeforeReplay)
			}
		})
	}
}

// TestUpgradePreflightRecoversLegacyBaselineFromRetainedSnapshot covers
// KOSD-C-141 / KOSD-TC-241: an instance whose applied state predates the
// catalogue attribution fields resolves its source and entry from the current
// definition's labels and its baseline version from the retained snapshot of
// the applied digest, then confirms against the candidate snapshot.
func TestUpgradePreflightRecoversLegacyBaselineFromRetainedSnapshot(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	baselineName := catalogue.SnapshotName("demo", "web", "sha256:current")
	current := v1CatalogueDefinition(t, v1Definition(t, "web", "2.0.0", "sha256:candidate", v1Template), "demo", "web", "def-current")
	baseline := v1CatalogueDefinition(t, v1Definition(t, baselineName, "1.0.0", "sha256:current", v1Template), "demo", "web", "snap-old")
	candidate := v1CatalogueDefinition(t, v1Definition(t, candidateName, "2.0.0", "sha256:candidate", v1Template), "demo", "web", "snap-uid-1")
	application := v1UpgradeApplication(t, now, "uid-1", "web")
	applied, _, _ := unstructured.NestedMap(application, "status", "applied")
	delete(applied, "catalogueSource")
	delete(applied, "catalogueEntry")
	delete(applied, "definitionVersion")
	if err := unstructured.SetNestedMap(application, applied, "status", "applied"); err != nil {
		t.Fatalf("rewrite the legacy applied state: %v", err)
	}
	objects := map[string]controlplane.ObservedObject{
		"Application/default/web":                 {Object: application, ObservedAt: now},
		"ApplicationDefinition//web":              {Object: v1DefinitionObject(t, current), ObservedAt: now},
		"ApplicationDefinition//" + baselineName:  {Object: v1DefinitionObject(t, baseline), ObservedAt: now},
		"ApplicationDefinition//" + candidateName: {Object: v1DefinitionObject(t, candidate), ObservedAt: now},
	}
	offer := change.Offer{
		Source: "demo", Entry: "web",
		Digest: "sha256:candidate", SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	}
	harness := newV1Harness(t, objects, offer)

	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	if preflight.Code != http.StatusOK {
		t.Fatalf("preflight status = %d, want 200; body %s", preflight.Code, preflight.Body)
	}
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	if envelope.Refusal != nil || envelope.Confirmation == nil {
		t.Fatalf("preflight = %+v, want an executable legacy upgrade", envelope)
	}
	plan, ok := envelope.Plan.(map[string]any)
	if !ok || plan["currentVersion"] != "1.0.0" {
		t.Fatalf("plan = %#v, want currentVersion 1.0.0 from the retained snapshot", envelope.Plan)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	confirm := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if confirm.Code != http.StatusAccepted {
		t.Fatalf("confirm status = %d, want 202; body %s", confirm.Code, confirm.Body)
	}
	updated, err := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read updated application: %v", err)
	}
	definitionRef, _, _ := unstructured.NestedString(updated.Object, "spec", "definitionRef")
	if definitionRef != candidateName {
		t.Fatalf("spec.definitionRef = %q, want %q", definitionRef, candidateName)
	}
}

// TestUpgradePreflightRejectsMissingLegacyHistoryAndRecoversWhenRestored
// covers KOSD-C-141 / KOSD-TC-241: a legacy instance whose ordinary definition
// was overwritten has no trusted baseline without the retained snapshot; a
// snapshot of another source with the same digest cannot substitute, and
// restoring the exact snapshot makes the preflight executable again.
func TestUpgradePreflightRejectsMissingLegacyHistoryAndRecoversWhenRestored(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	baselineName := catalogue.SnapshotName("demo", "web", "sha256:current")
	otherName := catalogue.SnapshotName("other", "web", "sha256:current")
	current := v1CatalogueDefinition(t, v1Definition(t, "web", "2.0.0", "sha256:candidate", v1Template), "demo", "web", "def-current")
	other := v1CatalogueDefinition(t, v1Definition(t, otherName, "1.0.0", "sha256:current", v1Template), "other", "web", "snap-other")
	baseline := v1CatalogueDefinition(t, v1Definition(t, baselineName, "1.0.0", "sha256:current", v1Template), "demo", "web", "snap-old")
	candidate := v1CatalogueDefinition(t, v1Definition(t, candidateName, "2.0.0", "sha256:candidate", v1Template), "demo", "web", "snap-uid-1")
	application := v1UpgradeApplication(t, now, "uid-1", "web")
	applied, _, _ := unstructured.NestedMap(application, "status", "applied")
	delete(applied, "catalogueSource")
	delete(applied, "catalogueEntry")
	delete(applied, "definitionVersion")
	_ = unstructured.SetNestedMap(application, applied, "status", "applied")
	objects := map[string]controlplane.ObservedObject{
		"Application/default/web":                 {Object: application, ObservedAt: now},
		"ApplicationDefinition//web":              {Object: v1DefinitionObject(t, current), ObservedAt: now},
		"ApplicationDefinition//" + otherName:     {Object: v1DefinitionObject(t, other), ObservedAt: now},
		"ApplicationDefinition//" + candidateName: {Object: v1DefinitionObject(t, candidate), ObservedAt: now},
	}
	offer := change.Offer{
		Source: "demo", Entry: "web",
		Digest: "sha256:candidate", SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	}
	harness := newV1Harness(t, objects, offer)

	missing := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	if missing.Code != http.StatusServiceUnavailable ||
		errorCode(t, missing) != controlplane.CodeInstancePreflightUnavailable {
		t.Fatalf("missing history status = %d code %q, want 503/%s; body %s",
			missing.Code, errorCode(t, missing), controlplane.CodeInstancePreflightUnavailable, missing.Body)
	}

	harness.source.objects["ApplicationDefinition//"+baselineName] = controlplane.ObservedObject{
		Object: v1DefinitionObject(t, baseline), ObservedAt: now,
	}
	restored := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	if restored.Code != http.StatusOK {
		t.Fatalf("restored history status = %d, want 200; body %s", restored.Code, restored.Body)
	}
	var envelope PreflightResponse
	if err := json.Unmarshal(restored.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode restored preflight: %v", err)
	}
	if envelope.Refusal != nil || envelope.Confirmation == nil {
		t.Fatalf("restored preflight = %+v, want an executable upgrade", envelope)
	}
}

// TestUpgradePreflightRejectsUnboundOrMissingCandidate covers KOSD-C-141: a
// published offer whose snapshot is missing or no longer carries the offered
// UID, attribution labels and digest is a retryable dependency failure, not a
// preview bound by name alone.
func TestUpgradePreflightRejectsUnboundOrMissingCandidate(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	cases := []struct {
		name   string
		mutate func(t *testing.T, harness *v1Harness)
	}{
		{"missing snapshot", func(t *testing.T, harness *v1Harness) {
			for key := range harness.source.objects {
				if len(key) > len("ApplicationDefinition//upgrade-") && key[:len("ApplicationDefinition//upgrade-")] == "ApplicationDefinition//upgrade-" {
					delete(harness.source.objects, key)
				}
			}
		}},
		{"snapshot uid mismatch", func(t *testing.T, harness *v1Harness) {
			for key, observed := range harness.source.objects {
				if len(key) > len("ApplicationDefinition//upgrade-") && key[:len("ApplicationDefinition//upgrade-")] == "ApplicationDefinition//upgrade-" {
					observed.Object["metadata"].(map[string]any)["uid"] = "other-uid"
					harness.source.objects[key] = observed
				}
			}
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			harness, _, _, _ := v1UpgradeFixture(t, now)
			testCase.mutate(t, harness)
			preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade-preflight",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"targetDigest": "sha256:candidate"})
			if preflight.Code != http.StatusServiceUnavailable ||
				errorCode(t, preflight) != controlplane.CodeInstancePreflightUnavailable {
				t.Fatalf("status = %d code %q, want 503/%s; body %s",
					preflight.Code, errorCode(t, preflight), controlplane.CodeInstancePreflightUnavailable, preflight.Body)
			}
		})
	}
}

// TestUpgradePreflightClassifiesAttribution covers KOSD-C-141: an explicitly
// non-catalogue instance has no upgrade target, while incomplete or
// conflicting trusted attribution is a retryable preflight failure.
func TestUpgradePreflightClassifiesAttribution(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	plain := v1Definition(t, "web", "1.0.0", "sha256:current", v1Template)
	cases := []struct {
		name        string
		application func() map[string]any
		definition  *v1beta1.ApplicationDefinition
		wantStatus  int
		wantRefusal string
	}{
		{
			name: "explicitly non-catalogue",
			application: func() map[string]any {
				application := v1UpgradeApplication(t, now, "uid-1", "web")
				applied, _, _ := unstructured.NestedMap(application, "status", "applied")
				delete(applied, "catalogueSource")
				delete(applied, "catalogueEntry")
				_ = unstructured.SetNestedMap(application, applied, "status", "applied")
				return application
			},
			definition:  plain,
			wantStatus:  http.StatusOK,
			wantRefusal: app.UpgradeRefusedTargetUnavailable,
		},
		{
			name: "partial status attribution",
			application: func() map[string]any {
				application := v1UpgradeApplication(t, now, "uid-1", "web")
				applied, _, _ := unstructured.NestedMap(application, "status", "applied")
				delete(applied, "catalogueEntry")
				_ = unstructured.SetNestedMap(application, applied, "status", "applied")
				return application
			},
			definition: v1CatalogueDefinition(t, v1Definition(t, "web", "1.0.0", "sha256:current", v1Template), "demo", "web", "def-current"),
			wantStatus: http.StatusServiceUnavailable,
		},
		{
			name: "conflicting definition labels",
			application: func() map[string]any {
				return v1UpgradeApplication(t, now, "uid-1", "web")
			},
			definition: v1CatalogueDefinition(t, v1Definition(t, "web", "1.0.0", "sha256:current", v1Template), "other", "web", "def-current"),
			wantStatus: http.StatusServiceUnavailable,
		},
		{
			name: "partial legacy labels",
			application: func() map[string]any {
				application := v1UpgradeApplication(t, now, "uid-1", "web")
				applied, _, _ := unstructured.NestedMap(application, "status", "applied")
				delete(applied, "catalogueSource")
				delete(applied, "catalogueEntry")
				_ = unstructured.SetNestedMap(application, applied, "status", "applied")
				return application
			},
			definition: func() *v1beta1.ApplicationDefinition {
				definition := v1Definition(t, "web", "1.0.0", "sha256:current", v1Template)
				definition.Labels = map[string]string{catalogue.SourceLabel: "demo"}
				return definition
			}(),
			wantStatus: http.StatusServiceUnavailable,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			objects := map[string]controlplane.ObservedObject{
				"Application/default/web":    {Object: testCase.application(), ObservedAt: now},
				"ApplicationDefinition//web": {Object: v1DefinitionObject(t, testCase.definition), ObservedAt: now},
			}
			harness := newV1Harness(t, objects)
			preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade-preflight",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"targetDigest": "sha256:candidate"})
			if preflight.Code != testCase.wantStatus {
				t.Fatalf("status = %d, want %d; body %s", preflight.Code, testCase.wantStatus, preflight.Body)
			}
			if testCase.wantRefusal != "" {
				var envelope PreflightResponse
				if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
					t.Fatalf("decode preflight: %v", err)
				}
				if envelope.Refusal == nil || envelope.Refusal.Code != testCase.wantRefusal || envelope.Confirmation != nil {
					t.Fatalf("preflight = %+v, want refusal %q and no confirmation", envelope, testCase.wantRefusal)
				}
			}
		})
	}
}

// TestConfirmationRecoversCommittedPendingReceipt covers KOSD-C-123 /
// KOSD-C-141 / KOSD-TC-241: when the conditional write landed but the receipt
// did not complete, resubmitting the same preview reference reads the
// authoritative terminal record, completes the original receipt and does not
// write again.
func TestConfirmationRecoversCommittedPendingReceipt(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, _ := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
	if err != nil {
		t.Fatalf("verify preview reference: %v", err)
	}

	harness.receipts.completeErr = errors.New("interrupted before receipt completion")
	interrupted := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if interrupted.Code != http.StatusServiceUnavailable {
		t.Fatalf("interrupted confirm status = %d, want 503; body %s", interrupted.Code, interrupted.Body)
	}
	harness.receipts.completeErr = nil
	if dynamicCount(harness.dynamic, "update", "applications") != 1 {
		t.Fatal("the interrupted confirmation did not perform the conditional write")
	}
	stored, err := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
	if err != nil || stored == nil || stored.State != change.ReceiptPending {
		t.Fatalf("pending receipt = %+v (err %v), want a pending placeholder", stored, err)
	}
	harness.terminal.Record(stored.StorageKey, reference.Outcome{Committed: true})

	recovered := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if recovered.Code != http.StatusAccepted {
		t.Fatalf("recovered confirm status = %d, want 202; body %s", recovered.Code, recovered.Body)
	}
	var response ConfirmationResponse
	if err := json.Unmarshal(recovered.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode recovered response: %v", err)
	}
	if !response.Accepted || response.Application.UID != "uid-1" {
		t.Fatalf("recovered response = %+v", response)
	}
	accepted, err := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
	if err != nil || accepted == nil || accepted.State != change.ReceiptAccepted {
		t.Fatalf("recovered receipt = %+v (err %v), want accepted", accepted, err)
	}
	offer, _ := harness.offers.Get(context.Background(), "demo", "web")
	if offer == nil || offer.PendingKey != "" {
		t.Fatalf("offer after recovery = %+v, want the pending key released", offer)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 1 {
		t.Fatal("recovery performed a second write")
	}
}

// TestConfirmationReleasesRejectedPendingReceipt covers KOSD-C-141: when the
// authoritative terminal record proves the storage request did not commit, the
// resubmission clears the placeholder and pending offer key without generating
// an acceptance.
func TestConfirmationReleasesRejectedPendingReceipt(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, candidateName := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
	if err != nil {
		t.Fatalf("verify preview reference: %v", err)
	}
	reservation, err := harness.receipts.ReserveClaim(context.Background(), change.ReceiptClaim{
		InstanceUID: claims.TargetUID, Namespace: claims.Namespace, Name: claims.Name,
		ConfirmationID: claims.ConfirmationID, Action: claims.Action,
		Account: claims.Account, SessionID: claims.SessionID,
		ExpiresAt:  claims.IssuedAt.Add(PreviewRefTTL),
		Visibility: change.Visibility{Owner: "alice"},
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: "sha256:candidate",
			SnapshotName: candidateName, SnapshotUID: "snap-uid-1", OfferRevision: 1,
		},
	})
	if err != nil {
		t.Fatalf("reserve the pending claim: %v", err)
	}
	storageKey := reservation.StorageKey
	harness.terminal.Record(storageKey, reference.Outcome{Rejected: true})

	rejected := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if rejected.Code != http.StatusConflict || errorCode(t, rejected) != controlplane.CodeInstancePreviewStale {
		t.Fatalf("rejected recovery status = %d code %q, want 409/%s; body %s",
			rejected.Code, errorCode(t, rejected), controlplane.CodeInstancePreviewStale, rejected.Body)
	}
	receipt, err := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
	if err != nil || receipt != nil {
		t.Fatalf("receipt after rejected recovery = %+v (err %v), want none", receipt, err)
	}
	if _, busy := harness.receipts.pending[claims.TargetUID]; busy {
		t.Fatal("the rejected recovery kept the instance pending")
	}
	offer, _ := harness.offers.Get(context.Background(), "demo", "web")
	if offer == nil || offer.PendingKey != "" {
		t.Fatalf("offer after rejected recovery = %+v, want the pending key released", offer)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 0 {
		t.Fatal("rejected recovery issued a write")
	}
}

// TestConfirmationKeepsUnknownPendingReceipt covers KOSD-C-123 / KOSD-C-141:
// an unavailable or unknown terminal record keeps the pending placeholder and
// the offer key, and no second write is issued.
func TestConfirmationKeepsUnknownPendingReceipt(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, candidateName := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
	if err != nil {
		t.Fatalf("verify preview reference: %v", err)
	}
	if _, err := harness.receipts.ReserveClaim(context.Background(), change.ReceiptClaim{
		InstanceUID: claims.TargetUID, Namespace: claims.Namespace, Name: claims.Name,
		ConfirmationID: claims.ConfirmationID, Action: claims.Action,
		Account: claims.Account, SessionID: claims.SessionID,
		ExpiresAt:  claims.IssuedAt.Add(PreviewRefTTL),
		Visibility: change.Visibility{Owner: "alice"},
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: "sha256:candidate",
			SnapshotName: candidateName, SnapshotUID: "snap-uid-1", OfferRevision: 1,
		},
	}); err != nil {
		t.Fatalf("reserve the pending claim: %v", err)
	}

	unknown := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if unknown.Code != http.StatusServiceUnavailable ||
		errorCode(t, unknown) != controlplane.CodeInstanceConfirmationUnavailable {
		t.Fatalf("unknown recovery status = %d code %q, want 503/%s; body %s",
			unknown.Code, errorCode(t, unknown), controlplane.CodeInstanceConfirmationUnavailable, unknown.Body)
	}
	receipt, err := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
	if err != nil || receipt == nil || receipt.State != change.ReceiptPending {
		t.Fatalf("receipt after unknown recovery = %+v (err %v), want pending", receipt, err)
	}
	offer, _ := harness.offers.Get(context.Background(), "demo", "web")
	if offer == nil || offer.PendingKey != claims.ConfirmationID {
		t.Fatalf("offer after unknown recovery = %+v, want pending key %q", offer, claims.ConfirmationID)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 0 {
		t.Fatal("unknown recovery issued a write")
	}
}

// TestConfirmationCorrelatesOnlyTheWriteRequest covers KOSD-C-101 /
// KOSD-C-141: the receipt's storage key is attached to the conditional write
// only, never to the confirmation's cluster reads, so a successful read
// terminal cannot settle the receipt or release the catalogue placeholder.
func TestConfirmationCorrelatesOnlyTheWriteRequest(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	candidateName := catalogue.SnapshotName("demo", "web", "sha256:candidate")
	current := v1CatalogueDefinition(t, v1Definition(t, "web", "1.0.0", "sha256:current", v1Template), "demo", "web", "def-current")
	candidate := v1CatalogueDefinition(t, v1Definition(t, candidateName, "2.0.0", "sha256:candidate", v1Template), "demo", "web", "snap-uid-1")
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		applicationType.GVR():                   "ApplicationList",
		definitionType.GVR():                    "ApplicationDefinitionList",
		{Version: "v1", Resource: "configmaps"}: "ConfigMapList",
	},
		v1Unstructured(t, v1UpgradeApplication(t, now, "uid-1", "web")),
		v1Unstructured(t, v1DefinitionObject(t, current)),
		v1Unstructured(t, v1DefinitionObject(t, candidate)),
	)
	calls := []recordedCall{}
	recording := recordingDynamic{Interface: fake, calls: &calls}
	offerStore := newMemoryOffers(change.Offer{
		Source: "demo", Entry: "web", Digest: "sha256:candidate",
		SnapshotName: candidateName, SnapshotUID: "snap-uid-1",
		Version: "2.0.0", OfferRevision: 1, Published: true,
	})
	receipts := newMemoryReceipts(offerStore)
	previews := NewPreviewRefs(v1KeySource{ring: v1Keyring()}, "install-1", func() time.Time { return now })
	service := New(Config{
		Source:       controlplane.NewClusterSource(recording),
		Authorizer:   &instanceAuthorizer{},
		Changes:      &instanceChanges{},
		Receipts:     receipts,
		Offers:       offerStore,
		Terminal:     &reference.MemoryTerminal{},
		PreviewRefs:  previews,
		Installation: "install-1",
		Dynamic:      recording,
		Now:          func() time.Time { return now },
	})
	api := NewAPI(service)
	preflight := rawCall(t, api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	calls = calls[:0]

	receipts.completeErr = errors.New("interrupted before receipt completion")
	interrupted := rawCall(t, api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if interrupted.Code != http.StatusServiceUnavailable {
		t.Fatalf("interrupted confirm status = %d, want 503; body %s", interrupted.Code, interrupted.Body)
	}
	receipts.completeErr = nil
	pending, err := receipts.Pending(context.Background())
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending receipts = %+v (err %v), want one", pending, err)
	}
	sawUpdate := false
	for _, call := range calls {
		if call.verb == "update" && call.resource == "applications" {
			sawUpdate = true
			if call.requestID != pending[0].StorageKey {
				t.Fatalf("update request id = %q, want storage key %q", call.requestID, pending[0].StorageKey)
			}
			continue
		}
		if call.requestID != "" {
			t.Fatalf("read call %s %s carried request id %q, want none", call.verb, call.resource, call.requestID)
		}
	}
	if !sawUpdate {
		t.Fatal("no conditional update was recorded")
	}

	// A successful read terminal has no storage-key audit ID, so settling from
	// the audit log must leave the receipt and offer placeholder untouched.
	logPath := filepath.Join(t.TempDir(), "audit.log")
	line, err := json.Marshal(map[string]any{
		"stage":          "ResponseComplete",
		"responseStatus": map[string]any{"code": http.StatusOK},
	})
	if err != nil {
		t.Fatalf("encode the read audit event: %v", err)
	}
	if err := os.WriteFile(logPath, append(line, '\n'), 0o600); err != nil {
		t.Fatalf("write the audit log: %v", err)
	}
	service.terminal = reference.AuditTerminal{Path: logPath}
	if err := service.RecoverPending(context.Background()); err != nil {
		t.Fatalf("recover with only a read terminal: %v", err)
	}
	after, _ := receipts.Get(context.Background(), pending[0].InstanceUID, pending[0].ConfirmationID)
	if after == nil || after.State != change.ReceiptPending {
		t.Fatalf("receipt after a read terminal = %+v, want pending", after)
	}
	offer, _ := offerStore.Get(context.Background(), "demo", "web")
	if offer == nil || offer.PendingKey != pending[0].ConfirmationID {
		t.Fatalf("offer after a read terminal = %+v, want the pending key kept", offer)
	}
	if dynamicCount(fake, "update", "applications") != 1 {
		t.Fatal("recovery after a read terminal performed another write")
	}
}

// TestConfirmationExpiredReferenceRecoversPendingWithout202 covers KOSD-C-123
// / KOSD-C-141: an expired preview reference still answers 409, while the
// pending receipt and its catalogue placeholder settle from the original
// write's terminal record without a second write.
func TestConfirmationExpiredReferenceRecoversPendingWithout202(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name             string
		outcome          *reference.Outcome
		wantState        change.ReceiptState
		wantOfferPending bool
	}{
		{"committed", &reference.Outcome{Committed: true}, change.ReceiptAccepted, false},
		{"rejected", &reference.Outcome{Rejected: true}, "", false},
		{"unknown", nil, change.ReceiptPending, true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			harness, owner, _, _ := v1UpgradeFixture(t, now)
			preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade-preflight",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"targetDigest": "sha256:candidate"})
			var envelope PreflightResponse
			if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("decode preflight: %v", err)
			}
			previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
			claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
			if err != nil {
				t.Fatalf("verify preview reference: %v", err)
			}
			harness.receipts.completeErr = errors.New("interrupted before receipt completion")
			interrupted := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": previewRef})
			if interrupted.Code != http.StatusServiceUnavailable {
				t.Fatalf("interrupted confirm status = %d, want 503; body %s", interrupted.Code, interrupted.Body)
			}
			harness.receipts.completeErr = nil
			stored, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
			if stored == nil || stored.State != change.ReceiptPending {
				t.Fatalf("pending receipt = %+v, want pending", stored)
			}
			if testCase.outcome != nil {
				harness.terminal.Record(stored.StorageKey, *testCase.outcome)
			}

			*harness.now = now.Add(PreviewRefTTL + time.Minute)
			expired := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				"/api/v1/instances/default/web/upgrade",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": previewRef})
			if expired.Code != http.StatusConflict || errorCode(t, expired) != controlplane.CodeInstancePreviewStale {
				t.Fatalf("expired confirm status = %d code %q, want 409/%s; body %s",
					expired.Code, errorCode(t, expired), controlplane.CodeInstancePreviewStale, expired.Body)
			}
			receipt, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
			switch testCase.wantState {
			case "":
				if receipt != nil {
					t.Fatalf("receipt after rejected recovery = %+v, want none", receipt)
				}
			default:
				if receipt == nil || receipt.State != testCase.wantState {
					t.Fatalf("receipt after expired recovery = %+v, want %s", receipt, testCase.wantState)
				}
			}
			offer, _ := harness.offers.Get(context.Background(), "demo", "web")
			if offer == nil || (offer.PendingKey != "") != testCase.wantOfferPending {
				t.Fatalf("offer after expired recovery = %+v, want pending=%v", offer, testCase.wantOfferPending)
			}
			if dynamicCount(harness.dynamic, "update", "applications") != 1 {
				t.Fatal("expired recovery performed a second write")
			}
		})
	}
}

// TestRecoverPendingSettlesAfterRestartWithoutAReference covers KOSD-C-123 /
// KOSD-C-141: a restarted kernel settles persisted pending receipts from the
// authoritative terminal record without any consumer resubmitting a live
// preview reference; an unknown outcome keeps the placeholder.
func TestRecoverPendingSettlesAfterRestartWithoutAReference(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	newRestarted := func(harness *v1Harness) *Service {
		return New(Config{
			Source:       harness.source,
			Authorizer:   harness.authorizer,
			Changes:      &instanceChanges{},
			Receipts:     harness.receipts,
			Offers:       harness.offers,
			Terminal:     harness.terminal,
			PreviewRefs:  harness.service.previewRefs,
			Installation: "install-1",
			Dynamic:      harness.dynamic,
			Now:          func() time.Time { return *harness.now },
		})
	}
	t.Run("committed", func(t *testing.T) {
		harness, owner, _, _ := v1UpgradeFixture(t, now)
		preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade-preflight",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"targetDigest": "sha256:candidate"})
		var envelope PreflightResponse
		_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
		previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
		claims, _ := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
		harness.receipts.completeErr = errors.New("interrupted before receipt completion")
		_ = rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		harness.receipts.completeErr = nil
		stored, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
		harness.terminal.Record(stored.StorageKey, reference.Outcome{Committed: true})
		*harness.now = now.Add(PreviewRefTTL + time.Hour)
		if err := newRestarted(harness).RecoverPending(context.Background()); err != nil {
			t.Fatalf("recover after restart: %v", err)
		}
		accepted, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
		if accepted == nil || accepted.State != change.ReceiptAccepted {
			t.Fatalf("receipt after restart recovery = %+v, want accepted", accepted)
		}
		offer, _ := harness.offers.Get(context.Background(), "demo", "web")
		if offer == nil || offer.PendingKey != "" {
			t.Fatalf("offer after restart recovery = %+v, want the pending key released", offer)
		}
		if dynamicCount(harness.dynamic, "update", "applications") != 1 {
			t.Fatal("restart recovery performed a second write")
		}
	})
	reservePending := func(t *testing.T, harness *v1Harness, owner identity.Session) *change.Receipt {
		t.Helper()
		preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade-preflight",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"targetDigest": "sha256:candidate"})
		var envelope PreflightResponse
		_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
		previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
		claims, _ := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
		if _, err := harness.receipts.ReserveClaim(context.Background(), change.ReceiptClaim{
			InstanceUID: claims.TargetUID, Namespace: claims.Namespace, Name: claims.Name,
			ConfirmationID: claims.ConfirmationID, Action: claims.Action,
			Account: claims.Account, SessionID: claims.SessionID,
			ExpiresAt:  claims.IssuedAt.Add(PreviewRefTTL),
			Visibility: change.Visibility{Owner: "alice"},
			Offer: &change.OfferFacts{
				Source: "demo", Entry: "web", Digest: "sha256:candidate",
				SnapshotName: catalogue.SnapshotName("demo", "web", "sha256:candidate"),
				SnapshotUID:  "snap-uid-1", OfferRevision: 1,
			},
		}); err != nil {
			t.Fatalf("reserve the pending claim: %v", err)
		}
		stored, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
		return stored
	}
	t.Run("rejected", func(t *testing.T) {
		harness, owner, _, _ := v1UpgradeFixture(t, now)
		stored := reservePending(t, harness, owner)
		harness.terminal.Record(stored.StorageKey, reference.Outcome{Rejected: true})
		*harness.now = now.Add(PreviewRefTTL + time.Hour)
		if err := newRestarted(harness).RecoverPending(context.Background()); err != nil {
			t.Fatalf("recover after restart: %v", err)
		}
		receipt, _ := harness.receipts.Get(context.Background(), stored.InstanceUID, stored.ConfirmationID)
		if receipt != nil {
			t.Fatalf("receipt after rejected restart recovery = %+v, want none", receipt)
		}
		offer, _ := harness.offers.Get(context.Background(), "demo", "web")
		if offer == nil || offer.PendingKey != "" {
			t.Fatalf("offer after rejected restart recovery = %+v, want the pending key released", offer)
		}
		if dynamicCount(harness.dynamic, "update", "applications") != 0 {
			t.Fatal("rejected restart recovery issued a write")
		}
	})
	t.Run("unknown", func(t *testing.T) {
		harness, owner, _, _ := v1UpgradeFixture(t, now)
		stored := reservePending(t, harness, owner)
		*harness.now = now.Add(PreviewRefTTL + time.Hour)
		if err := newRestarted(harness).RecoverPending(context.Background()); err != nil {
			t.Fatalf("recover after restart: %v", err)
		}
		receipt, _ := harness.receipts.Get(context.Background(), stored.InstanceUID, stored.ConfirmationID)
		if receipt == nil || receipt.State != change.ReceiptPending {
			t.Fatalf("receipt after unknown restart recovery = %+v, want pending", receipt)
		}
		offer, _ := harness.offers.Get(context.Background(), "demo", "web")
		if offer == nil || offer.PendingKey != stored.ConfirmationID {
			t.Fatalf("offer after unknown restart recovery = %+v, want the pending key kept", offer)
		}
		if dynamicCount(harness.dynamic, "update", "applications") != 0 {
			t.Fatal("unknown restart recovery issued a write")
		}
	})
}

// TestConfirmationRecoversPendingClaimForANewSession covers KOSD-C-123 /
// KOSD-C-141: after the original session ends, a new session's confirmation is
// not blocked by an old pending placeholder whose write is known to have been
// rejected; the placeholder and offer key are released and the new
// confirmation proceeds.
func TestConfirmationRecoversPendingClaimForANewSession(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, other, candidateName := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
	if err != nil {
		t.Fatalf("verify preview reference: %v", err)
	}
	reservation, err := harness.receipts.ReserveClaim(context.Background(), change.ReceiptClaim{
		InstanceUID: claims.TargetUID, Namespace: claims.Namespace, Name: claims.Name,
		ConfirmationID: claims.ConfirmationID, Action: claims.Action,
		Account: claims.Account, SessionID: claims.SessionID,
		ExpiresAt:  claims.IssuedAt.Add(PreviewRefTTL),
		Visibility: change.Visibility{Owner: "alice"},
		Offer: &change.OfferFacts{
			Source: "demo", Entry: "web", Digest: "sha256:candidate",
			SnapshotName: candidateName, SnapshotUID: "snap-uid-1", OfferRevision: 1,
		},
	})
	if err != nil {
		t.Fatalf("reserve the old pending claim: %v", err)
	}
	storageKey := reservation.StorageKey
	harness.terminal.Record(storageKey, reference.Outcome{Rejected: true})

	next := rawCall(t, harness.api.Handler(), other, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var nextEnvelope PreflightResponse
	if err := json.Unmarshal(next.Body.Bytes(), &nextEnvelope); err != nil {
		t.Fatalf("decode new preflight: %v", err)
	}
	nextRef, _ := nextEnvelope.Confirmation.Body["previewRef"].(string)
	nextClaims, err := harness.service.previewRefs.Verify(context.Background(), nextRef, now)
	if err != nil {
		t.Fatalf("verify new preview reference: %v", err)
	}
	confirmed := rawCall(t, harness.api.Handler(), other, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": nextRef})
	if confirmed.Code != http.StatusAccepted {
		t.Fatalf("new session confirm status = %d, want 202; body %s", confirmed.Code, confirmed.Body)
	}
	old, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
	if old != nil {
		t.Fatalf("old receipt after new session recovery = %+v, want released", old)
	}
	accepted, _ := harness.receipts.Get(context.Background(), nextClaims.TargetUID, nextClaims.ConfirmationID)
	if accepted == nil || accepted.State != change.ReceiptAccepted {
		t.Fatalf("new receipt = %+v, want accepted", accepted)
	}
	offer, _ := harness.offers.Get(context.Background(), "demo", "web")
	if offer == nil || offer.PendingKey != "" {
		t.Fatalf("offer after new session recovery = %+v, want the pending key released", offer)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 1 {
		t.Fatalf("application updates = %d, want the one new confirmation write",
			dynamicCount(harness.dynamic, "update", "applications"))
	}
}

// TestRollbackV1PreflightPrioritizesConflictingChangeAndNullPlan covers
// APPSTORE-C-88 / APPSTORE-TC-177: with both a concurrent change and no
// previous version, the v1 envelope reports conflictingChange with plan null
// and no confirmation, while the headerless legacy response keeps its old
// priority and shape.
func TestRollbackV1PreflightPrioritizesConflictingChangeAndNullPlan(t *testing.T) {
	application := storedInstance(t, "uid-1")
	application["status"].(map[string]any)["phase"] = "Upgrading"
	application["status"].(map[string]any)["previousApplied"] = nil
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: application, ObservedAt: observedNow},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{})
	session := identity.Session{Username: "alice", Role: write.RoleMember}

	legacy := rawCall(t, api.Handler(), session, http.MethodPost,
		"/api/v1/instances/default/web/rollback-preflight", nil, nil)
	if legacy.Code != http.StatusOK {
		t.Fatalf("legacy status = %d, want 200; body %s", legacy.Code, legacy.Body)
	}
	var legacyBody map[string]any
	if err := json.Unmarshal(legacy.Body.Bytes(), &legacyBody); err != nil {
		t.Fatalf("decode legacy: %v", err)
	}
	if _, found := legacyBody["action"]; found {
		t.Fatalf("legacy body unexpectedly carries action: %s", legacy.Body)
	}
	if _, found := legacyBody["confirmation"]; found {
		t.Fatalf("legacy body unexpectedly carries confirmation: %s", legacy.Body)
	}
	legacyRefusal, _ := legacyBody["refusal"].(map[string]any)
	if legacyRefusal["code"] != app.RollbackRefusedNoTarget {
		t.Fatalf("legacy refusal = %#v, want old priority %q", legacyRefusal, app.RollbackRefusedNoTarget)
	}

	v1 := rawCall(t, api.Handler(), session, http.MethodPost,
		"/api/v1/instances/default/web/rollback-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1), nil)
	if v1.Code != http.StatusOK {
		t.Fatalf("v1 status = %d, want 200; body %s", v1.Code, v1.Body)
	}
	var body map[string]any
	if err := json.Unmarshal(v1.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode v1: %v", err)
	}
	if body["action"] != "rollback" {
		t.Fatalf("v1 action = %#v, want rollback", body["action"])
	}
	if plan, found := body["plan"]; !found || plan != nil {
		t.Fatalf("v1 plan = %#v (present %v), want null", plan, found)
	}
	if _, found := body["confirmation"]; found {
		t.Fatalf("v1 refusal unexpectedly carries confirmation: %s", v1.Body)
	}
	refusal, _ := body["refusal"].(map[string]any)
	if refusal["code"] != "conflictingChange" {
		t.Fatalf("v1 refusal = %#v, want conflictingChange", refusal)
	}
	if _, found := refusal["reason"]; found {
		t.Fatalf("v1 refusal unexpectedly carries reason: %#v", refusal)
	}
}

// TestRollbackV1PreflightKeepsSafePlanForIrreversible covers APPSTORE-C-88 /
// APPSTORE-TC-177: an irreversible refusal still returns the safely computed
// plan, maps the code and omits confirmation.
func TestRollbackV1PreflightKeepsSafePlanForIrreversible(t *testing.T) {
	application := storedInstance(t, "uid-1")
	applied := application["status"].(map[string]any)["applied"].(map[string]any)
	previous := application["status"].(map[string]any)["previousApplied"].(map[string]any)
	applied["dataFormat"] = "2"
	previous["dataFormat"] = "1"
	source := &instanceSource{objects: map[string]controlplane.ObservedObject{
		"Application/default/web": {Object: application, ObservedAt: observedNow},
	}}
	api := instanceServer(source, &instanceAuthorizer{}, &instanceChanges{})
	session := identity.Session{Username: "alice", Role: write.RoleMember}

	recorder := rawCall(t, api.Handler(), session, http.MethodPost,
		"/api/v1/instances/default/web/rollback-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1), nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode v1: %v", err)
	}
	refusal, _ := body["refusal"].(map[string]any)
	if refusal["code"] != "irreversibleChange" {
		t.Fatalf("refusal = %#v, want irreversibleChange", refusal)
	}
	if _, found := body["confirmation"]; found {
		t.Fatalf("irreversible refusal unexpectedly carries confirmation: %s", recorder.Body)
	}
	plan, ok := body["plan"].(map[string]any)
	if !ok {
		t.Fatalf("plan = %#v, want the safe irreversible plan", body["plan"])
	}
	items, _ := plan["irreversible"].([]any)
	if len(items) == 0 {
		t.Fatalf("plan = %#v, want the irreversible item", plan)
	}
}

// TestMapRollbackRefusalRejectsUnknownCode covers APPSTORE-C-88: an unknown
// refusal code is not passed through to the v1 envelope.
func TestMapRollbackRefusalRejectsUnknownCode(t *testing.T) {
	code, message, known := mapRollbackRefusal(&app.RollbackRefusal{Code: "futureCode", Reason: "future"})
	if known || code != "" || message != "future" {
		t.Fatalf("mapRollbackRefusal = (%q, %q, %v), want unknown refusal", code, message, known)
	}
}

// republishingOffers returns the offer reviewed by a read, then moves the
// stored revision and snapshot so the claim transaction observes a later
// publish than the one that participated in the preview review (KOSD-C-141).
type republishingOffers struct {
	*memoryOffers
	armed   bool
	mutated bool
}

func (s *republishingOffers) Get(ctx context.Context, source, entry string) (*change.Offer, error) {
	offer, err := s.memoryOffers.Get(ctx, source, entry)
	if err == nil && offer != nil && s.armed && !s.mutated {
		s.mutated = true
		next := *offer
		next.OfferRevision = offer.OfferRevision + 1
		next.SnapshotUID = "snap-uid-republished"
		s.memoryOffers.items[source+"/"+entry] = next
	}
	return offer, err
}

// TestConfirmationNoWriteReleasesClaimUnderItsStorageKey covers KOSD-C-123 /
// KOSD-C-141: when the conditional write is refused before anything is
// written, the pending claim is released under its own storage key, the offer
// hold is cleared and a later retry can reserve and confirm again.
func TestConfirmationNoWriteReleasesClaimUnderItsStorageKey(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, _ := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
	if err != nil {
		t.Fatalf("verify preview reference: %v", err)
	}
	conflictUpdates := true
	harness.dynamic.PrependReactor("update", "applications", func(k8stesting.Action) (bool, runtime.Object, error) {
		if conflictUpdates {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: api.Group, Resource: "applications"}, "web",
				errors.New("stale resourceVersion"))
		}
		return false, nil, nil
	})

	conflict := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if conflict.Code != http.StatusConflict || errorCode(t, conflict) != controlplane.CodeInstancePreviewStale {
		t.Fatalf("conflict status = %d code %q, want 409/%s; body %s",
			conflict.Code, errorCode(t, conflict), controlplane.CodeInstancePreviewStale, conflict.Body)
	}
	if receipt, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID); receipt != nil {
		t.Fatalf("receipt after a no-write conflict = %+v, want the claim released", receipt)
	}
	if _, busy := harness.receipts.pending[claims.TargetUID]; busy {
		t.Fatal("the no-write conflict kept the instance pending")
	}
	if offer, _ := harness.offers.Get(context.Background(), "demo", "web"); offer == nil || offer.PendingKey != "" {
		t.Fatalf("offer after a no-write conflict = %+v, want the pending key cleared", offer)
	}
	updated, _ := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
	if definitionRef, _, _ := unstructured.NestedString(updated.Object, "spec", "definitionRef"); definitionRef != "web" {
		t.Fatalf("definitionRef after the refused write = %q, want it unchanged", definitionRef)
	}

	conflictUpdates = false
	retried := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if retried.Code != http.StatusAccepted {
		t.Fatalf("retried confirm status = %d, want 202; body %s", retried.Code, retried.Body)
	}
	accepted, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
	if accepted == nil || accepted.State != change.ReceiptAccepted {
		t.Fatalf("receipt after the retried write = %+v, want accepted", accepted)
	}
}

// TestConfirmationUnknownWriteOutcomeMatchesResend covers KOSD-C-123 /
// KOSD-C-141: when the conditional write times out or fails in transport, the
// first confirmation and a resend of the same reference both answer 503
// instanceConfirmationUnavailable with unknown side effects. The original
// storage key, pending receipt and catalogue placeholder stay, and no second
// write is issued.
func TestConfirmationUnknownWriteOutcomeMatchesResend(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	owner, _ := v1Identity(t)
	transportErr := errors.New("transport timeout")
	cases := []struct {
		name        string
		preflight   func(t *testing.T) (*v1Harness, string)
		confirmPath string
		verb        string
		resource    string
		offer       bool
	}{
		{
			name: "upgrade",
			preflight: func(t *testing.T) (*v1Harness, string) {
				harness, _, _, _ := v1UpgradeFixture(t, now)
				return harness, "/api/v1/instances/default/web/upgrade-preflight"
			},
			confirmPath: "/api/v1/instances/default/web/upgrade",
			verb:        "update",
			resource:    "applications",
			offer:       true,
		},
		{
			name: "rollback",
			preflight: func(t *testing.T) (*v1Harness, string) {
				harness := newV1Harness(t, map[string]controlplane.ObservedObject{
					"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: now},
				})
				return harness, "/api/v1/instances/default/web/rollback-preflight"
			},
			confirmPath: "/api/v1/instances/default/web/rollback",
			verb:        "create",
			resource:    "configmaps",
		},
		{
			name: "uninstall",
			preflight: func(t *testing.T) (*v1Harness, string) {
				harness := newV1Harness(t, map[string]controlplane.ObservedObject{
					"Application/default/web": {Object: storedInstance(t, "uid-1"), ObservedAt: now},
				})
				return harness, "/api/v1/instances/default/web/uninstall-preflight"
			},
			confirmPath: "/api/v1/instances/default/web/uninstall",
			verb:        "delete",
			resource:    "applications",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			harness, preflightPath := tc.preflight(t)
			var preflightBody map[string]any
			if tc.name == "upgrade" {
				preflightBody = map[string]any{"targetDigest": "sha256:candidate"}
			}
			preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
				preflightPath,
				v1Headers(controlplane.InstanceActionProtocolV1),
				preflightBody)
			if preflight.Code != http.StatusOK {
				t.Fatalf("preflight status = %d; body %s", preflight.Code, preflight.Body)
			}
			var envelope PreflightResponse
			if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("decode preflight: %v", err)
			}
			previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
			claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
			if err != nil {
				t.Fatalf("verify preview reference: %v", err)
			}
			harness.dynamic.PrependReactor(tc.verb, tc.resource, func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, transportErr
			})

			firstStorageKey := ""
			for attempt := 1; attempt <= 2; attempt++ {
				response := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
					tc.confirmPath,
					v1Headers(controlplane.InstanceActionProtocolV1),
					map[string]any{"previewRef": previewRef})
				if response.Code != http.StatusServiceUnavailable ||
					errorCode(t, response) != controlplane.CodeInstanceConfirmationUnavailable {
					t.Fatalf("attempt %d status = %d code %q, want 503/%s; body %s",
						attempt, response.Code, errorCode(t, response),
						controlplane.CodeInstanceConfirmationUnavailable, response.Body)
				}
				if sideEffects := errorSideEffects(t, response); sideEffects != string(controlplane.SideEffectsUnknown) {
					t.Fatalf("attempt %d sideEffects = %q, want %q",
						attempt, sideEffects, string(controlplane.SideEffectsUnknown))
				}
				receipt, err := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
				if err != nil || receipt == nil || receipt.State != change.ReceiptPending || receipt.StorageKey == "" {
					t.Fatalf("attempt %d receipt = %+v (err %v), want a pending receipt with a storage key",
						attempt, receipt, err)
				}
				if firstStorageKey == "" {
					firstStorageKey = receipt.StorageKey
				} else if receipt.StorageKey != firstStorageKey {
					t.Fatalf("attempt %d storage key = %q, want the original %q",
						attempt, receipt.StorageKey, firstStorageKey)
				}
				if tc.offer {
					offer, _ := harness.offers.Get(context.Background(), "demo", "web")
					if offer == nil || offer.PendingKey != claims.ConfirmationID {
						t.Fatalf("attempt %d offer = %+v, want pending key %q",
							attempt, offer, claims.ConfirmationID)
					}
				}
				if count := dynamicCount(harness.dynamic, tc.verb, tc.resource); count != 1 {
					t.Fatalf("attempt %d %s %s count = %d, want 1",
						attempt, tc.verb, tc.resource, count)
				}
			}
		})
	}
}

// TestConfirmationBindsTheReviewedOfferRevision covers KOSD-C-141: the
// reservation uses the exact offer revision and snapshot that participated in
// the preview review, never a later read. A same-digest republish between the
// review and the claim transaction is rejected as stale without a write or an
// accepted receipt.
func TestConfirmationBindsTheReviewedOfferRevision(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, _ := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
	if err != nil {
		t.Fatalf("verify preview reference: %v", err)
	}
	offers := &republishingOffers{memoryOffers: harness.offers, armed: true}
	harness.service.offers = offers

	stale := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if stale.Code != http.StatusConflict || errorCode(t, stale) != controlplane.CodeInstancePreviewStale {
		t.Fatalf("same-digest republish status = %d code %q, want 409/%s; body %s",
			stale.Code, errorCode(t, stale), controlplane.CodeInstancePreviewStale, stale.Body)
	}
	if !offers.mutated {
		t.Fatal("the confirmation did not review the offer before the claim")
	}
	if receipt, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID); receipt != nil {
		t.Fatalf("receipt after the republished offer = %+v, want none", receipt)
	}
	if pending, _ := harness.receipts.Pending(context.Background()); len(pending) != 0 {
		t.Fatalf("pending receipts after the republished offer = %+v, want none", pending)
	}
	offer, _ := harness.offers.Get(context.Background(), "demo", "web")
	if offer == nil || offer.OfferRevision != 2 || offer.PendingKey != "" {
		t.Fatalf("offer after the refused claim = %+v, want revision 2 unheld", offer)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 0 {
		t.Fatal("a stale same-digest confirmation issued a write")
	}
	updated, _ := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").Get(context.Background(), "web", metav1.GetOptions{})
	if definitionRef, _, _ := unstructured.NestedString(updated.Object, "spec", "definitionRef"); definitionRef != "web" {
		t.Fatalf("definitionRef after the stale confirmation = %q, want it unchanged", definitionRef)
	}
}

// missOnceReceipts hides the next receipt lookup once, simulating an accepted
// receipt that becomes visible only inside the reservation transaction after
// the initial read missed it (KOSD-C-141).
type missOnceReceipts struct {
	*memoryReceipts
	key    string
	missed bool
}

func (m *missOnceReceipts) Get(ctx context.Context, instanceUID, confirmationID string) (*change.Receipt, error) {
	if !m.missed && receiptKey(instanceUID, confirmationID) == m.key {
		m.missed = true
		return nil, nil
	}
	return m.memoryReceipts.Get(ctx, instanceUID, confirmationID)
}

// TestConfirmationResendReturnsTheSameAcceptedReceipt covers APPSTORE-C-84 /
// KOSD-C-141: resubmitting an accepted confirmation returns the original 202
// without another write, and a receipt first observed inside the reservation
// transaction is replayed the same way.
func TestConfirmationResendReturnsTheSameAcceptedReceipt(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	harness, owner, _, _ := v1UpgradeFixture(t, now)
	preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade-preflight",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"targetDigest": "sha256:candidate"})
	var envelope PreflightResponse
	if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode preflight: %v", err)
	}
	previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
	claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
	if err != nil {
		t.Fatalf("verify preview reference: %v", err)
	}
	first := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if first.Code != http.StatusAccepted {
		t.Fatalf("first confirm status = %d, want 202; body %s", first.Code, first.Body)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 1 {
		t.Fatal("the first confirmation did not write once")
	}
	accepted, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
	if accepted == nil || accepted.State != change.ReceiptAccepted {
		t.Fatalf("accepted receipt = %+v, want accepted", accepted)
	}
	storedKeys := harness.receipts.storageN

	resend := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if resend.Code != http.StatusAccepted {
		t.Fatalf("resend status = %d, want 202; body %s", resend.Code, resend.Body)
	}
	if resend.Body.String() != first.Body.String() {
		t.Fatalf("resend body = %s, want the original %s", resend.Body, first.Body)
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 1 {
		t.Fatal("resending an accepted confirmation performed another write")
	}
	if harness.receipts.storageN != storedKeys {
		t.Fatal("resending an accepted confirmation issued a new storage key")
	}

	harness.service.receipts = &missOnceReceipts{
		memoryReceipts: harness.receipts,
		key:            receiptKey(claims.TargetUID, claims.ConfirmationID),
	}
	raced := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
		"/api/v1/instances/default/web/upgrade",
		v1Headers(controlplane.InstanceActionProtocolV1),
		map[string]any{"previewRef": previewRef})
	if raced.Code != http.StatusAccepted {
		t.Fatalf("receipt-first-visible-in-reserve status = %d, want 202; body %s", raced.Code, raced.Body)
	}
	if raced.Body.String() != first.Body.String() {
		t.Fatalf("replay body = %s, want the original %s", raced.Body, first.Body)
	}
	if harness.receipts.storageN != storedKeys {
		t.Fatal("replaying through the reservation transaction issued a new storage key")
	}
	if dynamicCount(harness.dynamic, "update", "applications") != 1 {
		t.Fatal("replaying through the reservation transaction performed another write")
	}
}

// TestStoredReceiptRevalidatesCurrentAuthorization covers APPSTORE-C-84 /
// KOSD-C-123: both an accepted replay and a pending recovery revalidate the
// current write authorization before returning 202, and an accepted replay
// does not revalidate the preview basis.
func TestStoredReceiptRevalidatesCurrentAuthorization(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	t.Run("accepted replay", func(t *testing.T) {
		harness, owner, _, _ := v1UpgradeFixture(t, now)
		preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade-preflight",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"targetDigest": "sha256:candidate"})
		var envelope PreflightResponse
		_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
		previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
		confirmed := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if confirmed.Code != http.StatusAccepted {
			t.Fatalf("confirm status = %d, want 202; body %s", confirmed.Code, confirmed.Body)
		}
		if dynamicCount(harness.dynamic, "update", "applications") != 1 {
			t.Fatal("the accepted confirmation did not write once")
		}

		harness.authorizer.err = errors.New("write denied")
		denied := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if denied.Code != http.StatusForbidden || errorCode(t, denied) != controlplane.CodeInstanceActionForbidden {
			t.Fatalf("denied replay status = %d code %q, want 403/%s; body %s",
				denied.Code, errorCode(t, denied), controlplane.CodeInstanceActionForbidden, denied.Body)
		}

		harness.authorizer.err = controlplane.ErrUnavailable
		unavailable := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if unavailable.Code != http.StatusServiceUnavailable ||
			errorCode(t, unavailable) != controlplane.CodeInstanceConfirmationUnavailable {
			t.Fatalf("unavailable replay status = %d code %q, want 503/%s; body %s",
				unavailable.Code, errorCode(t, unavailable), controlplane.CodeInstanceConfirmationUnavailable, unavailable.Body)
		}

		harness.authorizer.err = nil
		application := harness.source.objects["Application/default/web"].Object
		spec, _, _ := unstructured.NestedMap(application, "spec")
		spec["config"] = map[string]any{"mode": "changed-after-accept"}
		_ = unstructured.SetNestedMap(application, spec, "spec")
		replayed := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if replayed.Code != http.StatusAccepted || replayed.Body.String() != confirmed.Body.String() {
			t.Fatalf("accepted replay after a basis change = %d %s, want the original 202 %s",
				replayed.Code, replayed.Body, confirmed.Body)
		}
		if dynamicCount(harness.dynamic, "update", "applications") != 1 {
			t.Fatal("replaying the accepted receipt performed another write")
		}
	})

	t.Run("pending recovery", func(t *testing.T) {
		harness, owner, _, _ := v1UpgradeFixture(t, now)
		preflight := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade-preflight",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"targetDigest": "sha256:candidate"})
		var envelope PreflightResponse
		_ = json.Unmarshal(preflight.Body.Bytes(), &envelope)
		previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
		claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
		if err != nil {
			t.Fatalf("verify preview reference: %v", err)
		}
		harness.receipts.completeErr = errors.New("interrupted")
		interrupted := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if interrupted.Code != http.StatusServiceUnavailable {
			t.Fatalf("interrupted confirm status = %d, want 503; body %s", interrupted.Code, interrupted.Body)
		}
		harness.receipts.completeErr = nil
		stored, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
		if stored == nil || stored.State != change.ReceiptPending {
			t.Fatalf("pending receipt = %+v, want pending", stored)
		}
		harness.terminal.Record(stored.StorageKey, reference.Outcome{Committed: true})
		if dynamicCount(harness.dynamic, "update", "applications") != 1 {
			t.Fatal("the interrupted confirmation did not write once")
		}

		harness.authorizer.err = errors.New("write denied")
		denied := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if denied.Code != http.StatusForbidden || errorCode(t, denied) != controlplane.CodeInstanceActionForbidden {
			t.Fatalf("denied recovery status = %d code %q, want 403/%s; body %s",
				denied.Code, errorCode(t, denied), controlplane.CodeInstanceActionForbidden, denied.Body)
		}
		kept, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
		if kept == nil || kept.State != change.ReceiptPending {
			t.Fatalf("receipt after a denied recovery = %+v, want pending", kept)
		}

		harness.authorizer.err = controlplane.ErrUnavailable
		unavailable := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if unavailable.Code != http.StatusServiceUnavailable ||
			errorCode(t, unavailable) != controlplane.CodeInstanceConfirmationUnavailable {
			t.Fatalf("unavailable recovery status = %d code %q, want 503/%s; body %s",
				unavailable.Code, errorCode(t, unavailable), controlplane.CodeInstanceConfirmationUnavailable, unavailable.Body)
		}

		harness.authorizer.err = nil
		recovered := rawCall(t, harness.api.Handler(), owner, http.MethodPost,
			"/api/v1/instances/default/web/upgrade",
			v1Headers(controlplane.InstanceActionProtocolV1),
			map[string]any{"previewRef": previewRef})
		if recovered.Code != http.StatusAccepted {
			t.Fatalf("recovered confirm status = %d, want 202; body %s", recovered.Code, recovered.Body)
		}
		accepted, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
		if accepted == nil || accepted.State != change.ReceiptAccepted {
			t.Fatalf("receipt after recovery = %+v, want accepted", accepted)
		}
		if dynamicCount(harness.dynamic, "update", "applications") != 1 {
			t.Fatal("recovery performed another write")
		}
	})
}

// TestDeletedInstanceReceiptAuthorizationUsesOriginalFacts covers
// APPSTORE-C-84 / KOSD-C-123: after an uninstall, a receipt is judged from the
// original UID's deleted-instance facts (Owner, or the original owner who is
// still a Member), never from a same-name replacement object.
func TestDeletedInstanceReceiptAuthorizationUsesOriginalFacts(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	type uninstallCase struct {
		name              string
		owner             string
		actor             func(owner, member identity.Session) identity.Session
		wantStatus        int
		wantErrorCode     string
		authorizerAllowed bool
	}
	// A replacement object with a different UID must not authorize the old
	// receipt or be deleted by it.
	replacement := func(t *testing.T) *unstructured.Unstructured {
		object := v1UpgradeApplication(t, now, "uid-replacement", "web")
		if err := unstructured.SetNestedField(object, "mallory", "spec", "owner"); err != nil {
			t.Fatalf("set replacement owner: %v", err)
		}
		return v1Unstructured(t, object)
	}
	cases := []uninstallCase{
		{
			name: "owner stays authorized on the deleted instance", owner: "alice",
			actor:      func(owner, _ identity.Session) identity.Session { return owner },
			wantStatus: http.StatusAccepted,
		},
		{
			name: "original owner who is still a member stays authorized", owner: "bob",
			actor:      func(_, member identity.Session) identity.Session { return member },
			wantStatus: http.StatusAccepted,
		},
		{
			name: "member who was not the original owner is refused", owner: "alice",
			actor:      func(_, member identity.Session) identity.Session { return member },
			wantStatus: http.StatusForbidden, wantErrorCode: controlplane.CodeInstanceActionForbidden,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			harness, owner, member, _ := v1UpgradeFixture(t, now)
			application := harness.source.objects["Application/default/web"].Object
			if testCase.owner != "alice" {
				if err := unstructured.SetNestedField(application, testCase.owner, "spec", "owner"); err != nil {
					t.Fatalf("set instance owner: %v", err)
				}
			}
			actor := testCase.actor(owner, member)
			preflight := rawCall(t, harness.api.Handler(), actor, http.MethodPost,
				"/api/v1/instances/default/web/uninstall-preflight",
				v1Headers(controlplane.InstanceActionProtocolV1), nil)
			if preflight.Code != http.StatusOK {
				t.Fatalf("uninstall preflight status = %d, want 200; body %s", preflight.Code, preflight.Body)
			}
			var envelope PreflightResponse
			if err := json.Unmarshal(preflight.Body.Bytes(), &envelope); err != nil {
				t.Fatalf("decode preflight: %v", err)
			}
			if envelope.Confirmation == nil {
				t.Fatalf("uninstall preflight = %+v, want a confirmation", envelope)
			}
			previewRef, _ := envelope.Confirmation.Body["previewRef"].(string)
			claims, err := harness.service.previewRefs.Verify(context.Background(), previewRef, now)
			if err != nil {
				t.Fatalf("verify preview reference: %v", err)
			}
			confirmed := rawCall(t, harness.api.Handler(), actor, http.MethodPost,
				"/api/v1/instances/default/web/uninstall",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": previewRef})
			if confirmed.Code != http.StatusAccepted {
				t.Fatalf("uninstall confirm status = %d, want 202; body %s", confirmed.Code, confirmed.Body)
			}
			receipt, _ := harness.receipts.Get(context.Background(), claims.TargetUID, claims.ConfirmationID)
			if receipt == nil || receipt.State != change.ReceiptAccepted || receipt.Owner != testCase.owner {
				t.Fatalf("uninstall receipt = %+v, want the original owner %q", receipt, testCase.owner)
			}

			// Replace the deleted instance with a same-name object carrying a
			// different UID and let the replacement exist in the cluster.
			if err := unstructured.SetNestedField(harness.source.objects["Application/default/web"].Object,
				"uid-replacement", "metadata", "uid"); err != nil {
				t.Fatalf("set replacement uid: %v", err)
			}
			if err := unstructured.SetNestedField(harness.source.objects["Application/default/web"].Object,
				"mallory", "spec", "owner"); err != nil {
				t.Fatalf("set replacement owner: %v", err)
			}
			replacementObject := replacement(t)
			if _, err := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").
				Create(context.Background(), replacementObject, metav1.CreateOptions{}); err != nil {
				t.Fatalf("create replacement instance: %v", err)
			}
			harness.authorizer.err = errors.New("replacement authorization must not be read")
			harness.authorizer.requests = nil

			resend := rawCall(t, harness.api.Handler(), actor, http.MethodPost,
				"/api/v1/instances/default/web/uninstall",
				v1Headers(controlplane.InstanceActionProtocolV1),
				map[string]any{"previewRef": previewRef})
			if resend.Code != testCase.wantStatus {
				t.Fatalf("resend status = %d, want %d; body %s", resend.Code, testCase.wantStatus, resend.Body)
			}
			if testCase.wantErrorCode != "" && errorCode(t, resend) != testCase.wantErrorCode {
				t.Fatalf("resend code = %q, want %q", errorCode(t, resend), testCase.wantErrorCode)
			}
			if testCase.wantStatus == http.StatusAccepted && resend.Body.String() != confirmed.Body.String() {
				t.Fatalf("resend body = %s, want the original %s", resend.Body, confirmed.Body)
			}
			if len(harness.authorizer.requests) != 0 {
				t.Fatalf("resend judged the replacement object %d time(s), want no authorization read",
					len(harness.authorizer.requests))
			}
			if replacementObject, err := harness.dynamic.Resource(applicationType.GVR()).Namespace("default").
				Get(context.Background(), "web", metav1.GetOptions{}); err != nil {
				t.Fatalf("read the replacement instance: %v", err)
			} else if replacementObject.GetUID() != "uid-replacement" {
				t.Fatalf("replacement uid = %q, want uid-replacement kept", replacementObject.GetUID())
			}
		})
	}
}
