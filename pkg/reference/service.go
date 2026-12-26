package reference

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"sync"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/write"
)

// Resolver answers the two facts the reference gate needs about an object
// class: the references it declares and the resource its objects live in
// (C-98). The kernel projection supplies the first; the same registry and the
// kernel's kind table supply the second.
type Resolver interface {
	// Class returns the reference declaration of one served class.
	Class(group, kind string) (Class, bool)
	// Resource returns where objects of one class live.
	Resource(group, kind string) (schema.GroupVersionResource, bool)
}

// ObjectRef identifies one object without its labels.
type ObjectRef struct {
	Group     string `json:"group"`
	Version   string `json:"version"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// String renders the reference for messages and sort keys.
func (r ObjectRef) String() string {
	return r.Group + "/" + r.Kind + "/" + r.Namespace + "/" + r.Name
}

// RefOf reads one object's identity.
func RefOf(object *unstructured.Unstructured) ObjectRef {
	return ObjectRef{
		Group:     object.GroupVersionKind().Group,
		Version:   object.GroupVersionKind().Version,
		Kind:      object.GetKind(),
		Namespace: object.GetNamespace(),
		Name:      object.GetName(),
	}
}

// StatusRef renders the reference the kernel status carries.
func (r ObjectRef) StatusRef() v1beta1.ObjectRef {
	return v1beta1.ObjectRef{
		Group:     r.Group,
		Version:   r.Version,
		Kind:      r.Kind,
		Namespace: r.Namespace,
		Name:      r.Name,
	}
}

// Service is the process's reference gate: it judges a reference introduction
// for the running kernel (C-97), persists the pending write before allowing it
// (C-101), and settles the pending writes before an uninstall is released
// (C-101). One Service lives in the control-plane process, so the judgment and
// the uninstall release share one lock per referenced object (ADR-045).
type Service struct {
	// Dynamic reads the referenced objects and the pending registry.
	Dynamic dynamic.Interface
	// Resolver names the classes and resources the declarations cover.
	Resolver Resolver
	// Registry persists the pending writes across restarts (C-101).
	Registry Registry
	// Terminal reports the running kernel's terminal record of one request
	// (C-101); an absent record is unknown, never "not committed".
	Terminal Terminal
	// Endpoint is where this process serves the admission review and what the
	// admission configuration points at (C-99).
	Endpoint WebhookEndpoint
	// Ready reports whether this process serves the endpoint; nil means it
	// does. A process that no longer serves it answers the control plane's
	// gate check as unavailable (C-100).
	Ready func() bool
	// Now supplies the clock; defaults to time.Now.
	Now func() time.Time
	// Log records a failure to read or persist; nil discards.
	Log *slog.Logger

	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

// Available reports whether this process serves its admission endpoint.
func (s *Service) Available() bool {
	return s.Ready == nil || s.Ready()
}

// CanRecord reports whether the pending registry can be read and written. The
// control plane asks before it submits, so a gate that would answer 503 to the
// write is refused with the control plane's own retryable answer instead
// (C-100).
func (s *Service) CanRecord(ctx context.Context) error {
	if s.Registry == nil {
		return errors.New("reference gate has no pending registry")
	}
	if _, err := s.Registry.List(ctx); err != nil {
		return err
	}
	return nil
}

// NewService builds a gate over one cluster and registry.
func NewService(service *Service) *Service {
	if service.Now == nil {
		service.Now = time.Now
	}
	if service.Log == nil {
		service.Log = slog.New(slog.DiscardHandler)
	}
	service.locks = map[string]*sync.Mutex{}
	return service
}

// AdmissionHandler serves one admission review (C-97). The running kernel calls
// it only for the writes the admission configuration selects: a create or update
// of a declared class by a KOS-created instance that introduces a reference.
// The published endpoint URL carries a path only this process knows, so a
// listener that is reachable without that path answers 404 instead of judging a
// request the running kernel did not send (C-99, C-100).
func (s *Service) AdmissionHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.serves(r.URL.Path) {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxReviewBytes))
		if err != nil {
			http.Error(w, "read the admission review", http.StatusBadRequest)
			return
		}
		review := admissionv1.AdmissionReview{}
		if err := json.Unmarshal(body, &review); err != nil || review.Request == nil {
			http.Error(w, "decode the admission review", http.StatusBadRequest)
			return
		}
		response := s.review(r.Context(), review.Request)
		answer := admissionv1.AdmissionReview{TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"}, Response: response}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(answer); err != nil {
			s.Log.Error("write the admission review", "error", err)
		}
	})
}

// serves reports whether a request reaches the endpoint this process published.
// An unconfigured endpoint serves nothing, and a request without the endpoint's
// path is not the running kernel's admission call. A cluster deployment
// publishes a Service reference whose path is Service.Path rather than a URL,
// so the published path is read from whichever shape the endpoint carries.
func (s *Service) serves(path string) bool {
	if s.Endpoint.Service != nil {
		return s.Endpoint.Service.Path != "" && s.Endpoint.Service.Path == path
	}
	if s.Endpoint.URL == "" {
		return false
	}
	parsed, err := url.Parse(s.Endpoint.URL)
	if err != nil || parsed.Path == "" {
		return false
	}
	return parsed.Path == path
}

// maxReviewBytes bounds one admission review body.
const maxReviewBytes = 1 << 20

// review judges one request and persists the reference write's pending record
// before allowing it. Every failure that keeps the gate from deciding answers
// 503, which the running kernel reports as the webhook's failure; a judgment
// that refuses answers without a code, so the running kernel reports the
// request as refused rather than as a KOS error (C-97, C-100).
func (s *Service) review(ctx context.Context, request *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	response := &admissionv1.AdmissionResponse{UID: request.UID}
	desired, err := objectOf(request.Object.Raw)
	if err != nil {
		return unavailable(response, "无法读取请求对象："+err.Error())
	}
	class, ok := s.classOf(desired.GroupVersionKind().Group, desired.GetKind())
	if !ok || len(class.References) == 0 {
		response.Allowed = true
		return response
	}
	var stored *unstructured.Unstructured
	if request.Operation == admissionv1.Update && len(request.OldObject.Raw) > 0 {
		stored, err = objectOf(request.OldObject.Raw)
		if err != nil {
			return unavailable(response, "无法读取写入前的对象："+err.Error())
		}
	}
	introduced := Introduced(desired, stored, class.References)
	if len(introduced) == 0 {
		// The admission condition selects only introducing writes; a request
		// that still arrives without one is left alone (C-99).
		response.Allowed = true
		return response
	}
	if request.Operation != admissionv1.Create && request.Operation != admissionv1.Update {
		response.Allowed = true
		return response
	}
	unlock := s.lock(introduced)
	defer unlock()
	for _, target := range introduced {
		live, failure := s.readTarget(ctx, target)
		if failure != nil {
			return unavailable(response, "无法读取被引用对象："+failure.Error())
		}
		if err := Judge(target, live); err != nil {
			return refused(response, target, err)
		}
	}
	referrer := RefOf(desired)
	baseVersion := ""
	if stored != nil {
		baseVersion = stored.GetResourceVersion()
	}
	if err := s.begin(ctx, string(request.UID), introduced, referrer, string(request.Operation), baseVersion); err != nil {
		return unavailable(response, "待定写入无法持久化："+err.Error())
	}
	response.Allowed = true
	response.AuditAnnotations = map[string]string{WebhookAnnotation: string(request.UID)}
	return response
}

// classOf resolves a served class.
func (s *Service) classOf(group, kind string) (Class, bool) {
	if s.Resolver == nil {
		return Class{}, false
	}
	return s.Resolver.Class(group, kind)
}

// readTarget reads one referenced object as the cluster holds it now. A target
// the process cannot resolve or read is a failure to decide, not a refusal.
func (s *Service) readTarget(ctx context.Context, target Target) (*unstructured.Unstructured, error) {
	if s.Dynamic == nil || s.Resolver == nil {
		return nil, errors.New("reference gate has no cluster reader")
	}
	resource, ok := s.Resolver.Resource(target.Group, target.Kind)
	if !ok {
		return nil, fmt.Errorf("no resource for %s/%s", target.Group, target.Kind)
	}
	object, err := s.Dynamic.Resource(resource).Namespace(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return object, nil
}

// begin persists one request's pending writes before it is allowed (C-101). The
// records are one group: a request that names several referenced objects leaves
// all of them or none of them, so a partly stored group cannot block an
// uninstall the request has no terminal for. The records are the uninstall
// side's evidence after a restart, so a failure to record keeps the write
// undecided.
func (s *Service) begin(ctx context.Context, id string, targets []Target, referrer ObjectRef, operation, baseVersion string) error {
	if s.Registry == nil {
		return errors.New("reference gate has no pending registry")
	}
	if len(targets) == 0 {
		return nil
	}
	now := s.Now()
	pendings := make([]Pending, 0, len(targets))
	for _, target := range targets {
		pendings = append(pendings, Pending{
			ID:          id,
			Target:      target.Key(),
			TargetRef:   targetRef(target),
			Referrer:    referrer,
			Operation:   operation,
			BaseVersion: baseVersion,
			CreatedAt:   now,
		})
	}
	return s.Registry.Put(ctx, pendings)
}

// targetRef renders a target's identity.
func targetRef(target Target) ObjectRef {
	return ObjectRef{Group: target.Group, Kind: target.Kind, Namespace: target.Namespace, Name: target.Name}
}

// lock acquires one mutex per referenced object, in key order, so two writes
// that name several objects cannot deadlock (C-101).
func (s *Service) lock(targets []Target) func() {
	keys := make([]string, 0, len(targets))
	seen := map[string]bool{}
	for _, target := range targets {
		key := target.Key()
		if seen[key] {
			continue
		}
		seen[key] = true
		keys = append(keys, key)
	}
	sort.Strings(keys)
	locks := make([]*sync.Mutex, 0, len(keys))
	for _, key := range keys {
		locks = append(locks, s.lockOf(key))
	}
	for _, lock := range locks {
		lock.Lock()
	}
	return func() {
		for index := len(locks) - 1; index >= 0; index-- {
			locks[index].Unlock()
		}
	}
}

// lockOf returns the process's mutex for one referenced object.
func (s *Service) lockOf(key string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	lock, ok := s.locks[key]
	if !ok {
		lock = &sync.Mutex{}
		s.locks[key] = lock
	}
	return lock
}

// Release settles the pending writes of one referenced object and, when none
// remains, runs release under the same lock (C-101). stored lists the references
// the cluster holds; release is the uninstall's final step. The three answers
// are the settled referrers that keep blocking, an error, or the release
// running.
func (s *Service) Release(ctx context.Context, target write.Ref, stored func(context.Context) ([]v1beta1.ObjectRef, error), release func() error) ([]v1beta1.ObjectRef, error) {
	locked := TargetOf(target)
	unlock := s.lock([]Target{locked})
	defer unlock()
	blocking, err := s.settle(ctx, locked)
	if err != nil {
		return nil, err
	}
	if stored != nil {
		held, err := stored(ctx)
		if err != nil {
			return nil, err
		}
		blocking = append(blocking, held...)
	}
	if len(blocking) > 0 {
		return blocking, nil
	}
	if release != nil {
		if err := release(); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// PendingBlockers lists the pending referrers that still name one object; the
// application gate adds them to the stored references before it decides (C-101).
func (s *Service) PendingBlockers(ctx context.Context, target write.Ref) ([]v1beta1.ObjectRef, error) {
	locked := TargetOf(target)
	unlock := s.lock([]Target{locked})
	defer unlock()
	return s.settle(ctx, locked)
}

// settle resolves the pending writes of one target and returns the referrers
// that still block it (C-101). A pending write is removed only when the running
// kernel's record says the request was rejected, when the referrer is read and
// no longer names the object, or when an update's version precondition has
// moved. Everything else stays pending and keeps blocking.
func (s *Service) settle(ctx context.Context, target Target) ([]v1beta1.ObjectRef, error) {
	if s.Registry == nil {
		return nil, errors.New("reference gate has no pending registry")
	}
	pendings, err := s.Registry.List(ctx)
	if err != nil {
		return nil, err
	}
	var blocking []v1beta1.ObjectRef
	for _, pending := range pendings {
		if pending.Target != target.Key() {
			continue
		}
		resolved, blocked, err := s.resolve(ctx, pending)
		if err != nil {
			// A failure to read the kernel's record is unknown, not a release
			// (C-101): keep the pending record and the block.
			s.Log.Error("settle a pending reference write", "request", pending.ID, "error", err)
			blocking = append(blocking, pending.Referrer.StatusRef())
			continue
		}
		if blocked != nil {
			blocking = append(blocking, *blocked)
		}
		if resolved {
			if err := s.Registry.Delete(ctx, pending.ID, pending.Target); err != nil {
				return nil, err
			}
		}
	}
	return blocking, nil
}

// resolve settles one pending write. It returns whether the record may be
// removed and, when the reference is stored, the referrer that blocks.
//
// A stored reference is not proof that this request committed: a later request
// may have created an object of the same name carrying the same edge while this
// one was still in flight. Only the running kernel's terminal record, or a
// version precondition this request cannot satisfy any more, settles it (C-101).
func (s *Service) resolve(ctx context.Context, pending Pending) (bool, *v1beta1.ObjectRef, error) {
	referrer, err := s.readReferrer(ctx, pending.Referrer)
	if err != nil {
		return false, nil, err
	}
	if referrer != nil && s.referencesTarget(referrer, pending) {
		ref := pending.Referrer.StatusRef()
		return false, &ref, nil
	}
	if s.Terminal != nil {
		outcome, known, err := s.Terminal.Outcome(ctx, pending.ID)
		if err != nil {
			return false, nil, err
		}
		if known && outcome.Known() {
			// The running kernel recorded a terminal for this request: a
			// committed write whose reference is gone no longer blocks, and a
			// rejected write never lands (C-101).
			return true, nil, nil
		}
	}
	// The outcome is unknown. An update carries the referrer's version as a
	// hard precondition, so a moved version — or an object that no longer
	// exists — proves the request cannot commit (C-101). A create has no such
	// proof.
	if pending.Operation == string(admissionv1.Update) {
		if referrer == nil || referrer.GetResourceVersion() != pending.BaseVersion {
			return true, nil, nil
		}
	}
	ref := pending.Referrer.StatusRef()
	return false, &ref, nil
}

// readReferrer reads the object that carries the reference. A missing object
// means no current reference; it is not an error.
func (s *Service) readReferrer(ctx context.Context, ref ObjectRef) (*unstructured.Unstructured, error) {
	if s.Dynamic == nil || s.Resolver == nil {
		return nil, errors.New("reference gate has no cluster reader")
	}
	resource, ok := s.Resolver.Resource(ref.Group, ref.Kind)
	if !ok {
		return nil, fmt.Errorf("no resource for %s/%s", ref.Group, ref.Kind)
	}
	object, err := s.Dynamic.Resource(resource).Namespace(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return object, nil
}

// referencesTarget reports whether the stored referrer still names the pending
// target at a declared path.
func (s *Service) referencesTarget(referrer *unstructured.Unstructured, pending Pending) bool {
	class, ok := s.classOf(referrer.GroupVersionKind().Group, referrer.GetKind())
	if !ok {
		return false
	}
	for _, target := range At(referrer, class.References) {
		if target.Key() == pending.Target {
			return true
		}
	}
	return false
}

// refused answers a request the judgment does not allow. The response carries no
// status code: the running kernel reports the request as refused, never as a
// KOS reference error (C-97).
func refused(response *admissionv1.AdmissionResponse, target Target, err error) *admissionv1.AdmissionResponse {
	response.Allowed = false
	response.Result = &metav1.Status{
		Status:  metav1.StatusFailure,
		Message: "不能写入指向 " + targetRef(target).String() + " 的引用：" + judgementReason(err),
	}
	return response
}

// unavailable answers a request the gate cannot decide (C-100). The running
// kernel reports the 503 the webhook answers with.
func unavailable(response *admissionv1.AdmissionResponse, message string) *admissionv1.AdmissionResponse {
	response.Allowed = false
	response.Result = &metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    http.StatusServiceUnavailable,
		Message: message,
	}
	return response
}

// judgementReason explains why a basis does not hold.
func judgementReason(err error) string {
	switch {
	case errors.Is(err, ErrNoBasis):
		return "引用没有给出被引用对象的标识与读取版本"
	case errors.Is(err, ErrReplaced):
		return "被引用对象已不存在，或同名对象已是另一个对象"
	case errors.Is(err, ErrStale):
		return "被引用对象的版本已前进，引用的依据已过期"
	case errors.Is(err, ErrRemoving):
		return "被引用对象已开始删除，不能再写入指向它的引用"
	default:
		return err.Error()
	}
}

// objectOf decodes one raw object of an admission review.
func objectOf(raw []byte) (*unstructured.Unstructured, error) {
	object := &unstructured.Unstructured{}
	if err := object.UnmarshalJSON(raw); err != nil {
		return nil, err
	}
	return object, nil
}

// TargetOf renders a status reference as a gate target.
func TargetOf(ref write.Ref) Target {
	return Target{Group: ref.Group, Kind: ref.Kind, Namespace: ref.Namespace, Name: ref.Name}
}
