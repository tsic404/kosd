package extension

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/pkg/state"
)

// DefaultFailureThreshold is how many consecutive failed rounds make a
// controller unavailable (C-20).
const DefaultFailureThreshold = 3

// ErrControllerDisabled is returned when a disabled component's controller is
// asked for a round; a disabled component's controllers stop writing (C-28).
var ErrControllerDisabled = errors.New("controller is disabled")

// ObjectSnapshot is one object's identity and the fingerprint of the fields
// whose change triggers observed controllers (C-79).
type ObjectSnapshot struct {
	Namespace   string
	Name        string
	Fingerprint string
}

// EventSnapshot is one core v1 Event as the kernel observation sweep read it
// (KOSD-C-79). Only identity, version and creation time take part in the
// delivery decision; no event content is kept.
type EventSnapshot struct {
	Namespace         string
	Name              string
	UID               string
	ResourceVersion   string
	CreationTimestamp time.Time
}

// EventObserver names one controller that declares core Event observation.
type EventObserver struct {
	Component  string
	Controller string
}

// eventObservationWindow is how long after creation a core Event may still
// trigger a round (KOSD-C-79).
const eventObservationWindow = time.Hour

// ControllerState is the observed availability of one extension controller.
type ControllerState struct {
	Component           string
	Controller          string
	IsAvailable         bool
	ConsecutiveFailures int
	LastError           string
}

// ControllerSet runs one reconcile loop per declared controller (C-06, C-20).
// Each loop has its own health: a controller that keeps failing never stops
// another one, and only the classes it manages become unobservable.
type ControllerSet struct {
	threshold  int
	mu         sync.Mutex
	entries    map[controllerKey]*controllerEntry
	serving    map[schema.GroupKind]controllerKey
	eventEpoch uint64
	running    bool
	runCtx     context.Context
	loops      sync.WaitGroup
}

// controllerKey identifies one controller contribution.
type controllerKey struct {
	component  string
	controller string
}

// controllerEntry is one registered loop and its health.
type controllerEntry struct {
	controller *reconcile.Controller
	// contribution is what the package declared: the classes it serves and the
	// write scope it was granted.
	contribution Controller
	// cancel stops this entry's loop when the component is withdrawn.
	cancel    context.CancelFunc
	state     ControllerState
	isEnabled bool
	// managedSeen and observedSeen are the last snapshots delivered to this
	// controller. A nil map is an activation that has not seeded its baseline
	// yet; the first snapshot then backfills managed objects only (C-79).
	managedSeen  map[schema.GroupKind]map[string]string
	observedSeen map[schema.GroupKind]map[string]string
	// observedEvents is the last core Event baseline, keyed by namespace/name
	// with UID and resourceVersion as its fingerprint. eventNamespaces records
	// the approved namespace set that baseline covered, so a scope change
	// reseeds silently (KOSD-C-79).
	observedEvents  map[string]string
	eventNamespaces string
	// eventEpoch advances whenever the core Event baseline is invalidated, so
	// Event rounds queued against an older observation settle without running
	// (KOSD-C-79).
	eventEpoch uint64
	// inFlight counts the rounds of this controller that have started and not
	// returned. A component may only report stopped once it reaches zero
	// (KOSD-C-111).
	inFlight int
}

// allocateEventEpoch assigns the next set-wide observation epoch. Epochs are
// monotonic across the whole set, so a stream from a withdrawn or unregistered
// controller can never match a later registration under the same key
// (KOSD-C-79).
func (s *ControllerSet) allocateEventEpochLocked() uint64 {
	s.eventEpoch++
	return s.eventEpoch
}

// resetEventBaselineLocked drops the core Event baseline so the next snapshot
// seeds silently instead of replaying changes made while observation was
// interrupted (KOSD-C-79). The caller holds s.mu.
func (s *ControllerSet) resetEventBaselineLocked(e *controllerEntry) {
	e.eventEpoch = s.allocateEventEpochLocked()
	e.observedEvents = nil
	e.eventNamespaces = ""
}

// NewControllerSet builds a set of controller loops; a threshold below one
// selects DefaultFailureThreshold.
func NewControllerSet(threshold int) *ControllerSet {
	if threshold < 1 {
		threshold = DefaultFailureThreshold
	}
	return &ControllerSet{
		threshold: threshold,
		entries:   map[controllerKey]*controllerEntry{},
		serving:   map[schema.GroupKind]controllerKey{},
	}
}

// Declare records one declared controller that this process has no
// implementation for. Its classes are served, but the controller counts as
// unavailable, so the objects it manages project as Unknown instead of showing
// a stored status nobody maintains (KOSD-C-08, KOSD-C-20).
func (s *ControllerSet) Declare(component string, contribution Controller) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := controllerKey{component: component, controller: contribution.ID}
	if _, exists := s.entries[key]; exists {
		return nil
	}
	for _, class := range contribution.Manages {
		if owner, taken := s.serving[class.Schema()]; taken && owner != key {
			return fmt.Errorf("class %s already has controller %s/%s", class.String(), owner.component, owner.controller)
		}
	}
	s.entries[key] = &controllerEntry{
		contribution: contribution,
		isEnabled:    true,
		eventEpoch:   s.allocateEventEpochLocked(),
		state: ControllerState{
			Component:  component,
			Controller: contribution.ID,
			LastError:  "控制器没有可执行的实现",
		},
	}
	for _, class := range contribution.Manages {
		s.serving[class.Schema()] = key
	}
	return nil
}

// Register adds one controller contribution. A class already served by another
// controller is refused: one object has one extension controller (C-20).
func (s *ControllerSet) Register(component string, contribution Controller, reconciler reconcile.Reconciler) error {
	if reconciler == nil {
		return errors.New("controller has no reconciler")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := controllerKey{component: component, controller: contribution.ID}
	if existing, exists := s.entries[key]; exists {
		if existing.controller != nil {
			return nil
		}
		// A declaration the process can now execute stops projecting as
		// unavailable and starts its loop (C-20).
		controller, err := reconcile.NewController(
			recordingReconciler{set: s, key: key, inner: reconciler},
			reconcile.Options{},
		)
		if err != nil {
			return err
		}
		existing.controller = controller
		existing.state.IsAvailable = true
		existing.state.LastError = ""
		existing.state.ConsecutiveFailures = 0
		existing.managedSeen = nil
		existing.observedSeen = nil
		s.resetEventBaselineLocked(existing)
		s.startLocked(key, existing)
		return nil
	}
	for _, class := range contribution.Manages {
		if owner, taken := s.serving[class.Schema()]; taken {
			return fmt.Errorf("class %s already has controller %s/%s", class.String(), owner.component, owner.controller)
		}
	}
	controller, err := reconcile.NewController(
		recordingReconciler{set: s, key: key, inner: reconciler},
		reconcile.Options{},
	)
	if err != nil {
		return err
	}
	s.entries[key] = &controllerEntry{
		controller:   controller,
		contribution: contribution,
		isEnabled:    true,
		eventEpoch:   s.allocateEventEpochLocked(),
		state: ControllerState{
			Component:   component,
			Controller:  contribution.ID,
			IsAvailable: true,
		},
	}
	for _, class := range contribution.Manages {
		s.serving[class.Schema()] = key
	}
	s.startLocked(key, s.entries[key])
	return nil
}

// Withdraw removes one controller's implementation while keeping its
// declaration, so the objects it manages project Unknown until a backend is
// registered again (KOSD-C-110). Register upgrades a withdrawn entry, which is
// how a recovered backend resumes without restarting the component.
func (s *ControllerSet) Withdraw(component, controller string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := controllerKey{component: component, controller: controller}
	entry, exists := s.entries[key]
	if !exists || entry.controller == nil {
		return
	}
	if entry.cancel != nil {
		entry.cancel()
		entry.cancel = nil
	}
	entry.controller = nil
	entry.state.IsAvailable = false
	entry.state.LastError = "控制器当前不可用"
	entry.managedSeen = nil
	entry.observedSeen = nil
	s.resetEventBaselineLocked(entry)
}

// Unregister removes every controller of one component and stops its loops. A
// withdrawn component's classes are no longer served and its rounds stop
// (KOSD-C-28, KOSD-C-29).
func (s *ControllerSet) Unregister(component string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, entry := range s.entries {
		if key.component != component {
			continue
		}
		if entry.cancel != nil {
			entry.cancel()
			entry.cancel = nil
		}
		for _, class := range entry.contribution.Manages {
			if owner, ok := s.serving[class.Schema()]; ok && owner == key {
				delete(s.serving, class.Schema())
			}
		}
		delete(s.entries, key)
	}
}

// SyncManagedClass compares one class snapshot with what the serving controller
// last saw. The first snapshot after activation backfills every managed object;
// later snapshots deliver only appearance, change or disappearance (C-79).
// Observing grants no write permission (C-78).
func (s *ControllerSet) SyncManagedClass(group, kind string, objects []ObjectSnapshot) {
	gk := schema.GroupKind{Group: group, Kind: kind}
	s.mu.Lock()
	key, served := s.serving[gk]
	entry, known := s.entries[key]
	if !served || !known || !entry.isEnabled || entry.controller == nil {
		s.mu.Unlock()
		return
	}
	if entry.managedSeen == nil {
		entry.managedSeen = map[schema.GroupKind]map[string]string{}
	}
	requests := diffSnapshot(group, kind, entry.managedSeen[gk], objects, true)
	entry.managedSeen[gk] = indexSnapshot(objects)
	target := entry.controller
	s.mu.Unlock()
	for _, request := range requests {
		target.Enqueue(request)
	}
}

// SyncObservedClass compares one observed class snapshot with each observing
// controller's baseline. The first snapshot after activation seeds the baseline
// without delivering; only later appearance, change or disappearance triggers
// a round (C-78, C-79). A disabled controller is skipped and never replays the
// changes it missed (C-80).
func (s *ControllerSet) SyncObservedClass(group, kind string, objects []ObjectSnapshot) {
	gk := schema.GroupKind{Group: group, Kind: kind}
	type delivery struct {
		target   *reconcile.Controller
		requests []reconcile.Request
	}
	deliveries := make([]delivery, 0)
	s.mu.Lock()
	for _, entry := range s.entries {
		if !entry.isEnabled || entry.controller == nil || !observes(entry.contribution, group, kind) {
			continue
		}
		if entry.observedSeen == nil {
			entry.observedSeen = map[schema.GroupKind]map[string]string{}
		}
		requests := diffSnapshot(group, kind, entry.observedSeen[gk], objects, false)
		entry.observedSeen[gk] = indexSnapshot(objects)
		if len(requests) > 0 {
			deliveries = append(deliveries, delivery{target: entry.controller, requests: requests})
		}
	}
	s.mu.Unlock()
	for _, delivery := range deliveries {
		for _, request := range delivery.requests {
			delivery.target.Enqueue(request)
		}
	}
}

// observes reports whether a contribution declares one object class in its
// observation set.
func observes(contribution Controller, group, kind string) bool {
	for _, observed := range contribution.Observes {
		if observed.Group == group && observed.Kind == kind {
			return true
		}
	}
	return false
}

// EventObservers returns every controller that declares core Event observation,
// ordered so a sweep visits them deterministically (KOSD-C-78).
func (s *ControllerSet) EventObservers() []EventObserver {
	s.mu.Lock()
	defer s.mu.Unlock()
	observers := make([]EventObserver, 0)
	for key, entry := range s.entries {
		if observes(entry.contribution, "", "Event") {
			observers = append(observers, EventObserver{Component: key.component, Controller: key.controller})
		}
	}
	sort.Slice(observers, func(i, j int) bool {
		if observers[i].Component != observers[j].Component {
			return observers[i].Component < observers[j].Component
		}
		return observers[i].Controller < observers[j].Controller
	})
	return observers
}

// EventObservationActive reports whether one controller is currently eligible
// to receive core Event observation. A disabled, unavailable or withdrawn
// controller stops watching and rebuilds its baseline when it returns
// (KOSD-C-79).
func (s *ControllerSet) EventObservationActive(component, controller string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, known := s.entries[controllerKey{component: component, controller: controller}]
	return known && entry.isEnabled && entry.state.IsAvailable && entry.controller != nil &&
		observes(entry.contribution, "", "Event")
}

// EventObservationEpoch reports one controller's current observation epoch and
// whether it is currently eligible to observe core Events. A watch stream is
// bound to the epoch it was started under, so one from an earlier observation
// period can neither submit changes nor seed the new baseline (KOSD-C-79).
func (s *ControllerSet) EventObservationEpoch(component, controller string) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, known := s.entries[controllerKey{component: component, controller: controller}]
	if !known {
		return 0, false
	}
	active := entry.isEnabled && entry.state.IsAvailable && entry.controller != nil &&
		observes(entry.contribution, "", "Event")
	return entry.eventEpoch, active
}

// observeEventChangesLocked compares one snapshot against the stored baseline
// and returns the rounds to enqueue. The caller holds s.mu and has checked that
// the entry's baseline belongs to the snapshot's scope.
func observeEventChangesLocked(entry *controllerEntry, events []EventSnapshot, now time.Time) []reconcile.Request {
	previous := entry.observedEvents
	next := make(map[string]string, len(events))
	requests := make([]reconcile.Request, 0)
	epoch := entry.eventEpoch
	for _, event := range events {
		identifier := objectID(event.Namespace, event.Name)
		fingerprint := eventFingerprint(event)
		next[identifier] = fingerprint
		if old, seen := previous[identifier]; seen && old == fingerprint {
			continue
		}
		if event.CreationTimestamp.IsZero() {
			continue
		}
		age := now.Sub(event.CreationTimestamp)
		if age < 0 || age >= eventObservationWindow {
			continue
		}
		requests = append(requests, reconcile.Request{
			Kind:       "Event",
			Namespace:  event.Namespace,
			Name:       event.Name,
			EventEpoch: epoch,
		})
	}
	entry.observedEvents = next
	return requests
}

// SyncObservedEvents compares one controller's core Event snapshot with its
// baseline (KOSD-C-79). The first snapshot after activation, a namespace scope
// change or a continuity loss seeds the baseline without delivering; later new
// identities or changed resourceVersions enqueue at most one round per event
// name, and an event beyond the creation window or one that disappeared is
// never delivered.
func (s *ControllerSet) SyncObservedEvents(component, controller string, namespaces []string, events []EventSnapshot, now time.Time) {
	key := controllerKey{component: component, controller: controller}
	s.mu.Lock()
	entry, known := s.entries[key]
	if !known || !entry.isEnabled || !entry.state.IsAvailable || entry.controller == nil ||
		!observes(entry.contribution, "", "Event") {
		if known {
			s.resetEventBaselineLocked(entry)
		}
		s.mu.Unlock()
		return
	}
	scope := canonicalNamespaces(namespaces)
	if entry.observedEvents == nil || entry.eventNamespaces != scope {
		s.resetEventBaselineLocked(entry)
		entry.observedEvents = eventBaselines(events)
		entry.eventNamespaces = scope
		s.mu.Unlock()
		return
	}
	requests := observeEventChangesLocked(entry, events, now)
	target := entry.controller
	s.mu.Unlock()
	for _, request := range requests {
		target.Enqueue(request)
	}
}

// SyncObservedEventsAtEpoch applies a live watch snapshot only while the
// controller still observes under epoch. A snapshot from an earlier
// observation period is dropped instead of seeding or extending the new
// baseline (KOSD-C-79).
func (s *ControllerSet) SyncObservedEventsAtEpoch(component, controller string, epoch uint64, namespaces []string, events []EventSnapshot, now time.Time) bool {
	key := controllerKey{component: component, controller: controller}
	s.mu.Lock()
	entry, known := s.entries[key]
	if !known || entry.eventEpoch != epoch || !entry.isEnabled || !entry.state.IsAvailable || entry.controller == nil ||
		!observes(entry.contribution, "", "Event") {
		s.mu.Unlock()
		return false
	}
	scope := canonicalNamespaces(namespaces)
	if entry.observedEvents == nil || entry.eventNamespaces != scope {
		s.resetEventBaselineLocked(entry)
		s.mu.Unlock()
		return false
	}
	requests := observeEventChangesLocked(entry, events, now)
	target := entry.controller
	s.mu.Unlock()
	for _, request := range requests {
		target.Enqueue(request)
	}
	return true
}

// SeedObservedEvents installs a fresh silent baseline for one controller only
// while it still belongs to the observation period the list started in. A
// listing that crossed disable/re-enable or another epoch change is discarded
// so its resourceVersion never resumes the new period (KOSD-C-79).
func (s *ControllerSet) SeedObservedEvents(component, controller string, epoch uint64, namespaces []string, events []EventSnapshot) (uint64, bool) {
	key := controllerKey{component: component, controller: controller}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, known := s.entries[key]
	if !known || entry.eventEpoch != epoch || !entry.isEnabled || !entry.state.IsAvailable || entry.controller == nil ||
		!observes(entry.contribution, "", "Event") {
		return 0, false
	}
	entry.observedEvents = eventBaselines(events)
	entry.eventNamespaces = canonicalNamespaces(namespaces)
	return entry.eventEpoch, true
}

// ResetObservedEvents drops one controller's core Event baseline after a list
// failure or scope withdrawal, so the next successful snapshot is a silent
// baseline (KOSD-C-79).
func (s *ControllerSet) ResetObservedEvents(component, controller string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, known := s.entries[controllerKey{component: component, controller: controller}]; known {
		s.resetEventBaselineLocked(entry)
	}
}

// eventBaselines fingerprints one snapshot for the next comparison.
func eventBaselines(events []EventSnapshot) map[string]string {
	baseline := make(map[string]string, len(events))
	for _, event := range events {
		baseline[objectID(event.Namespace, event.Name)] = eventFingerprint(event)
	}
	return baseline
}

// eventFingerprint names the identity and version that trigger a round.
func eventFingerprint(event EventSnapshot) string {
	return event.UID + "\x00" + event.ResourceVersion
}

// canonicalNamespaces sorts and deduplicates the approved namespace set so a
// reordering alone is not a scope change.
func canonicalNamespaces(namespaces []string) string {
	unique := make([]string, 0, len(namespaces))
	seen := make(map[string]bool, len(namespaces))
	for _, namespace := range namespaces {
		if namespace == "" || seen[namespace] {
			continue
		}
		seen[namespace] = true
		unique = append(unique, namespace)
	}
	sort.Strings(unique)
	return strings.Join(unique, "\x00")
}

// indexSnapshot turns a class snapshot into the identifier-to-fingerprint map
// the next comparison reads.
func indexSnapshot(objects []ObjectSnapshot) map[string]string {
	index := make(map[string]string, len(objects))
	for _, object := range objects {
		index[objectID(object.Namespace, object.Name)] = object.Fingerprint
	}
	return index
}

// diffSnapshot returns the rounds a snapshot owes against the previous one.
// backfill makes a fresh baseline deliver every current object, which activation
// does for managed classes and never does for observed classes (C-79).
func diffSnapshot(group, kind string, previous map[string]string, objects []ObjectSnapshot, backfill bool) []reconcile.Request {
	current := indexSnapshot(objects)
	requests := make([]reconcile.Request, 0)
	for _, object := range objects {
		identifier := objectID(object.Namespace, object.Name)
		old, known := previous[identifier]
		if previous == nil {
			if backfill {
				requests = append(requests, reconcile.Request{Group: group, Kind: kind, Namespace: object.Namespace, Name: object.Name})
			}
			continue
		}
		if !known || old != object.Fingerprint {
			requests = append(requests, reconcile.Request{Group: group, Kind: kind, Namespace: object.Namespace, Name: object.Name})
		}
	}
	for identifier := range previous {
		if _, present := current[identifier]; present {
			continue
		}
		namespace, name := splitObjectID(identifier)
		requests = append(requests, reconcile.Request{Group: group, Kind: kind, Namespace: namespace, Name: name})
	}
	return requests
}

func objectID(namespace, name string) string {
	return namespace + "/" + name
}

func splitObjectID(identifier string) (string, string) {
	for index := 0; index < len(identifier); index++ {
		if identifier[index] == '/' {
			return identifier[:index], identifier[index+1:]
		}
	}
	return "", identifier
}

// Enqueue asks for a round of one object on one controller.
func (s *ControllerSet) Enqueue(component, id string, request reconcile.Request) error {
	s.mu.Lock()
	entry, ok := s.entries[controllerKey{component: component, controller: id}]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("no controller %s/%s", component, id)
	}
	isEnabled := entry.isEnabled
	s.mu.Unlock()
	if !isEnabled {
		return ErrControllerDisabled
	}
	entry.controller.Enqueue(request)
	return nil
}

// EnqueueClass delivers one object of a served class to the controller that
// manages it. A class with no implementation has no loop to deliver to, so the
// round is dropped: its objects stay unobservable (KOSD-C-08, KOSD-C-20).
func (s *ControllerSet) EnqueueClass(group, kind string, request reconcile.Request) {
	request.Group = group
	s.mu.Lock()
	key, served := s.serving[schema.GroupKind{Group: group, Kind: kind}]
	entry, known := s.entries[key]
	deliverable := served && known && entry.isEnabled && entry.controller != nil
	s.mu.Unlock()
	if !deliverable {
		return
	}
	entry.controller.Enqueue(request)
}

// Serving reports which controller serves one object class. ok is false when no
// active component declares the class (KOSD-C-19).
func (s *ControllerSet) Serving(group, kind string) (string, string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, served := s.serving[schema.GroupKind{Group: group, Kind: kind}]
	if !served {
		return "", "", false
	}
	return key.component, key.controller, true
}

// Implemented reports whether one served class has a controller this process
// can execute. A declared class without an implementation is served but never
// reconciled, so a caller that lists objects for delivery can skip it
// (KOSD-C-20).
func (s *ControllerSet) Implemented(group, kind string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, served := s.serving[schema.GroupKind{Group: group, Kind: kind}]
	if !served {
		return false
	}
	entry, known := s.entries[key]
	return known && entry.controller != nil
}

// SetEnabled starts or stops every controller of one component. A disabled
// component's controllers produce no further rounds; enabling them resumes
// reconciliation (C-28).
func (s *ControllerSet) SetEnabled(component string, isEnabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, entry := range s.entries {
		if key.component != component {
			continue
		}
		if isEnabled && !entry.isEnabled {
			// Re-enable is a new activation: managed objects backfill, observed
			// changes made while disabled are not replayed (C-79, C-80).
			entry.managedSeen = nil
			entry.observedSeen = nil
			s.resetEventBaselineLocked(entry)
		}
		if !isEnabled && entry.isEnabled {
			// Disabling stops Event delivery and drops the baseline so changes
			// made while disabled are never replayed (KOSD-C-79).
			s.resetEventBaselineLocked(entry)
		}
		entry.isEnabled = isEnabled
	}
}

// Retire disables every controller whose component is not in present, so a
// component that left the install set stops reconciling (C-28, C-102). The
// entries stay registered: a reinstall under the same name resumes them.
func (s *ControllerSet) Retire(present map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, entry := range s.entries {
		if present[key.component] {
			continue
		}
		if entry.isEnabled {
			s.resetEventBaselineLocked(entry)
		}
		entry.isEnabled = false
	}
}

// isEnabled reports whether one controller accepts rounds.
func (s *ControllerSet) isEnabled(key controllerKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	return ok && entry.isEnabled
}

// Run starts every loop and blocks until ctx is done. A controller the install
// pass registers after the process started begins its loop then, so an
// extension installed at runtime reaches the set (KOSD-C-28, KOSD-C-79).
func (s *ControllerSet) Run(ctx context.Context) {
	s.mu.Lock()
	s.running = true
	s.runCtx = ctx
	for key, entry := range s.entries {
		s.startLocked(key, entry)
	}
	s.mu.Unlock()

	<-ctx.Done()
	s.mu.Lock()
	s.running = false
	s.runCtx = nil
	for _, entry := range s.entries {
		if entry.cancel != nil {
			entry.cancel()
			entry.cancel = nil
		}
	}
	s.mu.Unlock()
	s.loops.Wait()
}

// startLocked starts one entry's loop when the set is running and the entry has
// an implementation. The caller holds the lock.
func (s *ControllerSet) startLocked(key controllerKey, entry *controllerEntry) {
	if !s.running || s.runCtx == nil || entry.controller == nil || entry.cancel != nil {
		return
	}
	loopCtx, cancel := context.WithCancel(s.runCtx)
	entry.cancel = cancel
	s.loops.Add(1)
	go func() {
		defer s.loops.Done()
		entry.controller.Run(loopCtx)
	}()
}

// State returns one controller's state.
func (s *ControllerSet) State(component, id string) (ControllerState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[controllerKey{component: component, controller: id}]
	if !ok {
		return ControllerState{}, false
	}
	return entry.state, true
}

// ProjectedStatus is what a reader sees of one object: when its controller is
// unavailable the object is Unknown, and every other class keeps its status
// (C-08, C-20).
func (s *ControllerSet) ProjectedStatus(group, kind string, stored v1beta1.ObjectStatus) v1beta1.ObjectStatus {
	s.mu.Lock()
	key, served := s.serving[schema.GroupKind{Group: group, Kind: kind}]
	entry, known := s.entries[key]
	available, controller := true, ""
	if served && known {
		available, controller = entry.state.IsAvailable, entry.state.Controller
	}
	s.mu.Unlock()

	if available {
		return stored
	}
	projected := stored
	projected.Health.State = v1beta1.HealthStateUnknown
	projected.Conditions = append([]metav1.Condition(nil), stored.Conditions...)
	observed := state.ReconciledOf(stored.Conditions)
	projected.Conditions = state.Set(projected.Conditions,
		state.Unobserved(observed.ObservedGeneration, "扩展控制器 "+controller+" 不可用"))
	return projected
}

// record applies one round's outcome to the controller's health. A successful
// round makes an unavailable controller available again.
func (s *ControllerSet) record(key controllerKey, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return
	}
	if err == nil {
		if !entry.state.IsAvailable {
			s.resetEventBaselineLocked(entry)
		}
		entry.state.IsAvailable = true
		entry.state.ConsecutiveFailures = 0
		entry.state.LastError = ""
		return
	}
	entry.state.ConsecutiveFailures++
	entry.state.LastError = err.Error()
	if entry.state.ConsecutiveFailures >= s.threshold {
		if entry.state.IsAvailable {
			s.resetEventBaselineLocked(entry)
		}
		entry.state.IsAvailable = false
	}
}

// recordingReconciler reports each round's outcome to the set before returning
// it to the loop.
type recordingReconciler struct {
	set   *ControllerSet
	key   controllerKey
	inner reconcile.Reconciler
}

// Reconcile runs the round and records its outcome. A round belonging to a
// component that was disabled while queued is dropped, so a stopped controller
// never writes (C-28).
func (r recordingReconciler) Reconcile(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
	if request.Group == "" && request.Kind == "Event" && !r.set.eventRoundCurrent(r.key, request.EventEpoch) {
		return reconcile.Result{}, nil
	}
	if !r.set.isEnabled(r.key) {
		return reconcile.Result{}, nil
	}
	r.set.beginRound(r.key)
	defer r.set.endRound(r.key)
	result, err := r.inner.Reconcile(ctx, request)
	r.set.record(r.key, err)
	return result, err
}

// eventRoundCurrent reports whether a queued core Event round still belongs to
// the controller's current observation baseline (KOSD-C-79).
func (s *ControllerSet) eventRoundCurrent(key controllerKey, epoch uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	return ok && entry.isEnabled && entry.state.IsAvailable && entry.controller != nil &&
		observes(entry.contribution, "", "Event") && entry.eventEpoch == epoch
}

// beginRound and endRound keep the in-flight count a stopping component is
// judged by (KOSD-C-111).
func (s *ControllerSet) beginRound(key controllerKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, exists := s.entries[key]; exists {
		entry.inFlight++
	}
}

func (s *ControllerSet) endRound(key controllerKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, exists := s.entries[key]; exists && entry.inFlight > 0 {
		entry.inFlight--
	}
}

// InFlight reports how many rounds of one component's controllers are running.
// A stopping component may not report stopped while this is non-zero
// (KOSD-C-111).
func (s *ControllerSet) InFlight(component string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for key, entry := range s.entries {
		if key.component == component {
			total += entry.inFlight
		}
	}
	return total
}
