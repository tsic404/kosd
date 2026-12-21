package extension

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/approval"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// sharedDeleteNamespaceProbeRole names the dry-run Role used to observe a
// namespace without the installation identity's absent namespace read grant
// (KOSD-C-115, KOSD-C-125).
const sharedDeleteNamespaceProbeRole = "kos-shared-delete-approval-probe"

type approvalSnapshot struct {
	data            map[string]string
	hasLedgerData   bool
	exists          bool
	resourceVersion string
	ledger          *approval.Ledger
	ledgerErr       error
}

// approvalBasis fingerprints the run registration's approval fields. A round
// may only write after confirming the registration still carries the basis it
// read, so a round prepared from an older revision cannot write its ledger,
// diagnostics or bindings back over a newer accepted revision (KOSD-C-127).
type approvalBasis struct {
	exists          bool
	resourceVersion string
	values          map[string]string
	fence           string
}

type approvalComponent struct {
	name            string
	uid             string
	requestedDigest string
	observedDigest  string
	active          bool
	readable        bool
	declaration     Loaded
}

type permissionOutcome struct {
	verified     bool
	unverifiable bool
	problem      string
}

type definitionEvidence struct {
	served bool
	known  bool
}

type namespaceEvidence struct {
	exists bool
	known  bool
}

type serviceAccountIdentity struct {
	uid    string
	exists bool
	known  bool
}

type approvalRound struct {
	ctx            context.Context
	client         dynamic.Interface
	options        ControllerBackendOptions
	install        string
	now            time.Time
	snapshot       approvalSnapshot
	mode           string
	revision       string
	ledger         *approval.Ledger
	ledgerWrite    bool
	newRevision    bool
	entries        []approval.Entry
	states         map[string]string
	components     map[string]*approvalComponent
	eligible       map[string]bool
	active         map[string]bool
	pending        map[string]bool
	unverifiable   map[string]bool
	blocked        map[string]bool
	blockedComps   map[string]bool
	stoppedComps   map[string]bool
	grants         []ControllerApproval
	grantKeys      map[string]approval.Entry
	missing        map[string]bool
	diags          []approval.Diagnostic
	basePerm       map[string]permissionOutcome
	entryPerm      map[string]permissionOutcome
	newBindings    map[string]approval.Binding
	retire         []approval.Binding
	definitions    map[string]definitionEvidence
	namespaces     map[string]namespaceEvidence
	saIdentity     map[string]serviceAccountIdentity
	entryPermNames map[string]approval.Entry
	fence          string
}

const (
	// approvalFenceKey is the run-registration field that fences authorization
	// object writes against a newer revision. An accepting revision refuses
	// while the field is held, and an old round can acquire it only while its
	// ledger basis is still current (KOSD-C-127).
	approvalFenceKey = "approvalWriteFence"
	// approvalFenceLease bounds how long a crashed round can block the next
	// revision before the reservation is treated as abandoned.
	approvalFenceLease = 2 * time.Minute
)

var approvalConfigKeys = []string{
	approval.RevisionKey, approval.EntriesKey, approval.StatesKey,
	approval.BindingsKey, approval.DiagnosticsKey,
}

func readApprovalSnapshot(ctx context.Context, client dynamic.Interface, namespace string) (approvalSnapshot, error) {
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(namespace).Get(ctx, controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return approvalSnapshot{}, nil
	}
	if err != nil {
		return approvalSnapshot{}, fmt.Errorf("read the controller registration: %w", err)
	}
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		return approvalSnapshot{}, fmt.Errorf("decode the run registration data: %w", err)
	}
	snapshot := approvalSnapshot{
		data: data, exists: true, resourceVersion: object.GetResourceVersion(),
	}
	ledger, present, ledgerErr := approval.ParseLedger(data)
	snapshot.ledger = ledger
	snapshot.ledgerErr = ledgerErr
	snapshot.hasLedgerData = present || ledgerErr != nil
	return snapshot, nil
}

func approvalBasisOf(snapshot approvalSnapshot) approvalBasis {
	basis := approvalBasis{
		exists: snapshot.exists, resourceVersion: snapshot.resourceVersion,
		values: map[string]string{}, fence: snapshotFence(snapshot),
	}
	for _, key := range approvalConfigKeys {
		if value, ok := snapshot.data[key]; ok {
			basis.values[key] = value
		}
	}
	return basis
}

func snapshotFence(snapshot approvalSnapshot) string {
	return snapshot.data[approvalFenceKey]
}

func (b approvalBasis) matches(snapshot approvalSnapshot) bool {
	if b.exists != snapshot.exists {
		return false
	}
	if b.resourceVersion != "" && snapshot.resourceVersion != "" && b.resourceVersion != snapshot.resourceVersion {
		return false
	}
	if b.fence != snapshotFence(snapshot) {
		return false
	}
	for _, key := range approvalConfigKeys {
		want, wantOK := b.values[key]
		got, gotOK := snapshot.data[key]
		if wantOK != gotOK || want != got {
			return false
		}
	}
	return true
}

func approvalFenceExpired(token string, now time.Time) bool {
	index := strings.LastIndexByte(token, '@')
	if index < 0 {
		return true
	}
	stamp, err := strconv.ParseInt(token[index+1:], 10, 64)
	if err != nil {
		return true
	}
	return now.Sub(time.Unix(0, stamp)) > approvalFenceLease
}

// clearApprovalFence removes an abandoned fence when the stored value is still
// the one the caller observed.
func clearApprovalFence(ctx context.Context, client dynamic.Interface, namespace, token string) error {
	resource := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(namespace)
	for attempt := 0; attempt < 3; attempt++ {
		object, err := resource.Get(ctx, controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return errors.New("the run registration is missing while clearing the abandoned write fence")
		}
		if err != nil {
			return fmt.Errorf("read the run registration for the write fence: %w", err)
		}
		data, _, err := unstructured.NestedStringMap(object.Object, "data")
		if err != nil {
			return fmt.Errorf("decode the run registration data: %w", err)
		}
		if data[approvalFenceKey] != token {
			return errors.New("the approval write fence changed while clearing the abandoned lease")
		}
		delete(data, approvalFenceKey)
		if err := unstructured.SetNestedStringMap(object.Object, data, "data"); err != nil {
			return fmt.Errorf("encode the run registration data: %w", err)
		}
		if _, err := resource.Update(ctx, object, metav1.UpdateOptions{}); err == nil || !apierrors.IsConflict(err) {
			if err != nil {
				return fmt.Errorf("clear the abandoned write fence: %w", err)
			}
			return nil
		}
	}
	return errors.New("the run registration kept changing while clearing the abandoned write fence")
}

// ensureWriteFence takes the registration write fence before the round writes
// an authorization object. The compare-and-swap checks the round's ledger
// basis, so a revision accepted after this round was prepared makes the
// acquisition fail before any grant is written (KOSD-C-127).
func (r *approvalRound) ensureWriteFence(basis *approvalBasis) error {
	clock := controllerBackendClock(r.options)
	if r.fence != "" {
		snapshot, err := readApprovalSnapshot(r.ctx, r.client, r.options.Namespace)
		if err != nil {
			return err
		}
		if snapshotFence(snapshot) != r.fence {
			return errors.New("another approval round holds the authorization write fence")
		}
		if approvalFenceExpired(r.fence, clock()) {
			return errors.New("the authorization write fence expired before the round finished")
		}
		if !basis.matches(snapshot) {
			return fmt.Errorf("the run registration changed after this round was prepared")
		}
		return nil
	}
	token := fmt.Sprintf("%s@%d", r.revision, clock().UnixNano())
	next, err := persistApprovalData(r.ctx, r.client, r.options.Namespace, *basis,
		map[string]string{approvalFenceKey: token})
	if err != nil {
		return fmt.Errorf("acquire the authorization write fence: %w", err)
	}
	*basis = next
	r.fence = token
	return nil
}

// releaseWriteFence clears this round's fence after its last authorization
// write. Only the round's own token is removed, so a fence another round
// replaced is left alone.
func (r *approvalRound) releaseWriteFence() {
	if r.fence == "" {
		return
	}
	token := r.fence
	r.fence = ""
	resource := r.client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(r.options.Namespace)
	for attempt := 0; attempt < 3; attempt++ {
		object, err := resource.Get(r.ctx, controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
		if err != nil {
			return
		}
		data, _, err := unstructured.NestedStringMap(object.Object, "data")
		if err != nil || data[approvalFenceKey] != token {
			return
		}
		delete(data, approvalFenceKey)
		if err := unstructured.SetNestedStringMap(object.Object, data, "data"); err != nil {
			return
		}
		if _, err := resource.Update(r.ctx, object, metav1.UpdateOptions{}); err == nil || !apierrors.IsConflict(err) {
			return
		}
	}
}

// persistApprovalData updates the run registration only while it still carries
// the basis the round read. A missing registration is a failure: the round
// cannot persist the binding that must precede an authorization
// (KOSD-C-125, KOSD-C-127).
func persistApprovalData(ctx context.Context, client dynamic.Interface, namespace string, basis approvalBasis, updates map[string]string) (approvalBasis, error) {
	if len(updates) == 0 {
		return basis, nil
	}
	resource := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(namespace)
	object, err := resource.Get(ctx, controllerbackend.ControllerRuntimeConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return basis, fmt.Errorf("the run registration is missing; re-run the installation")
	}
	if err != nil {
		return basis, fmt.Errorf("read the run registration for update: %w", err)
	}
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	if err != nil {
		return basis, fmt.Errorf("decode the run registration data: %w", err)
	}
	current := approvalSnapshot{data: data, exists: true, resourceVersion: object.GetResourceVersion()}
	if !basis.matches(current) {
		return basis, fmt.Errorf("the run registration changed after this round was prepared")
	}
	if data == nil {
		data = map[string]string{}
	}
	for key, value := range updates {
		data[key] = value
	}
	if err := unstructured.SetNestedStringMap(object.Object, data, "data"); err != nil {
		return basis, fmt.Errorf("encode the run registration data: %w", err)
	}
	updated, err := resource.Update(ctx, object, metav1.UpdateOptions{})
	if err != nil {
		return basis, fmt.Errorf("update the run registration: %w", err)
	}
	if updated != nil && updated.GetResourceVersion() != "" {
		object = updated
	}
	next := approvalSnapshot{data: data, exists: true, resourceVersion: object.GetResourceVersion()}
	return approvalBasisOf(next), nil
}

// requireApprovalBasis re-reads the run registration and refuses a round whose
// basis is gone, so an older revision cannot reapply its grants after a newer
// one was accepted (KOSD-C-127).
func requireApprovalBasis(ctx context.Context, client dynamic.Interface, namespace string, basis approvalBasis) error {
	snapshot, err := readApprovalSnapshot(ctx, client, namespace)
	if err != nil {
		return err
	}
	if !basis.matches(snapshot) {
		return fmt.Errorf("the run registration changed after this round was prepared")
	}
	return nil
}

func prepareApprovalRound(ctx context.Context, client dynamic.Interface, options ControllerBackendOptions, snapshot approvalSnapshot) (*approvalRound, error) {
	install := options.Install
	if install == "" {
		install = options.Namespace
	}
	round := &approvalRound{
		ctx: ctx, client: client, options: options,
		install: install,
		now:     controllerBackendClock(options)(), snapshot: snapshot,
		states: map[string]string{}, eligible: map[string]bool{}, active: map[string]bool{},
		pending: map[string]bool{}, unverifiable: map[string]bool{}, blocked: map[string]bool{}, blockedComps: map[string]bool{},
		stoppedComps: map[string]bool{},
		grantKeys:    map[string]approval.Entry{}, missing: map[string]bool{},
		basePerm: map[string]permissionOutcome{}, entryPerm: map[string]permissionOutcome{},
		newBindings: map[string]approval.Binding{}, definitions: map[string]definitionEvidence{},
		namespaces: map[string]namespaceEvidence{}, saIdentity: map[string]serviceAccountIdentity{},
		entryPermNames: map[string]approval.Entry{},
	}
	input := options.SharedClassDeleteApprovals
	components, err := readApprovalComponents(ctx, client, options.Artifacts)
	if err != nil {
		return nil, err
	}
	round.components = components
	if snapshot.ledgerErr != nil {
		round.mode = "unverified"
		if input != nil {
			round.revision = input.Revision
			round.setEntries(input.Entries)
		}
		round.addCodeForEntries(approval.CodeUnverified)
		return round, nil
	}
	if !snapshot.hasLedgerData {
		if input == nil {
			round.mode = "noop"
			return round, nil
		}
		round.mode = "unverified"
		round.revision = input.Revision
		round.setEntries(input.Entries)
		round.addCodeForEntries(approval.CodeUnverified)
		return round, nil
	}
	ledger := cloneApprovalLedger(snapshot.ledger)
	round.ledger = ledger
	if input == nil {
		if ledger.LastAcceptedRevision == "0" {
			round.mode = "noop"
			round.revision = "0"
			round.evaluateEntries()
			return round, nil
		}
		round.mode = "expired"
		round.revision = ledger.LastAcceptedRevision
		round.setEntries(ledger.Entries)
		round.addCodeForEntries(approval.CodeExpired)
		return round, nil
	}
	round.revision = input.Revision
	round.setEntries(input.Entries)
	comparison, err := compareApprovalRevisions(input.Revision, ledger.LastAcceptedRevision)
	if err != nil {
		return nil, err
	}
	switch {
	case comparison == 0:
		if !approval.EntriesEqual(input.Entries, ledger.Entries) {
			round.mode = "unverified"
			round.addCodeForEntries(approval.CodeUnverified)
			return round, nil
		}
		for key, state := range ledger.States {
			round.states[key] = state
		}
		for _, entry := range round.entries {
			if _, ok := round.states[entry.CanonicalKey()]; !ok {
				round.mode = "unverified"
				round.addCodeForEntries(approval.CodeUnverified)
				return round, nil
			}
		}
		round.mode = "normal"
	case comparison < 0:
		round.mode = "expired"
		round.addCodeForEntries(approval.CodeExpired)
		return round, nil
	default:
		next, err := approval.NextRevision(ledger.LastAcceptedRevision)
		if err != nil || input.Revision != next {
			round.mode = "gap"
			return round, nil
		}
		newEntries := approval.CanonicalEntries(input.Entries)
		newKeys := map[string]bool{}
		for _, entry := range newEntries {
			newKeys[entry.CanonicalKey()] = true
		}
		newStates := map[string]string{}
		for key, state := range ledger.States {
			newStates[key] = state
		}
		for _, oldEntry := range ledger.Entries {
			key := oldEntry.CanonicalKey()
			if !newKeys[key] && newStates[key] != approval.StateRetired {
				newStates[key] = approval.StateRetired
			}
		}
		for _, entry := range newEntries {
			key := entry.CanonicalKey()
			if state, ok := ledger.States[key]; ok && state != approval.StateRetired {
				newStates[key] = state
			} else {
				newStates[key] = approval.StatePending
			}
		}
		// Retained entries keep their binding under the new approval revision;
		// removed or replaced entries keep the old binding so its revocation
		// can be confirmed and recorded (KOSD-C-127).
		var bindings []approval.Binding
		for _, binding := range ledger.Bindings {
			if newKeys[binding.Entry.CanonicalKey()] && newStates[binding.Entry.CanonicalKey()] != approval.StateRetired {
				binding.Revision = input.Revision
			}
			bindings = append(bindings, binding)
		}
		ledger.LastAcceptedRevision = input.Revision
		ledger.Entries = newEntries
		ledger.States = newStates
		ledger.Bindings = bindings
		round.states = newStates
		round.ledgerWrite = true
		round.newRevision = true
		round.mode = "normal"
	}
	round.evaluateEntries()
	return round, nil
}

func (r *approvalRound) setEntries(entries []approval.Entry) {
	r.entries = approval.CanonicalEntries(entries)
	if r.entries == nil {
		r.entries = []approval.Entry{}
	}
}

// evaluateEntries applies KOSD-C-126's fixed order to every entry, then decides
// which entries have the binding evidence needed to receive a delete grant.
// Semantic validity alone never grants: a missing, disabled or mismatched
// binding keeps the entry ungranted (KOSD-C-125, KOSD-C-127).
func (r *approvalRound) evaluateEntries() {
	scope := map[string]bool{}
	if r.options.Namespace != "" {
		scope[r.options.Namespace] = true
	}
	for _, namespace := range r.options.Applications {
		scope[namespace] = true
	}
	for _, entry := range r.entries {
		key := entry.CanonicalKey()
		state := r.states[key]
		component, exists := r.components[entry.Component]
		if !exists {
			if state == approval.StateActive {
				r.states[key] = approval.StateRetired
				r.addDiagnostic(approval.CodeExpired, entry, nil)
			}
			continue
		}
		if code := r.semanticCode(entry, component, scope); code != "" {
			r.addDiagnostic(code, entry, component)
			if state == approval.StateActive && code != approval.CodePermissionUnverified {
				r.states[key] = approval.StateRetired
			}
			continue
		}
		if state == approval.StateRetired {
			r.addDiagnostic(approval.CodeExpired, entry, component)
			continue
		}
		r.eligible[key] = true
		r.entryPermNames[key] = entry
	}
	r.classifyBindings()
	r.evaluateRequests()
	r.prepareGrants()
}

func (r *approvalRound) semanticCode(entry approval.Entry, component *approvalComponent, scope map[string]bool) string {
	if !component.readable {
		return approval.CodePermissionUnverified
	}
	if component.observedDigest != entry.PackageDigest {
		return approval.CodePackageMismatch
	}
	found, ok := findApprovalController(component.declaration, entry.Controller)
	if !ok {
		return approval.CodeControllerMismatch
	}
	foundClass, ok := findApprovalClass(component.declaration, entry.Group, entry.Resource)
	if !ok || component.declaration.APIGroup != entry.Group || !approvalControllerManages(found, foundClass) {
		return approval.CodeNotDeclared
	}
	if !component.active {
		return approval.CodeNotServed
	}
	served, known := r.definitionServed(foundClass)
	if !known {
		return approval.CodePermissionUnverified
	}
	if !served {
		return approval.CodeNotServed
	}
	if !foundClass.Namespaced || classIsExclusive(component.declaration, foundClass) {
		return approval.CodeClassDenied
	}
	if !approvalControllerRequestsDeleteFor(found, entry.Group, entry.Resource) {
		return approval.CodeNotDeclared
	}
	if !scope[entry.Namespace] {
		return approval.CodeNamespaceDenied
	}
	exists, known := r.namespaceExists(entry.Namespace)
	if !known {
		return approval.CodePermissionUnverified
	}
	if !exists {
		return approval.CodeNamespaceDenied
	}
	return ""
}

// existingApplications lists the declared application namespaces observed to
// exist. A rejected namespace loses its entry and diagnostic, but must not
// make this round render Roles or probe permissions in it (KOSD-C-126).
func (r *approvalRound) existingApplications() []string {
	existing := make([]string, 0, len(r.options.Applications))
	for _, namespace := range r.options.Applications {
		if namespace == "" {
			continue
		}
		exists, known := r.namespaceExists(namespace)
		if known && exists {
			existing = append(existing, namespace)
		}
	}
	return existing
}

// classifyBindings separates entries whose existing enablement is still bound
// from entries waiting for a first binding and from old bindings that must be
// revoked before anything is replaced (KOSD-C-127).
func (r *approvalRound) classifyBindings() {
	if r.ledger == nil {
		return
	}
	for _, entry := range r.entries {
		key := entry.CanonicalKey()
		if !r.eligible[key] {
			continue
		}
		component := r.components[entry.Component]
		state := r.states[key]
		matching := false
		unverifiable := false
		for _, binding := range r.ledger.Bindings {
			if binding.Entry != entry || !binding.Enabled {
				continue
			}
			identity := r.serviceAccountIdentity(binding.ServiceAccount)
			if !identity.known {
				unverifiable = true
				continue
			}
			if bindingMatchesEnablement(binding, entry, component, binding.ServiceAccount, identity.uid, r.ledger.LastAcceptedRevision) {
				matching = true
				break
			}
		}
		switch state {
		case approval.StateActive:
			if matching {
				r.active[key] = true
				continue
			}
			if unverifiable {
				r.unverifiable[key] = true
				r.addDiagnostic(approval.CodeUnverified, entry, component)
				continue
			}
			if hasApprovalBinding(r.ledger.Bindings, entry) {
				// The approval is bound to a different component instance,
				// package, controller, account or namespace. That enablement is
				// gone; it cannot return to pending without a new revision
				// (KOSD-C-127).
				r.states[key] = approval.StateRetired
				r.addDiagnostic(approval.CodeExpired, entry, component)
				continue
			}
			r.addDiagnostic(approval.CodeUnverified, entry, component)
		case approval.StatePending:
			if matching {
				r.pending[key] = true
				continue
			}
			if unverifiable {
				r.unverifiable[key] = true
				r.addDiagnostic(approval.CodeUnverified, entry, component)
				continue
			}
			if hasEnabledApprovalBinding(r.ledger.Bindings, entry) {
				r.states[key] = approval.StateRetired
				r.addDiagnostic(approval.CodeExpired, entry, component)
				continue
			}
			r.pending[key] = true
		}
	}
	// Old enabled bindings that no current active/pending entry still uses
	// must be revoked before a replacement is enabled.
	live := map[string]bool{}
	for key := range r.active {
		if binding, ok := r.bindingFor(key); ok {
			live[bindingIdentity(binding)] = true
		}
	}
	for key := range r.pending {
		if binding, ok := r.bindingFor(key); ok {
			live[bindingIdentity(binding)] = true
		}
	}
	r.retire = nil
	r.blockedComps = map[string]bool{}
	r.stoppedComps = map[string]bool{}
	for _, binding := range r.ledger.Bindings {
		if !binding.Enabled || live[bindingIdentity(binding)] {
			continue
		}
		// A transient evidence failure must not start revoking an enablement
		// that is still live; it stays unknown until the evidence is readable
		// (KOSD-C-111, KOSD-C-127).
		if r.unverifiable[binding.Entry.CanonicalKey()] {
			continue
		}
		r.retire = append(r.retire, binding)
		r.blockedComps[binding.Entry.Component] = true
		if !r.retireRetainsBackend(binding) {
			r.stoppedComps[binding.Entry.Component] = true
		}
	}
	for key, entry := range r.entryPermNames {
		if r.pending[key] && r.blockedComps[entry.Component] {
			r.blocked[key] = true
		}
	}
}

// prepareGrants builds the delete approvals this round may apply. Pending
// entries wait while an old binding of the same component is still being
// revoked; a first-match entry gets its binding recorded in the ledger before
// the round renders any authorization for it (KOSD-C-125, KOSD-C-127).
func (r *approvalRound) prepareGrants() {
	r.grants = nil
	r.grantKeys = map[string]approval.Entry{}
	if r.newBindings == nil {
		r.newBindings = map[string]approval.Binding{}
	}
	if r.mode != "normal" && r.mode != "noop" {
		return
	}
	for _, entry := range r.entries {
		key := entry.CanonicalKey()
		if !r.eligible[key] {
			continue
		}
		state := r.states[key]
		serviceAccount := ""
		switch state {
		case approval.StateActive:
			if !r.active[key] {
				continue
			}
			binding, ok := r.bindingFor(key)
			if !ok || binding.ServiceAccount == "" {
				r.addDiagnostic(approval.CodeUnverified, entry, r.components[entry.Component])
				continue
			}
			serviceAccount = binding.ServiceAccount
		case approval.StatePending:
			if !r.pending[key] || r.blocked[key] {
				continue
			}
			if binding, ok := r.bindingFor(key); ok && binding.ServiceAccount != "" {
				serviceAccount = binding.ServiceAccount
			} else {
				name, uid, ok := r.enablementAccountOrNew(entry)
				if !ok {
					r.addDiagnostic(approval.CodeUnverified, entry, r.components[entry.Component])
					continue
				}
				binding := r.bindingForEnablement(entry, name, uid)
				r.newBindings[key] = binding
				r.setBinding(binding)
				serviceAccount = name
			}
		default:
			continue
		}
		r.grantKeys[key] = entry
		r.grants = append(r.grants, ControllerApproval{
			Component: entry.Component, Digest: entry.PackageDigest, Controller: entry.Controller,
			ServiceAccount: serviceAccount,
			SharedClassDelete: []SharedClassDeleteApproval{{
				Group: entry.Group, Resource: entry.Resource, Namespaces: []string{entry.Namespace},
			}},
		})
	}
}

func (r *approvalRound) activeGrants() []ControllerApproval {
	var grants []ControllerApproval
	for _, entry := range r.entries {
		key := entry.CanonicalKey()
		if r.states[key] != approval.StateActive || !r.active[key] {
			continue
		}
		binding, ok := r.bindingFor(key)
		if !ok || binding.ServiceAccount == "" {
			continue
		}
		grants = append(grants, ControllerApproval{
			Component: entry.Component, Digest: entry.PackageDigest, Controller: entry.Controller,
			ServiceAccount: binding.ServiceAccount,
			SharedClassDelete: []SharedClassDeleteApproval{{
				Group: entry.Group, Resource: entry.Resource, Namespaces: []string{entry.Namespace},
			}},
		})
	}
	return grants
}

// enablementAccount reuses the dedicated ServiceAccount of an existing live
// enablement of the same component, package and controller, so additional
// scopes of one enablement share one account while a replacement gets a fresh
// account whose name no stale RoleBinding can reach (KOSD-C-107, KOSD-C-127).
func (r *approvalRound) enablementAccount(entry approval.Entry, component *approvalComponent) (string, string, bool) {
	if r.ledger == nil || component == nil {
		return "", "", false
	}
	for _, binding := range r.ledger.Bindings {
		if !binding.Enabled || binding.ServiceAccount == "" {
			continue
		}
		if binding.Entry.Component != entry.Component ||
			binding.ComponentUID != component.uid ||
			binding.PackageDigest != entry.PackageDigest ||
			binding.Controller != entry.Controller {
			continue
		}
		identity := r.serviceAccountIdentity(binding.ServiceAccount)
		if identity.known && identity.exists && identity.uid != "" && identity.uid == binding.ServiceAccountUID {
			return binding.ServiceAccount, identity.uid, true
		}
	}
	return "", "", false
}

func (r *approvalRound) enablementAccountOrNew(entry approval.Entry) (string, string, bool) {
	component := r.components[entry.Component]
	if name, uid, ok := r.enablementAccount(entry, component); ok {
		return name, uid, true
	}
	if r.fixedControllerAccountAvailable(entry) {
		name := entry.Component + "-controller"
		if uid, ok := r.createControllerServiceAccount(name); ok {
			return name, uid, true
		}
	}
	for attempt := 0; attempt < 8; attempt++ {
		name := controllerServiceAccountName(entry.Component)
		if !r.controllerAccountAvailable(name) {
			continue
		}
		if uid, ok := r.createControllerServiceAccount(name); ok {
			return name, uid, true
		}
	}
	return "", "", false
}

// fixedControllerAccountAvailable reports whether the legacy
// component-controller account may be used for an enablement. Any prior
// binding of the component, any existing account or any Role/RoleBinding still
// carrying that reusable name keeps a replacement on a fresh account name
// (KOSD-C-107, KOSD-C-127).
func (r *approvalRound) fixedControllerAccountAvailable(entry approval.Entry) bool {
	name := entry.Component + "-controller"
	if r.ledger != nil {
		for _, binding := range r.ledger.Bindings {
			if binding.Entry.Component == entry.Component || binding.ServiceAccount == name {
				return false
			}
		}
	}
	return r.controllerAccountAvailable(name)
}

// controllerAccountAvailable reports whether a fresh enablement may use name.
// RBAC binds a ServiceAccount subject by name, so an account recreated under
// the same name would inherit every still-present RoleBinding. A name any
// ledger binding, live account, Role or RoleBinding answers to is therefore
// never reused (KOSD-C-125, KOSD-C-127).
func (r *approvalRound) controllerAccountAvailable(name string) bool {
	if r.ledger != nil {
		for _, binding := range r.ledger.Bindings {
			if binding.ServiceAccount == name {
				return false
			}
		}
	}
	identity := r.serviceAccountIdentity(name)
	if !identity.known || identity.exists {
		return false
	}
	namespaces := append([]string{r.options.Namespace}, r.options.Applications...)
	if r.ledger != nil {
		for _, binding := range r.ledger.Bindings {
			if binding.Entry.Namespace != "" {
				namespaces = append(namespaces, binding.Entry.Namespace)
			}
		}
	}
	seen := map[string]bool{}
	for _, namespace := range namespaces {
		if namespace == "" || seen[namespace] {
			continue
		}
		seen[namespace] = true
		for _, gvr := range []schema.GroupVersionResource{
			{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"},
			{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"},
		} {
			_, err := r.client.Resource(gvr).Namespace(namespace).Get(r.ctx, name, metav1.GetOptions{})
			if err == nil || !apierrors.IsNotFound(err) {
				return false
			}
		}
	}
	return true
}

func controllerServiceAccountName(component string) string {
	suffix := "-" + randomLowerHex(6)
	base := component + "-controller"
	if len(base)+len(suffix) > 63 {
		base = strings.TrimRight(base[:63-len(suffix)], "-.")
	}
	return base + suffix
}

func randomLowerHex(count int) string {
	buffer := make([]byte, count)
	if _, err := crand.Read(buffer); err != nil {
		return fmt.Sprintf("%012x", time.Now().UnixNano())[:2*count]
	}
	return hex.EncodeToString(buffer)
}

func (r *approvalRound) bindingForEnablement(entry approval.Entry, serviceAccount, serviceAccountUID string) approval.Binding {
	component := r.components[entry.Component]
	binding := approval.Binding{
		Entry: entry, Revision: r.ledger.LastAcceptedRevision,
		PackageDigest: entry.PackageDigest, Controller: entry.Controller,
		ServiceAccount: serviceAccount, ServiceAccountUID: serviceAccountUID,
		Namespace: entry.Namespace, Enabled: true,
	}
	if component != nil {
		binding.ComponentUID = component.uid
	}
	return binding
}

func (r *approvalRound) bindingFor(key string) (approval.Binding, bool) {
	for _, binding := range r.ledger.Bindings {
		if binding.Entry.CanonicalKey() == key && binding.Enabled {
			return binding, true
		}
	}
	return approval.Binding{}, false
}

// evaluateRequests records the requested shared classes that have no effective
// approval. A request with no entry at all also carries the C-126
// SharedDeleteApprovalMissing diagnostic, including when the ledger is the
// initial empty revision (KOSD-C-126).
func (r *approvalRound) evaluateRequests() {
	if r.mode != "normal" && r.mode != "noop" {
		return
	}
	for _, component := range r.components {
		if !component.active || !component.readable {
			continue
		}
		for _, controller := range component.declaration.Contributions.Controllers {
			if controller.Runtime == nil {
				continue
			}
			for _, request := range controller.Runtime.SharedClassDelete {
				class, ok := findApprovalClass(component.declaration, request.Group, request.Resource)
				if !ok || !class.Namespaced || classIsExclusive(component.declaration, class) {
					continue
				}
				served, known := r.definitionServed(class)
				if !known || !served {
					continue
				}
				anyEntry := false
				anyValid := false
				for _, entry := range r.entries {
					if entry.Component != component.name || entry.Controller != controller.ID ||
						entry.Group != request.Group || entry.Resource != request.Resource {
						continue
					}
					anyEntry = true
					key := entry.CanonicalKey()
					if r.eligible[key] && r.states[key] != approval.StateRetired {
						anyValid = true
					}
				}
				key := requestKey(component.name, controller.ID, request.Group, request.Resource)
				if !anyValid {
					r.missing[key] = true
				}
				if !anyEntry {
					r.diags = append(r.diags, approval.Diagnostic{
						Revision: r.revision, Code: approval.CodeMissing,
						Component: component.name, ComponentUID: component.uid,
						RequestedPackageDigest: component.observedDigest,
						ObservedPackageDigest:  component.observedDigest,
						Controller:             controller.ID, Group: request.Group, Resource: request.Resource,
						Verb: "delete", ServiceAccount: r.observedServiceAccount(component),
						ObservedAt: r.now.UTC().Format(time.RFC3339),
					})
				}
			}
		}
	}
}

func (r *approvalRound) addCodeForEntries(code string) {
	if len(r.entries) == 0 {
		r.diags = append(r.diags, approval.Diagnostic{
			Revision: r.revision, Code: code, Verb: "delete",
			ObservedAt: r.now.UTC().Format(time.RFC3339),
		})
		return
	}
	for _, entry := range r.entries {
		r.addDiagnostic(code, entry, r.components[entry.Component])
	}
}

func (r *approvalRound) addDiagnostic(code string, entry approval.Entry, component *approvalComponent) {
	diagnostic := approval.Diagnostic{
		Revision: r.revision, Code: code,
		Component: entry.Component, RequestedPackageDigest: entry.PackageDigest,
		Controller: entry.Controller, Group: entry.Group, Resource: entry.Resource,
		Namespace: entry.Namespace, Verb: "delete",
		ServiceAccount: r.observedServiceAccount(component),
		ObservedAt:     r.now.UTC().Format(time.RFC3339),
	}
	if component != nil {
		diagnostic.ComponentUID = component.uid
		diagnostic.ObservedPackageDigest = component.observedDigest
	}
	r.diags = append(r.diags, diagnostic)
}

func (r *approvalRound) observedServiceAccount(component *approvalComponent) string {
	if component == nil || !component.active || !component.readable || r.ledger == nil {
		return ""
	}
	for _, binding := range r.ledger.Bindings {
		if !binding.Enabled || binding.ServiceAccount == "" || binding.Entry.Component != component.name {
			continue
		}
		identity := r.serviceAccountIdentity(binding.ServiceAccount)
		if identity.known && identity.exists && identity.uid != "" && identity.uid == binding.ServiceAccountUID {
			return binding.ServiceAccount
		}
	}
	return component.name + "-controller"
}

func (r *approvalRound) definitionServed(class ObjectClass) (bool, bool) {
	key := strings.Join([]string{class.Group, class.Resource, class.Kind, fmt.Sprint(class.Namespaced), strings.Join(class.Versions, ",")}, "\x00")
	if evidence, ok := r.definitions[key]; ok {
		return evidence.served, evidence.known
	}
	evidence := definitionEvidence{}
	definition, err := definitionsResourceClient(r.client).Get(
		r.ctx, class.Resource+"."+class.Group, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		evidence = definitionEvidence{served: false, known: true}
	case err != nil:
		evidence = definitionEvidence{known: false}
	default:
		evidence = definitionEvidence{served: definitionServes(definition, class), known: true}
	}
	r.definitions[key] = evidence
	return evidence.served, evidence.known
}

func (r *approvalRound) namespaceExists(name string) (bool, bool) {
	if evidence, ok := r.namespaces[name]; ok {
		return evidence.exists, evidence.known
	}
	exists, known := probeNamespaceExists(r.ctx, r.client, name)
	evidence := namespaceEvidence{exists: exists, known: known}
	r.namespaces[name] = evidence
	return evidence.exists, evidence.known
}

// probeNamespaceExists observes whether a namespace exists without a
// namespaces read grant (KOSD-C-115). A dry-run Role create is admitted only
// when the namespace exists, stays inside the identity's declared role grant
// and persists nothing. known is false when the API server cannot answer.
func probeNamespaceExists(ctx context.Context, client dynamic.Interface, name string) (bool, bool) {
	probe := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "Role",
		"metadata":   map[string]any{"name": sharedDeleteNamespaceProbeRole, "namespace": name},
	}}
	_, err := client.Resource(schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles",
	}).Namespace(name).Create(ctx, probe, metav1.CreateOptions{
		DryRun: []string{metav1.DryRunAll}, FieldManager: InstallerServiceAccount,
	})
	switch {
	case err == nil, apierrors.IsAlreadyExists(err):
		return true, true
	case apierrors.IsNotFound(err):
		return false, true
	default:
		return false, false
	}
}

// serviceAccountIdentity reads the live dedicated account so a binding can be
// matched against the exact account instance rather than a reusable name
// (KOSD-C-125, KOSD-C-127).
func (r *approvalRound) serviceAccountIdentity(name string) serviceAccountIdentity {
	if identity, ok := r.saIdentity[name]; ok {
		return identity
	}
	identity := serviceAccountIdentity{}
	object, err := r.client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}).
		Namespace(r.options.Namespace).Get(r.ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		identity = serviceAccountIdentity{exists: false, known: true}
	case err != nil:
		identity = serviceAccountIdentity{known: false}
	default:
		identity = serviceAccountIdentity{uid: string(object.GetUID()), exists: true, known: object.GetUID() != ""}
	}
	r.saIdentity[name] = identity
	return identity
}

// createControllerServiceAccount creates the dedicated account before its
// binding is recorded, so the persisted binding names the exact UID the
// delete grant is bound to (KOSD-C-125, KOSD-C-127). It never adopts an
// existing account: a reusable name could still carry an old RoleBinding.
func (r *approvalRound) createControllerServiceAccount(name string) (string, bool) {
	resource := r.client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}).
		Namespace(r.options.Namespace)
	_, err := resource.Get(r.ctx, name, metav1.GetOptions{})
	if err == nil {
		r.saIdentity[name] = serviceAccountIdentity{exists: true, known: false}
		return "", false
	}
	if !apierrors.IsNotFound(err) {
		r.saIdentity[name] = serviceAccountIdentity{known: false}
		return "", false
	}
	desired := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ServiceAccount",
		"metadata": map[string]any{
			"name": name, "namespace": r.options.Namespace,
			"labels": map[string]any{
				markers.ManagedBy:                        write.ManagedByValue,
				controllerbackend.ControllerBackendLabel: "true",
				controllerbackend.InstallLabel:           r.install,
			},
		},
	}}
	created, createErr := resource.Create(r.ctx, desired, metav1.CreateOptions{FieldManager: InstallerServiceAccount})
	if createErr != nil || created == nil || created.GetUID() == "" {
		r.saIdentity[name] = serviceAccountIdentity{known: false}
		return "", false
	}
	uid := string(created.GetUID())
	r.saIdentity[name] = serviceAccountIdentity{uid: uid, exists: true, known: true}
	return uid, true
}

func (r *approvalRound) recordBase(backend controllerbackend.Backend, verified, unverifiable bool, problem string) {
	r.basePerm[backendKey(backend.Component, backend.Controller)] = permissionOutcome{
		verified: verified, unverifiable: unverifiable, problem: problem,
	}
}

func (r *approvalRound) recordEntry(entry approval.Entry, verified, unverifiable bool, problem string) {
	r.entryPerm[entry.CanonicalKey()] = permissionOutcome{
		verified: verified, unverifiable: unverifiable, problem: problem,
	}
}

// confirmRevocations records that every old binding was revoked after the
// caller observed the old account's delete denial and the old instance gone.
func (r *approvalRound) confirmRevocations() {
	for index := range r.ledger.Bindings {
		if !r.ledger.Bindings[index].Enabled {
			continue
		}
		for _, retired := range r.retire {
			if bindingIdentity(r.ledger.Bindings[index]) == bindingIdentity(retired) {
				r.ledger.Bindings[index].Enabled = false
			}
		}
	}
	r.retire = nil
	r.blocked = map[string]bool{}
	r.blockedComps = map[string]bool{}
	r.prepareGrants()
}

// blockReplacements keeps pending entries from being enabled while an old
// binding of their component has not been confirmed revoked.
func (r *approvalRound) blockReplacements() {
	for key, entry := range r.entryPermNames {
		if r.pending[key] && (r.blockedComps[entry.Component] || r.blocked[key]) {
			r.blocked[key] = true
		}
	}
	r.prepareGrants()
}

func (r *approvalRound) finalize() (string, error) {
	if r.mode == "gap" {
		for _, component := range r.components {
			if !component.active || !component.readable {
				continue
			}
			for _, controller := range component.declaration.Contributions.Controllers {
				if controller.Runtime == nil {
					continue
				}
				for _, request := range controller.Runtime.SharedClassDelete {
					r.diags = append(r.diags, approval.Diagnostic{
						Revision: r.revision, Code: approval.CodeRevisionGap,
						Component: component.name, ComponentUID: component.uid,
						RequestedPackageDigest: component.observedDigest,
						ObservedPackageDigest:  component.observedDigest,
						Controller:             controller.ID, Group: request.Group, Resource: request.Resource,
						Verb: "delete", ServiceAccount: r.observedServiceAccount(component),
						ObservedAt: r.now.UTC().Format(time.RFC3339),
					})
				}
			}
		}
		if len(r.diags) == 0 {
			r.diags = append(r.diags, approval.Diagnostic{
				Revision: r.revision, Code: approval.CodeRevisionGap, Verb: "delete",
				ObservedAt: r.now.UTC().Format(time.RFC3339),
			})
		}
	}
	if (r.mode == "normal" || r.mode == "noop") && r.ledger != nil {
		for _, entry := range r.entries {
			key := entry.CanonicalKey()
			if !r.eligible[key] {
				continue
			}
			component := r.components[entry.Component]
			outcome, seen := r.entryPerm[key]
			if seen {
				switch {
				case outcome.verified:
					r.states[key] = approval.StateActive
				case outcome.unverifiable:
					r.addDiagnostic(approval.CodePermissionUnverified, entry, component)
				default:
					r.addDiagnostic(approval.CodePermissionDenied, entry, component)
				}
			}
		}
		r.ledger.States = r.states
		r.ledger.Entries = approval.CanonicalEntries(r.entries)
		sortApprovalBindings(r.ledger.Bindings)
	}
	r.diags = r.mergedDiagnostics(r.diags)
	return approval.DiagnosticsJSON(r.diags), nil
}

func (r *approvalRound) setBinding(binding approval.Binding) {
	for index := range r.ledger.Bindings {
		if r.ledger.Bindings[index].Entry.CanonicalKey() == binding.Entry.CanonicalKey() {
			r.ledger.Bindings[index] = binding
			return
		}
	}
	r.ledger.Bindings = append(r.ledger.Bindings, binding)
}

// markStopConfirmed records the observed workload termination before its
// Deployment object is removed, so a later round can still tell the confirmed
// stop from an object that merely disappeared (KOSD-C-111, KOSD-C-127).
func (r *approvalRound) markStopConfirmed(binding approval.Binding) {
	if r.ledger == nil {
		return
	}
	identity := bindingIdentity(binding)
	for index := range r.ledger.Bindings {
		if bindingIdentity(r.ledger.Bindings[index]) == identity {
			r.ledger.Bindings[index].StopConfirmed = true
		}
	}
	for index := range r.retire {
		if bindingIdentity(r.retire[index]) == identity {
			r.retire[index].StopConfirmed = true
		}
	}
}

func (r *approvalRound) backendProblem(backend controllerbackend.Backend) (bool, bool, string) {
	if r.mode == "gap" {
		return false, false, approval.CodeRevisionGap
	}
	if r.mode == "expired" {
		return false, false, approval.CodeExpired
	}
	if r.mode == "unverified" {
		return false, true, approval.CodeUnverified
	}
	base := r.basePerm[backendKey(backend.Component, backend.Controller)]
	confirmed := ""
	unknown := ""
	for _, diagnostic := range r.diags {
		if diagnostic.Component != backend.Component || diagnostic.Controller != backend.Controller {
			continue
		}
		// Missing binding or ledger evidence is not a confirmed denial; it
		// keeps the backend Unknown with its own code (KOSD-C-126).
		if diagnostic.Code == approval.CodePermissionUnverified || diagnostic.Code == approval.CodeUnverified {
			if unknown == "" {
				unknown = diagnostic.Code
			}
			continue
		}
		if confirmed == "" {
			confirmed = diagnostic.Code
		}
	}
	for key := range r.missing {
		if strings.HasPrefix(key, backendKey(backend.Component, backend.Controller)+"\x00") {
			if confirmed == "" {
				confirmed = approval.CodeMissing
			}
		}
	}
	if confirmed != "" {
		return false, false, confirmed
	}
	if base.problem != "" && !base.unverifiable {
		return false, false, base.problem
	}
	if unknown != "" {
		return false, true, unknown
	}
	if base.unverifiable {
		// A base permission the API server could not answer is unknown
		// readiness, never a shared-delete diagnostic (KOSD-C-126).
		return false, true, ""
	}
	return base.verified, false, ""
}

func (r *approvalRound) ledgerData() map[string]string {
	if r.ledger == nil {
		return nil
	}
	sortApprovalBindings(r.ledger.Bindings)
	data, err := approval.LedgerData(*r.ledger)
	if err != nil {
		return nil
	}
	return data
}

func (r *approvalRound) configData() map[string]string {
	data := map[string]string{}
	for _, key := range approvalConfigKeys {
		if value, ok := r.snapshot.data[key]; ok {
			data[key] = value
		}
	}
	if r.ledger != nil {
		if ledgerData, err := approval.LedgerData(*r.ledger); err == nil {
			for key, value := range ledgerData {
				data[key] = value
			}
		}
	}
	data[approval.DiagnosticsKey] = approval.DiagnosticsJSON(r.diags)
	if r.fence != "" {
		data[approvalFenceKey] = r.fence
	}
	return data
}

// approvalConfigData reports the approval fields a blocked round persists with
// its diagnostics. The ledger bindings stay as they are until revocation is
// confirmed.
func (r *approvalRound) approvalConfigData() map[string]string {
	data := r.configData()
	if r.ledger != nil {
		if ledgerData, err := approval.LedgerData(*r.ledger); err == nil {
			for key, value := range ledgerData {
				data[key] = value
			}
		}
	}
	return data
}

func readApprovalComponents(ctx context.Context, client dynamic.Interface, artifacts ArtifactSource) (map[string]*approvalComponent, error) {
	plural, known := api.ResourceName("SystemComponent")
	if !known {
		return nil, fmt.Errorf("no resource name for SystemComponent")
	}
	list, err := client.Resource(schema.GroupVersionResource{
		Group: api.Group, Version: v1beta1.GroupVersion.Version, Resource: plural,
	}).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list system components: %w", err)
	}
	components := map[string]*approvalComponent{}
	for index := range list.Items {
		object := &list.Items[index]
		attribution, err := markers.AttributionOf(object.GetLabels())
		if err != nil || attribution != markers.AttributionManaged {
			continue
		}
		requested, _, _ := unstructured.NestedString(object.Object, "spec", "package", "digest")
		phase, _, _ := unstructured.NestedString(object.Object, "status", "phase")
		declaration, digest, readable := verifiedDeclaration(ctx, object, artifacts)
		component := &approvalComponent{
			name: object.GetName(), uid: string(object.GetUID()),
			requestedDigest: requested, observedDigest: digest, readable: readable,
			active:      object.GetDeletionTimestamp() == nil && phaseContributing(phase),
			declaration: declaration,
		}
		if !readable {
			component.observedDigest = ""
		}
		components[component.name] = component
	}
	return components, nil
}

func cloneApprovalLedger(ledger *approval.Ledger) *approval.Ledger {
	if ledger == nil {
		return nil
	}
	clone := &approval.Ledger{
		LastAcceptedRevision: ledger.LastAcceptedRevision,
		Entries:              append([]approval.Entry(nil), ledger.Entries...),
		States:               map[string]string{},
		Bindings:             append([]approval.Binding(nil), ledger.Bindings...),
	}
	for key, state := range ledger.States {
		clone.States[key] = state
	}
	return clone
}

func compareApprovalRevisions(left, right string) (int, error) {
	leftValue, ok := parseUint64Revision(left)
	if !ok {
		return 0, fmt.Errorf("invalid approval revision %q", left)
	}
	rightValue, ok := parseUint64Revision(right)
	if !ok {
		return 0, fmt.Errorf("invalid approval revision %q", right)
	}
	switch {
	case leftValue < rightValue:
		return -1, nil
	case leftValue > rightValue:
		return 1, nil
	default:
		return 0, nil
	}
}

func parseUint64Revision(value string) (uint64, bool) {
	if value == "" {
		return 0, false
	}
	var result uint64
	for _, r := range value {
		if r < '0' || r > '9' {
			return 0, false
		}
		if result > (1<<63-1)/10 {
			return 0, false
		}
		result = result*10 + uint64(r-'0')
		if result > 1<<63-1 {
			return 0, false
		}
	}
	return result, true
}

func findApprovalController(declaration Loaded, id string) (Controller, bool) {
	for _, controller := range declaration.Contributions.Controllers {
		if controller.ID == id {
			return controller, true
		}
	}
	return Controller{}, false
}

func findApprovalClass(declaration Loaded, group, resource string) (ObjectClass, bool) {
	for _, class := range declaration.Contributions.ObjectClasses {
		if class.Group == group && class.Resource == resource {
			return class, true
		}
	}
	return ObjectClass{}, false
}

func approvalControllerManages(controller Controller, class ObjectClass) bool {
	for _, managed := range controller.Manages {
		if managed.Schema() == class.GroupKind().Schema() {
			return true
		}
	}
	return false
}

func approvalControllerRequestsDelete(controller Controller, class ObjectClass) bool {
	if controller.Runtime == nil {
		return false
	}
	for _, request := range controller.Runtime.SharedClassDelete {
		if request.Group == class.Group && request.Resource == class.Resource {
			return true
		}
	}
	return false
}

func approvalControllerRequestsDeleteFor(controller Controller, group, resource string) bool {
	if controller.Runtime == nil {
		return false
	}
	for _, request := range controller.Runtime.SharedClassDelete {
		if request.Group == group && request.Resource == resource {
			return true
		}
	}
	return false
}

func requestKey(component, controller, group, resource string) string {
	return component + "\x00" + controller + "\x00" + group + "\x00" + resource
}

func backendKey(component, controller string) string {
	return component + "\x00" + controller
}

func matchingApprovalBackend(backends []controllerbackend.Backend, entry approval.Entry) (controllerbackend.Backend, bool) {
	for _, backend := range backends {
		if backend.Component != entry.Component || backend.Controller != entry.Controller {
			continue
		}
		for _, class := range backend.Manages {
			if class.Group != entry.Group || class.Resource != entry.Resource {
				continue
			}
			for _, namespace := range class.DeleteNamespaces {
				if namespace == entry.Namespace {
					return backend, true
				}
			}
		}
	}
	return controllerbackend.Backend{}, false
}

func backendHasDeleteGrant(backend controllerbackend.Backend) bool {
	for _, class := range backend.Manages {
		if class.Namespaced && len(class.DeleteNamespaces) > 0 {
			return true
		}
	}
	return false
}

func bindingMatchesEnablement(binding approval.Binding, entry approval.Entry, component *approvalComponent, serviceAccount, serviceAccountUID, revision string) bool {
	if component == nil || !binding.Enabled || binding.Entry != entry {
		return false
	}
	return binding.Revision == revision &&
		binding.ComponentUID == component.uid &&
		binding.PackageDigest == entry.PackageDigest &&
		binding.Controller == entry.Controller &&
		binding.ServiceAccount == serviceAccount &&
		binding.ServiceAccountUID != "" && binding.ServiceAccountUID == serviceAccountUID &&
		binding.Namespace == entry.Namespace
}

func hasApprovalBinding(bindings []approval.Binding, entry approval.Entry) bool {
	for _, binding := range bindings {
		if binding.Entry == entry {
			return true
		}
	}
	return false
}

func hasEnabledApprovalBinding(bindings []approval.Binding, entry approval.Entry) bool {
	for _, binding := range bindings {
		if binding.Entry == entry && binding.Enabled {
			return true
		}
	}
	return false
}

func bindingIdentity(binding approval.Binding) string {
	return binding.Entry.CanonicalKey() + "\x00" + binding.ServiceAccount + "\x00" + binding.ServiceAccountUID +
		"\x00" + binding.ComponentUID + "\x00" + binding.Revision
}

func sortApprovalBindings(bindings []approval.Binding) {
	sort.SliceStable(bindings, func(left, right int) bool {
		if bindings[left].Entry != bindings[right].Entry {
			return approval.EntryLess(bindings[left].Entry, bindings[right].Entry)
		}
		return bindings[left].ServiceAccount < bindings[right].ServiceAccount
	})
}

func uniqueSortedDiagnostics(diagnostics []approval.Diagnostic) []approval.Diagnostic {
	seen := map[approval.Diagnostic]bool{}
	unique := make([]approval.Diagnostic, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		if seen[diagnostic] {
			continue
		}
		seen[diagnostic] = true
		unique = append(unique, diagnostic)
	}
	approval.SortDiagnostics(unique)
	return unique
}

// mergedDiagnostics keeps the rejections C-126 requires to survive a round:
// diagnostics for entries that recovered or were re-evaluated are replaced,
// while rejections with no current backend remain until a new revision is
// accepted or the entry becomes effective (KOSD-C-126).
func (r *approvalRound) mergedDiagnostics(current []approval.Diagnostic) []approval.Diagnostic {
	if r.newRevision {
		return uniqueSortedDiagnostics(current)
	}
	raw, ok := r.snapshot.data[approval.DiagnosticsKey]
	if !ok || raw == "" || raw == "[]" {
		return uniqueSortedDiagnostics(current)
	}
	var previous []approval.Diagnostic
	if err := json.Unmarshal([]byte(raw), &previous); err != nil {
		return uniqueSortedDiagnostics(current)
	}
	currentIdentities := map[string]bool{}
	for _, diagnostic := range current {
		currentIdentities[diagnosticIdentity(diagnostic)] = true
	}
	merged := append([]approval.Diagnostic{}, current...)
	for _, diagnostic := range previous {
		if currentIdentities[diagnosticIdentity(diagnostic)] {
			continue
		}
		if r.diagnosticRecovered(diagnostic) {
			continue
		}
		if diagnostic.Revision == r.revision {
			if component := r.components[diagnostic.Component]; component != nil && component.active && component.readable {
				continue
			}
		}
		merged = append(merged, diagnostic)
	}
	return uniqueSortedDiagnostics(merged)
}

func diagnosticIdentity(diagnostic approval.Diagnostic) string {
	return strings.Join([]string{
		diagnostic.Revision, diagnostic.Component, diagnostic.Controller,
		diagnostic.Group, diagnostic.Resource, diagnostic.Namespace,
	}, "\x00")
}

func (r *approvalRound) diagnosticRecovered(diagnostic approval.Diagnostic) bool {
	if diagnostic.Namespace != "" {
		entry := approval.Entry{
			Component: diagnostic.Component, PackageDigest: diagnostic.RequestedPackageDigest,
			Controller: diagnostic.Controller, Group: diagnostic.Group,
			Resource: diagnostic.Resource, Namespace: diagnostic.Namespace,
		}
		if approval.ValidateEntryFields(entry) == nil && r.eligible[entry.CanonicalKey()] {
			return true
		}
	}
	for key := range r.eligible {
		for _, entry := range r.entries {
			if entry.CanonicalKey() != key {
				continue
			}
			if entry.Component == diagnostic.Component && entry.Controller == diagnostic.Controller &&
				entry.Group == diagnostic.Group && entry.Resource == diagnostic.Resource &&
				(diagnostic.Namespace == "" || entry.Namespace == diagnostic.Namespace) {
				return true
			}
		}
	}
	return false
}

func sortedApprovalEntries(entries []approval.Entry) []approval.Entry {
	sort.Slice(entries, func(left, right int) bool { return approval.EntryLess(entries[left], entries[right]) })
	return entries
}
