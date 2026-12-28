package legacyremoval

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// ApplicationSelection is the optional application context of a selection
// read (KOSD-C-133).
type ApplicationSelection struct {
	UID             string
	ResourceVersion string
}

// Config assembles one trusted-entry service (KOSD-C-104).
type Config struct {
	Store    *Store
	Sessions Sessions
	Catalog  Catalog
	Gate     Gate
	Executor Executor
	Origin   ConsoleOrigin
	Now      func() time.Time
	Log      *slog.Logger
	// Dispatch starts deletion for one accepted request ID. Nil runs it in a
	// background goroutine through ExecuteAccepted.
	Dispatch func(ctx context.Context, sessionHash, requestID string)
}

// Service is the trust-entry admission, credential and result seam of
// KOSD-C-104, KOSD-C-128 and KOSD-C-132 to KOSD-C-139.
type Service struct {
	store    *Store
	sessions Sessions
	catalog  Catalog
	gate     Gate
	executor Executor
	origin   ConsoleOrigin
	now      func() time.Time
	log      *slog.Logger
	dispatch func(ctx context.Context, sessionHash, requestID string)

	mu sync.Mutex
}

// NewService builds a trusted-entry service.
func NewService(config Config) *Service {
	now := config.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		store:    config.Store,
		sessions: config.Sessions,
		catalog:  config.Catalog,
		gate:     config.Gate,
		executor: config.Executor,
		origin:   config.Origin,
		now:      now,
		log:      config.Log,
		dispatch: config.Dispatch,
	}
}

// Origin returns the configured console HTTPS origin (KOSD-C-137).
func (s *Service) Origin() ConsoleOrigin { return s.origin }

// AuthenticateCookie resolves the original console session cookie through
// the control-plane session authority (KOSD-C-136).
func (s *Service) AuthenticateCookie(ctx context.Context, value string) (identity.Session, *apiFailure) {
	if s.sessions == nil {
		return identity.Session{}, unauthenticated()
	}
	session, err := s.sessions.AuthenticateCookie(ctx, value)
	if err != nil {
		if errors.Is(err, identity.ErrUnauthenticated) || errors.Is(err, identity.ErrNotFound) {
			return identity.Session{}, unauthenticated()
		}
		return identity.Session{}, authorizationUnavailable(StageAuthenticate)
	}
	return session, nil
}

func (s *Service) clock() time.Time { return s.now().UTC() }

// Select reads the anonymous eligible legacy entries and issues one opaque
// token per eligible entry (KOSD-C-104, KOSD-C-133, KOSD-C-134).
func (s *Service) Select(ctx context.Context, session identity.Session, app *ApplicationSelection) ([]string, *apiFailure) {
	install, failure := s.installation(ctx, StageSelect)
	if failure != nil {
		return nil, failure
	}
	var (
		targets     []string
		selectedApp *Application
	)
	if app != nil {
		info, found, err := s.catalog.FindApplication(ctx, identitySession(session), app.UID)
		if err != nil {
			return nil, sourceUnavailable(StageSelect)
		}
		if !found || !info.Visible || info.UID != app.UID || info.ResourceVersion != app.ResourceVersion {
			return nil, forbidden(StageSelect)
		}
		if !containsString(install.ApprovedDeleteNamespaces, info.Namespace) {
			return nil, forbidden(StageSelect)
		}
		if !containsString(install.ReadableNamespaces, info.Namespace) {
			return nil, sourceUnavailable(StageSelect)
		}
		targets = []string{info.Namespace}
		selectedApp = &info
	} else {
		targets = sortedUnique(install.ApprovedDeleteNamespaces)
	}
	if len(targets) == 0 {
		return []string{}, nil
	}
	verdicts := make([]GateVerdict, 0, len(targets))
	verdictNamespaces := make([]string, 0, len(targets))
	pending := false
	unavailable := false
	for _, namespace := range targets {
		// An approved namespace outside the readable range counts as
		// unavailable without shielding the pending verdict of another
		// approved namespace (KOSD-C-128 mixed-range order).
		if !containsString(install.ReadableNamespaces, namespace) {
			unavailable = true
			continue
		}
		verdict, err := s.gateFor(ctx, namespace)
		if err != nil {
			unavailable = true
			continue
		}
		switch verdict.State {
		case GatePending:
			pending = true
		case GatePassed:
			if verdict.Open == nil {
				unavailable = true
				continue
			}
			verdicts = append(verdicts, verdict)
			verdictNamespaces = append(verdictNamespaces, namespace)
		default:
			unavailable = true
		}
	}
	if pending {
		for _, verdict := range verdicts {
			if verdict.Release != nil {
				verdict.Release()
			}
		}
		return nil, cutoverPending(StageSelect)
	}
	if unavailable {
		for _, verdict := range verdicts {
			if verdict.Release != nil {
				verdict.Release()
			}
		}
		return nil, sourceUnavailable(StageSelect)
	}
	entries, err := s.catalog.ListDesktopEntries(ctx, targets)
	if err != nil {
		for _, verdict := range verdicts {
			if verdict.Release != nil {
				verdict.Release()
			}
		}
		return nil, sourceUnavailable(StageSelect)
	}
	targetSet := map[string]bool{}
	for _, namespace := range targets {
		targetSet[namespace] = true
	}
	permitted := s.selectionPermitted(ctx, session)
	eligible := make([]DesktopEntry, 0)
	for _, entry := range entries {
		if entry.UID == "" || entry.Name == "" || entry.Namespace == "" || !targetSet[entry.Namespace] {
			continue
		}
		if isPlaceholder(entry) {
			continue
		}
		if selectedApp != nil && !applicationRefMatches(entry.ApplicationRef, selectedApp) {
			continue
		}
		if entry.CleanupState != CleanupStateLegacyUnverifiable {
			continue
		}
		if !permitted || entry.Owner == "" || entry.Owner != session.Username {
			continue
		}
		verified, evidenceUnavailable := s.ownershipVerified(ctx, identitySession(session), entry)
		if evidenceUnavailable || !verified {
			continue
		}
		eligible = append(eligible, entry)
	}
	sort.SliceStable(eligible, func(i, j int) bool {
		if eligible[i].Namespace != eligible[j].Namespace {
			return eligible[i].Namespace < eligible[j].Namespace
		}
		if eligible[i].UID != eligible[j].UID {
			return eligible[i].UID < eligible[j].UID
		}
		return eligible[i].Name < eligible[j].Name
	})
	for i, verdict := range verdicts {
		if err := verdict.Open(ctx); err != nil {
			for _, pending := range verdicts[i+1:] {
				if pending.Release != nil {
					pending.Release()
				}
			}
			return nil, sourceUnavailable(StageSelect)
		}
	}
	now := s.clock()
	selections := make([]string, 0, len(eligible))
	credentials := make([]Credential, 0, len(eligible))
	for _, entry := range eligible {
		secret, err := randomSecret()
		if err != nil {
			return nil, internalFailure(StageSelect)
		}
		id, err := newUUID()
		if err != nil {
			return nil, internalFailure(StageSelect)
		}
		credential := Credential{
			ID: id, SecretHash: secretHash(secret), Kind: CredentialKindToken,
			Binding:  bindingFor(install, session, entry, selectedApp),
			IssuedAt: now, ExpiresAt: now.Add(CredentialTTL),
		}
		credentials = append(credentials, credential)
		selections = append(selections, secret)
	}
	if err := s.store.InsertCredentials(ctx, credentials); err != nil {
		return nil, internalFailure(StageSelect)
	}
	// The issued tokens belong to the epochs whose gate passed. If a pending
	// round closed and rotated a namespace between opening it and issuance,
	// revoke the just-inserted tokens and report the new gate state: a pending
	// verdict wins over source_unavailable (KOSD-C-128).
	stale := false
	stalePending := false
	for index, verdict := range verdicts {
		namespace := verdictNamespaces[index]
		fence, found, err := s.store.FenceFor(ctx, install.UID, namespace)
		if err == nil && found && fence.Epoch == verdict.Epoch && fence.State == FenceOpen {
			continue
		}
		stale = true
		revokeEpoch := verdict.Epoch
		if err == nil && found {
			revokeEpoch = fence.Epoch
		}
		ids := make([]string, 0, len(credentials))
		for _, credential := range credentials {
			if credential.Binding.Namespace == namespace {
				ids = append(ids, credential.ID)
			}
		}
		if err := s.store.RevokeCredentialsByID(ctx, ids, revokeEpoch, s.clock()); err != nil {
			return nil, internalFailure(StageSelect)
		}
		gate, gateErr := s.gateFor(ctx, namespace)
		if gateErr == nil {
			if gate.State == GatePending {
				stalePending = true
			}
			// A re-evaluation that passed holds a new in-flight round; end it
			// on every path so later requests and background driving can take
			// the same namespace's round again (KOSD-C-128).
			if gate.Release != nil {
				gate.Release()
			}
		}
	}
	if stale {
		if stalePending {
			return nil, cutoverPending(StageSelect)
		}
		return nil, sourceUnavailable(StageSelect)
	}
	return selections, nil
}

// Exchange consumes one selection token and issues one single-object handle
// (KOSD-C-104, KOSD-C-128, KOSD-C-134).
func (s *Service) Exchange(ctx context.Context, session identity.Session, token string) (string, *apiFailure) {
	credential, failure := s.credentialBySecret(ctx, token, CredentialKindToken, StageExchange)
	if failure != nil {
		return "", failure
	}
	if !bindingMatchesSession(credential.Binding, session) {
		return "", forbidden(StageExchange)
	}
	install, failure := s.installation(ctx, StageExchange)
	if failure != nil {
		return "", failure
	}
	if credential.Binding.InstallationUID != install.UID || credential.Binding.Declaration != install.Declaration ||
		credential.Binding.Operation != OperationDelete || credential.Binding.Resource != DesktopEntryResource ||
		credential.Binding.Namespace == "" || credential.Binding.Name == "" ||
		credential.Binding.TargetUID == "" || credential.Binding.TargetResourceVersion == "" {
		return "", forbidden(StageExchange)
	}
	if !containsString(install.ApprovedDeleteNamespaces, credential.Binding.Namespace) {
		return "", forbidden(StageExchange)
	}
	if !containsString(install.ReadableNamespaces, credential.Binding.Namespace) {
		return "", sourceUnavailable(StageExchange)
	}
	if credential.ConsumedAt != nil {
		return "", credentialRefusal(CodeCredentialConsumed, StageExchange)
	}
	verdict, failure := s.evaluateGate(ctx, credential.Binding.Namespace, StageExchange)
	if failure != nil {
		return "", failure
	}
	// The store's exchange transaction opens the fence atomically with
	// consumption; this releases the in-flight round once the admission
	// order ends, success or failure (KOSD-C-128).
	if verdict.Release != nil {
		defer verdict.Release()
	}
	now := s.clock()
	if credential.RevokedAt != nil {
		return "", credentialRefusal(CodeCredentialRevoked, StageExchange)
	}
	if !now.Before(credential.ExpiresAt) {
		return "", credentialRefusal(CodeCredentialExpired, StageExchange)
	}
	if _, failure := s.verifyBoundTarget(ctx, session, credential.Binding, StageExchange); failure != nil {
		return "", failure
	}
	secret, err := randomSecret()
	if err != nil {
		return "", internalFailure(StageExchange)
	}
	handleID, err := newUUID()
	if err != nil {
		return "", internalFailure(StageExchange)
	}
	handle := Credential{
		ID: handleID, SecretHash: secretHash(secret), Kind: CredentialKindHandle,
		Binding: credential.Binding, IssuedAt: now, ExpiresAt: now.Add(CredentialTTL),
	}
	outcome, err := s.store.ExchangeTokenResult(ctx, credential.ID, verdict.Epoch, now, handle)
	if err != nil {
		return "", internalFailure(StageExchange)
	}
	switch outcome {
	case "ok":
		return secret, nil
	case "consumed":
		return "", credentialRefusal(CodeCredentialConsumed, StageExchange)
	case "revoked":
		return "", credentialRefusal(CodeCredentialRevoked, StageExchange)
	case "expired":
		return "", credentialRefusal(CodeCredentialExpired, StageExchange)
	case "fence":
		return "", cutoverPending(StageExchange)
	default:
		return "", forbidden(StageExchange)
	}
}

// Submit accepts or reads back one single-object legacy removal
// (KOSD-C-133, KOSD-C-134, KOSD-C-138).
func (s *Service) Submit(ctx context.Context, session identity.Session, handleValue, requestID string) (Result, int, *apiFailure) {
	if !validRequestID(requestID) {
		return Result{}, 0, invalidRequest("请求 ID 格式不合法")
	}
	s.mu.Lock()
	result, status, failure, dispatchID, sessionHash := s.submitLocked(ctx, session, handleValue, requestID)
	s.mu.Unlock()
	if failure == nil && dispatchID != "" {
		s.startDispatch(sessionHash, dispatchID)
	}
	return result, status, failure
}

func (s *Service) submitLocked(ctx context.Context, session identity.Session, handleValue, requestID string) (Result, int, *apiFailure, string, string) {
	now := s.clock()
	credential, failure := s.credentialBySecret(ctx, handleValue, CredentialKindHandle, StageSubmit)
	if failure != nil {
		return Result{}, 0, failure, "", ""
	}
	if !bindingMatchesSession(credential.Binding, session) {
		return Result{}, 0, forbidden(StageSubmit), "", ""
	}
	sessionHash := session.TokenHash()
	if credential.Binding.Operation != OperationDelete || credential.Binding.Resource != DesktopEntryResource ||
		credential.Binding.Namespace == "" || credential.Binding.Name == "" ||
		credential.Binding.TargetUID == "" || credential.Binding.TargetResourceVersion == "" {
		return Result{}, 0, forbidden(StageSubmit), "", ""
	}
	// Step 2: the same bound request ID reads back its accepted or terminal
	// result before any gate, expiry or installation check (KOSD-C-128,
	// KOSD-C-138).
	accepted, err := s.store.AcceptedForRequest(ctx, sessionHash, requestID)
	if err == nil {
		if accepted.HandleID != credential.ID || !acceptedMatchesBinding(accepted, credential.Binding) {
			return Result{}, 0, forbidden(StageSubmit), "", ""
		}
		result, status, failure := s.resultForAccepted(ctx, accepted, now)
		return result, status, failure, "", ""
	}
	if !errors.Is(err, ErrNotFound) {
		return Result{}, 0, acceptanceUnknown(), "", ""
	}
	// Step 3/4: classify the existing reservation before any new-admission
	// installation, gate or credential check so a binding conflict or an
	// unresolved original request is not masked by a source outage, a pending
	// gate, expiry or revocation (KOSD-C-138).
	byHandle, errHandle := s.store.ReservationForHandle(ctx, credential.ID)
	if errHandle != nil && !errors.Is(errHandle, ErrNotFound) {
		return Result{}, 0, acceptanceUnknown(), "", ""
	}
	byRequest, errRequest := s.store.ReservationForRequest(ctx, sessionHash, requestID)
	if errRequest != nil && !errors.Is(errRequest, ErrNotFound) {
		return Result{}, 0, acceptanceUnknown(), "", ""
	}
	// Step 3: another request ID of the same session/install already reserved
	// this handle. Pending gate, expiry and revocation do not mask this
	// binding conflict (KOSD-C-138).
	if errHandle == nil && byHandle.RequestID != requestID {
		if byHandle.SessionHash != sessionHash {
			return Result{}, 0, forbidden(StageSubmit), "", ""
		}
		if byHandle.State == ReservationAccepted || credential.ConsumedAt != nil {
			return Result{}, 0, credentialRefusal(CodeCredentialConsumed, StageSubmit), "", ""
		}
		return Result{}, 0, forbidden(StageSubmit), "", ""
	}
	if errRequest == nil && byRequest.HandleID != credential.ID {
		return Result{}, 0, forbidden(StageSubmit), "", ""
	}
	if errHandle == nil && errRequest == nil {
		if byHandle.RequestID != requestID || byRequest.HandleID != credential.ID || byHandle.SessionHash != sessionHash {
			return Result{}, 0, forbidden(StageSubmit), "", ""
		}
		if byHandle.HandleHash != credential.SecretHash {
			return Result{}, 0, forbidden(StageSubmit), "", ""
		}
		result, status, failure, dispatch := s.reconcileSubmit(ctx, session, credential, byHandle, now)
		return result, status, failure, dispatch, sessionHash
	}
	if errHandle == nil || errRequest == nil {
		// Only one side of the reservation is readable: the original request
		// cannot be classified as clean.
		return Result{}, 0, acceptanceUnknown(), "", ""
	}
	if credential.ConsumedAt != nil {
		return Result{}, 0, credentialRefusal(CodeCredentialConsumed, StageSubmit), "", ""
	}
	// Step 5: no reservation exists; this is a fresh admission under the
	// current installation, gate and credential rules.
	install, failure := s.installation(ctx, StageSubmit)
	if failure != nil {
		return Result{}, 0, failure, "", ""
	}
	if credential.Binding.InstallationUID != install.UID || credential.Binding.Declaration != install.Declaration {
		return Result{}, 0, forbidden(StageSubmit), "", ""
	}
	if !containsString(install.ApprovedDeleteNamespaces, credential.Binding.Namespace) {
		return Result{}, 0, forbidden(StageSubmit), "", ""
	}
	if !containsString(install.ReadableNamespaces, credential.Binding.Namespace) {
		return Result{}, 0, sourceUnavailable(StageSubmit), "", ""
	}
	result, status, failure, dispatch := s.newSubmit(ctx, session, credential, requestID, now)
	return result, status, failure, dispatch, sessionHash
}

// newSubmit performs one first admission (KOSD-C-138 step 5).
func (s *Service) newSubmit(ctx context.Context, session identity.Session, credential Credential, requestID string, now time.Time) (Result, int, *apiFailure, string) {
	install, failure := s.installation(ctx, StageSubmit)
	if failure != nil {
		return Result{}, 0, failure, ""
	}
	binding := credential.Binding
	if binding.InstallationUID != install.UID || binding.Declaration != install.Declaration ||
		binding.Operation != OperationDelete || binding.Resource != DesktopEntryResource ||
		binding.Namespace == "" || binding.Name == "" || binding.TargetUID == "" || binding.TargetResourceVersion == "" {
		return Result{}, 0, forbidden(StageSubmit), ""
	}
	if !containsString(install.ApprovedDeleteNamespaces, binding.Namespace) {
		return Result{}, 0, forbidden(StageSubmit), ""
	}
	if !containsString(install.ReadableNamespaces, binding.Namespace) {
		return Result{}, 0, sourceUnavailable(StageSubmit), ""
	}
	if credential.ConsumedAt != nil {
		return Result{}, 0, credentialRefusal(CodeCredentialConsumed, StageSubmit), ""
	}
	verdict, failure := s.evaluateGate(ctx, binding.Namespace, StageSubmit)
	if failure != nil {
		return Result{}, 0, failure, ""
	}
	// The acceptance transaction opens the fence atomically with the
	// handle consumption; this releases the in-flight round once the
	// admission order ends, success or failure (KOSD-C-128).
	if verdict.Release != nil {
		defer verdict.Release()
	}
	if credential.RevokedAt != nil {
		return Result{}, 0, credentialRefusal(CodeCredentialRevoked, StageSubmit), ""
	}
	if !now.Before(credential.ExpiresAt) {
		return Result{}, 0, credentialRefusal(CodeCredentialExpired, StageSubmit), ""
	}
	if _, failure := s.verifyBoundTarget(ctx, session, binding, StageSubmit); failure != nil {
		return Result{}, 0, failure, ""
	}
	if s.executor == nil {
		return Result{}, 0, extensionWriteUnavailable(StageSubmit), ""
	}
	return s.reserveCreateAccept(ctx, session, credential, requestID, binding, install, verdict, now)
}

// reconcileSubmit resolves an existing reservation before any new admission
// decision (KOSD-C-138 step 4).
func (s *Service) reconcileSubmit(ctx context.Context, session identity.Session, credential Credential, reservation Reservation, now time.Time) (Result, int, *apiFailure, string) {
	install, failure := s.installation(ctx, StageSubmit)
	if failure != nil {
		// The installation itself could not be read; a still-readable
		// accepted record wins over the outage.
		if accepted, readErr := s.store.AcceptedForRequest(ctx, session.TokenHash(), reservation.RequestID); readErr == nil {
			if accepted.HandleID != credential.ID || !acceptedMatchesBinding(accepted, credential.Binding) {
				return Result{}, 0, forbidden(StageSubmit), ""
			}
			result, status, failure := s.resultForAccepted(ctx, accepted, now)
			return result, status, failure, ""
		}
		return Result{}, 0, acceptanceUnknown(), ""
	}
	if credential.Binding.InstallationUID != install.UID || credential.Binding.Declaration != install.Declaration {
		return Result{}, 0, forbidden(StageSubmit), ""
	}
	placeholder, placeholderPresent, failure := s.resolveReservationPlaceholder(ctx, session, credential, &reservation, install)
	if failure != nil {
		return Result{}, 0, failure, ""
	}
	continuable := false
	if credential.Binding.InstallationUID == install.UID && credential.Binding.Declaration == install.Declaration &&
		credential.ConsumedAt == nil && credential.RevokedAt == nil && now.Before(credential.ExpiresAt) &&
		containsString(install.ApprovedDeleteNamespaces, credential.Binding.Namespace) &&
		containsString(install.ReadableNamespaces, credential.Binding.Namespace) {
		fence, found, err := s.store.FenceFor(ctx, install.UID, credential.Binding.Namespace)
		if err == nil && found && fence.Epoch == reservation.FenceEpoch &&
			(fence.State == FenceOpen || fence.State == FenceClosedDrained) {
			continuable = true
		}
	}
	if continuable {
		if _, failure := s.verifyBoundTarget(ctx, session, credential.Binding, StageSubmit); failure != nil {
			if failure.code == CodeAuthorizationUnknown {
				// An authorization source outage keeps the original
				// reservation intact for a retry; it is not a release.
				return Result{}, 0, failure, ""
			}
			continuable = false
		}
	}
	if continuable {
		if !placeholderPresent {
			confirmed, failure := s.ensurePlaceholder(ctx, session, credential, install, &reservation, now)
			if failure != nil {
				return Result{}, 0, failure, ""
			}
			placeholder = confirmed
			placeholderPresent = true
		}
		return s.commitAcceptance(ctx, session, credential, reservation, placeholder, credential.Binding, install, now)
	}
	// The original reservation cannot continue. Re-check whether it was
	// accepted meanwhile; a different executor binding or unknown evidence
	// must not silently release a request that might already be accepted.
	if accepted, err := s.store.AcceptedForRequest(ctx, session.TokenHash(), reservation.RequestID); err == nil {
		if accepted.HandleID != credential.ID || !acceptedMatchesBinding(accepted, credential.Binding) {
			return Result{}, 0, forbidden(StageSubmit), ""
		}
		result, status, failure := s.resultForAccepted(ctx, accepted, now)
		return result, status, failure, ""
	} else if !errors.Is(err, ErrNotFound) {
		return Result{}, 0, acceptanceUnknown(), ""
	}
	if credential.ConsumedAt != nil {
		return Result{}, 0, acceptanceUnknown(), ""
	}
	if placeholderPresent {
		if !pendingPlaceholderMatches(placeholder) || placeholder.UID == "" ||
			(reservation.PlaceholderUID != "" && placeholder.UID != reservation.PlaceholderUID) {
			return Result{}, 0, acceptanceUnknown(), ""
		}
		if failure := s.reclaimPlaceholder(ctx, session, install, credential, placeholder); failure != nil {
			return Result{}, 0, failure, ""
		}
	}
	if reservation.State == ReservationCreating && !placeholderPresent {
		// A create answer was lost and its outcome is still unknown.
		return Result{}, 0, acceptanceUnknown(), ""
	}
	if err := s.store.ReleaseReservation(ctx, session.TokenHash(), reservation.RequestID, credential.ID); err != nil {
		return Result{}, 0, acceptanceUnknown(), ""
	}
	return s.newSubmit(ctx, session, credential, reservation.RequestID, now)
}

// resolveReservationPlaceholder reads back whether the original reservation
// already created a matching placeholder. When none exists and the reservation
// is still pre-creation, present=false is returned.
func (s *Service) resolveReservationPlaceholder(ctx context.Context, session identity.Session, credential Credential, reservation *Reservation, install Installation) (DesktopEntry, bool, *apiFailure) {
	if reservation.PlaceholderName == "" {
		return DesktopEntry{}, false, acceptanceUnknown()
	}
	entry, found, err := s.catalog.ReadDesktopEntry(ctx, credential.Binding.Namespace, reservation.PlaceholderName)
	if err != nil {
		return DesktopEntry{}, false, acceptanceUnknown()
	}
	if found {
		if reservation.PlaceholderUID != "" {
			if entry.UID != reservation.PlaceholderUID || !placeholderMatches(entry, reservation.PlaceholderUID) {
				return DesktopEntry{}, false, acceptanceUnknown()
			}
			if reservation.PlaceholderRV != entry.ResourceVersion {
				reservation.PlaceholderRV = entry.ResourceVersion
				reservation.UpdatedAt = s.clock()
				if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
					return DesktopEntry{}, false, acceptanceUnknown()
				}
			}
			return entry, true, nil
		}
		if pendingPlaceholderMatches(entry) {
			reservation.PlaceholderUID = entry.UID
			reservation.PlaceholderRV = entry.ResourceVersion
			reservation.State = ReservationCreated
			reservation.UpdatedAt = s.clock()
			if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
				return DesktopEntry{}, false, acceptanceUnknown()
			}
			return entry, true, nil
		}
		if reservation.State != ReservationReserved {
			return DesktopEntry{}, false, acceptanceUnknown()
		}
		// A reserved name was taken by an object that is not our placeholder;
		// allocate a fresh name before creating.
		name, err := s.newPlaceholderName()
		if err != nil {
			return DesktopEntry{}, false, acceptanceUnknown()
		}
		reservation.PlaceholderName = name
		reservation.UpdatedAt = s.clock()
		if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
			return DesktopEntry{}, false, acceptanceUnknown()
		}
		return DesktopEntry{}, false, nil
	}
	if reservation.PlaceholderUID != "" || reservation.State == ReservationCreated || reservation.State == ReservationAccepting ||
		reservation.State == ReservationAccepted {
		return DesktopEntry{}, false, acceptanceUnknown()
	}
	return DesktopEntry{}, false, nil
}

// reserveCreateAccept reserves, creates and reads back the placeholder, then
// commits acceptance and opens admission (KOSD-C-138 admission order).
func (s *Service) reserveCreateAccept(ctx context.Context, session identity.Session, credential Credential, requestID string, binding Binding, install Installation, verdict GateVerdict, now time.Time) (Result, int, *apiFailure, string) {
	name, err := s.newPlaceholderName()
	if err != nil {
		return Result{}, 0, acceptanceUnknown(), ""
	}
	reservation := Reservation{
		SessionHash: session.TokenHash(), RequestID: requestID, HandleID: credential.ID,
		HandleHash: credential.SecretHash, PlaceholderName: name, FenceEpoch: verdict.Epoch,
		State: ReservationReserved, CreatedAt: now, UpdatedAt: now,
	}
	if err := s.store.ReserveOrRead(ctx, reservation); err != nil {
		if errors.Is(err, ErrReserveConflict) {
			if accepted, readErr := s.store.AcceptedForRequest(ctx, session.TokenHash(), requestID); readErr == nil {
				if accepted.HandleID != credential.ID || !acceptedMatchesBinding(accepted, credential.Binding) {
					return Result{}, 0, forbidden(StageSubmit), ""
				}
				result, status, failure := s.resultForAccepted(ctx, accepted, now)
				return result, status, failure, ""
			} else if !errors.Is(readErr, ErrNotFound) {
				return Result{}, 0, acceptanceUnknown(), ""
			}
			if existing, readErr := s.store.ReservationForRequest(ctx, session.TokenHash(), requestID); readErr == nil {
				if existing.HandleID != credential.ID || existing.HandleHash != credential.SecretHash {
					return Result{}, 0, forbidden(StageSubmit), ""
				}
				return Result{}, 0, acceptanceUnknown(), ""
			} else if !errors.Is(readErr, ErrNotFound) {
				return Result{}, 0, acceptanceUnknown(), ""
			}
			if _, readErr := s.store.ReservationForHandle(ctx, credential.ID); readErr == nil {
				return Result{}, 0, forbidden(StageSubmit), ""
			} else if !errors.Is(readErr, ErrNotFound) {
				return Result{}, 0, acceptanceUnknown(), ""
			}
			return Result{}, 0, acceptanceUnknown(), ""
		}
		return Result{}, 0, acceptanceUnknown(), ""
	}
	placeholder, failure := s.ensurePlaceholder(ctx, session, credential, install, &reservation, now)
	if failure != nil {
		return Result{}, 0, failure, ""
	}
	return s.commitAcceptance(ctx, session, credential, reservation, placeholder, binding, install, now)
}

// ensurePlaceholder creates one placeholder under an existing reservation and
// reads back matching stored evidence (KOSD-C-138).
func (s *Service) ensurePlaceholder(ctx context.Context, session identity.Session, credential Credential, install Installation, reservation *Reservation, now time.Time) (DesktopEntry, *apiFailure) {
	if s.executor == nil {
		if err := s.store.ReleaseReservation(ctx, reservation.SessionHash, reservation.RequestID, credential.ID); err != nil {
			return DesktopEntry{}, acceptanceUnknown()
		}
		return DesktopEntry{}, extensionWriteUnavailable(StageSubmit)
	}
	bind := executionBinding(session, install)
	for attempt := 0; attempt < 5; attempt++ {
		if reservation.PlaceholderName == "" {
			name, err := s.newPlaceholderName()
			if err != nil {
				return DesktopEntry{}, acceptanceUnknown()
			}
			reservation.PlaceholderName = name
		}
		reservation.State = ReservationCreating
		reservation.UpdatedAt = now
		if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
			return DesktopEntry{}, acceptanceUnknown()
		}
		uid, err := s.executor.CreatePlaceholder(ctx, bind, credential.Binding.Namespace, reservation.PlaceholderName)
		if err != nil {
			switch {
			case errors.Is(err, ErrPlaceholderNameTaken):
				entry, found, readErr := s.catalog.ReadDesktopEntry(ctx, credential.Binding.Namespace, reservation.PlaceholderName)
				if readErr != nil {
					return DesktopEntry{}, acceptanceUnknown()
				}
				if readErr == nil && found && pendingPlaceholderMatches(entry) {
					reservation.PlaceholderUID = entry.UID
					reservation.PlaceholderRV = entry.ResourceVersion
					reservation.State = ReservationCreated
					reservation.UpdatedAt = s.clock()
					if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
						return DesktopEntry{}, acceptanceUnknown()
					}
					return entry, nil
				}
				name, nameErr := s.newPlaceholderName()
				if nameErr != nil {
					return DesktopEntry{}, acceptanceUnknown()
				}
				reservation.PlaceholderName = name
				reservation.PlaceholderUID = ""
				reservation.PlaceholderRV = ""
				reservation.State = ReservationReserved
				reservation.UpdatedAt = s.clock()
				if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
					return DesktopEntry{}, acceptanceUnknown()
				}
				continue
			case errors.Is(err, ErrExecutorUnavailable):
				if releaseErr := s.store.ReleaseReservation(ctx, reservation.SessionHash, reservation.RequestID, credential.ID); releaseErr != nil {
					return DesktopEntry{}, acceptanceUnknown()
				}
				return DesktopEntry{}, extensionWriteUnavailable(StageSubmit)
			case errors.Is(err, ErrPlaceholderOutcomeUnknown):
				// The placeholder may have landed: keep the reservation in
				// creating so the original request ID can read it back instead
				// of starting a second placeholder (KOSD-C-138).
				return DesktopEntry{}, acceptanceUnknown()
			case errors.Is(err, ErrAuthorityDenied):
				if releaseErr := s.store.ReleaseReservation(ctx, reservation.SessionHash, reservation.RequestID, credential.ID); releaseErr != nil {
					return DesktopEntry{}, acceptanceUnknown()
				}
				return DesktopEntry{}, forbidden(StageSubmit)
			default:
				return DesktopEntry{}, acceptanceUnknown()
			}
		}
		reservation.PlaceholderUID = uid
		reservation.UpdatedAt = s.clock()
		if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
			return DesktopEntry{}, acceptanceUnknown()
		}
		entry, found, readErr := s.catalog.ReadDesktopEntry(ctx, credential.Binding.Namespace, reservation.PlaceholderName)
		if readErr != nil || !found || entry.UID != uid || !placeholderMatches(entry, uid) {
			return DesktopEntry{}, acceptanceUnknown()
		}
		reservation.PlaceholderRV = entry.ResourceVersion
		reservation.State = ReservationCreated
		reservation.UpdatedAt = s.clock()
		if err := s.store.UpdateReservation(ctx, *reservation); err != nil {
			return DesktopEntry{}, acceptanceUnknown()
		}
		return entry, nil
	}
	return DesktopEntry{}, extensionWriteUnavailable(StageSubmit)
}

// commitAcceptance persists the accepted request, consumed handle and
// reservation in one commit, then opens admission and dispatches deletion.
func (s *Service) commitAcceptance(ctx context.Context, session identity.Session, credential Credential, reservation Reservation, placeholder DesktopEntry, binding Binding, install Installation, now time.Time) (Result, int, *apiFailure, string) {
	sessionHash := session.TokenHash()
	if !placeholderMatches(placeholder, placeholder.UID) || placeholder.Namespace != binding.Namespace ||
		placeholder.Name == "" || placeholder.Name != reservation.PlaceholderName {
		return Result{}, 0, acceptanceUnknown(), ""
	}
	accepted := Accepted{
		SessionHash: sessionHash, Username: session.Username, AccountID: session.AccountID,
		RequestID: reservation.RequestID, HandleID: credential.ID,
		RequestBinding:  encodeBinding(binding),
		InstallationUID: install.UID, Declaration: install.Declaration,
		Operation: OperationDelete, Namespace: binding.Namespace,
		Resource: binding.Resource, Name: binding.Name,
		TargetUID: binding.TargetUID, TargetResourceVersion: binding.TargetResourceVersion,
		ApplicationGroup: binding.ApplicationGroup, ApplicationKind: binding.ApplicationKind,
		ApplicationNamespace: binding.ApplicationNamespace, ApplicationName: binding.ApplicationName,
		ApplicationUID: binding.ApplicationUID, ApplicationVersion: binding.ApplicationVersion,
		PlaceholderName: placeholder.Name, PlaceholderUID: placeholder.UID,
		PlaceholderResourceVersion: placeholder.ResourceVersion,
		PlaceholderAnnotations:     encodeAnnotations(placeholder.Annotations),
		AcceptedAt:                 now,
	}
	if err := s.store.AcceptRequest(ctx, accepted, reservation.FenceEpoch, now); err != nil {
		if errors.Is(err, ErrAcceptConflict) {
			if existing, readErr := s.store.AcceptedForRequest(ctx, sessionHash, reservation.RequestID); readErr == nil {
				if existing.HandleID != credential.ID || !acceptedMatchesBinding(existing, credential.Binding) {
					return Result{}, 0, forbidden(StageSubmit), ""
				}
				result, status, failure := s.resultForAccepted(ctx, existing, now)
				return result, status, failure, ""
			}
			return Result{}, 0, acceptanceUnknown(), ""
		}
		return Result{}, 0, acceptanceUnknown(), ""
	}
	return acceptedResult(accepted, now), http.StatusAccepted, nil, reservation.RequestID
}

func (s *Service) reclaimPlaceholder(ctx context.Context, session identity.Session, install Installation, credential Credential, placeholder DesktopEntry) *apiFailure {
	if s.executor == nil {
		return acceptanceUnknown()
	}
	bind := executionBinding(session, install)
	if err := s.executor.ReclaimPlaceholder(ctx, bind, credential.Binding.Namespace, placeholder.Name, placeholder.UID, placeholder.ResourceVersion); err != nil {
		return acceptanceUnknown()
	}
	entry, found, err := s.catalog.ReadDesktopEntry(ctx, credential.Binding.Namespace, placeholder.Name)
	if err != nil {
		return acceptanceUnknown()
	}
	if found && entry.UID == placeholder.UID {
		return acceptanceUnknown()
	}
	return nil
}

// ReadResult reads back one accepted request or its terminal state under the
// still-valid original session (KOSD-C-133, KOSD-C-134).
func (s *Service) ReadResult(ctx context.Context, session identity.Session, requestID string) (Result, *apiFailure) {
	if !validRequestID(requestID) {
		return Result{}, invalidRequest("请求 ID 格式不合法")
	}
	accepted, err := s.store.AcceptedForRequest(ctx, session.TokenHash(), requestID)
	// An unknown and an unreadable accepted record are the same public
	// fact: the session cannot read back its result (KOSD-C-135,
	// KOSD-C-138).
	if err != nil {
		return Result{}, forbidden(StageResult)
	}
	if accepted.Username != session.Username || accepted.AccountID != session.AccountID {
		return Result{}, forbidden(StageResult)
	}
	result, _, failure := s.resultForAccepted(ctx, accepted, s.clock())
	return result, failure
}

func (s *Service) resultForAccepted(ctx context.Context, accepted Accepted, now time.Time) (Result, int, *apiFailure) {
	projected := s.projectAccepted(ctx, accepted)
	state := projected.TerminalState
	if state == "" {
		state = StateAccepted
	}
	status := http.StatusOK
	if state == StateAccepted {
		status = http.StatusAccepted
	}
	return acceptedResult(projected, now), status, nil
}

// projectAccepted derives a terminal state from the authoritative placeholder
// and target evidence when one is readable but not yet persisted (KOSD-C-138).
func (s *Service) projectAccepted(ctx context.Context, accepted Accepted) Accepted {
	if accepted.TerminalState != "" {
		return accepted
	}
	if s.catalog == nil || accepted.PlaceholderName == "" || accepted.Namespace == "" {
		return accepted
	}
	placeholder, found, err := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
	if err != nil || !found || placeholder.UID != accepted.PlaceholderUID ||
		!placeholderMatches(placeholder, accepted.PlaceholderUID) {
		return accepted
	}
	success, hasSuccess := placeholder.Annotations[WriteSuccessAnnotation]
	failure, hasFailure := placeholder.Annotations[WriteFailureAnnotation]
	if hasSuccess && hasFailure {
		return accepted
	}
	if hasFailure {
		if !validFailureCode(failure) {
			return accepted
		}
		evidence := terminalEvidence(placeholder, accepted.TargetUID, false)
		if err := s.store.UpdateAcceptedTerminal(ctx, accepted.SessionHash, accepted.RequestID, StateFailed, failure, evidence, s.clock()); err != nil {
			return accepted
		}
		accepted.TerminalState = StateFailed
		accepted.TerminalCode = failure
		accepted.TerminalEvidence = evidence
		return accepted
	}
	if hasSuccess && success == "true" {
		target, targetFound, targetErr := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.Name)
		if targetErr != nil {
			return accepted
		}
		if targetFound && target.UID == accepted.TargetUID {
			return accepted
		}
		evidence := terminalEvidence(placeholder, accepted.TargetUID, true)
		if err := s.store.UpdateAcceptedTerminal(ctx, accepted.SessionHash, accepted.RequestID, StateSucceeded, "", evidence, s.clock()); err != nil {
			return accepted
		}
		accepted.TerminalState = StateSucceeded
		accepted.TerminalEvidence = evidence
		return accepted
	}
	return accepted
}

func (s *Service) startDispatch(sessionHash, requestID string) {
	if s.dispatch != nil {
		s.dispatch(context.Background(), sessionHash, requestID)
		return
	}
	go s.ExecuteAccepted(context.Background(), sessionHash, requestID)
}

func (s *Service) credentialBySecret(ctx context.Context, secret, kind, stage string) (Credential, *apiFailure) {
	if s.store == nil || secret == "" {
		return Credential{}, forbidden(stage)
	}
	credential, err := s.store.CredentialByHash(ctx, secretHash(secret))
	if errors.Is(err, ErrNotFound) {
		return Credential{}, forbidden(stage)
	}
	if err != nil {
		return Credential{}, internalFailure(stage)
	}
	if credential.Kind != kind {
		return Credential{}, forbidden(stage)
	}
	return credential, nil
}

func (s *Service) installation(ctx context.Context, stage string) (Installation, *apiFailure) {
	if s.catalog == nil {
		return Installation{}, sourceUnavailable(stage)
	}
	install, err := s.catalog.Installation(ctx)
	if err != nil || install.UID == "" || install.Declaration == "" {
		return Installation{}, sourceUnavailable(stage)
	}
	return install, nil
}

func (s *Service) gateFor(ctx context.Context, namespace string) (GateVerdict, error) {
	if s.gate == nil {
		return GateVerdict{}, errors.New("legacyremoval: no gate")
	}
	return s.gate.Evaluate(ctx, namespace)
}

func (s *Service) evaluateGate(ctx context.Context, namespace, stage string) (GateVerdict, *apiFailure) {
	verdict, err := s.gateFor(ctx, namespace)
	if err != nil {
		return GateVerdict{}, sourceUnavailable(stage)
	}
	switch verdict.State {
	case GatePending:
		return GateVerdict{}, cutoverPending(stage)
	case GatePassed:
		if verdict.Open == nil {
			return GateVerdict{}, sourceUnavailable(stage)
		}
		return verdict, nil
	default:
		return GateVerdict{}, sourceUnavailable(stage)
	}
}

func (s *Service) selectionPermitted(ctx context.Context, session identity.Session) bool {
	if s.catalog == nil {
		return false
	}
	if session.MustChangePassword {
		return false
	}
	identity := identitySession(session)
	role, err := s.catalog.Role(ctx, identity)
	if err != nil || role != write.RoleOwner {
		return false
	}
	allowed, err := s.catalog.EntryWrite(ctx, identity)
	if err != nil || !allowed {
		return false
	}
	return true
}

// verifyBoundTarget re-reads authorization, the authoritative target, the
// bound application and ownership evidence before a credential is consumed or
// accepted (KOSD-C-104, KOSD-C-139).
func (s *Service) verifyBoundTarget(ctx context.Context, session identity.Session, binding Binding, stage string) (DesktopEntry, *apiFailure) {
	if s.catalog == nil {
		return DesktopEntry{}, sourceUnavailable(stage)
	}
	if session.MustChangePassword {
		return DesktopEntry{}, forbidden(stage)
	}
	identity := identitySession(session)
	role, err := s.catalog.Role(ctx, identity)
	if err != nil {
		if errors.Is(err, ErrAuthorityDenied) {
			return DesktopEntry{}, forbidden(stage)
		}
		return DesktopEntry{}, authorizationUnavailable(stage)
	}
	if role != write.RoleOwner {
		return DesktopEntry{}, forbidden(stage)
	}
	allowed, err := s.catalog.EntryWrite(ctx, identity)
	if err != nil {
		if errors.Is(err, ErrAuthorityDenied) {
			return DesktopEntry{}, forbidden(stage)
		}
		return DesktopEntry{}, authorizationUnavailable(stage)
	}
	if !allowed {
		return DesktopEntry{}, forbidden(stage)
	}
	entry, found, err := s.catalog.ReadDesktopEntry(ctx, binding.Namespace, binding.Name)
	if err != nil {
		return DesktopEntry{}, sourceUnavailable(stage)
	}
	if !found || entry.Namespace != binding.Namespace || entry.Name != binding.Name ||
		entry.UID != binding.TargetUID || entry.ResourceVersion != binding.TargetResourceVersion ||
		entry.CleanupState != CleanupStateLegacyUnverifiable || isPlaceholder(entry) {
		return DesktopEntry{}, targetChanged(stage)
	}
	if entry.Owner == "" || entry.Owner != session.Username {
		return DesktopEntry{}, forbidden(stage)
	}
	if binding.ApplicationUID != "" {
		app, appFound, err := s.catalog.FindApplication(ctx, identity, binding.ApplicationUID)
		if err != nil {
			return DesktopEntry{}, sourceUnavailable(stage)
		}
		if appFound && (app.UID != binding.ApplicationUID || app.Namespace != binding.ApplicationNamespace ||
			app.Name != binding.ApplicationName || app.ResourceVersion != binding.ApplicationVersion) {
			return DesktopEntry{}, targetChanged(stage)
		}
		if !applicationRefMatchesBinding(entry.ApplicationRef, binding) {
			return DesktopEntry{}, targetChanged(stage)
		}
	}
	verified, unavailable := s.ownershipVerified(ctx, identity, entry)
	if unavailable {
		return DesktopEntry{}, authorizationUnavailable(stage)
	}
	if !verified {
		return DesktopEntry{}, forbidden(stage)
	}
	return entry, nil
}

// ownershipVerified requires exactly one successful ownership audit matching
// the immutable account identity and full object identity (KOSD-C-139).
func (s *Service) ownershipVerified(ctx context.Context, session SessionIdentity, entry DesktopEntry) (verified bool, unavailable bool) {
	if s.catalog == nil {
		return false, true
	}
	records, err := s.catalog.OwnershipEvidence(ctx, entry.UID)
	if err != nil {
		return false, true
	}
	var matches []OwnershipEvidence
	for _, record := range records {
		if record.Verb != DesktopEntryOwnerRecorded || record.Result != AcceptedResult {
			continue
		}
		matches = append(matches, record)
	}
	if len(matches) != 1 {
		return false, false
	}
	record := matches[0]
	if entry.Owner == "" || entry.Owner != session.Username || session.AccountID == "" ||
		record.Actor != entry.Owner || record.ActorAccountID != session.AccountID ||
		record.ObjectUID != entry.UID || record.Group != DesktopEntryGroup ||
		record.Resource != DesktopEntryResource || record.Namespace != entry.Namespace ||
		record.Name != entry.Name {
		return false, false
	}
	return true, false
}

func (s *Service) newPlaceholderName() (string, error) {
	id, err := newUUID()
	if err != nil {
		return "", err
	}
	return PlaceholderPrefix + id, nil
}

// ExecuteAccepted reconciles and executes one accepted removal (KOSD-C-138).
// It is safe to call repeatedly and concurrently: the dispatch claim ensures
// one pending delete per acceptance.
func (s *Service) ExecuteAccepted(ctx context.Context, sessionHash, requestID string) {
	if s.executor == nil || s.catalog == nil || s.store == nil {
		return
	}
	accepted, err := s.store.AcceptedForRequest(ctx, sessionHash, requestID)
	if err != nil {
		return
	}
	if accepted.TerminalState == StateSucceeded && accepted.SuccessReclaimedAt != nil {
		return
	}
	if accepted.TerminalState == StateFailed {
		return
	}
	if accepted.TerminalState == StateSucceeded {
		s.reclaimAccepted(ctx, accepted)
		return
	}
	install, failure := s.installation(ctx, StageExecute)
	if failure != nil {
		return
	}
	if install.UID != accepted.InstallationUID || install.Declaration != accepted.Declaration {
		return
	}
	if accepted.DispatchEvidence != "" {
		bind := executionBindingFromAccepted(accepted, install)
		// The authoritative answer of the one recorded dispatch is retained
		// before it is applied, so a delayed disappearance readback or a later
		// failed terminal write can still advance without a second delete
		// (KOSD-C-138).
		if outcome := DeleteOutcome(accepted.DispatchOutcome); outcome != "" && outcome != DeleteUnknown {
			s.applyOutcome(ctx, outcome, accepted, install, bind)
			return
		}
		// One dispatch was already recorded without a retained answer. Only
		// recovered same-dispatch evidence can advance it; never send a second
		// delete (KOSD-C-138).
		if recoverer, ok := s.executor.(RecoverDeleteOutcome); ok {
			outcome, found, err := recoverer.RecoverDeleteOutcome(ctx, bind, accepted.Namespace, accepted.Name,
				accepted.TargetUID, accepted.TargetResourceVersion, accepted.DispatchEvidence)
			if err != nil || !found {
				return
			}
			if outcome != "" && outcome != DeleteUnknown {
				if err := s.store.UpdateDispatchOutcome(ctx, accepted.SessionHash, accepted.RequestID, string(outcome)); err != nil {
					return
				}
				accepted.DispatchOutcome = string(outcome)
			}
			s.applyOutcome(ctx, outcome, accepted, install, bind)
		}
		return
	}
	if !s.precheckExecution(ctx, accepted, install) {
		return
	}
	if !s.claimDispatch(ctx, accepted, install) {
		return
	}
	// Reload the accepted row to include the claimed dispatch evidence.
	accepted, err = s.store.AcceptedForRequest(ctx, sessionHash, requestID)
	if err != nil {
		return
	}
	bind := executionBindingFromAccepted(accepted, install)
	outcome, err := s.executor.DeleteTarget(ctx, bind, accepted.Namespace, accepted.Name,
		accepted.TargetUID, accepted.TargetResourceVersion, accepted.DispatchEvidence)
	if err != nil && outcome == "" {
		return
	}
	if outcome != "" && outcome != DeleteUnknown {
		// Retain the storage answer before applying it: if the target is still
		// readable or the terminal annotation write fails now, a later round
		// re-applies this answer instead of losing it (KOSD-C-138).
		if err := s.store.UpdateDispatchOutcome(ctx, accepted.SessionHash, accepted.RequestID, string(outcome)); err != nil {
			return
		}
		accepted.DispatchOutcome = string(outcome)
	}
	s.applyOutcome(ctx, outcome, accepted, install, bind)
}

// precheckExecution re-verifies current authorization and the exact target
// binding before sending the one delete (KOSD-C-138).
func (s *Service) precheckExecution(ctx context.Context, accepted Accepted, install Installation) bool {
	placeholder, placeholderFound, placeholderErr := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
	if placeholderErr != nil {
		return false
	}
	if !placeholderFound || placeholder.UID != accepted.PlaceholderUID || !pendingPlaceholderMatches(placeholder) {
		return false
	}
	session := executionSessionIdentity(accepted)
	role, err := s.catalog.Role(ctx, session)
	if err != nil {
		if errors.Is(err, ErrAuthorityDenied) {
			s.recordFailure(ctx, accepted, install, FailureForbidden)
			return false
		}
		return false
	}
	if role != write.RoleOwner {
		s.recordFailure(ctx, accepted, install, FailureForbidden)
		return false
	}
	session.Role = string(role)
	allowed, err := s.catalog.EntryWrite(ctx, session)
	if err != nil {
		if errors.Is(err, ErrAuthorityDenied) {
			s.recordFailure(ctx, accepted, install, FailureForbidden)
			return false
		}
		return false
	}
	if !allowed {
		s.recordFailure(ctx, accepted, install, FailureForbidden)
		return false
	}
	entry, found, err := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.Name)
	if err != nil {
		return false
	}
	if !found || entry.UID != accepted.TargetUID || entry.ResourceVersion != accepted.TargetResourceVersion ||
		entry.Namespace != accepted.Namespace || entry.Name != accepted.Name ||
		entry.CleanupState != CleanupStateLegacyUnverifiable || entry.Owner != accepted.Username {
		s.recordFailure(ctx, accepted, install, FailureTargetChanged)
		return false
	}
	if accepted.ApplicationUID != "" {
		app, appFound, err := s.catalog.FindApplication(ctx, session, accepted.ApplicationUID)
		if err != nil {
			return false
		}
		if appFound && (app.UID != accepted.ApplicationUID || app.Namespace != accepted.ApplicationNamespace ||
			app.Name != accepted.ApplicationName || app.ResourceVersion != accepted.ApplicationVersion) {
			s.recordFailure(ctx, accepted, install, FailureTargetChanged)
			return false
		}
	}
	verified, unavailable := s.ownershipVerified(ctx, session, entry)
	if unavailable {
		return false
	}
	if !verified {
		s.recordFailure(ctx, accepted, install, FailureForbidden)
		return false
	}
	return true
}

func (s *Service) claimDispatch(ctx context.Context, accepted Accepted, install Installation) bool {
	evidence := dispatchEvidence(accepted, install, s.clock())
	claimed, err := s.store.ClaimDispatch(ctx, accepted.SessionHash, accepted.RequestID, evidence)
	return err == nil && claimed
}

// applyOutcome handles the storage answer to the one bound delete.
func (s *Service) applyOutcome(ctx context.Context, outcome DeleteOutcome, accepted Accepted, install Installation, bind ExecutionBinding) DeleteOutcome {
	switch outcome {
	case DeleteSucceeded:
		s.confirmSuccess(ctx, accepted, install)
		return DeleteSucceeded
	case DeleteForbidden, DeleteTargetChanged, DeleteUnavailable:
		s.recordFailure(ctx, accepted, install, failureCodeForOutcome(outcome))
		return outcome
	default:
		return DeleteUnknown
	}
}

// confirmSuccess writes the success annotation only after the authoritative
// storage readback shows the original target UID is gone, persists evidence,
// and only then reclaims the success placeholder (KOSD-C-138).
func (s *Service) confirmSuccess(ctx context.Context, accepted Accepted, install Installation) bool {
	if accepted.TerminalState == StateFailed {
		return false
	}
	placeholder, placeholderFound, placeholderErr := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
	_, placeholderHasFailure := placeholder.Annotations[WriteFailureAnnotation]
	if placeholderErr != nil || !placeholderFound || placeholder.UID != accepted.PlaceholderUID ||
		!placeholderMatches(placeholder, accepted.PlaceholderUID) || placeholderHasFailure {
		return false
	}
	target, found, err := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.Name)
	if err != nil {
		return false
	}
	if found && target.UID == accepted.TargetUID {
		// Storage accepted the delete but the original UID is still readable.
		return false
	}
	bind := executionBindingFromAccepted(accepted, install)
	success, hasSuccess := placeholder.Annotations[WriteSuccessAnnotation]
	if hasSuccess && success != "true" {
		return false
	}
	if !hasSuccess {
		if err := s.executor.WriteTerminal(ctx, bind, accepted.Namespace, accepted.PlaceholderName,
			accepted.PlaceholderUID, placeholder.ResourceVersion, WriteSuccessAnnotation, "true"); err != nil {
			return false
		}
		placeholder, placeholderFound, placeholderErr = s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
		_, placeholderHasFailure = placeholder.Annotations[WriteFailureAnnotation]
		if placeholderErr != nil || !placeholderFound || placeholder.UID != accepted.PlaceholderUID ||
			!placeholderMatches(placeholder, accepted.PlaceholderUID) ||
			placeholder.Annotations[WriteSuccessAnnotation] != "true" ||
			placeholderHasFailure {
			return false
		}
	}
	if accepted.TerminalState == "" {
		evidence := terminalEvidence(placeholder, accepted.TargetUID, true)
		observed := s.clock()
		if err := s.store.UpdateAcceptedTerminal(ctx, accepted.SessionHash, accepted.RequestID, StateSucceeded, "", evidence, observed); err != nil {
			return false
		}
		accepted.TerminalState = StateSucceeded
		accepted.TerminalEvidence = evidence
	} else if accepted.TerminalState != StateSucceeded {
		return false
	}
	accepted.PlaceholderResourceVersion = placeholder.ResourceVersion
	return s.reclaimAccepted(ctx, accepted)
}

// reclaimAccepted reclaims a succeeded placeholder by its own UID/version and
// records the confirmed reclaim (KOSD-C-138).
func (s *Service) reclaimAccepted(ctx context.Context, accepted Accepted) bool {
	if accepted.SuccessReclaimedAt != nil {
		return true
	}
	if accepted.TerminalState != StateSucceeded {
		return false
	}
	if s.executor == nil {
		return false
	}
	install, failure := s.installation(ctx, StageExecute)
	if failure != nil {
		return false
	}
	if install.UID != accepted.InstallationUID || install.Declaration != accepted.Declaration {
		return false
	}
	bind := executionBindingFromAccepted(accepted, install)
	placeholder, found, err := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
	if err != nil {
		return false
	}
	if !found {
		// The success placeholder is already absent; its evidence was
		// retained before reclaim and the original UID no longer exists.
		return s.store.MarkSuccessReclaimed(ctx, accepted.SessionHash, accepted.RequestID, s.clock()) == nil
	}
	if placeholder.UID != accepted.PlaceholderUID {
		// A different same-name object does not block reclaim evidence of the
		// original placeholder UID.
		return s.store.MarkSuccessReclaimed(ctx, accepted.SessionHash, accepted.RequestID, s.clock()) == nil
	}
	_, placeholderHasFailure := placeholder.Annotations[WriteFailureAnnotation]
	if !placeholderMatches(placeholder, accepted.PlaceholderUID) ||
		placeholder.Annotations[WriteSuccessAnnotation] != "true" || placeholderHasFailure {
		return false
	}
	if err := s.executor.ReclaimPlaceholder(ctx, bind, accepted.Namespace, accepted.PlaceholderName,
		accepted.PlaceholderUID, placeholder.ResourceVersion); err != nil {
		return false
	}
	after, stillFound, err := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
	if err != nil {
		return false
	}
	if stillFound && after.UID == accepted.PlaceholderUID {
		return false
	}
	if err := s.store.MarkSuccessReclaimed(ctx, accepted.SessionHash, accepted.RequestID, s.clock()); err != nil {
		return false
	}
	return true
}

// recordFailure writes one confirmed stable failure annotation on the
// placeholder, reads it back, and only then persists the failed terminal
// evidence (KOSD-C-138). The failed placeholder is never reclaimed.
func (s *Service) recordFailure(ctx context.Context, accepted Accepted, install Installation, code string) {
	if accepted.TerminalState != "" || !validFailureCode(code) {
		return
	}
	placeholder, found, err := s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
	_, placeholderHasSuccess := placeholder.Annotations[WriteSuccessAnnotation]
	if err != nil || !found || placeholder.UID != accepted.PlaceholderUID ||
		!placeholderMatches(placeholder, accepted.PlaceholderUID) || placeholderHasSuccess {
		return
	}
	bind := executionBindingFromAccepted(accepted, install)
	existing, hasFailure := placeholder.Annotations[WriteFailureAnnotation]
	if hasFailure && existing != code {
		return
	}
	if !hasFailure {
		if err := s.executor.WriteTerminal(ctx, bind, accepted.Namespace, accepted.PlaceholderName,
			accepted.PlaceholderUID, placeholder.ResourceVersion, WriteFailureAnnotation, code); err != nil {
			return
		}
		placeholder, found, err = s.catalog.ReadDesktopEntry(ctx, accepted.Namespace, accepted.PlaceholderName)
		if err != nil || !found || placeholder.UID != accepted.PlaceholderUID {
			return
		}
	}
	_, placeholderHasSuccess = placeholder.Annotations[WriteSuccessAnnotation]
	if placeholder.Annotations[WriteFailureAnnotation] != code || placeholderHasSuccess {
		return
	}
	evidence := terminalEvidence(placeholder, accepted.TargetUID, false)
	if err := s.store.UpdateAcceptedTerminal(ctx, accepted.SessionHash, accepted.RequestID, StateFailed, code, evidence, s.clock()); err != nil {
		return
	}
}

// ReconcilePending retries pending accepted removals after a process restart
// or periodic wakeup (KOSD-C-138).
func (s *Service) ReconcilePending(ctx context.Context) {
	records, err := s.store.PendingAccepted(ctx)
	if err != nil {
		return
	}
	for _, record := range records {
		s.ExecuteAccepted(ctx, record.SessionHash, record.RequestID)
	}
}

// --- helpers ---

func bindingFor(install Installation, session identity.Session, entry DesktopEntry, app *Application) Binding {
	binding := Binding{
		InstallationUID: install.UID, Declaration: install.Declaration,
		SessionHash: session.TokenHash(), Username: session.Username, AccountID: session.AccountID,
		Operation: OperationDelete, Namespace: entry.Namespace, Resource: DesktopEntryResource,
		Name: entry.Name, TargetUID: entry.UID, TargetResourceVersion: entry.ResourceVersion,
	}
	if app != nil {
		binding.ApplicationGroup = api.Group
		binding.ApplicationKind = "Application"
		binding.ApplicationNamespace = app.Namespace
		binding.ApplicationName = app.Name
		binding.ApplicationUID = app.UID
		binding.ApplicationVersion = app.ResourceVersion
	}
	return binding
}

func bindingMatchesSession(binding Binding, session identity.Session) bool {
	return !session.MustChangePassword && binding.SessionHash != "" && binding.SessionHash == session.TokenHash() &&
		binding.Username == session.Username && binding.AccountID == session.AccountID &&
		binding.Operation == OperationDelete && binding.Resource == DesktopEntryResource
}

func acceptedMatchesBinding(accepted Accepted, binding Binding) bool {
	return accepted.SessionHash == binding.SessionHash && accepted.Username == binding.Username &&
		accepted.AccountID == binding.AccountID && accepted.InstallationUID == binding.InstallationUID &&
		accepted.Declaration == binding.Declaration && accepted.Operation == binding.Operation &&
		accepted.Namespace == binding.Namespace && accepted.Resource == binding.Resource &&
		accepted.Name == binding.Name && accepted.TargetUID == binding.TargetUID &&
		accepted.TargetResourceVersion == binding.TargetResourceVersion &&
		accepted.ApplicationGroup == binding.ApplicationGroup &&
		accepted.ApplicationKind == binding.ApplicationKind &&
		accepted.ApplicationNamespace == binding.ApplicationNamespace &&
		accepted.ApplicationName == binding.ApplicationName &&
		accepted.ApplicationUID == binding.ApplicationUID &&
		accepted.ApplicationVersion == binding.ApplicationVersion
}

func executionBinding(session identity.Session, install Installation) ExecutionBinding {
	return ExecutionBinding{
		Session: SessionIdentity{
			Username: session.Username, AccountID: session.AccountID,
			Role: string(session.Role), Hash: session.TokenHash(),
		},
		InstallationUID: install.UID, Extension: install.Extension, Declaration: install.Declaration,
	}
}

func executionSessionIdentity(accepted Accepted) SessionIdentity {
	return SessionIdentity{
		Username: accepted.Username, AccountID: accepted.AccountID, Hash: accepted.SessionHash,
	}
}

func executionBindingFromAccepted(accepted Accepted, install Installation) ExecutionBinding {
	return ExecutionBinding{
		Session: SessionIdentity{
			Username: accepted.Username, AccountID: accepted.AccountID,
			Role: string(write.RoleOwner), Hash: accepted.SessionHash,
		},
		InstallationUID: accepted.InstallationUID, Extension: install.Extension, Declaration: accepted.Declaration,
	}
}

func encodeBinding(binding Binding) string {
	data, err := json.Marshal(binding)
	if err != nil {
		return ""
	}
	return string(data)
}

func encodeAnnotations(annotations map[string]string) string {
	data, err := json.Marshal(annotations)
	if err != nil {
		return "{}"
	}
	return string(data)
}

func terminalEvidence(placeholder DesktopEntry, targetUID string, targetGone bool) string {
	evidence := map[string]any{
		"placeholderUID":             placeholder.UID,
		"placeholderResourceVersion": placeholder.ResourceVersion,
		"annotations":                placeholder.Annotations,
		"targetUID":                  targetUID,
		"targetUIDAbsent":            targetGone,
	}
	data, err := json.Marshal(evidence)
	if err != nil {
		return ""
	}
	return string(data)
}

func dispatchEvidence(accepted Accepted, install Installation, at time.Time) string {
	evidence := map[string]any{
		"installationUID":       accepted.InstallationUID,
		"declaration":           accepted.Declaration,
		"extension":             install.Extension,
		"executionIdentity":     "kos-extension-writer",
		"sessionHash":           accepted.SessionHash,
		"accountId":             accepted.AccountID,
		"placeholderUID":        accepted.PlaceholderUID,
		"placeholderName":       accepted.PlaceholderName,
		"targetUID":             accepted.TargetUID,
		"targetResourceVersion": accepted.TargetResourceVersion,
		"namespace":             accepted.Namespace,
		"name":                  accepted.Name,
		"dispatchedAt":          at.UTC().Format(time.RFC3339Nano),
	}
	data, err := json.Marshal(evidence)
	if err != nil {
		return ""
	}
	return string(data)
}

func failureCodeForOutcome(outcome DeleteOutcome) string {
	switch outcome {
	case DeleteForbidden:
		return FailureForbidden
	case DeleteTargetChanged:
		return FailureTargetChanged
	default:
		return FailureWriteUnavailable
	}
}

func validFailureCode(code string) bool {
	switch code {
	case FailureForbidden, FailureTargetChanged, FailureWriteUnavailable:
		return true
	default:
		return false
	}
}

func isPlaceholder(entry DesktopEntry) bool {
	if entry.Labels[PlaceholderLabel] == "true" {
		return true
	}
	if entry.Annotations[WriteOperationLabel] == WriteOperationRemoval {
		return true
	}
	return false
}

func placeholderMatches(entry DesktopEntry, expectedUID string) bool {
	if entry.UID == "" || entry.Name == "" || entry.Namespace == "" {
		return false
	}
	if entry.Labels[PlaceholderLabel] != "true" || entry.Annotations[WriteOperationLabel] != WriteOperationRemoval {
		return false
	}
	if len(entry.Spec) != 0 || len(entry.SpecApplication) != 0 || len(entry.Status) != 0 {
		return false
	}
	if entry.Owner != "" {
		return false
	}
	if expectedUID != "" && entry.UID != expectedUID {
		return false
	}
	_, success := entry.Annotations[WriteSuccessAnnotation]
	_, failure := entry.Annotations[WriteFailureAnnotation]
	if success && failure {
		return false
	}
	return true
}

// pendingPlaceholderMatches accepts only an unterminated placeholder when a
// name conflict is re-read during creation (KOSD-C-138): an object already
// carrying either terminal annotation is never adopted as ours.
func pendingPlaceholderMatches(entry DesktopEntry) bool {
	if !placeholderMatches(entry, "") {
		return false
	}
	_, success := entry.Annotations[WriteSuccessAnnotation]
	_, failure := entry.Annotations[WriteFailureAnnotation]
	return !success && !failure
}

func applicationRefMatches(ref *ApplicationRef, app *Application) bool {
	if ref == nil || app == nil {
		return false
	}
	if ref.Group == nil || ref.Kind == nil || ref.Namespace == nil || ref.Name == nil {
		return false
	}
	if *ref.Group != api.Group || *ref.Kind != "Application" ||
		*ref.Namespace != app.Namespace || *ref.Name != app.Name {
		return false
	}
	if ref.UID != nil && *ref.UID != app.UID {
		return false
	}
	return true
}

func applicationRefMatchesBinding(ref *ApplicationRef, binding Binding) bool {
	if ref == nil {
		return false
	}
	if ref.Group == nil || ref.Kind == nil || ref.Namespace == nil || ref.Name == nil {
		return false
	}
	if *ref.Group != api.Group || *ref.Kind != "Application" ||
		*ref.Namespace != binding.ApplicationNamespace || *ref.Name != binding.ApplicationName {
		return false
	}
	if ref.UID != nil && *ref.UID != binding.ApplicationUID {
		return false
	}
	return true
}

func sortedUnique(values []string) []string {
	seen := map[string]bool{}
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}
