package writeexec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/tsic404/kosd/pkg/legacyremoval"
)

// LegacyExecutor is the trusted entry's client for the KOSD-C-138 single-object
// legacy removal operations. The executor independently verifies the bound
// session, account, role, declaration and install instance before it submits
// any write (KOSD-C-103, KOSD-C-104).
type LegacyExecutor struct {
	URL             string
	CallerToken     string
	CallerTokenFile string
	HTTP            *http.Client
}

var _ legacyremoval.Executor = (*LegacyExecutor)(nil)
var _ legacyremoval.RecoverDeleteOutcome = (*LegacyExecutor)(nil)

// executorAnswer is the decoded JSON answer of one executor request.
type executorAnswer struct {
	status     int
	decoded    bool
	uid        string
	outcome    string
	found      bool
	generation int64
	code       string
	message    string
}

func (c *LegacyExecutor) request(verb Verb, bind legacyremoval.ExecutionBinding) Request {
	return Request{
		Verb:        verb,
		SessionHash: bind.Session.Hash,
		Username:    bind.Session.Username,
		AccountID:   bind.Session.AccountID,
		Role:        bind.Session.Role,
		Extension:   bind.Extension,
		InstallUID:  bind.InstallationUID,
		Declaration: bind.Declaration,
		Group:       legacyremoval.DesktopEntryGroup,
		Version:     "v1",
		Kind:        legacyremoval.DesktopEntryKind,
		Resource:    legacyremoval.DesktopEntryResource,
		Namespaced:  true,
	}
}

func (c *LegacyExecutor) send(ctx context.Context, request Request) (executorAnswer, error) {
	if c == nil || c.URL == "" {
		return executorAnswer{}, errors.New("writeexec: executor URL is not configured")
	}
	request.Seal()
	body, err := json.Marshal(request)
	if err != nil {
		return executorAnswer{}, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+Path, bytes.NewReader(body))
	if err != nil {
		return executorAnswer{}, err
	}
	caller := c.CallerToken
	if c.CallerTokenFile != "" {
		raw, readErr := os.ReadFile(c.CallerTokenFile)
		if readErr != nil {
			return executorAnswer{}, readErr
		}
		caller = strings.TrimSpace(string(raw))
	}
	if caller == "" {
		return executorAnswer{}, errors.New("writeexec: caller token is empty")
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Authorization", "Bearer "+caller)
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	response, err := client.Do(httpRequest)
	if err != nil {
		return executorAnswer{}, err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return executorAnswer{status: response.StatusCode}, err
	}
	var answer struct {
		UID        string `json:"uid"`
		Outcome    string `json:"outcome"`
		Found      bool   `json:"found"`
		Generation int64  `json:"generation"`
		Error      struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	decoded := false
	if len(payload) > 0 {
		if decodeErr := json.Unmarshal(payload, &answer); decodeErr == nil {
			decoded = true
		}
	}
	return executorAnswer{
		status: response.StatusCode, decoded: decoded, uid: answer.UID, outcome: answer.Outcome,
		found: answer.Found, generation: answer.Generation, code: answer.Error.Code, message: answer.Error.Message,
	}, nil
}

// CreatePlaceholder asks the executor to create and return the UID of one
// independent placeholder object (KOSD-C-138).
func (c *LegacyExecutor) CreatePlaceholder(ctx context.Context, bind legacyremoval.ExecutionBinding, namespace, name string) (string, error) {
	request := c.request(VerbPlaceholderCreate, bind)
	request.Namespace = namespace
	request.Name = name
	answer, err := c.send(ctx, request)
	if err != nil {
		return "", err
	}
	switch answer.status {
	case http.StatusOK, http.StatusAccepted:
		if !answer.decoded || answer.uid == "" {
			// The storage may have accepted the create even when the answer
			// is unreadable: keep the reservation for the original request ID
			// instead of releasing it (KOSD-C-138).
			return "", legacyremoval.ErrPlaceholderOutcomeUnknown
		}
		return answer.uid, nil
	case http.StatusConflict:
		if answer.code == "name_taken" || answer.code == "conflict" {
			return "", legacyremoval.ErrPlaceholderNameTaken
		}
		return "", legacyremoval.ErrPlaceholderNameTaken
	case http.StatusForbidden:
		return "", legacyremoval.ErrAuthorityDenied
	case http.StatusUnauthorized:
		return "", legacyremoval.ErrAuthorityDenied
	case http.StatusServiceUnavailable:
		// Only a decoded, explicit "unavailable" is a confirmed pre-submit
		// refusal. "outcome_unknown", an empty or malformed body and any
		// unrecognized 503 may follow a committed storage create, so the
		// caller keeps the reservation instead of releasing it (KOSD-C-138).
		if answer.decoded && answer.code == codeUnavailable {
			return "", legacyremoval.ErrExecutorUnavailable
		}
		return "", legacyremoval.ErrPlaceholderOutcomeUnknown
	case http.StatusUnprocessableEntity, http.StatusBadRequest:
		return "", legacyremoval.ErrExecutorUnavailable
	default:
		return "", errors.New("writeexec: placeholder create failed")
	}
}

// DeleteTarget submits the one bound delete with the original UID and
// resourceVersion preconditions (KOSD-C-138).
func (c *LegacyExecutor) DeleteTarget(ctx context.Context, bind legacyremoval.ExecutionBinding, namespace, name, uid, resourceVersion, dispatchEvidence string) (legacyremoval.DeleteOutcome, error) {
	request := c.request(VerbDelete, bind)
	request.Namespace = namespace
	request.Name = name
	request.UID = uid
	request.ResourceVersion = resourceVersion
	request.DispatchEvidence = dispatchEvidence
	if dispatchEvidence != "" {
		// Register the immutable stage in the shared ledger before the one
		// delete may be permitted; a ledger anomaly never becomes a target
		// change or a resend (KOSD-C-105, KOSD-C-138).
		registration := request
		registration.Verb = VerbWriteRegister
		registration.OutcomeVerb = VerbDelete
		registered, err := c.send(ctx, registration)
		if err != nil {
			return legacyremoval.DeleteUnknown, err
		}
		if registered.status != http.StatusOK || registered.generation == 0 {
			return legacyremoval.DeleteUnknown, nil
		}
		request.Generation = registered.generation
	}
	answer, err := c.send(ctx, request)
	if err != nil {
		return legacyremoval.DeleteUnknown, err
	}
	switch answer.status {
	case http.StatusOK, http.StatusAccepted:
		return legacyremoval.DeleteSucceeded, nil
	case http.StatusForbidden:
		return legacyremoval.DeleteForbidden, nil
	case http.StatusUnauthorized:
		return legacyremoval.DeleteForbidden, nil
	case http.StatusConflict:
		// A ledger binding conflict or unreadable outcome is not proof that
		// the original target changed; keep the accepted removal on its
		// original acceptance-unknown path instead of reporting a target
		// change (KOSD-C-105, KOSD-C-138).
		if answer.decoded && (answer.code == "binding_conflict" || answer.code == codeOutcomeUnknown) {
			return legacyremoval.DeleteUnknown, nil
		}
		return legacyremoval.DeleteTargetChanged, nil
	case http.StatusNotFound:
		return legacyremoval.DeleteTargetChanged, nil
	case http.StatusUnprocessableEntity, http.StatusBadRequest:
		return legacyremoval.DeleteUnavailable, nil
	case http.StatusServiceUnavailable:
		// A generic executor failure may follow a submitted delete; the caller
		// must not mark the request failed or resend the delete (KOSD-C-138).
		return legacyremoval.DeleteUnknown, nil
	default:
		return legacyremoval.DeleteUnknown, errors.New("writeexec: delete returned an unknown answer")
	}
}

// RecoverDeleteOutcome asks the executor for the storage answer it recorded for
// the one recorded dispatch, without re-sending the delete (KOSD-C-138).
func (c *LegacyExecutor) RecoverDeleteOutcome(ctx context.Context, bind legacyremoval.ExecutionBinding, namespace, name, uid, resourceVersion, dispatchEvidence string) (legacyremoval.DeleteOutcome, bool, error) {
	request := c.request(VerbDeleteOutcome, bind)
	request.Namespace = namespace
	request.Name = name
	request.UID = uid
	request.ResourceVersion = resourceVersion
	request.DispatchEvidence = dispatchEvidence
	answer, err := c.send(ctx, request)
	if err != nil {
		return legacyremoval.DeleteUnknown, false, err
	}
	if answer.status != http.StatusOK || !answer.found {
		return legacyremoval.DeleteUnknown, false, nil
	}
	outcome := legacyremoval.DeleteOutcome(answer.outcome)
	switch outcome {
	case legacyremoval.DeleteSucceeded, legacyremoval.DeleteForbidden,
		legacyremoval.DeleteTargetChanged, legacyremoval.DeleteUnavailable,
		legacyremoval.DeleteUnknown:
		return outcome, true, nil
	default:
		return legacyremoval.DeleteUnknown, false, nil
	}
}

// WriteTerminal records one mutually exclusive terminal annotation on the
// original placeholder by its UID and resourceVersion precondition
// (KOSD-C-138).
func (c *LegacyExecutor) WriteTerminal(ctx context.Context, bind legacyremoval.ExecutionBinding, namespace, name, uid, resourceVersion, annotation, value string) error {
	request := c.request(VerbFailure, bind)
	if annotation == legacyremoval.WriteSuccessAnnotation {
		request.Verb = VerbSuccess
	} else {
		request.Failure = value
	}
	request.Namespace = namespace
	request.Placeholder = name
	request.PlaceholderUID = uid
	request.PlaceholderResourceVersion = resourceVersion
	answer, err := c.send(ctx, request)
	if err != nil {
		return err
	}
	switch answer.status {
	case http.StatusOK, http.StatusAccepted:
		return nil
	case http.StatusForbidden:
		return legacyremoval.ErrAuthorityDenied
	default:
		return errors.New("writeexec: terminal annotation failed")
	}
}

// ReclaimPlaceholder removes a succeeded placeholder by its own UID and
// resourceVersion precondition (KOSD-C-138).
func (c *LegacyExecutor) ReclaimPlaceholder(ctx context.Context, bind legacyremoval.ExecutionBinding, namespace, name, uid, resourceVersion string) error {
	request := c.request(VerbPlaceholderReclaim, bind)
	request.Namespace = namespace
	request.Name = name
	request.UID = uid
	request.ResourceVersion = resourceVersion
	answer, err := c.send(ctx, request)
	if err != nil {
		return err
	}
	switch answer.status {
	case http.StatusOK, http.StatusAccepted, http.StatusNotFound:
		return nil
	default:
		return errors.New("writeexec: placeholder reclaim failed")
	}
}
