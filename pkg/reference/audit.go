package reference

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
)

// AuditTerminal reads the running kernel's audit record of one request (C-101).
// The admission response names its pending record in the request's audit
// annotations, so the same request's ResponseComplete event carries both the
// identifier and the final status. The admission layer prefixes an annotation
// with the webhook entry that set it, so the record is found by the annotation's
// name part, not by the bare key.
//
// Only a storage terminal counts: 2xx committed the write, 4xx refused it before
// it could commit. A timeout, a 5xx, a missing status or a rotated-away record is
// unknown, not a failure and never a release.
type AuditTerminal struct {
	// Path is the running kernel's audit log file.
	Path string
}

// auditEvent is the part of one audit event the terminal reads.
type auditEvent struct {
	AuditID        string            `json:"auditID"`
	Stage          string            `json:"stage"`
	Annotations    map[string]string `json:"annotations"`
	ResponseStatus struct {
		Code int `json:"code"`
	} `json:"responseStatus"`
}

// Outcome implements Terminal.
func (t AuditTerminal) Outcome(_ context.Context, requestID string) (Outcome, bool, error) {
	if t.Path == "" {
		return Outcome{}, false, nil
	}
	file, err := os.Open(t.Path)
	if errors.Is(err, os.ErrNotExist) {
		return Outcome{}, false, nil
	}
	if err != nil {
		return Outcome{}, false, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		event := auditEvent{}
		if err := json.Unmarshal(line, &event); err != nil {
			continue
		}
		if event.Stage != "ResponseComplete" || !namesRequest(event, requestID) {
			continue
		}
		code := event.ResponseStatus.Code
		switch {
		case code >= 200 && code < 300:
			return Outcome{Committed: true}, true, nil
		case code >= 400 && code < 500:
			return Outcome{Rejected: true}, true, nil
		default:
			// A timeout filter answers 504 before the inner handler has
			// necessarily finished, so a 5xx cannot prove the write did not
			// land (C-101). Keep it unknown.
			return Outcome{}, false, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return Outcome{}, false, err
	}
	return Outcome{}, false, nil
}

// namesRequest reports whether one audit event identifies the request. The
// audit event's auditID carries the Audit-ID header the storage request was
// sent with; the admission layer additionally stores the annotation as
// "<webhook entry>/kos-reference-request".
func namesRequest(event auditEvent, requestID string) bool {
	if requestID == "" {
		return false
	}
	if event.AuditID == requestID {
		return true
	}
	for key, value := range event.Annotations {
		if value != requestID {
			continue
		}
		if key == WebhookAnnotation || strings.HasSuffix(key, "/"+WebhookAnnotation) {
			return true
		}
	}
	return false
}
