package controlplane

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The panel host serves the terminal page's session and target items from the
// same process that owns the sessions (KOSD-C-90, KOSD-C-95). These reads are
// the internal Go seam for that host; they add no HTTP route and no field to an
// external contract.

// TerminalSessionView is one terminal session as the panel's terminal page
// reads it (KOSD-C-90). It mirrors the status read's view so the page and the
// session surface cannot disagree about a session's state.
type TerminalSessionView struct {
	SessionID          string         `json:"sessionId"`
	TargetType         string         `json:"targetType"`
	TargetID           string         `json:"targetId"`
	TargetUID          string         `json:"targetUid"`
	Namespace          string         `json:"namespace"`
	Container          string         `json:"container"`
	ExecutionIdentity  string         `json:"executionIdentity"`
	State              string         `json:"state"`
	Reason             string         `json:"reason,omitempty"`
	ExpiresAt          time.Time      `json:"expiresAt"`
	IdleTimeoutMinutes int            `json:"idleTimeoutMinutes"`
	Limits             terminalLimits `json:"limits"`
	Usage              terminalUsage  `json:"usage"`
}

// TerminalSessions lists every session one account holds, oldest first. The
// page shows an account its own sessions and nothing else (KOSD-C-90).
func (s *Server) TerminalSessions(account string) []TerminalSessionView {
	if s.terminal == nil || account == "" {
		return []TerminalSessionView{}
	}
	sessions := s.terminal.registry.snapshot()
	views := make([]TerminalSessionView, 0, len(sessions))
	for _, session := range sessions {
		if session.account != account {
			continue
		}
		views = append(views, terminalSessionViewOf(s.terminal.view(session)))
	}
	return views
}

// terminalSessionViewOf renders the status read's view as the page's view. The
// field sets are identical, so one conversion keeps them in step.
func terminalSessionViewOf(view terminalView) TerminalSessionView {
	return TerminalSessionView{
		SessionID:          view.SessionID,
		TargetType:         view.TargetType,
		TargetID:           view.TargetID,
		TargetUID:          view.TargetUID,
		Namespace:          view.Namespace,
		Container:          view.Container,
		ExecutionIdentity:  view.ExecutionIdentity,
		State:              view.State,
		Reason:             view.Reason,
		ExpiresAt:          view.ExpiresAt,
		IdleTimeoutMinutes: view.IdleTimeoutMinutes,
		Limits:             view.Limits,
		Usage:              view.Usage,
	}
}

// TerminalAuditEvents reads one session's audit events, oldest first
// (KOSD-C-96). The page only ever asks for a session the caller holds; the
// audit trail still bounds the read.
func (s *Server) TerminalAuditEvents(ctx context.Context, sessionID string, limit int) ([]TerminalEvent, error) {
	if s.terminal == nil || s.terminal.config.Audit == nil || sessionID == "" {
		return []TerminalEvent{}, nil
	}
	if limit < 1 {
		limit = terminalAuditPageSize
	}
	events, _, err := s.terminal.config.Audit.Read(ctx, sessionID, 0, limit)
	if err != nil {
		return nil, err
	}
	return events, nil
}

// PodCandidate is one Pod a page may name as a terminal target (KOSD-C-76,
// KOSD-C-95): the immutable identity the session binds and the container names
// it may select.
type PodCandidate struct {
	// Namespace is the Pod's namespace.
	Namespace string
	// Name is the Pod's name.
	Name string
	// UID is the Pod's immutable identity.
	UID string
	// Containers are the Pod's container names in spec order.
	Containers []string
	// ObservedAt is when the cluster source observed the Pod (KOSD-C-13).
	ObservedAt time.Time
}

// ApplicationPodCandidates lists the Pods one application's own rendered
// workloads control, using the same projection the Pod view serves
// (KOSD-C-76). The caller has already judged the session's write permission on
// the application; this read adds no second filter and no route.
func (s *Server) ApplicationPodCandidates(ctx context.Context, namespace, name string) ([]PodCandidate, *Error) {
	applicationType, failure := resolveType("Application", "", s.extensions)
	if failure != nil {
		return nil, failure
	}
	observed, err := s.source.Get(ctx, applicationType, namespace, name)
	if err != nil {
		return nil, s.clusterReadFailure(err, ObjectRef{
			Group: applicationType.Group, Kind: applicationType.Kind, Namespace: namespace, Name: name,
		})
	}
	pods, err := s.applicationPods(ctx, observed.Object)
	if err != nil {
		return nil, s.clusterReadFailure(err, ObjectRef{
			Group: applicationType.Group, Kind: applicationType.Kind, Namespace: namespace, Name: name,
		})
	}
	candidates := make([]PodCandidate, 0, len(pods))
	for _, pod := range pods {
		candidates = append(candidates, PodCandidate{
			Namespace:  pod.Namespace,
			Name:       pod.Name,
			UID:        nestedText(pod.Object, "metadata", "uid"),
			Containers: containerNames(pod.Object),
			ObservedAt: pod.ObservedAt,
		})
	}
	return candidates, nil
}

// containerNames reads one Pod's container names in spec order.
func containerNames(pod map[string]any) []string {
	containers, _, _ := unstructured.NestedSlice(pod, "spec", "containers")
	names := make([]string, 0, len(containers))
	for _, container := range containers {
		record, ok := container.(map[string]any)
		if !ok {
			continue
		}
		if name, ok := record["name"].(string); ok && name != "" {
			names = append(names, name)
		}
	}
	return names
}
