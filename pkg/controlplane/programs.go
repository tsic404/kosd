package controlplane

import (
	"context"
	"net/http"
	"sort"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/endpoint"
	"github.com/tsic404/kosd/pkg/state"
)

// Web entry states of one installed program (KOSD-C-119). An instance without
// a published HTTP(S) endpoint is Unpublished; a published entry that is
// paused or whose certificate is not ready is Unavailable; an entry that the
// desktop can open now is Reachable.
const (
	// ProgramWebUnpublished reports an instance with no published HTTP(S)
	// endpoint.
	ProgramWebUnpublished = "Unpublished"
	// ProgramWebUnavailable reports a published entry that does not serve now.
	ProgramWebUnavailable = "Unavailable"
	// ProgramWebReachable reports a published entry the desktop can open.
	ProgramWebReachable = "Reachable"
)

// ProgramEntry is one published HTTP(S) endpoint of an installed program
// (KOSD-C-119). Only the endpoint reference and the address a launcher opens
// appear; the endpoint's own authentication still decides whether the address
// is usable, so visibility never stands in for it (KOSD-C-45).
type ProgramEntry struct {
	// Ref identifies the endpoint that publishes the entry.
	Ref ObjectRef `json:"ref"`
	// URL is the absolute address of the published entry.
	URL string `json:"url"`
	// State is ProgramWebUnavailable or ProgramWebReachable.
	State string `json:"state"`
	// Reason explains an unavailable entry; empty for a reachable one.
	Reason string `json:"reason,omitempty"`
}

// ProgramWeb is the Web entry set of one installed program (KOSD-C-119).
type ProgramWeb struct {
	// State is ProgramWebUnpublished, ProgramWebUnavailable or
	// ProgramWebReachable, judged over Entries.
	State string `json:"state"`
	// Reason explains an unpublished or unavailable set; empty when reachable.
	Reason string `json:"reason,omitempty"`
	// Entries are the instance's published HTTP(S) endpoints, ordered by
	// reference. An instance without one carries an empty list.
	Entries []ProgramEntry `json:"entries"`
}

// ProgramProjection is one installed program in the launch projection
// (KOSD-C-119). The reference is the stable instance identity: an endpoint
// resolves the same instance by its namespace and name, and two instances that
// share a name stay distinct because their namespaces differ.
type ProgramProjection struct {
	// Ref is the stable reference of the Application instance.
	Ref ObjectRef `json:"ref"`
	// UID is the stored identity of the Application, which a launcher keeps
	// instead of a reusable address.
	UID string `json:"uid"`
	// Name is the instance name.
	Name string `json:"name"`
	// Namespace is the namespace the instance object lives in.
	Namespace string `json:"namespace"`
	// Phase is the lifecycle phase the instance reports (KOSD-C-33). An
	// upgrade, rollback or uninstall keeps the instance and this value.
	Phase string `json:"phase"`
	// Web is the instance's Web entry set.
	Web ProgramWeb `json:"web"`
	// SourceType is C-53's source type of this item.
	SourceType string `json:"sourceType"`
	// ObservedAt is when the source observed this instance (KOSD-C-13).
	ObservedAt time.Time `json:"observedAt"`
	// Stale tells whether ObservedAt is older than StaleThreshold at read
	// time (KOSD-C-13).
	Stale bool `json:"stale"`
}

// ProgramSourceType is the C-53 source type of a program item: the instance is
// a cluster object, so its judgement is the object's fields and status.
const ProgramSourceType = "object"

// programListResponse is the launch projection (KOSD-C-119).
type programListResponse struct {
	// Items are the installed programs the session may see.
	Items []ProgramProjection `json:"items"`
}

// programInstanceKey groups the endpoints of one instance: an endpoint names
// its target application in its own namespace (KOSD-C-45).
type programInstanceKey struct {
	namespace string
	name      string
}

// handlePrograms reads the launch projection of installed programs
// (KOSD-C-119): every session-visible instance that reached Ready once, with
// the HTTP(S) entries its endpoints publish. Instances survive the upgrade,
// rollback and uninstall windows; an instance whose object is gone is no longer
// returned. A read the cluster cannot answer fails with its reason instead of
// an empty list (KOSD-C-12).
func (s *Server) handlePrograms(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	defer func() {
		if s.projectionLatency != nil {
			s.projectionLatency.Observe(time.Since(started))
		}
	}()
	applicationType, failure := resolveType("Application", "", s.extensions)
	if failure != nil {
		writeError(w, failure)
		return
	}
	endpointType, failure := resolveType("Endpoint", "", s.extensions)
	if failure != nil {
		writeError(w, failure)
		return
	}
	if _, failure := s.authorize(r.Context(), VerbRead,
		ObjectRef{Group: applicationType.Group, Kind: applicationType.Kind}, nil, nil); failure != nil {
		writeError(w, failure)
		return
	}
	applications, err := s.readSource.List(r.Context(), applicationType, "")
	if err != nil {
		writeError(w, s.clusterReadFailure(err, ObjectRef{Group: applicationType.Group, Kind: applicationType.Kind}))
		return
	}
	endpoints, err := s.readSource.List(r.Context(), endpointType, "")
	if err != nil {
		writeError(w, s.clusterReadFailure(err, ObjectRef{Group: endpointType.Group, Kind: endpointType.Kind}))
		return
	}
	items, failure := s.programs(r.Context(), applications, endpoints, applicationType, endpointType, s.now())
	if failure != nil {
		writeError(w, failure)
		return
	}
	writeJSON(w, http.StatusOK, programListResponse{Items: items})
}

// programs projects the stored applications and endpoints for one session
// (KOSD-C-119). The endpoint list is read once for the whole projection, so one
// page costs two reads regardless of the instance count.
func (s *Server) programs(ctx context.Context, applications, endpoints []ObservedObject, applicationType, endpointType ObjectType, now time.Time) ([]ProgramProjection, *Error) {
	entries := map[programInstanceKey][]ProgramEntry{}
	for _, observed := range endpoints {
		if placeholderOf(observed.Object) {
			continue
		}
		published, entry, failure := programEntryOf(observed.Object, endpointType)
		if failure != nil {
			return nil, failure
		}
		if !published {
			continue
		}
		key := programInstanceKey{
			namespace: nestedText(observed.Object, "metadata", "namespace"),
			name:      entry.targetApp,
		}
		entries[key] = append(entries[key], entry.entry)
	}
	items := make([]ProgramProjection, 0, len(applications))
	for _, observed := range applications {
		if placeholderOf(observed.Object) {
			continue
		}
		var stored v1beta1.Application
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(observed.Object, &stored); err != nil {
			ref := refOf(observed.Object, applicationType)
			s.log.Warn("installed program is unreadable", "application", ref.String(), "error", err)
			return nil, internal(StageRead, "已安装程序投影无法读取 "+ref.String())
		}
		if !launchable(stored.Status) {
			continue
		}
		ref := refOf(observed.Object, applicationType)
		visible, failure := s.visible(ctx, ref, observed.Object)
		if failure != nil {
			return nil, failure
		}
		if !visible {
			continue
		}
		instanceEntries := entries[programInstanceKey{namespace: ref.Namespace, name: ref.Name}]
		items = append(items, ProgramProjection{
			Ref:        ref,
			UID:        string(stored.UID),
			Name:       ref.Name,
			Namespace:  ref.Namespace,
			Phase:      stored.Status.Phase,
			Web:        programWeb(instanceEntries, programTargetReason(stored.Status)),
			SourceType: ProgramSourceType,
			ObservedAt: observed.ObservedAt.UTC(),
			Stale:      now.Sub(observed.ObservedAt) > StaleThreshold,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Namespace != items[j].Namespace {
			return items[i].Namespace < items[j].Namespace
		}
		return items[i].Name < items[j].Name
	})
	return items, nil
}

// launchable reports whether an application counts as an installed program
// (KOSD-C-119). The recorded baseline proves the instance completed an install
// or upgrade, so it stays visible while it upgrades, rolls back or uninstalls.
// A catalogue entry or an accepted install that never became Ready has no
// baseline and stays out. Ready and Uninstalling also count so an instance
// without a recorded baseline is not hidden while it is ready or being removed.
func launchable(status v1beta1.ApplicationStatus) bool {
	if status.Applied != nil {
		return true
	}
	return status.Phase == app.PhaseReady || status.Phase == app.PhaseUninstalling
}

// programWeb judges the Web entry set of one instance (KOSD-C-119): no
// published entry is Unpublished, an entry that serves now is Reachable, and
// the rest is Unavailable with the first entry's reason. targetReason carries
// why the target application does not serve its entries; when it is set, no
// entry is reachable whatever the endpoint's own conditions say.
func programWeb(entries []ProgramEntry, targetReason string) ProgramWeb {
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Ref.String() < entries[j].Ref.String()
	})
	if entries == nil {
		entries = []ProgramEntry{}
	}
	if targetReason != "" {
		for index := range entries {
			entries[index].State = ProgramWebUnavailable
			entries[index].Reason = targetReason
		}
	}
	web := ProgramWeb{Entries: entries}
	if len(entries) == 0 {
		web.State = ProgramWebUnpublished
		web.Reason = "该实例没有已发布的 HTTP(S) 入口"
		return web
	}
	for _, entry := range entries {
		if entry.State == ProgramWebReachable {
			web.State = ProgramWebReachable
			return web
		}
	}
	web.State = ProgramWebUnavailable
	web.Reason = entries[0].Reason
	return web
}

// programTargetReason reports why an application does not serve its Web
// entries (KOSD-C-08, KOSD-C-33, KOSD-C-119). An empty answer means the target
// serves: Degraded still reaches the site from part of its replicas, while
// Failed stops it and Unavailable or Unknown cannot confirm that it serves.
func programTargetReason(status v1beta1.ApplicationStatus) string {
	if status.Phase == app.PhaseFailed {
		return "应用处于 Failed 状态，入口暂不可用"
	}
	switch status.Health.State {
	case v1beta1.HealthStateHealthy, v1beta1.HealthStateDegraded:
		return ""
	case v1beta1.HealthStateUnavailable:
		return "应用当前不可用"
	default:
		return "应用状态未知，无法确认入口可访问"
	}
}

// programEntry is the projected form of one endpoint together with the target
// application it names.
type programEntry struct {
	targetApp string
	entry     ProgramEntry
}

// programEntryOf reports one endpoint's published Web entry (KOSD-C-119). Only
// an admitted HTTP(S) endpoint of the five shapes is published: KOSD-C-43
// gives an unadmitted entry no route object, so it never enters the projection.
// A published entry is Unavailable while its target application is paused
// (KOSD-C-66) or its certificate does not cover now (KOSD-C-46), and Reachable
// otherwise. The endpoint's own authentication is untouched.
func programEntryOf(object map[string]any, endpointType ObjectType) (bool, programEntry, *Error) {
	var stored v1beta1.Endpoint
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object, &stored); err != nil {
		ref := refOf(object, endpointType)
		return false, programEntry{}, internal(StageRead, "入口投影无法读取 "+ref.String())
	}
	if stored.Spec.Kind != v1beta1.EndpointKindHTTPHost && stored.Spec.Kind != v1beta1.EndpointKindHTTPPath {
		return false, programEntry{}, nil
	}
	if stored.Spec.Host == "" {
		return false, programEntry{}, nil
	}
	reconciled, found := state.Find(stored.Status.Conditions, api.ConditionReconciled)
	if !found || reconciled.Status != metav1.ConditionTrue {
		return false, programEntry{}, nil
	}
	scheme := "http"
	path := stored.Spec.Path
	if stored.Spec.Kind == v1beta1.EndpointKindHTTPHost || path == "" {
		path = "/"
	}
	if stored.Spec.TLS != nil {
		scheme = "https"
	}
	entry := ProgramEntry{
		Ref:   refOf(object, endpointType),
		URL:   scheme + "://" + stored.Spec.Host + path,
		State: ProgramWebReachable,
	}
	reasons := make([]string, 0, 2)
	if paused, ok := state.Find(stored.Status.Conditions, endpoint.ConditionApplicationPaused); ok && paused.Status == metav1.ConditionTrue {
		reasons = append(reasons, "应用已暂停")
	}
	if stored.Spec.TLS != nil {
		certificate, ready := state.Find(stored.Status.Conditions, endpoint.ConditionCertificateReady)
		if !ready || certificate.Status != metav1.ConditionTrue {
			reason := "证书未就绪"
			if ready && certificate.Message != "" {
				reason = certificate.Message
			}
			reasons = append(reasons, reason)
		}
	}
	if len(reasons) > 0 {
		entry.State = ProgramWebUnavailable
		entry.Reason = reasons[0]
	}
	return true, programEntry{targetApp: stored.Spec.TargetApp, entry: entry}, nil
}
