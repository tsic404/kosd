package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/tsic404/kosd/api"
)

// fakeMaintenance drives the four node-maintenance steps and records how the
// API called them (C-65).
type fakeMaintenance struct {
	preflight func(ctx context.Context, request MaintenanceRequest) (MaintenanceReport, *Error)
	cordon    func(ctx context.Context, request MaintenanceRequest, actor string) (MaintenanceReport, bool, *Error)
	drain     func(ctx context.Context, node, actor string) (MaintenanceDrain, *Error)
	restore   func(ctx context.Context, node, actor string) *Error

	calls    []string
	requests []MaintenanceRequest
	actors   []string
}

// Preflight implements NodeMaintenance.
func (f *fakeMaintenance) Preflight(ctx context.Context, request MaintenanceRequest) (MaintenanceReport, *Error) {
	f.calls = append(f.calls, "preflight")
	f.requests = append(f.requests, request)
	if f.preflight == nil {
		return MaintenanceReport{}, nil
	}
	return f.preflight(ctx, request)
}

// Cordon implements NodeMaintenance.
func (f *fakeMaintenance) Cordon(ctx context.Context, request MaintenanceRequest, actor string) (MaintenanceReport, bool, *Error) {
	f.calls = append(f.calls, "cordon")
	f.requests = append(f.requests, request)
	f.actors = append(f.actors, actor)
	if f.cordon == nil {
		return MaintenanceReport{Node: request.Node}, true, nil
	}
	return f.cordon(ctx, request, actor)
}

// Drain implements NodeMaintenance.
func (f *fakeMaintenance) Drain(ctx context.Context, node, actor string) (MaintenanceDrain, *Error) {
	f.calls = append(f.calls, "drain")
	f.requests = append(f.requests, MaintenanceRequest{Node: node})
	f.actors = append(f.actors, actor)
	if f.drain == nil {
		return MaintenanceDrain{Node: node}, nil
	}
	return f.drain(ctx, node, actor)
}

// Restore implements NodeMaintenance.
func (f *fakeMaintenance) Restore(ctx context.Context, node, actor string) *Error {
	f.calls = append(f.calls, "restore")
	f.requests = append(f.requests, MaintenanceRequest{Node: node})
	f.actors = append(f.actors, actor)
	if f.restore == nil {
		return nil
	}
	return f.restore(ctx, node, actor)
}

// maintenanceHider hides the objects a case names from the read predicate
// (C-59) and records what the seam judged.
type maintenanceHider struct {
	hidden   map[ObjectRef]bool
	requests []Request
}

// Decide implements Authorizer.
func (h *maintenanceHider) Decide(_ context.Context, request Request) (Grant, error) {
	h.requests = append(h.requests, request)
	if h.hidden[request.Ref] {
		return Grant{}, ErrHidden
	}
	return Grant{}, nil
}

// maintenanceServer builds the API over the given maintenance flow.
func maintenanceServer(t *testing.T, flow NodeMaintenance, tune func(*Config)) *Server {
	t.Helper()
	config := Config{
		Dynamic:     seededDynamic(t),
		Source:      &fakeSource{},
		Authorizer:  AllowAll{},
		Maintenance: flow,
	}
	if tune != nil {
		tune(&config)
	}
	server, err := New(config)
	if err != nil {
		t.Fatalf("build control plane: %v", err)
	}
	t.Cleanup(server.Close)
	return server
}

// TestMaintenancePreflight__answers_the_report_and_reads_only covers
// KOSD-TC-121 and C-65: the preflight returns the flow's report, judged as a
// read of the node, and writes nothing.
func TestMaintenancePreflight__answers_the_report_and_reads_only(t *testing.T) {
	flow := &fakeMaintenance{preflight: func(context.Context, MaintenanceRequest) (MaintenanceReport, *Error) {
		return MaintenanceReport{
			Node:         "node-a",
			Applications: []string{"apps/shop"},
			Volumes:      []string{"apps/data"},
			Downtime:     "15m",
		}, nil
	}}
	seam := &maintenanceHider{}
	server := maintenanceServer(t, flow, func(config *Config) {
		config.Authorizer = seam
		config.Source = &fakeSource{objects: []ObservedObject{
			observe(object("Application", "apps", "shop", nil, nil)),
		}}
	})

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance/preflight",
		[]byte(`{"node":"node-a","downtime":"15m"}`))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	answer := struct {
		Preflight *MaintenanceReport `json:"preflight"`
	}{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the preflight answer %q: %v", recorder.Body, err)
	}
	if answer.Preflight == nil {
		t.Fatalf("the answer carries no preflight: %s", recorder.Body)
	}
	if answer.Preflight.Node != "node-a" || answer.Preflight.Downtime != "15m" {
		t.Fatalf("report = %+v, want the requested node and downtime", answer.Preflight)
	}
	if len(answer.Preflight.Applications) != 1 || answer.Preflight.Applications[0] != "apps/shop" {
		t.Fatalf("report applications = %v, want the visible application", answer.Preflight.Applications)
	}
	if len(flow.calls) != 1 || flow.calls[0] != "preflight" {
		t.Fatalf("flow calls = %v, want one preflight", flow.calls)
	}
	if flow.requests[0].Node != "node-a" || flow.requests[0].Downtime != "15m" {
		t.Fatalf("flow request = %+v, want node-a/15m", flow.requests[0])
	}
	if len(seam.requests) != 2 {
		t.Fatalf("seam requests = %+v, want the node read and the visibility filter", seam.requests)
	}
	judged := seam.requests[0]
	if judged.Verb != VerbRead || judged.Ref.Group != api.Group || judged.Ref.Kind != "Node" || judged.Ref.Name != "node-a" {
		t.Fatalf("judged = %+v, want a read of Node/node-a", judged)
	}
	if judged.Ref.Namespace != "" {
		t.Fatalf("node reference namespace = %q, want empty", judged.Ref.Namespace)
	}
	if filtered := seam.requests[1]; !filtered.Filter || filtered.Ref.Kind != "Application" {
		t.Fatalf("second judgement = %+v, want the application visibility filter", filtered)
	}
}

// TestMaintenancePreflight__drops_applications_the_session_may_not_see covers
// C-59: the report names what maintenance would stop, so an application hidden
// from the session, gone from the cluster, or unnameable is left out.
func TestMaintenancePreflight__drops_applications_the_session_may_not_see(t *testing.T) {
	flow := &fakeMaintenance{preflight: func(context.Context, MaintenanceRequest) (MaintenanceReport, *Error) {
		return MaintenanceReport{
			Node:         "node-a",
			Applications: []string{"apps/visible", "apps/hidden", "apps/gone", "unscoped"},
			Undetermined: []MaintenanceUndetermined{
				{Item: "visible", Reason: "unknown", Ref: &ObjectRef{
					Group: api.Group, Kind: "Application", Namespace: "apps", Name: "visible"}},
				{Item: "hidden", Reason: "unknown", Ref: &ObjectRef{
					Group: api.Group, Kind: "Application", Namespace: "apps", Name: "hidden"}},
				{Item: "node", Reason: "unknown", Ref: &ObjectRef{
					Group: api.Group, Kind: "Node", Name: "node-a"}},
			},
		}, nil
	}}
	seam := &maintenanceHider{hidden: map[ObjectRef]bool{
		{Group: api.Group, Kind: "Application", Namespace: "apps", Name: "hidden"}: true,
	}}
	server := maintenanceServer(t, flow, func(config *Config) {
		config.Authorizer = seam
		config.Source = &fakeSource{objects: []ObservedObject{
			observe(object("Application", "apps", "visible", nil, nil)),
			observe(object("Application", "apps", "hidden", nil, nil)),
		}}
	})

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance/preflight",
		[]byte(`{"node":"node-a"}`))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusOK, recorder.Body)
	}
	answer := struct {
		Preflight MaintenanceReport `json:"preflight"`
	}{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the preflight answer: %v", err)
	}
	if len(answer.Preflight.Applications) != 1 || answer.Preflight.Applications[0] != "apps/visible" {
		t.Fatalf("applications = %v, want only the visible one", answer.Preflight.Applications)
	}
	items := make([]string, 0, len(answer.Preflight.Undetermined))
	for _, item := range answer.Preflight.Undetermined {
		items = append(items, item.Item)
	}
	if len(items) != 2 || items[0] != "visible" || items[1] != "node" {
		t.Fatalf("undetermined = %v, want the visible application and the node", items)
	}
}

// TestMaintenanceRoutesWithoutAFlow__answer_not_found covers C-65: a deployment
// without the flow serves no maintenance entry, and each entry says so.
func TestMaintenanceRoutesWithoutAFlow__answer_not_found(t *testing.T) {
	server := maintenanceServer(t, nil, nil)
	for name, call := range map[string]struct {
		method string
		target string
	}{
		"preflight": {http.MethodPost, "/api/v1/node-maintenance/preflight"},
		"start":     {http.MethodPost, "/api/v1/node-maintenance"},
		"drain":     {http.MethodPost, "/api/v1/node-maintenance/drain"},
		"restore":   {http.MethodDelete, "/api/v1/node-maintenance/node-a"},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := routingCall(t, server, call.method, call.target, []byte(`{"node":"node-a"}`))
			if recorder.Code != http.StatusNotFound {
				t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusNotFound, recorder.Body)
			}
			if failure := routingFailure(t, recorder); failure.Code != CodeNotFound {
				t.Fatalf("failure = %+v, want not_found", failure)
			}
		})
	}
}

// TestMaintenanceRequest__reads_the_page_action_target_from_the_query covers
// C-65: the page action names its target in the path template, so node and
// downtime arrive as query parameters and work without a body.
func TestMaintenanceRequest__reads_the_page_action_target_from_the_query(t *testing.T) {
	flow := &fakeMaintenance{}
	server := maintenanceServer(t, flow, nil)

	recorder := routingCall(t, server, http.MethodPost,
		"/api/v1/node-maintenance/drain?node=node-a", nil)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusAccepted, recorder.Body)
	}
	if len(flow.calls) != 1 || flow.calls[0] != "drain" || flow.requests[0].Node != "node-a" {
		t.Fatalf("flow = calls %v requests %+v, want one drain of node-a", flow.calls, flow.requests)
	}
}

// TestMaintenanceRequestWithAnUnknownField__is_refused covers KOSD-TC-121 and
// C-55: no forced drain exists, so a field the model does not define is refused
// before the flow runs.
func TestMaintenanceRequestWithAnUnknownField__is_refused(t *testing.T) {
	flow := &fakeMaintenance{}
	server := maintenanceServer(t, flow, nil)

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance",
		[]byte(`{"node":"node-a","force":true}`))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	if failure := routingFailure(t, recorder); failure.Code != CodeInvalidRequest {
		t.Fatalf("failure = %+v, want invalid_request", failure)
	}
	if len(flow.calls) != 0 {
		t.Fatalf("flow calls = %v, want the request refused before the flow", flow.calls)
	}
}

// TestMaintenanceRequestWithABadEstimate__is_refused covers C-55/C-65: the
// downtime must be a duration Go parses and must not be negative.
func TestMaintenanceRequestWithABadEstimate__is_refused(t *testing.T) {
	for name, body := range map[string]string{
		"unparsable": `{"node":"node-a","downtime":"soon"}`,
		"negative":   `{"node":"node-a","downtime":"-5m"}`,
	} {
		t.Run(name, func(t *testing.T) {
			flow := &fakeMaintenance{}
			server := maintenanceServer(t, flow, nil)
			recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance", []byte(body))
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
			}
			if failure := routingFailure(t, recorder); failure.Code != CodeInvalidField {
				t.Fatalf("failure = %+v, want invalid_field", failure)
			}
			if len(flow.calls) != 0 {
				t.Fatalf("flow calls = %v, want the request refused", flow.calls)
			}
		})
	}
}

// TestMaintenanceRequestWithoutANode__is_refused covers C-65: the node is the
// object every step moves, so no step starts without it.
func TestMaintenanceRequestWithoutANode__is_refused(t *testing.T) {
	server := maintenanceServer(t, &fakeMaintenance{}, nil)
	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance", []byte(`{}`))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusBadRequest, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeInvalidField || failure.Message != "node 必填" {
		t.Fatalf("failure = %+v, want the missing node reported", failure)
	}
}

// TestMaintenanceStart__accepts_the_cordon_and_names_the_node covers
// KOSD-TC-121 and C-65: the cordon answer is acceptance plus the preflight the
// node carries, attributed to the resolved actor.
func TestMaintenanceStart__accepts_the_cordon_and_names_the_node(t *testing.T) {
	flow := &fakeMaintenance{cordon: func(_ context.Context, request MaintenanceRequest, _ string) (MaintenanceReport, bool, *Error) {
		return MaintenanceReport{Node: request.Node, Applications: []string{"apps/shop"}, Downtime: request.Downtime}, true, nil
	}}
	server := maintenanceServer(t, flow, func(config *Config) {
		config.Actor = func(context.Context) string { return "alice" }
	})

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance",
		[]byte(`{"node":"node-a","downtime":"15m"}`))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusAccepted, recorder.Body)
	}
	answer := maintenanceResponse{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the maintenance answer: %v", err)
	}
	if !answer.Accepted {
		t.Fatalf("answer = %+v, want acceptance", answer)
	}
	if answer.Ref.Kind != "Node" || answer.Ref.Name != "node-a" || answer.Ref.Namespace != "" {
		t.Fatalf("ref = %+v, want Node/node-a", answer.Ref)
	}
	if answer.Preflight == nil || answer.Preflight.Downtime != "15m" {
		t.Fatalf("preflight = %+v, want the reported downtime", answer.Preflight)
	}
	if len(flow.actors) != 1 || flow.actors[0] != "alice" {
		t.Fatalf("actors = %v, want the resolved actor", flow.actors)
	}
}

// TestMaintenanceStartRefusedByTheFlow__answers_the_flow_conflict covers
// KOSD-TC-176 and C-65: the flow's refusal keeps its stable code and names the
// node it refused.
func TestMaintenanceStartRefusedByTheFlow__answers_the_flow_conflict(t *testing.T) {
	flow := &fakeMaintenance{cordon: func(_ context.Context, request MaintenanceRequest, _ string) (MaintenanceReport, bool, *Error) {
		return MaintenanceReport{}, false, conflict(maintenanceRef(request.Node),
			"preflight has undetermined items", nil)
	}}
	server := maintenanceServer(t, flow, nil)

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance",
		[]byte(`{"node":"node-a"}`))
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusConflict, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeConflict || failure.Object == nil || failure.Object.Kind != "Node" || failure.Object.Name != "node-a" {
		t.Fatalf("failure = %+v, want a conflict naming Node/node-a", failure)
	}
}

// TestMaintenanceDrain__answers_the_drain_report covers KOSD-TC-121 and C-65:
// the drain answer names what moved and what stayed, and the step is attributed.
func TestMaintenanceDrain__answers_the_drain_report(t *testing.T) {
	flow := &fakeMaintenance{drain: func(_ context.Context, node, _ string) (MaintenanceDrain, *Error) {
		return MaintenanceDrain{
			Node:    node,
			Evicted: []string{"apps/cache-1"},
			Retained: []MaintenanceRetained{
				{Pod: "apps/shop-1", Reason: "node-local application"},
			},
		}, nil
	}}
	server := maintenanceServer(t, flow, nil)

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance/drain",
		[]byte(`{"node":"node-a"}`))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusAccepted, recorder.Body)
	}
	answer := maintenanceResponse{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the drain answer: %v", err)
	}
	if answer.Drain == nil || len(answer.Drain.Evicted) != 1 || answer.Drain.Evicted[0] != "apps/cache-1" {
		t.Fatalf("drain = %+v, want the evicted pod", answer.Drain)
	}
	if len(answer.Drain.Retained) != 1 || answer.Drain.Retained[0].Pod != "apps/shop-1" {
		t.Fatalf("retained = %+v, want the node-local pod", answer.Drain.Retained)
	}
}

// TestMaintenanceRestore__accepts_the_node_in_the_path covers KOSD-TC-121 and
// C-65: restore names its node in the path and answers acceptance.
func TestMaintenanceRestore__accepts_the_node_in_the_path(t *testing.T) {
	flow := &fakeMaintenance{restore: func(_ context.Context, node, _ string) *Error {
		if node != "node-a" {
			return invalidField("unexpected node " + node)
		}
		return nil
	}}
	server := maintenanceServer(t, flow, nil)

	recorder := routingCall(t, server, http.MethodDelete, "/api/v1/node-maintenance/node-a", nil)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusAccepted, recorder.Body)
	}
	answer := maintenanceResponse{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the restore answer: %v", err)
	}
	if !answer.Accepted || answer.Ref.Kind != "Node" || answer.Ref.Name != "node-a" {
		t.Fatalf("answer = %+v, want acceptance of Node/node-a", answer)
	}
	if len(flow.calls) != 1 || flow.calls[0] != "restore" {
		t.Fatalf("flow calls = %v, want one restore", flow.calls)
	}
}

// TestMaintenanceWriteRefusedByTheSeam__answers_permission_denied covers C-59:
// the step is a write, so a refused identity never reaches the flow.
func TestMaintenanceWriteRefusedByTheSeam__answers_permission_denied(t *testing.T) {
	flow := &fakeMaintenance{}
	server := maintenanceServer(t, flow, func(config *Config) {
		config.Authorizer = actionDenier{}
	})

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance/drain",
		[]byte(`{"node":"node-a"}`))
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusForbidden, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodePermissionDenied || failure.Object == nil || failure.Object.Kind != "Node" {
		t.Fatalf("failure = %+v, want a permission failure naming the node", failure)
	}
	if len(flow.calls) != 0 {
		t.Fatalf("flow calls = %v, want none", flow.calls)
	}
}

// TestMaintenanceRef__names_the_run_kernel_node covers C-65/C-14: every step
// attributes its write to the kernel's node object, which is cluster-scoped.
func TestMaintenanceRef__names_the_run_kernel_node(t *testing.T) {
	ref := maintenanceRef("node-a")
	if ref.Group != api.Group || ref.Kind != "Node" || ref.Name != "node-a" || ref.Namespace != "" {
		t.Fatalf("ref = %+v, want kos.tsic.top/Node//node-a", ref)
	}
}

// TestMaintenancePreflightRefusedByTheFlow__answers_its_code covers C-65: a
// preflight the flow could not judge leaves through the contract's stable code
// and writes nothing.
func TestMaintenancePreflightRefusedByTheFlow__answers_its_code(t *testing.T) {
	flow := &fakeMaintenance{preflight: func(_ context.Context, request MaintenanceRequest) (MaintenanceReport, *Error) {
		return MaintenanceReport{}, conflict(maintenanceRef(request.Node),
			"the preflight cannot judge node-local data", nil)
	}}
	server := maintenanceServer(t, flow, nil)

	recorder := routingCall(t, server, http.MethodPost, "/api/v1/node-maintenance/preflight",
		[]byte(`{"node":"node-a","downtime":"15m"}`))
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusConflict, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeConflict || failure.Object == nil || failure.Object.Kind != "Node" {
		t.Fatalf("failure = %+v, want a conflict naming the node", failure)
	}
}

// TestMaintenanceRestoreRefusedByTheFlow__answers_its_code covers C-65: the
// restore step passes the flow's refusal through without claiming acceptance.
func TestMaintenanceRestoreRefusedByTheFlow__answers_its_code(t *testing.T) {
	flow := &fakeMaintenance{restore: func(_ context.Context, node, _ string) *Error {
		return (&Error{
			Code:        CodeServiceUnavailable,
			Message:     "the node execution service is unreachable",
			Stage:       StageApply,
			Retryable:   true,
			SideEffects: SideEffectsNone,
		}).about(maintenanceRef(node))
	}}
	server := maintenanceServer(t, flow, nil)

	recorder := routingCall(t, server, http.MethodDelete, "/api/v1/node-maintenance/node-a", nil)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, http.StatusServiceUnavailable, recorder.Body)
	}
	failure := routingFailure(t, recorder)
	if failure.Code != CodeServiceUnavailable || !failure.Retryable {
		t.Fatalf("failure = %+v, want a retryable service_unavailable", failure)
	}
}
