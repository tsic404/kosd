package legacyremoval

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeInventory struct {
	mu      sync.Mutex
	queries []InventoryQuery
	respond func(InventoryQuery) (InventoryResponse, error)
}

func (f *fakeInventory) Query(_ context.Context, query InventoryQuery) (InventoryResponse, error) {
	f.mu.Lock()
	f.queries = append(f.queries, query)
	respond := f.respond
	f.mu.Unlock()
	if respond != nil {
		return respond(query)
	}
	return inventoryAnswer(query, GatePassed), nil
}

func (f *fakeInventory) recorded() []InventoryQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]InventoryQuery(nil), f.queries...)
}

func inventoryAnswer(query InventoryQuery, state string) InventoryResponse {
	response := InventoryResponse{
		RequestID: query.RequestID, InstallationUID: query.InstallationUID,
		Namespace: query.Namespace, FenceEpoch: query.WriteFence.Epoch,
		GateState: state, InventoryRevision: "revision-1",
		Objects: []InventoryObject{},
	}
	switch state {
	case GatePassed:
		snapshot := "100"
		response.SnapshotResourceVersion = &snapshot
	case GatePending:
		reason := "inventory_pending"
		response.ReasonCode = &reason
	case GateSourceUnavailable:
		reason := "source_unavailable"
		response.ReasonCode = &reason
	}
	return response
}

func sampleQuery() InventoryQuery {
	previous := "1"
	return InventoryQuery{
		RequestID: "query-1", InstallationUID: "installation-1", Namespace: "apps-a",
		WriteFence: InventoryFence{Epoch: "2", State: FenceClosedDrained, PreviousOpenedEpoch: &previous},
	}
}

func inventoryMap(query InventoryQuery, state string) map[string]any {
	var reason any
	var snapshot any
	switch state {
	case GatePassed:
		snapshot = "100"
	case GatePending:
		reason = "inventory_pending"
	case GateSourceUnavailable:
		reason = "source_unavailable"
	}
	return map[string]any{
		"requestId": query.RequestID, "installationUID": query.InstallationUID,
		"namespace": query.Namespace, "fenceEpoch": query.WriteFence.Epoch,
		"gateState": state, "inventoryRevision": "revision-1",
		"snapshotResourceVersion": snapshot, "reasonCode": reason,
		"objects": []any{},
	}
}

func decodeObject(t *testing.T, value any) InventoryResponse {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode inventory response: %v", err)
	}
	return decodeRaw(t, sampleQuery(), data)
}

func decodeRaw(t *testing.T, query InventoryQuery, data []byte) InventoryResponse {
	t.Helper()
	response, err := DecodeInventoryResponse(data, query)
	if err != nil {
		t.Fatalf("DecodeInventoryResponse: %v", err)
	}
	return response
}

func TestInventoryResponse__DecodesValidPassedPendingAndUnavailable(t *testing.T) {
	query := sampleQuery()

	passed := inventoryMap(query, GatePassed)
	passed["objects"] = []any{
		map[string]any{
			"uid": "uid-a", "resourceVersion": "11", "name": "legacy-a",
			"owner": nil, "cleanupState": nil, "applicationRef": nil,
		},
		map[string]any{
			"uid": "uid-b", "resourceVersion": "12", "name": "legacy-b",
			"owner": "alice", "cleanupState": "legacy_unverifiable",
			"applicationRef": map[string]any{
				"group": "kos.tsic.top", "kind": "Application", "namespace": "apps-a",
				"name": "files", "uid": nil, "resourceVersion": "9",
			},
		},
	}
	decoded := decodeObject(t, passed)
	if decoded.GateState != GatePassed || len(decoded.Objects) != 2 ||
		decoded.Objects[0].UID != "uid-a" || decoded.Objects[0].Owner != nil ||
		decoded.Objects[0].ApplicationRef != nil {
		t.Fatalf("decoded passed = %+v", decoded)
	}
	if decoded.Objects[1].Owner == nil || *decoded.Objects[1].Owner != "alice" ||
		decoded.Objects[1].CleanupState == nil || *decoded.Objects[1].CleanupState != CleanupStateLegacyUnverifiable ||
		decoded.Objects[1].ApplicationRef == nil || decoded.Objects[1].ApplicationRef.UID != nil ||
		decoded.Objects[1].ApplicationRef.Name == nil || *decoded.Objects[1].ApplicationRef.Name != "files" {
		t.Fatalf("decoded second object = %+v", decoded.Objects[1])
	}

	pending := decodeObject(t, inventoryMap(query, GatePending))
	if pending.GateState != GatePending || pending.ReasonCode == nil ||
		*pending.ReasonCode != "inventory_pending" || pending.SnapshotResourceVersion != nil || len(pending.Objects) != 0 {
		t.Fatalf("decoded pending = %+v", pending)
	}
	unavailable := decodeObject(t, inventoryMap(query, GateSourceUnavailable))
	if unavailable.GateState != GateSourceUnavailable || unavailable.ReasonCode == nil ||
		*unavailable.ReasonCode != "source_unavailable" {
		t.Fatalf("decoded unavailable = %+v", unavailable)
	}

	// Unknown additional fields are ignored for forward compatibility.
	passed = inventoryMap(query, GatePassed)
	passed["futureField"] = map[string]any{"anything": true}
	decodeObject(t, passed)
}

func TestInventoryResponse__RejectsInvalidBodies(t *testing.T) {
	query := sampleQuery()
	validObject := map[string]any{
		"uid": "uid-a", "resourceVersion": "11", "name": "legacy-a",
		"owner": nil, "cleanupState": nil, "applicationRef": nil,
	}
	mutate := func(edit func(map[string]any)) []byte {
		body := inventoryMap(query, GatePassed)
		edit(body)
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode response: %v", err)
		}
		return data
	}
	cases := []struct {
		name string
		data []byte
	}{
		{"missing requestId", mutate(func(b map[string]any) { delete(b, "requestId") })},
		{"empty requestId", mutate(func(b map[string]any) { b["requestId"] = "" })},
		{"numeric requestId", mutate(func(b map[string]any) { b["requestId"] = 1 })},
		{"mismatched requestId", mutate(func(b map[string]any) { b["requestId"] = "query-other" })},
		{"mismatched installation", mutate(func(b map[string]any) { b["installationUID"] = "installation-other" })},
		{"mismatched namespace", mutate(func(b map[string]any) { b["namespace"] = "apps-b" })},
		{"mismatched epoch", mutate(func(b map[string]any) { b["fenceEpoch"] = "3" })},
		{"missing gateState", mutate(func(b map[string]any) { delete(b, "gateState") })},
		{"unknown gateState", mutate(func(b map[string]any) { b["gateState"] = "open" })},
		{"missing revision", mutate(func(b map[string]any) { delete(b, "inventoryRevision") })},
		{"empty revision", mutate(func(b map[string]any) { b["inventoryRevision"] = "" })},
		{"passed null snapshot", mutate(func(b map[string]any) { b["snapshotResourceVersion"] = nil })},
		{"passed empty snapshot", mutate(func(b map[string]any) { b["snapshotResourceVersion"] = "" })},
		{"passed with reason", mutate(func(b map[string]any) { b["reasonCode"] = "inventory_pending" })},
		{"pending missing reason", mutate(func(b map[string]any) {
			b["gateState"] = GatePending
			b["snapshotResourceVersion"] = nil
		})},
		{"pending wrong reason", mutate(func(b map[string]any) {
			b["gateState"] = GatePending
			b["snapshotResourceVersion"] = nil
			b["reasonCode"] = "source_unavailable"
		})},
		{"pending with snapshot", mutate(func(b map[string]any) {
			b["gateState"] = GatePending
			b["reasonCode"] = "inventory_pending"
		})},
		{"pending with objects", mutate(func(b map[string]any) {
			b["gateState"] = GatePending
			b["reasonCode"] = "inventory_pending"
			b["snapshotResourceVersion"] = nil
			b["objects"] = []any{validObject}
		})},
		{"missing objects", mutate(func(b map[string]any) { delete(b, "objects") })},
		{"objects not array", mutate(func(b map[string]any) { b["objects"] = map[string]any{} })},
		{"object not map", mutate(func(b map[string]any) { b["objects"] = []any{"not-an-object"} })},
		{"object missing uid", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			delete(item, "uid")
			b["objects"] = []any{item}
		})},
		{"object empty uid", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			item["uid"] = ""
			b["objects"] = []any{item}
		})},
		{"object missing rv", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			delete(item, "resourceVersion")
			b["objects"] = []any{item}
		})},
		{"object missing name", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			delete(item, "name")
			b["objects"] = []any{item}
		})},
		{"object numeric owner", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			item["owner"] = 7
			b["objects"] = []any{item}
		})},
		{"object unknown cleanup", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			item["cleanupState"] = "cleaned"
			b["objects"] = []any{item}
		})},
		{"object missing applicationRef", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			delete(item, "applicationRef")
			b["objects"] = []any{item}
		})},
		{"object non-object applicationRef", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			item["applicationRef"] = "ref"
			b["objects"] = []any{item}
		})},
		{"applicationRef missing key", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			item["applicationRef"] = map[string]any{
				"group": nil, "kind": nil, "namespace": nil, "name": nil, "uid": nil,
			}
			b["objects"] = []any{item}
		})},
		{"applicationRef numeric key", mutate(func(b map[string]any) {
			item := copyAnyMap(validObject)
			item["applicationRef"] = map[string]any{
				"group": nil, "kind": nil, "namespace": nil, "name": nil, "uid": nil, "resourceVersion": 3,
			}
			b["objects"] = []any{item}
		})},
		{"duplicate uid", mutate(func(b map[string]any) {
			b["objects"] = []any{validObject, validObject}
		})},
		{"unsorted uid", mutate(func(b map[string]any) {
			first := copyAnyMap(validObject)
			first["uid"] = "uid-b"
			b["objects"] = []any{first, validObject}
		})},
		{"invalid json", []byte("{")},
		{"root not object", []byte("[]")},
		{"duplicate json key", []byte(`{"requestId":"query-1","requestId":"query-1","installationUID":"installation-1",` +
			`"namespace":"apps-a","fenceEpoch":"2","gateState":"passed","inventoryRevision":"r",` +
			`"snapshotResourceVersion":"1","reasonCode":null,"objects":[]}`)},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := DecodeInventoryResponse(testCase.data, query); err == nil {
				t.Fatalf("DecodeInventoryResponse accepted %s: %s", testCase.name, testCase.data)
			}
		})
	}
}

func TestInventoryClient__PostsFrozenQueryAndValidatesEcho(t *testing.T) {
	query := sampleQuery()
	var (
		mu       sync.Mutex
		seenPath string
		seenType string
		seenBody map[string]any
		status   = http.StatusOK
		echoNS   = "apps-a"
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenPath = r.URL.Path
		seenType = r.Header.Get("Content-Type")
		var decoded map[string]any
		_ = json.NewDecoder(r.Body).Decode(&decoded)
		seenBody = decoded
		currentStatus := status
		currentNS := echoNS
		mu.Unlock()
		if currentStatus != http.StatusOK {
			w.WriteHeader(currentStatus)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"requestId": query.RequestID, "installationUID": query.InstallationUID,
			"namespace": currentNS, "fenceEpoch": query.WriteFence.Epoch,
			"gateState": GatePassed, "inventoryRevision": "rev-1",
			"snapshotResourceVersion": "5", "reasonCode": nil, "objects": []any{},
		})
	}))
	defer server.Close()

	client := &HTTPInventoryClient{BaseURL: server.URL, HTTP: server.Client()}
	response, err := client.Query(context.Background(), query)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if response.GateState != GatePassed || response.Namespace != "apps-a" {
		t.Fatalf("response = %+v", response)
	}
	mu.Lock()
	if seenPath != InventoryPath || !strings.HasPrefix(seenType, "application/json") {
		t.Fatalf("request path=%q content-type=%q, want %s JSON", seenPath, seenType, InventoryPath)
	}
	if seenBody["requestId"] != query.RequestID || seenBody["namespace"] != query.Namespace {
		t.Fatalf("query body = %v", seenBody)
	}
	if fence, ok := seenBody["writeFence"].(map[string]any); !ok ||
		fence["epoch"] != "2" || fence["state"] != FenceClosedDrained || fence["previousOpenedEpoch"] != "1" {
		t.Fatalf("writeFence = %v", seenBody["writeFence"])
	}
	mu.Unlock()

	mu.Lock()
	status = http.StatusServiceUnavailable
	mu.Unlock()
	if _, err := client.Query(context.Background(), query); err == nil {
		t.Fatal("non-200 inventory response was accepted")
	}
	mu.Lock()
	status = http.StatusOK
	echoNS = "apps-b"
	mu.Unlock()
	if _, err := client.Query(context.Background(), query); err == nil {
		t.Fatal("mismatched namespace echo was accepted")
	}
}

func seedCredential(t *testing.T, store *Store, id, secret, kind, namespace string, now time.Time) Credential {
	t.Helper()
	credential := Credential{
		ID: id, SecretHash: secretHash(secret), Kind: kind,
		Binding: Binding{
			InstallationUID: "installation-1", Declaration: "sha256:decl-1",
			SessionHash: "session-hash", Username: "owner", AccountID: "account-1",
			Operation: OperationDelete, Namespace: namespace, Resource: DesktopEntryResource,
			Name: "legacy-a", TargetUID: "uid-a", TargetResourceVersion: "7",
		},
		IssuedAt: now, ExpiresAt: now.Add(CredentialTTL),
	}
	if err := store.InsertCredential(context.Background(), credential); err != nil {
		t.Fatalf("seed credential %s: %v", id, err)
	}
	return credential
}

func TestFenceGate__ClosesDrainsQueriesOpensAndRevokesPerNamespace(t *testing.T) {
	h := newHarness(t)
	inventory := &fakeInventory{}
	gate := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventory}
	ctx := context.Background()

	if admitted, err := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); err != nil || !admitted {
		t.Fatalf("initial open admission = %v, %v; want true", admitted, err)
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "unapproved"); admitted {
		t.Fatal("unapproved namespace was admitted")
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-other", "apps-a"); admitted {
		t.Fatal("other installation was admitted")
	}

	verdict, err := gate.Evaluate(ctx, "apps-a")
	if err != nil || verdict.State != GatePassed || verdict.Epoch != 2 {
		t.Fatalf("first evaluate = %+v, %v; want passed epoch 2", verdict, err)
	}
	queries := inventory.recorded()
	if len(queries) != 1 || queries[0].WriteFence.Epoch != "2" ||
		queries[0].WriteFence.State != FenceClosedDrained ||
		queries[0].WriteFence.PreviousOpenedEpoch == nil ||
		*queries[0].WriteFence.PreviousOpenedEpoch != "1" {
		t.Fatalf("first inventory query = %+v", queries)
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); admitted {
		t.Fatal("admission opened before the passed verdict's Open step")
	}
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open first round: %v", err)
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); !admitted {
		t.Fatal("admission did not open after Open")
	}

	verdict, _ = gate.Evaluate(ctx, "apps-a")
	if verdict.State != GatePassed || verdict.Epoch != 3 {
		t.Fatalf("second evaluate = %+v, want passed epoch 3", verdict)
	}
	queries = inventory.recorded()
	if queries[1].WriteFence.Epoch != "3" || queries[1].WriteFence.PreviousOpenedEpoch == nil ||
		*queries[1].WriteFence.PreviousOpenedEpoch != "2" {
		t.Fatalf("second inventory query = %+v", queries[1])
	}
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open second round: %v", err)
	}

	credentialA := seedCredential(t, h.storeL, "cred-a", "secret-a", CredentialKindToken, "apps-a", h.clock.Now())
	credentialB := seedCredential(t, h.storeL, "cred-b", "secret-b", CredentialKindToken, "apps-b", h.clock.Now())
	inventory.respond = func(query InventoryQuery) (InventoryResponse, error) {
		if query.Namespace == "apps-a" {
			return inventoryAnswer(query, GatePending), nil
		}
		return inventoryAnswer(query, GatePassed), nil
	}
	verdict, _ = gate.Evaluate(ctx, "apps-a")
	if verdict.State != GatePending || verdict.Epoch != 4 {
		t.Fatalf("pending evaluate = %+v, want pending epoch 4", verdict)
	}
	fence, found, err := h.storeL.FenceFor(ctx, "installation-1", "apps-a")
	if err != nil || !found || fence.State != FenceClosedDraining || fence.Epoch != 4 {
		t.Fatalf("pending fence = %+v (found=%v, %v)", fence, found, err)
	}
	revokedA, _ := h.storeL.CredentialByHash(ctx, credentialA.SecretHash)
	revokedB, _ := h.storeL.CredentialByHash(ctx, credentialB.SecretHash)
	if revokedA.RevokedAt == nil || revokedB.RevokedAt != nil {
		t.Fatalf("revocation A=%v B=%v, want only apps-a revoked", revokedA.RevokedAt, revokedB.RevokedAt)
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); admitted {
		t.Fatal("pending fence admitted apps-a")
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-b"); !admitted {
		t.Fatal("pending apps-a closed apps-b")
	}

	inventory.respond = nil
	verdict, _ = gate.Evaluate(ctx, "apps-a")
	if verdict.State != GatePassed || verdict.Epoch != 5 {
		t.Fatalf("reopened evaluate = %+v, want passed epoch 5", verdict)
	}
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open third round: %v", err)
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); !admitted {
		t.Fatal("reopened passed fence did not admit")
	}
	stillRevoked, _ := h.storeL.CredentialByHash(ctx, credentialA.SecretHash)
	if stillRevoked.RevokedAt == nil {
		t.Fatal("reopening cleared the persisted revocation")
	}

	inventory.respond = func(InventoryQuery) (InventoryResponse, error) {
		return InventoryResponse{}, errors.New("controller unreachable")
	}
	verdict, _ = gate.Evaluate(ctx, "apps-a")
	if verdict.State != GateSourceUnavailable {
		t.Fatalf("unreachable evaluate = %+v, want source_unavailable", verdict)
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); admitted {
		t.Fatal("unreachable inventory admitted writes")
	}
	inventory.respond = func(query InventoryQuery) (InventoryResponse, error) {
		return inventoryAnswer(query, GateSourceUnavailable), nil
	}
	verdict, _ = gate.Evaluate(ctx, "apps-a")
	if verdict.State != GateSourceUnavailable {
		t.Fatalf("source_unavailable evaluate = %+v", verdict)
	}

	inventory.respond = nil
	before := len(inventory.recorded())
	gate.driveNamespace(ctx, "apps-a")
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); !admitted {
		t.Fatal("driveNamespace did not open a passed closed_drained fence")
	}
	if len(inventory.recorded()) != before+1 {
		t.Fatalf("driveNamespace queries = %d, want %d", len(inventory.recorded()), before+1)
	}
}

func TestFenceGate__DrainWaitsForAcceptedSuccessReclaimAndReservations(t *testing.T) {
	h := newHarness(t)
	inventory := &fakeInventory{}
	gate := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventory}
	ctx := context.Background()

	// An unconfirmed accepted removal blocks draining without querying.
	_, handle := h.preparedEntry("apps-a", "legacy-a", "uid-a")
	h.accept(handle, "R1")
	verdict, _ := gate.BeginRound(ctx, "apps-a")
	if verdict.State != GatePending || len(inventory.recorded()) != 0 {
		t.Fatalf("pending accepted verdict=%+v queries=%d", verdict, len(inventory.recorded()))
	}

	// A succeeded request whose placeholder was not reclaimed also blocks.
	unreclaimed := newHarness(t)
	unreclaimedInventory := &fakeInventory{}
	unreclaimedGate := &FenceGate{Store: unreclaimed.storeL, Catalog: unreclaimed.cluster, Inventory: unreclaimedInventory}
	_, handleB := unreclaimed.preparedEntry("apps-b", "legacy-b", "uid-b")
	unreclaimed.accept(handleB, "R2")
	if err := unreclaimed.storeL.UpdateAcceptedTerminal(ctx, unreclaimed.owner.Session.TokenHash(), "R2",
		StateSucceeded, "", "{}", unreclaimed.clock.Now()); err != nil {
		t.Fatalf("mark unreclaimed success: %v", err)
	}
	verdict, _ = unreclaimedGate.BeginRound(ctx, "apps-b")
	if verdict.State != GatePending || len(unreclaimedInventory.recorded()) != 0 {
		t.Fatalf("unreclaimed success verdict=%+v queries=%d", verdict, len(unreclaimedInventory.recorded()))
	}
	if err := unreclaimed.storeL.MarkSuccessReclaimed(ctx, unreclaimed.owner.Session.TokenHash(), "R2", unreclaimed.clock.Now()); err != nil {
		t.Fatalf("mark reclaimed: %v", err)
	}
	verdict, _ = unreclaimedGate.BeginRound(ctx, "apps-b")
	if verdict.State != GatePassed {
		t.Fatalf("reclaimed verdict = %+v, want passed", verdict)
	}
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open reclaimed fence: %v", err)
	}
	if len(unreclaimedInventory.recorded()) != 1 {
		t.Fatalf("queries after reclaim = %d, want 1", len(unreclaimedInventory.recorded()))
	}

	// A reservation still in progress blocks draining in an otherwise clean
	// namespace until it is released.
	reservationHandle := seedCredential(t, unreclaimed.storeL, "res-handle", "res-secret",
		CredentialKindHandle, "apps-b", unreclaimed.clock.Now())
	reservation := Reservation{
		SessionHash: "session-hash", RequestID: "R-res", HandleID: reservationHandle.ID,
		HandleHash: reservationHandle.SecretHash, PlaceholderName: PlaceholderPrefix + "00000000-0000-4000-8000-000000000011",
		FenceEpoch: 1, State: ReservationReserved, CreatedAt: unreclaimed.clock.Now(), UpdatedAt: unreclaimed.clock.Now(),
	}
	if err := unreclaimed.storeL.ReserveOrRead(ctx, reservation); err != nil {
		t.Fatalf("seed reservation: %v", err)
	}
	verdict, _ = unreclaimedGate.BeginRound(ctx, "apps-b")
	if verdict.State != GatePending || len(unreclaimedInventory.recorded()) != 1 {
		t.Fatalf("reservation-blocked verdict=%+v queries=%d", verdict, len(unreclaimedInventory.recorded()))
	}
	if err := unreclaimed.storeL.ReleaseReservation(ctx, "session-hash", "R-res", reservationHandle.ID); err != nil {
		t.Fatalf("release reservation: %v", err)
	}
	verdict, _ = unreclaimedGate.BeginRound(ctx, "apps-b")
	if verdict.State != GatePassed {
		t.Fatalf("released verdict = %+v, want passed", verdict)
	}
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open released fence: %v", err)
	}
	if len(unreclaimedInventory.recorded()) != 2 {
		t.Fatalf("queries after release = %d, want 2", len(unreclaimedInventory.recorded()))
	}
}

func TestFenceGate__InFlightRoundBlocksBackgroundDrivingAndConcurrentEvaluate(t *testing.T) {
	h := newHarness(t)
	inventory := &fakeInventory{}
	gate := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventory}
	ctx := context.Background()

	// One passed round is owned by an active request until its admission
	// order ends; the epoch must stay closed meanwhile (KOSD-C-128).
	verdict, err := gate.Evaluate(ctx, "apps-a")
	if err != nil || verdict.State != GatePassed || verdict.Epoch != 2 {
		t.Fatalf("evaluate = %+v, %v; want passed epoch 2", verdict, err)
	}
	if verdict.Release == nil {
		t.Fatal("passed verdict carries no in-flight release")
	}
	credential := seedCredential(t, h.storeL, "inflight-cred", "inflight-secret",
		CredentialKindToken, "apps-a", h.clock.Now())

	// Background driving must not open, rotate or revoke the in-flight round.
	gate.driveNamespace(ctx, "apps-a")
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); admitted {
		t.Fatal("background driving opened an in-flight round")
	}
	if queries := inventory.recorded(); len(queries) != 1 {
		t.Fatalf("background driving queries = %d, want 1", len(queries))
	}
	stored, _ := h.storeL.CredentialByHash(ctx, credential.SecretHash)
	if stored.RevokedAt != nil {
		t.Fatal("background driving revoked an in-flight round's credentials")
	}

	// A concurrent evaluate for the same namespace waits for the round to end.
	evaluateDone := make(chan GateVerdict, 1)
	go func() {
		next, _ := gate.Evaluate(ctx, "apps-a")
		evaluateDone <- next
	}()
	select {
	case next := <-evaluateDone:
		t.Fatalf("concurrent evaluate returned before the round ended: %+v", next)
	case <-time.After(100 * time.Millisecond):
	}

	// Ending the admission order by opening admits writes and frees the round.
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open in-flight round: %v", err)
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); !admitted {
		t.Fatal("fence did not open after the in-flight round opened")
	}
	next := <-evaluateDone
	if next.State != GatePassed || next.Epoch != 3 {
		t.Fatalf("concurrent evaluate after open = %+v, want passed epoch 3", next)
	}
	if err := next.Open(ctx); err != nil {
		t.Fatalf("open second round: %v", err)
	}

	// A round ended by release keeps the fence closed and frees the round.
	released, err := gate.Evaluate(ctx, "apps-a")
	if err != nil || released.State != GatePassed || released.Epoch != 4 {
		t.Fatalf("release evaluate = %+v, %v; want passed epoch 4", released, err)
	}
	released.Release()
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); admitted {
		t.Fatal("release opened the fence")
	}
	gate.driveNamespace(ctx, "apps-a")
	if queries := inventory.recorded(); len(queries) != 4 {
		t.Fatalf("queries after release-driven round = %d, want 4", len(queries))
	}
	if admitted, _ := gate.AdmitUserWrite(ctx, "installation-1", "apps-a"); !admitted {
		t.Fatal("background driving did not open a released round")
	}
}

// TestFenceGate__AdmittedUserWriteBlocksDrainUntilDone covers KOSD-C-128: an
// ordinary DesktopEntry write admitted under an open fence shares the
// admission order with the close-drain, so the controller query cannot run
// until the write reaches its terminal state.
func TestFenceGate__AdmittedUserWriteBlocksDrainUntilDone(t *testing.T) {
	h := newHarness(t)
	inventory := &fakeInventory{}
	gate := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventory}
	ctx := context.Background()

	lease, admitted, err := gate.BeginUserWrite(ctx, "installation-1", "apps-a")
	if err != nil || !admitted || lease == nil {
		t.Fatalf("BeginUserWrite = (%v, %v, %v), want an admitted lease", lease, admitted, err)
	}
	verdict, err := gate.BeginRound(ctx, "apps-a")
	if err != nil || verdict.State != GatePending || verdict.Epoch != 2 {
		t.Fatalf("drain with unfinished admitted write = %+v, %v; want pending epoch 2", verdict, err)
	}
	if queries := inventory.recorded(); len(queries) != 0 {
		t.Fatalf("inventory queries while an admitted write is unfinished = %d, want 0", len(queries))
	}
	if next, admitted, _ := gate.BeginUserWrite(ctx, "installation-1", "apps-a"); admitted || next != nil {
		t.Fatal("a closed fence admitted a new ordinary write")
	}

	if ok, err := lease.Abandon(ctx); err != nil || !ok {
		t.Fatalf("abandon admitted write = (%v, %v), want released", ok, err)
	}
	if ok, err := lease.Abandon(ctx); err != nil || ok {
		t.Fatalf("repeat abandon admitted write = (%v, %v), want idempotent no-op", ok, err)
	}

	verdict, err = gate.BeginRound(ctx, "apps-a")
	if err != nil || verdict.State != GatePassed || verdict.Epoch != 3 {
		t.Fatalf("drain after the admitted write finished = %+v, %v; want passed epoch 3", verdict, err)
	}
	if queries := inventory.recorded(); len(queries) != 1 {
		t.Fatalf("inventory queries after the write finished = %d, want 1", len(queries))
	}
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open passed fence: %v", err)
	}
	if _, admitted, _ := gate.BeginUserWrite(ctx, "installation-1", "apps-a"); !admitted {
		t.Fatal("opened fence did not admit new ordinary writes")
	}
}

// blockingInventory blocks every inventory query until released so a test can
// control when the owning round's controller query returns.
type blockingInventory struct {
	mu         sync.Mutex
	queries    []InventoryQuery
	entered    chan struct{}
	release    chan struct{}
	enterOnce  sync.Once
	canceled   chan struct{}
	cancelOnce sync.Once
}

func (f *blockingInventory) Query(ctx context.Context, query InventoryQuery) (InventoryResponse, error) {
	f.mu.Lock()
	f.queries = append(f.queries, query)
	f.mu.Unlock()
	f.enterOnce.Do(func() { close(f.entered) })
	select {
	case <-f.release:
	case <-ctx.Done():
		if f.canceled != nil {
			f.cancelOnce.Do(func() { close(f.canceled) })
		}
		return InventoryResponse{}, ctx.Err()
	}
	return inventoryAnswer(query, GatePassed), nil
}

func (f *blockingInventory) recorded() []InventoryQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]InventoryQuery(nil), f.queries...)
}

// TestFenceGate__ConcurrentEvaluateOnIdleFenceWaitsForInFlightRound covers
// KOSD-C-128: checking and taking ownership of a namespace's round are one
// atomic decision, so two callers racing an idle fence cannot both draw a new
// epoch or overwrite the first caller's in-flight round.
func TestFenceGate__ConcurrentEvaluateOnIdleFenceWaitsForInFlightRound(t *testing.T) {
	h := newHarness(t)
	inventory := &blockingInventory{entered: make(chan struct{}), release: make(chan struct{})}
	gate := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventory}
	ctx := context.Background()

	firstDone := make(chan GateVerdict, 1)
	go func() {
		verdict, _ := gate.Evaluate(ctx, "apps-a")
		firstDone <- verdict
	}()
	<-inventory.entered

	secondDone := make(chan GateVerdict, 1)
	go func() {
		verdict, _ := gate.Evaluate(ctx, "apps-a")
		secondDone <- verdict
	}()
	select {
	case verdict := <-secondDone:
		t.Fatalf("second evaluate returned while the first round was still in flight: %+v", verdict)
	case <-time.After(100 * time.Millisecond):
	}
	if queries := inventory.recorded(); len(queries) != 1 {
		t.Fatalf("inventory queries while the first round is in flight = %d, want 1", len(queries))
	}

	close(inventory.release)
	first := <-firstDone
	if first.State != GatePassed || first.Epoch != 2 {
		t.Fatalf("first evaluate = %+v, want passed epoch 2", first)
	}
	select {
	case verdict := <-secondDone:
		t.Fatalf("second evaluate returned before the first round opened or released: %+v", verdict)
	case <-time.After(100 * time.Millisecond):
	}
	if err := first.Open(ctx); err != nil {
		t.Fatalf("open first round at its epoch: %v", err)
	}
	select {
	case second := <-secondDone:
		if second.State != GatePassed || second.Epoch != 3 {
			t.Fatalf("second evaluate = %+v, want passed epoch 3", second)
		}
		if err := second.Open(ctx); err != nil {
			t.Fatalf("open second round: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second evaluate did not proceed after the first round ended")
	}
	queries := inventory.recorded()
	if len(queries) != 2 || queries[0].WriteFence.Epoch != "2" || queries[1].WriteFence.Epoch != "3" {
		t.Fatalf("inventory queries = %+v, want epoch 2 then 3", queries)
	}
}

// TestFenceGate__CrossReplicaRoundOwnershipSerializesInventoryQueries covers
// KOSD-C-128: two gate instances sharing the control-plane database must not
// rotate the epoch or start a second inventory query while another replica's
// round is active, and an expired owner lease is recoverable.
func TestFenceGate__CrossReplicaRoundOwnershipSerializesInventoryQueries(t *testing.T) {
	h := newHarness(t)
	inventoryA := &blockingInventory{entered: make(chan struct{}), release: make(chan struct{})}
	inventoryB := &fakeInventory{}
	gateA := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventoryA}
	gateB := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventoryB}
	ctx := context.Background()

	firstDone := make(chan GateVerdict, 1)
	go func() {
		verdict, _ := gateA.Evaluate(ctx, "apps-b")
		firstDone <- verdict
	}()
	<-inventoryA.entered
	fence, found, err := h.storeL.FenceFor(ctx, "installation-1", "apps-b")
	if err != nil || !found || fence.RoundOwner == "" {
		t.Fatalf("active replica round fence = %+v (found=%v err=%v), want one shared owner", fence, found, err)
	}
	ownedEpoch := fence.Epoch

	secondDone := make(chan GateVerdict, 1)
	go func() {
		verdict, _ := gateB.Evaluate(ctx, "apps-b")
		secondDone <- verdict
	}()
	select {
	case verdict := <-secondDone:
		t.Fatalf("second replica proceeded while the first round was active: %+v", verdict)
	case <-time.After(100 * time.Millisecond):
	}
	fence, _, _ = h.storeL.FenceFor(ctx, "installation-1", "apps-b")
	if fence.Epoch != ownedEpoch {
		t.Fatalf("second replica rotated epoch %d -> %d while the first round was active", ownedEpoch, fence.Epoch)
	}
	if queries := len(inventoryB.recorded()); queries != 0 {
		t.Fatalf("second replica inventory queries = %d, want 0 before the first ends", queries)
	}

	close(inventoryA.release)
	first := <-firstDone
	if first.State != GatePassed || first.Epoch != ownedEpoch {
		t.Fatalf("first replica verdict = %+v, want passed epoch %d", first, ownedEpoch)
	}
	if err := first.Open(ctx); err != nil {
		t.Fatalf("open first replica round: %v", err)
	}
	select {
	case second := <-secondDone:
		if second.State != GatePassed || second.Epoch != ownedEpoch+1 {
			t.Fatalf("second replica verdict = %+v, want passed epoch %d", second, ownedEpoch+1)
		}
		if queries := len(inventoryB.recorded()); queries != 1 {
			t.Fatalf("second replica inventory queries = %d, want 1 after the first ended", queries)
		}
		second.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("second replica did not proceed after the first round ended")
	}

	// A dead owner's expired lease is recoverable rather than wedging the
	// namespace forever.
	if _, owned, err := h.storeL.ClaimFenceRound(ctx, "installation-1", "apps-b", "dead-owner", time.Minute); err != nil || !owned {
		t.Fatalf("claim owner lease before expiry test = (%v, %v), want owned", owned, err)
	}
	if _, err := h.storeL.db.ExecContext(ctx, `UPDATE legacy_removal_fences
		SET round_lease_until = ? WHERE installation_uid = ? AND namespace = ? AND round_owner = ?`,
		millis(h.storeL.now().Add(-time.Minute)), "installation-1", "apps-b", "dead-owner"); err != nil {
		t.Fatalf("expire owner lease: %v", err)
	}
	taken, owned, err := h.storeL.ClaimFenceRound(ctx, "installation-1", "apps-b", "new-owner", time.Minute)
	if err != nil || !owned || taken.RoundOwner != "new-owner" {
		t.Fatalf("take over expired owner lease = (%+v, %v, %v), want new-owner", taken, owned, err)
	}
}

// TestFenceGate__ActiveRoundRenewsOwnershipAcrossLeaseExpiry covers KOSD-C-128:
// an active round's owner keeps renewing its shared lease, so another replica
// cannot rotate the epoch or run an inventory query after the original lease
// window would have expired. A genuinely expired owner remains recoverable.
func TestFenceGate__ActiveRoundRenewsOwnershipAcrossLeaseExpiry(t *testing.T) {
	h := newHarness(t)
	const lease = 80 * time.Millisecond
	inventoryA := &blockingInventory{entered: make(chan struct{}), release: make(chan struct{})}
	inventoryB := &fakeInventory{}
	gateA := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventoryA, roundLease: lease}
	gateB := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventoryB, roundLease: lease}
	ctx := context.Background()

	firstDone := make(chan GateVerdict, 1)
	go func() {
		verdict, _ := gateA.Evaluate(ctx, "apps-b")
		firstDone <- verdict
	}()
	<-inventoryA.entered
	fence, found, err := h.storeL.FenceFor(ctx, "installation-1", "apps-b")
	if err != nil || !found || fence.RoundOwner == "" {
		t.Fatalf("active replica round fence = %+v (found=%v err=%v), want one shared owner", fence, found, err)
	}
	ownedEpoch := fence.Epoch

	// Cross the lease expiry boundary while A's query is still blocked. The
	// heartbeat must renew A's lease so B still cannot take over.
	originalExpiry := fence.RoundLeaseUntil
	for step := 0; step < 5; step++ {
		h.clock.Advance(lease / 2)
		renewed := false
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			current, _, readErr := h.storeL.FenceFor(ctx, "installation-1", "apps-b")
			if readErr == nil && current.RoundOwner == fence.RoundOwner &&
				current.RoundLeaseUntil.After(h.clock.Now().Add(lease/2)) {
				renewed = true
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !renewed {
			t.Fatalf("active round owner did not renew its lease at step %d", step+1)
		}
	}
	if !h.clock.Now().After(originalExpiry) {
		t.Fatalf("clock %v did not pass original lease expiry %v", h.clock.Now(), originalExpiry)
	}

	secondDone := make(chan GateVerdict, 1)
	go func() {
		verdict, _ := gateB.Evaluate(ctx, "apps-b")
		secondDone <- verdict
	}()
	select {
	case verdict := <-secondDone:
		t.Fatalf("second replica proceeded across the active round's expiry boundary: %+v", verdict)
	case <-time.After(120 * time.Millisecond):
	}
	current, _, _ := h.storeL.FenceFor(ctx, "installation-1", "apps-b")
	if current.Epoch != ownedEpoch || current.RoundOwner != fence.RoundOwner {
		t.Fatalf("second replica changed the active round: fence=%+v, want epoch %d owner %q",
			current, ownedEpoch, fence.RoundOwner)
	}
	if queries := len(inventoryB.recorded()); queries != 0 {
		t.Fatalf("second replica inventory queries while the first round is active = %d, want 0", queries)
	}

	close(inventoryA.release)
	first := <-firstDone
	if first.State != GatePassed || first.Epoch != ownedEpoch {
		t.Fatalf("first replica verdict = %+v, want passed epoch %d", first, ownedEpoch)
	}
	if err := first.Open(ctx); err != nil {
		t.Fatalf("open first replica round: %v", err)
	}
	select {
	case second := <-secondDone:
		if second.State != GatePassed || second.Epoch != ownedEpoch+1 {
			t.Fatalf("second replica verdict = %+v, want passed epoch %d", second, ownedEpoch+1)
		}
		if queries := len(inventoryB.recorded()); queries != 1 {
			t.Fatalf("second replica inventory queries = %d, want 1 after the first ended", queries)
		}
		second.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("second replica did not proceed after the first round ended")
	}

	// A dead owner whose shared lease truly expires is still recoverable.
	dead, owned, err := h.storeL.ClaimFenceRound(ctx, "installation-1", "apps-b", "dead-owner", lease)
	if err != nil || !owned {
		t.Fatalf("claim dead owner = (%+v, %v, %v), want owned", dead, owned, err)
	}
	h.clock.Advance(2 * lease)
	if renewed, err := h.storeL.RenewFenceRound(ctx, "installation-1", "apps-b", "dead-owner", dead.Epoch, lease); err != nil || renewed {
		t.Fatalf("expired owner renewal = (%v, %v), want false", renewed, err)
	}
	recovered, err := gateB.Evaluate(ctx, "apps-b")
	if err != nil || recovered.State != GatePassed || recovered.Epoch != dead.Epoch+1 {
		t.Fatalf("takeover of expired owner = (%+v, %v), want passed epoch %d", recovered, err, dead.Epoch+1)
	}
	recovered.Release()
}

// TestFenceGate__LostRoundOwnershipStopsBeforeNewRoundQueries covers KOSD-C-128:
// when a replica loses round ownership, its heartbeat cancels the in-flight
// query and it never opens admission at the stale epoch; the new owner then
// runs the query alone.
func TestFenceGate__LostRoundOwnershipStopsBeforeNewRoundQueries(t *testing.T) {
	h := newHarness(t)
	const lease = 60 * time.Millisecond
	inventoryA := &blockingInventory{
		entered: make(chan struct{}), release: make(chan struct{}), canceled: make(chan struct{}),
	}
	inventoryB := &fakeInventory{}
	gateA := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventoryA, roundLease: lease}
	gateB := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventoryB, roundLease: lease}
	ctx := context.Background()

	firstDone := make(chan GateVerdict, 1)
	go func() {
		verdict, _ := gateA.Evaluate(ctx, "apps-b")
		firstDone <- verdict
	}()
	<-inventoryA.entered
	fence, found, err := h.storeL.FenceFor(ctx, "installation-1", "apps-b")
	if err != nil || !found || fence.RoundOwner == "" {
		t.Fatalf("active round fence = %+v (found=%v err=%v)", fence, found, err)
	}
	staleEpoch := fence.Epoch

	// Another owner takes over at a newer epoch while A's query is in flight.
	nextEpoch := staleEpoch + 1
	if _, err := h.storeL.db.ExecContext(ctx, `UPDATE legacy_removal_fences
		SET epoch = ?, state = ?, round_owner = ?, round_lease_until = ?, updated_at = ?
		WHERE installation_uid = ? AND namespace = ?`,
		nextEpoch, FenceClosedDraining, "new-owner", millis(h.clock.Now().Add(2*time.Minute)),
		millis(h.clock.Now()), "installation-1", "apps-b"); err != nil {
		t.Fatalf("simulate ownership takeover: %v", err)
	}

	select {
	case verdict := <-firstDone:
		if verdict.State != GateSourceUnavailable {
			t.Fatalf("stale owner verdict = %+v, want source_unavailable after losing ownership", verdict)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale owner's in-flight query was not canceled after losing ownership")
	}
	select {
	case <-inventoryA.canceled:
	default:
		t.Fatal("stale owner's inventory query was not canceled")
	}
	if renewed, err := h.storeL.RenewFenceRound(ctx, "installation-1", "apps-b", fence.RoundOwner, staleEpoch, lease); err != nil || renewed {
		t.Fatalf("stale owner renewal = (%v, %v), want false", renewed, err)
	}
	if opened, err := h.storeL.OpenFence(ctx, "installation-1", "apps-b", staleEpoch); err != nil || opened {
		t.Fatalf("stale owner open = (%v, %v), want false", opened, err)
	}
	current, _, _ := h.storeL.FenceFor(ctx, "installation-1", "apps-b")
	if current.State == FenceOpen || current.Epoch != nextEpoch || current.RoundOwner != "new-owner" {
		t.Fatalf("fence after stale owner stopped = %+v, want closed draining at epoch %d", current, nextEpoch)
	}

	h.clock.Advance(3 * time.Minute)
	verdict, err := gateB.Evaluate(ctx, "apps-b")
	if err != nil || verdict.State != GatePassed || verdict.Epoch != nextEpoch+1 {
		t.Fatalf("new owner verdict = (%+v, %v), want passed epoch %d", verdict, err, nextEpoch+1)
	}
	if queries := len(inventoryB.recorded()); queries != 1 {
		t.Fatalf("new owner inventory queries = %d, want 1", queries)
	}
	if err := verdict.Open(ctx); err != nil {
		t.Fatalf("open new owner round: %v", err)
	}
}

// TestFenceGate__UnknownAdmittedWriteBlocksDrainUntilRecovered covers
// KOSD-C-128: an admitted ordinary write whose executor answer is unknown does
// not let the drain query run until recovery confirms the original write,
// then settles only that original lease and allows the inventory query.
func TestFenceGate__UnknownAdmittedWriteBlocksDrainUntilRecovered(t *testing.T) {
	h := newHarness(t)
	inventory := &fakeInventory{}
	gate := &FenceGate{Store: h.storeL, Catalog: h.cluster, Inventory: inventory}
	ctx := context.Background()

	lease, admitted, err := gate.BeginUserWriteFor(ctx, "installation-1", "apps-a", UserWriteDescriptor{
		Operation: "create", Group: DesktopEntryGroup, Version: "v1",
		Kind: DesktopEntryKind, Resource: DesktopEntryResource, Name: "entry-unknown",
	})
	if err != nil || !admitted || lease == nil {
		t.Fatalf("BeginUserWriteFor = (%v, %v, %v), want an admitted lease", lease, admitted, err)
	}
	if ok, err := lease.PrepareDispatch(ctx, `{"verb":"create"}`); err != nil || !ok {
		t.Fatalf("prepare dispatch intent = (%v, %v), want the persisted plan", ok, err)
	}

	verdict, err := gate.BeginRound(ctx, "apps-a")
	if err != nil || verdict.State != GatePending {
		t.Fatalf("drain with unknown admitted write = (%+v, %v), want pending", verdict, err)
	}
	if queries := len(inventory.recorded()); queries != 0 {
		t.Fatalf("inventory queries with unknown admitted write = %d, want 0", queries)
	}
	pending, err := gate.PendingUserWrites(ctx, "installation-1", "apps-a")
	if err != nil || len(pending) != 1 || pending[0].WriteID != lease.WriteID() ||
		pending[0].Operation != "create" || pending[0].ObjectName != "entry-unknown" ||
		pending[0].Stage != WriteStageDispatchIntent || pending[0].StagePlan == "" {
		t.Fatalf("pending admitted writes = %+v (err=%v), want the original object binding", pending, err)
	}

	// Recovery that has not confirmed the executor's terminal answer keeps the
	// drain closed and sends no inventory query.
	confirmed := false
	var recovered AdmittedWrite
	gate.RecoverWrites = func(_ context.Context, write AdmittedWrite) (bool, error) {
		recovered = write
		if confirmed {
			ok, err := h.storeL.ConfirmUserWriteDispatch(ctx, write.ID, write.WriteID, "uid-1", "", h.clock.Now())
			if err != nil || !ok {
				return false, err
			}
			return h.storeL.FinishUserWriteFrom(ctx, write.ID, WriteStageDispatchConfirmed, h.clock.Now())
		}
		return confirmed, nil
	}
	verdict, err = gate.BeginRound(ctx, "apps-a")
	if err != nil || verdict.State != GatePending {
		t.Fatalf("drain with unconfirmed recovery = (%+v, %v), want pending", verdict, err)
	}
	if len(inventory.recorded()) != 0 {
		t.Fatalf("inventory query ran before recovery confirmed the write")
	}
	if recovered.ID != lease.ID() {
		t.Fatalf("recovery verified write %q, want the original lease %q", recovered.ID, lease.ID())
	}

	// Once recovery confirms the executor's retained answer, only the original
	// lease is finished and the next round may query the inventory.
	confirmed = true
	verdict, err = gate.BeginRound(ctx, "apps-a")
	if err != nil || verdict.State != GatePassed {
		t.Fatalf("drain after confirmed recovery = (%+v, %v), want passed", verdict, err)
	}
	if queries := len(inventory.recorded()); queries != 1 {
		t.Fatalf("inventory queries after confirmed recovery = %d, want 1", queries)
	}
	if remaining, _ := gate.PendingUserWrites(ctx, "installation-1", "apps-a"); len(remaining) != 0 {
		t.Fatalf("pending admitted writes after recovery = %+v, want none", remaining)
	}
	var finished int
	if err := h.storeL.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM legacy_removal_admitted_writes WHERE finished_at IS NOT NULL`).Scan(&finished); err != nil {
		t.Fatalf("count finished admitted writes: %v", err)
	}
	if finished != 1 {
		t.Fatalf("finished admitted writes = %d, want only the original lease", finished)
	}
	verdict.Release()
}
