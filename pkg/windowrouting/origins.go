package windowrouting

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
)

// States of one origin claim (KOSD-C-130).
const (
	// OriginActive means the claiming application may use the origin.
	OriginActive = "active"
	// OriginDraining means the application withdrew, but an entry binding still
	// keeps the origin reserved until the endpoint reconciler releases it.
	OriginDraining = "draining"
)

// Errors of the origin query layer.
var (
	// ErrClaimsMissing means ConfigMap/kosd-app-origins does not exist. A new
	// install initialises it only when there are no active contributions.
	ErrClaimsMissing = errors.New("windowrouting: the origin claim registry does not exist")
	// ErrClaimsConflict means the ConfigMap changed under a conditional write.
	ErrClaimsConflict = errors.New("windowrouting: the origin claim registry changed")
)

// OriginBinding is the endpoint reconciler's field of one claim. It names the
// same-origin window Entry, its Application and, after publication, its
// Ingress. The ingress UID is absent while a publication is in flight.
type OriginBinding struct {
	EndpointUID    string `json:"endpointUID"`
	ApplicationUID string `json:"applicationUID"`
	IngressUID     string `json:"ingressUID,omitempty"`
}

// OriginClaim is one entry of data.claims.json.
type OriginClaim struct {
	ComponentUID  string         `json:"componentUID"`
	PackageDigest string         `json:"packageDigest"`
	AppID         string         `json:"appID"`
	State         string         `json:"state"`
	Binding       *OriginBinding `json:"binding,omitempty"`
}

// OriginClaims is one authoritative snapshot of ConfigMap/kosd-app-origins.
type OriginClaims struct {
	Claims          map[string]OriginClaim
	UID             string
	ResourceVersion string
}

// CanonicalOrigin validates and normalises one HTTPS origin: lower-case scheme
// and host, default port 443 omitted, no credentials/path/query/fragment.
func CanonicalOrigin(raw string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", fmt.Errorf("not an https origin")
	}
	if parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.Opaque != "" ||
		parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("must be an https origin without credentials, path, query or fragment")
	}
	host := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if host == "" {
		return "", fmt.Errorf("must name a host")
	}
	port := parsed.Port()
	if port == "" || port == "443" {
		if strings.Contains(host, ":") {
			return "https://[" + host + "]", nil
		}
		return "https://" + host, nil
	}
	return "https://" + net.JoinHostPort(host, port), nil
}

// OriginForHost returns the canonical HTTPS origin of an http.host endpoint.
func OriginForHost(host string) (string, error) {
	canonical := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if canonical == "" {
		return "", fmt.Errorf("empty host")
	}
	return CanonicalOrigin("https://" + canonical)
}

// ParseOriginClaims decodes and validates data.claims.json.
func ParseOriginClaims(raw string, uid, resourceVersion string) (OriginClaims, error) {
	if strings.TrimSpace(raw) == "" {
		return OriginClaims{}, fmt.Errorf("data.%s is empty", ClaimsKey)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil || fields == nil {
		return OriginClaims{}, fmt.Errorf("data.%s must be a JSON object", ClaimsKey)
	}
	claims := make(map[string]OriginClaim, len(fields))
	for key, value := range fields {
		origin, err := CanonicalOrigin(key)
		if err != nil || origin != key {
			return OriginClaims{}, fmt.Errorf("data.%s key %q is not a canonical HTTPS origin", ClaimsKey, key)
		}
		claim, err := parseOriginClaim(value)
		if err != nil {
			return OriginClaims{}, fmt.Errorf("data.%s[%q]: %w", ClaimsKey, key, err)
		}
		claims[key] = claim
	}
	return OriginClaims{Claims: claims, UID: uid, ResourceVersion: resourceVersion}, nil
}

func parseOriginClaim(raw json.RawMessage) (OriginClaim, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return OriginClaim{}, fmt.Errorf("claim must be an object")
	}
	claim := OriginClaim{}
	for _, target := range []struct {
		key    string
		assign *string
	}{
		{"componentUID", &claim.ComponentUID},
		{"packageDigest", &claim.PackageDigest},
		{"appID", &claim.AppID},
		{"state", &claim.State},
	} {
		value, present := object[target.key]
		if !present {
			return OriginClaim{}, fmt.Errorf("%s is required", target.key)
		}
		if err := json.Unmarshal(value, target.assign); err != nil || *target.assign == "" {
			return OriginClaim{}, fmt.Errorf("%s must be a non-empty string", target.key)
		}
	}
	if claim.State != OriginActive && claim.State != OriginDraining {
		return OriginClaim{}, fmt.Errorf("state %q must be active or draining", claim.State)
	}
	if value, present := object["binding"]; present && string(value) != "null" {
		var binding OriginBinding
		if err := json.Unmarshal(value, &binding); err != nil {
			return OriginClaim{}, fmt.Errorf("binding is malformed")
		}
		if binding.EndpointUID == "" || binding.ApplicationUID == "" {
			return OriginClaim{}, fmt.Errorf("binding needs endpointUID and applicationUID")
		}
		claim.Binding = &binding
	}
	return claim, nil
}

// Encode renders the claims as data.claims.json.
func (c OriginClaims) Encode() (string, error) {
	if c.Claims == nil {
		c.Claims = map[string]OriginClaim{}
	}
	encoded, err := json.Marshal(c.Claims)
	if err != nil {
		return "", fmt.Errorf("encode origin claims: %w", err)
	}
	return string(encoded), nil
}

// ClaimStore reads and conditionally updates the origin registry.
type ClaimStore interface {
	Read(ctx context.Context) (OriginClaims, error)
	// CASUpdate writes claims only when the stored object still has expectedUID
	// and expectedResourceVersion. It returns ErrClaimsConflict otherwise.
	CASUpdate(ctx context.Context, expectedUID, expectedResourceVersion string, claims OriginClaims) (OriginClaims, error)
}

// ClusterClaimStore stores ConfigMap/kosd-app-origins through the API server.
type ClusterClaimStore struct {
	Kube      kubernetes.Interface
	Namespace string
}

func (s ClusterClaimStore) namespace() string {
	if s.Namespace != "" {
		return s.Namespace
	}
	return api.SystemNamespace
}

// Read implements ClaimStore.
func (s ClusterClaimStore) Read(ctx context.Context) (OriginClaims, error) {
	if s.Kube == nil {
		return OriginClaims{}, fmt.Errorf("windowrouting: no cluster client")
	}
	object, err := s.Kube.CoreV1().ConfigMaps(s.namespace()).Get(ctx, OriginsConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return OriginClaims{}, ErrClaimsMissing
		}
		return OriginClaims{}, err
	}
	raw, ok := object.Data[ClaimsKey]
	if !ok {
		return OriginClaims{}, fmt.Errorf("ConfigMap %s has no data.%s", OriginsConfigMapName, ClaimsKey)
	}
	return ParseOriginClaims(raw, string(object.UID), object.ResourceVersion)
}

// CASUpdate implements ClaimStore using the ConfigMap's ResourceVersion.
func (s ClusterClaimStore) CASUpdate(ctx context.Context, expectedUID, expectedResourceVersion string, claims OriginClaims) (OriginClaims, error) {
	if s.Kube == nil {
		return OriginClaims{}, fmt.Errorf("windowrouting: no cluster client")
	}
	current, err := s.Kube.CoreV1().ConfigMaps(s.namespace()).Get(ctx, OriginsConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return OriginClaims{}, ErrClaimsMissing
		}
		return OriginClaims{}, err
	}
	if string(current.UID) != expectedUID || current.ResourceVersion != expectedResourceVersion {
		return OriginClaims{}, ErrClaimsConflict
	}
	encoded, err := claims.Encode()
	if err != nil {
		return OriginClaims{}, err
	}
	updated := current.DeepCopy()
	if updated.Data == nil {
		updated.Data = map[string]string{}
	}
	updated.Data[ClaimsKey] = encoded
	stored, err := s.Kube.CoreV1().ConfigMaps(s.namespace()).Update(ctx, updated, metav1.UpdateOptions{})
	if err != nil {
		if apierrors.IsConflict(err) {
			return OriginClaims{}, ErrClaimsConflict
		}
		return OriginClaims{}, err
	}
	return ParseOriginClaims(encoded, string(stored.UID), stored.ResourceVersion)
}

// ClaimRequest is one active application's declared origins for one loader
// pass (KOSD-C-130).
type ClaimRequest struct {
	ComponentUID  string
	PackageDigest string
	AppID         string
	EntryOrigin   string
	BackendOrigin string
	// Rejected marks an application that failed earlier activation checks in
	// this pass (for example, a console-origin or in-pass conflict). It must
	// not claim new origins and must not revoke the version of the same
	// application that is still active in the registry (KOSD-C-130).
	Rejected bool
	// Hold keeps every existing claim of ComponentUID unchanged for this pass:
	// a served version whose recovery temporarily failed is neither withdrawn
	// nor replaced, and its origins stay reserved (KOSD-C-73:19, KOSD-C-130).
	Hold bool
}

// ClaimConflict reports why one application could not claim its origins.
type ClaimConflict struct {
	ComponentUID string
	AppID        string
	Origin       string
	Field        string
	Owner        string
}

// String renders the conflict for a class problem diagnostic.
func (c ClaimConflict) String() string {
	return fmt.Sprintf("app %s: %s origin %s is already claimed by %s", c.AppID, c.Field, c.Origin, c.Owner)
}

// ReconcileClaims applies one loader pass to the authoritative registry. It
// returns the applications whose full origin set was accepted; an application
// whose origin is held by another active or draining claim is rejected as a
// whole. The CAS is retried against a fresh read; only a successful commit
// returns acceptance. The installation provisions the registry and the control
// plane only updates it, so a missing object is reported instead of created
// (KOSD-C-115, KOSD-C-130).
func ReconcileClaims(ctx context.Context, store ClaimStore, requests []ClaimRequest) (map[string]bool, []ClaimConflict, error) {
	accepted, conflicts, _, err := ReconcileClaimsWithAtomicComponents(ctx, store, requests, nil)
	return accepted, conflicts, err
}

// ReconcileClaimsWithAtomicComponents applies one loader pass to the
// authoritative registry and admits every component named in atomicComponents
// as a whole. When the snapshot refuses any application of an atomic component,
// none of the candidate claims are written and the component is returned in
// withheld: the caller rolls that component back and retries against a fresh
// snapshot, so a successful commit never carries a claim for part of a refused
// candidate version (KOSD-C-130). Components outside atomicComponents keep the
// per-application admission ReconcileClaims documents.
func ReconcileClaimsWithAtomicComponents(ctx context.Context, store ClaimStore, requests []ClaimRequest, atomicComponents map[string]bool) (map[string]bool, []ClaimConflict, map[string]bool, error) {
	if store == nil {
		return nil, nil, nil, fmt.Errorf("windowrouting: no claim store")
	}
	for attempt := 0; attempt < 5; attempt++ {
		current, err := store.Read(ctx)
		if err != nil {
			return nil, nil, nil, err
		}
		next, accepted, conflicts, err := computeClaims(current, requests)
		if err != nil {
			return nil, nil, nil, err
		}
		withheld := map[string]bool{}
		for _, conflict := range conflicts {
			if atomicComponents[conflict.ComponentUID] {
				withheld[conflict.ComponentUID] = true
			}
		}
		if len(withheld) > 0 {
			// The snapshot refuses part of an atomic component, so nothing is
			// committed: the caller rolls it back before the next attempt.
			return accepted, conflicts, withheld, nil
		}
		if claimsEqual(current.Claims, next) {
			return accepted, conflicts, nil, nil
		}
		updated, err := store.CASUpdate(ctx, current.UID, current.ResourceVersion, OriginClaims{Claims: next})
		if errors.Is(err, ErrClaimsConflict) || errors.Is(err, ErrClaimsMissing) {
			continue
		}
		if err != nil {
			return nil, nil, nil, err
		}
		_ = updated
		return accepted, conflicts, nil, nil
	}
	return nil, nil, nil, ErrClaimsConflict
}

func computeClaims(current OriginClaims, requests []ClaimRequest) (map[string]OriginClaim, map[string]bool, []ClaimConflict, error) {
	next := make(map[string]OriginClaim, len(current.Claims))
	for origin, claim := range current.Claims {
		next[origin] = claim
	}
	accepted := map[string]bool{}
	rejectedApps := map[string]bool{}
	protected := map[string]bool{}
	conflicts := make([]ClaimConflict, 0)

	// Order requests deterministically so concurrent contenders resolve the
	// same way on every replica.
	ordered := append([]ClaimRequest(nil), requests...)
	sort.SliceStable(ordered, func(left, right int) bool {
		if ordered[left].ComponentUID != ordered[right].ComponentUID {
			return ordered[left].ComponentUID < ordered[right].ComponentUID
		}
		return ordered[left].AppID < ordered[right].AppID
	})
	for _, request := range ordered {
		key := request.ComponentUID + "|" + request.AppID
		if request.Hold {
			protected[request.ComponentUID] = true
			continue
		}
		if request.Rejected {
			rejectedApps[key] = true
			continue
		}
		origins := []struct {
			name   string
			origin string
		}{
			{"entry", request.EntryOrigin},
			{"backend.health", request.BackendOrigin},
		}
		seen := map[string]bool{}
		rejected := false
		for _, candidate := range origins {
			if candidate.origin == "" {
				continue
			}
			canonical, err := CanonicalOrigin(candidate.origin)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("app %s %s: %w", request.AppID, candidate.name, err)
			}
			if seen[canonical] {
				continue
			}
			seen[canonical] = true
			if existing, taken := next[canonical]; taken {
				if existing.ComponentUID != request.ComponentUID || existing.AppID != request.AppID {
					conflicts = append(conflicts, ClaimConflict{
						ComponentUID: request.ComponentUID,
						AppID:        request.AppID,
						Origin:       canonical,
						Field:        candidate.name,
						Owner:        existing.ComponentUID + "/" + existing.AppID,
					})
					rejected = true
				}
			}
		}
		if rejected {
			rejectedApps[key] = true
			continue
		}
		accepted[key] = true
		for origin := range seen {
			existing := next[origin]
			claim := OriginClaim{
				ComponentUID:  request.ComponentUID,
				PackageDigest: request.PackageDigest,
				AppID:         request.AppID,
				State:         OriginActive,
				Binding:       existing.Binding,
			}
			next[origin] = claim
		}
	}

	held := map[string]bool{}
	for _, request := range ordered {
		if !accepted[request.ComponentUID+"|"+request.AppID] {
			continue
		}
		for _, origin := range []string{request.EntryOrigin, request.BackendOrigin} {
			if origin == "" {
				continue
			}
			canonical, _ := CanonicalOrigin(origin)
			held[canonical] = true
		}
	}
	for origin, claim := range next {
		if held[origin] {
			continue
		}
		// A component whose served version could not be confirmed this pass is
		// neither disabled nor withdrawn: keep its existing claims, including
		// their digest, state and binding (KOSD-C-73:19, KOSD-C-130).
		if protected[claim.ComponentUID] {
			continue
		}
		// A rejected upgrade must not revoke the version of the same
		// application that is still active (KOSD-C-130).
		if rejectedApps[claim.ComponentUID+"|"+claim.AppID] {
			continue
		}
		if claim.Binding != nil {
			claim.State = OriginDraining
			next[origin] = claim
			continue
		}
		delete(next, origin)
	}
	return next, accepted, conflicts, nil
}

func claimsEqual(left, right map[string]OriginClaim) bool {
	if len(left) != len(right) {
		return false
	}
	for origin, claim := range left {
		other, ok := right[origin]
		if !ok {
			return false
		}
		if claim.ComponentUID != other.ComponentUID || claim.PackageDigest != other.PackageDigest ||
			claim.AppID != other.AppID || claim.State != other.State {
			return false
		}
		if (claim.Binding == nil) != (other.Binding == nil) {
			return false
		}
		if claim.Binding != nil && *claim.Binding != *other.Binding {
			return false
		}
	}
	return true
}

// ClaimBinder updates only the endpoint reconciler's binding field of an
// existing claim, preserving loader-owned fields and every other origin.
type ClaimBinder struct {
	Store ClaimStore
}

// Bind records the endpoint and application UID before publishing the route.
func (b ClaimBinder) Bind(ctx context.Context, origin, endpointUID, applicationUID string) error {
	return b.mutate(ctx, origin, func(claim *OriginClaim) error {
		if claim.State != OriginActive && claim.State != OriginDraining {
			return fmt.Errorf("origin %s is in state %q", origin, claim.State)
		}
		if claim.Binding == nil {
			claim.Binding = &OriginBinding{EndpointUID: endpointUID, ApplicationUID: applicationUID}
			return nil
		}
		if claim.Binding.EndpointUID != endpointUID || claim.Binding.ApplicationUID != applicationUID {
			return fmt.Errorf("origin %s is already bound to endpoint %s", origin, claim.Binding.EndpointUID)
		}
		// An already-bound origin keeps its Ingress UID while the round
		// re-confirms the route.
		return nil
	})
}

// Published records the Ingress UID after the route was written.
func (b ClaimBinder) Published(ctx context.Context, origin, endpointUID, ingressUID string) error {
	return b.mutate(ctx, origin, func(claim *OriginClaim) error {
		if claim.Binding == nil || claim.Binding.EndpointUID != endpointUID {
			return fmt.Errorf("origin %s is not bound to endpoint %s", origin, endpointUID)
		}
		claim.Binding.IngressUID = ingressUID
		return nil
	})
}

// Unbind clears the binding after the old route is confirmed unpublished.
func (b ClaimBinder) Unbind(ctx context.Context, origin, endpointUID string) error {
	return b.mutate(ctx, origin, func(claim *OriginClaim) error {
		if claim.Binding == nil || claim.Binding.EndpointUID != endpointUID {
			return nil
		}
		claim.Binding = nil
		return nil
	})
}

// Detach clears every binding that matches match, preserving loader-owned
// fields and every other origin. It re-reads and retries on a CAS conflict.
func (b ClaimBinder) Detach(ctx context.Context, match func(origin string, binding OriginBinding) bool) error {
	if b.Store == nil {
		return fmt.Errorf("windowrouting: no claim store")
	}
	for attempt := 0; attempt < 5; attempt++ {
		current, err := b.Store.Read(ctx)
		if errors.Is(err, ErrClaimsMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		next := make(map[string]OriginClaim, len(current.Claims))
		changed := false
		for origin, claim := range current.Claims {
			next[origin] = claim
			if claim.Binding == nil || !match(origin, *claim.Binding) {
				continue
			}
			claim.Binding = nil
			next[origin] = claim
			changed = true
		}
		if !changed {
			return nil
		}
		_, err = b.Store.CASUpdate(ctx, current.UID, current.ResourceVersion, OriginClaims{Claims: next})
		if errors.Is(err, ErrClaimsConflict) || errors.Is(err, ErrClaimsMissing) {
			continue
		}
		return err
	}
	return ErrClaimsConflict
}

func (b ClaimBinder) mutate(ctx context.Context, origin string, apply func(*OriginClaim) error) error {
	if b.Store == nil {
		return fmt.Errorf("windowrouting: no claim store")
	}
	canonical, err := CanonicalOrigin(origin)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 5; attempt++ {
		current, err := b.Store.Read(ctx)
		if errors.Is(err, ErrClaimsMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		claim, exists := current.Claims[canonical]
		if !exists {
			return nil
		}
		before := claim
		if before.Binding != nil {
			copied := *before.Binding
			before.Binding = &copied
		}
		if err := apply(&claim); err != nil {
			return err
		}
		if claimsEqual(map[string]OriginClaim{canonical: before}, map[string]OriginClaim{canonical: claim}) {
			return nil
		}
		next := make(map[string]OriginClaim, len(current.Claims))
		for key, value := range current.Claims {
			next[key] = value
		}
		next[canonical] = claim
		_, err = b.Store.CASUpdate(ctx, current.UID, current.ResourceVersion, OriginClaims{Claims: next})
		if errors.Is(err, ErrClaimsConflict) || errors.Is(err, ErrClaimsMissing) {
			continue
		}
		return err
	}
	return ErrClaimsConflict
}
