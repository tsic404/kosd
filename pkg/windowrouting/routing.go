// Package windowrouting carries the KOSD-C-130 deployment wiring for window
// application origins: the authoritative routing ConfigMap, the origin claim
// registry, the splitter assembly rules and the path/origin decision functions
// the bundled HTTP splitter uses.
//
// The control plane never carries application traffic; it validates the
// deployment configuration, injects the snapshot into the package's splitter
// workload and observes the splitter's readiness reports. The path and origin
// helpers live here so the package splitter and the unit tests share one exact
// implementation of the rules.
package windowrouting

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// Errors classifying ConfigMap/kosd-window-routing reads (KOSD-C-130).
var (
	// ErrRoutingMissing marks a confirmed absent ConfigMap/kosd-window-routing.
	ErrRoutingMissing = errors.New("windowrouting: routing configmap is missing")
	// ErrRoutingInvalid marks a ConfigMap whose required keys are missing or invalid.
	ErrRoutingInvalid = errors.New("windowrouting: routing configmap is invalid")
)

// Names of the objects and keys the deployment owns (KOSD-C-130).
const (
	// RoutingConfigMapName is the ConfigMap in the control-plane namespace that
	// binds this installation's BFF asset upstream and Ingress path profiles.
	RoutingConfigMapName = "kosd-window-routing"
	// OriginsConfigMapName is the authoritative origin claim registry.
	OriginsConfigMapName = "kosd-app-origins"

	// AssetUpstreamKey is the single HTTPS origin of the BFF asset service.
	AssetUpstreamKey = "assetUpstream"
	// AssetUpstreamCAKey is the dedicated PEM CA certificate bundle.
	AssetUpstreamCAKey = "assetUpstreamCA.pem"
	// IngressClassNameKey names the IngressClass whose profile is selected.
	IngressClassNameKey = "ingressClassName"
	// IngressProfilesKey declares the verified controller profiles.
	IngressProfilesKey = "ingressProfiles.json"
	// ClaimsKey holds the origin claim JSON in the registry ConfigMap.
	ClaimsKey = "claims.json"
)

// Profile modes (KOSD-C-130).
const (
	// ModeRawPass passes the raw path to the splitter without normalising it.
	ModeRawPass = "raw-pass"
	// ModeRejectThenPass rejects invalid raw paths with 400 before passing.
	ModeRejectThenPass = "reject-then-pass"
)

// Routing is one validated authoritative snapshot of ConfigMap/kosd-window-routing.
type Routing struct {
	// AssetUpstream is the validated single HTTPS origin of the BFF asset
	// service, with credentials, path, query and fragment absent.
	AssetUpstream string
	// AssetUpstreamCA is the original PEM bundle.
	AssetUpstreamCA string
	// AssetUpstreamRoots are the parsed CA certificates of that bundle.
	AssetUpstreamRoots []*x509.Certificate
	// IngressClassName is the non-empty selected IngressClass.
	IngressClassName string
	// Profiles are the parsed, unique profiles.
	Profiles []Profile
	// UID and ResourceVersion are the opaque version carriers of the ConfigMap.
	UID             string
	ResourceVersion string
}

// Profile is one verified Ingress controller profile.
type Profile struct {
	ClassName       string           `json:"className"`
	Controller      string           `json:"controller"`
	Mode            string           `json:"mode"`
	ObservedObjects []ObservedObject `json:"observedObjects"`
}

// ObservedObject is one object a profile pins by identity and version.
type ObservedObject struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Namespace  string `json:"namespace"`
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Version    string `json:"version"`
}

// ParseRouting validates the four required keys of ConfigMap/kosd-window-routing.
// A missing or malformed key is an invalid binding, never a silent default.
func ParseRouting(data map[string]string, uid, resourceVersion string) (Routing, error) {
	routing := Routing{UID: uid, ResourceVersion: resourceVersion}
	upstream, ok := data[AssetUpstreamKey]
	if !ok || strings.TrimSpace(upstream) == "" {
		return Routing{}, fmt.Errorf("%w: ConfigMap %s is missing data.%s", ErrRoutingInvalid, RoutingConfigMapName, AssetUpstreamKey)
	}
	canonical, err := validateUpstreamOrigin(upstream)
	if err != nil {
		return Routing{}, fmt.Errorf("%w: data.%s: %v", ErrRoutingInvalid, AssetUpstreamKey, err)
	}
	routing.AssetUpstream = canonical

	caPEM, ok := data[AssetUpstreamCAKey]
	if !ok {
		return Routing{}, fmt.Errorf("%w: ConfigMap %s is missing data.%s", ErrRoutingInvalid, RoutingConfigMapName, AssetUpstreamCAKey)
	}
	roots, err := parseUpstreamCA(caPEM)
	if err != nil {
		return Routing{}, fmt.Errorf("%w: data.%s: %v", ErrRoutingInvalid, AssetUpstreamCAKey, err)
	}
	routing.AssetUpstreamCA = caPEM
	routing.AssetUpstreamRoots = roots

	className, ok := data[IngressClassNameKey]
	if !ok || strings.TrimSpace(className) == "" {
		return Routing{}, fmt.Errorf("%w: ConfigMap %s needs non-empty data.%s", ErrRoutingInvalid, RoutingConfigMapName, IngressClassNameKey)
	}
	routing.IngressClassName = className

	profilesJSON, ok := data[IngressProfilesKey]
	if !ok {
		return Routing{}, fmt.Errorf("%w: ConfigMap %s is missing data.%s", ErrRoutingInvalid, RoutingConfigMapName, IngressProfilesKey)
	}
	profiles, err := ParseIngressProfiles(profilesJSON)
	if err != nil {
		return Routing{}, fmt.Errorf("%w: data.%s: %v", ErrRoutingInvalid, IngressProfilesKey, err)
	}
	routing.Profiles = profiles
	return routing, nil
}

// validateUpstreamOrigin accepts one HTTPS origin and nothing else: no
// credentials, path, query, fragment or trailing slash.
func validateUpstreamOrigin(raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("must be an absolute https origin")
	}
	if parsed.Scheme != "https" || parsed.Host == "" || parsed.Opaque != "" ||
		parsed.User != nil || parsed.Path != "" || parsed.RawPath != "" ||
		parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("must be a single https origin without credentials, path, query or fragment")
	}
	if parsed.Hostname() == "" {
		return "", fmt.Errorf("must carry a DNS host")
	}
	if port := parsed.Port(); port != "" {
		if port == "0" {
			return "", fmt.Errorf("port must be a valid TLS port")
		}
	}
	if strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, " \t\r\n") {
		return "", fmt.Errorf("must not carry whitespace")
	}
	return raw, nil
}

// parseUpstreamCA parses a dedicated CA bundle: at least one certificate, every
// block a CA certificate, and no private key or other PEM block.
func parseUpstreamCA(raw string) ([]*x509.Certificate, error) {
	remaining := []byte(raw)
	roots := make([]*x509.Certificate, 0, 1)
	for {
		block, rest := pem.Decode(remaining)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, fmt.Errorf("contains a %q PEM block; only CA certificates are allowed", block.Type)
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("contains an invalid certificate: %w", err)
		}
		if !certificate.IsCA {
			return nil, fmt.Errorf("contains a certificate that is not a CA")
		}
		roots = append(roots, certificate)
		remaining = rest
	}
	if len(bytes.TrimSpace(remaining)) > 0 {
		return nil, fmt.Errorf("contains trailing data that is not a PEM certificate")
	}
	if len(roots) == 0 {
		return nil, fmt.Errorf("must contain at least one PEM CA certificate")
	}
	return roots, nil
}

var decimalPattern = regexp.MustCompile(`^[0-9]+$`)

// ParseIngressProfiles validates data.ingressProfiles.json against the exact
// shape KOSD-C-130 fixes.
func ParseIngressProfiles(raw string) ([]Profile, error) {
	var items []json.RawMessage
	if err := json.Unmarshal([]byte(raw), &items); err != nil {
		return nil, fmt.Errorf("must be a JSON array")
	}
	profiles := make([]Profile, 0, len(items))
	seenClass := map[string]bool{}
	for index, item := range items {
		profile, err := parseProfile(item)
		if err != nil {
			return nil, fmt.Errorf("item %d: %w", index, err)
		}
		if seenClass[profile.ClassName] {
			return nil, fmt.Errorf("item %d: duplicate className %q", index, profile.ClassName)
		}
		seenClass[profile.ClassName] = true
		profiles = append(profiles, profile)
	}
	return profiles, nil
}

func parseProfile(raw json.RawMessage) (Profile, error) {
	fields, err := exactObject(raw, "className", "controller", "mode", "observedObjects")
	if err != nil {
		return Profile{}, err
	}
	className, err := requiredString(fields["className"], "className")
	if err != nil {
		return Profile{}, err
	}
	controller, err := requiredString(fields["controller"], "controller")
	if err != nil {
		return Profile{}, err
	}
	mode, err := requiredString(fields["mode"], "mode")
	if err != nil {
		return Profile{}, err
	}
	if mode != ModeRawPass && mode != ModeRejectThenPass {
		return Profile{}, fmt.Errorf("mode %q must be raw-pass or reject-then-pass", mode)
	}
	var rawObjects []json.RawMessage
	if err := json.Unmarshal(fields["observedObjects"], &rawObjects); err != nil {
		return Profile{}, fmt.Errorf("observedObjects must be a non-empty array")
	}
	if len(rawObjects) == 0 {
		return Profile{}, fmt.Errorf("observedObjects must be a non-empty array")
	}
	objects := make([]ObservedObject, 0, len(rawObjects))
	seen := map[string]bool{}
	for index, item := range rawObjects {
		object, err := parseObservedObject(item)
		if err != nil {
			return Profile{}, fmt.Errorf("observedObjects[%d]: %w", index, err)
		}
		key := object.APIVersion + "|" + object.Kind + "|" + object.Namespace + "|" + object.Name
		if seen[key] {
			return Profile{}, fmt.Errorf("observedObjects[%d] duplicates %s", index, key)
		}
		seen[key] = true
		objects = append(objects, object)
	}
	return Profile{ClassName: className, Controller: controller, Mode: mode, ObservedObjects: objects}, nil
}

func parseObservedObject(raw json.RawMessage) (ObservedObject, error) {
	fields, err := exactObject(raw, "apiVersion", "kind", "namespace", "name", "uid", "version")
	if err != nil {
		return ObservedObject{}, err
	}
	object := ObservedObject{}
	for _, key := range []string{"apiVersion", "kind", "name", "uid", "version"} {
		value, present := fields[key]
		if !present {
			return ObservedObject{}, fmt.Errorf("%s is required", key)
		}
		parsed, err := requiredString(value, key)
		if err != nil {
			return ObservedObject{}, err
		}
		switch key {
		case "apiVersion":
			object.APIVersion = parsed
		case "kind":
			object.Kind = parsed
		case "name":
			object.Name = parsed
		case "uid":
			object.UID = parsed
		case "version":
			object.Version = parsed
		}
	}
	namespaceValue, present := fields["namespace"]
	if !present {
		return ObservedObject{}, fmt.Errorf("namespace is required")
	}
	if err := json.Unmarshal(namespaceValue, &object.Namespace); err != nil {
		return ObservedObject{}, fmt.Errorf("namespace must be a string")
	}
	if object.Namespace == "" && !clusterScopedKind(object.Kind) {
		return ObservedObject{}, fmt.Errorf("namespace may be empty only for a cluster-scoped object")
	}
	if object.Namespace != "" && clusterScopedKind(object.Kind) {
		return ObservedObject{}, fmt.Errorf("cluster-scoped %s must carry an empty namespace", object.Kind)
	}
	if object.Kind == "Deployment" && !decimalPattern.MatchString(object.Version) {
		return ObservedObject{}, fmt.Errorf("Deployment version must be the decimal metadata.generation")
	}
	return object, nil
}

// clusterScopedKind reports the kinds the profile may pin without a namespace.
func clusterScopedKind(kind string) bool {
	switch kind {
	case "IngressClass", "Namespace", "Node", "PersistentVolume", "ClusterRole",
		"ClusterRoleBinding", "CustomResourceDefinition", "PriorityClass", "StorageClass":
		return true
	default:
		return false
	}
}

func exactObject(raw json.RawMessage, keys ...string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("must be an object")
	}
	want := make(map[string]bool, len(keys))
	for _, key := range keys {
		want[key] = true
	}
	for key := range fields {
		if !want[key] {
			return nil, fmt.Errorf("carries unknown field %q", key)
		}
	}
	for _, key := range keys {
		if _, present := fields[key]; !present {
			return nil, fmt.Errorf("is missing field %q", key)
		}
	}
	return fields, nil
}

func requiredString(raw json.RawMessage, key string) (string, error) {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("%s must be a string", key)
	}
	if strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("%s must be non-empty", key)
	}
	return value, nil
}

// SelectProfile picks the one profile that matches both the configured class
// and the actual IngressClass.spec.controller. Another class using the same
// controller is not a duplicate: the match is on the unique className.
func (r Routing) SelectProfile(controller string) (Profile, error) {
	for _, profile := range r.Profiles {
		if profile.ClassName != r.IngressClassName {
			continue
		}
		if profile.Controller != controller {
			return Profile{}, fmt.Errorf("profile %q expects controller %q but IngressClass uses %q",
				r.IngressClassName, profile.Controller, controller)
		}
		return profile, nil
	}
	return Profile{}, fmt.Errorf("no ingress profile matches className %q", r.IngressClassName)
}

// ObservedState is what the cluster reports for one observed object.
type ObservedState struct {
	UID        string
	Version    string
	Parameters *ObservedReference
}

// ObservedReference names an IngressClass parameters object.
type ObservedReference struct {
	APIVersion string
	Kind       string
	Namespace  string
	Name       string
}

// ObservedObjectSource reads the live state of one profile-pinned object.
type ObservedObjectSource interface {
	Observe(ctx context.Context, object ObservedObject) (ObservedState, error)
}

// VerifyProfile checks every observed object's UID and version and, for the
// selected IngressClass, its parameters reference.
func VerifyProfile(ctx context.Context, source ObservedObjectSource, profile Profile) error {
	for _, object := range profile.ObservedObjects {
		state, err := source.Observe(ctx, object)
		if err != nil {
			return fmt.Errorf("observe %s %s/%s: %w", object.Kind, object.Namespace, object.Name, err)
		}
		if state.UID != object.UID {
			return fmt.Errorf("%s %s/%s UID changed from %q to %q", object.Kind, object.Namespace, object.Name, object.UID, state.UID)
		}
		if state.Version != object.Version {
			return fmt.Errorf("%s %s/%s version changed from %q to %q", object.Kind, object.Namespace, object.Name, object.Version, state.Version)
		}
		if object.Kind == "IngressClass" && state.Parameters != nil {
			if !profilePins(profile, *state.Parameters) {
				return fmt.Errorf("IngressClass %s parameters %s %s/%s are not declared in observedObjects",
					object.Name, state.Parameters.Kind, state.Parameters.Namespace, state.Parameters.Name)
			}
		}
	}
	return nil
}

func profilePins(profile Profile, ref ObservedReference) bool {
	for _, object := range profile.ObservedObjects {
		if object.APIVersion == ref.APIVersion && object.Kind == ref.Kind &&
			object.Namespace == ref.Namespace && object.Name == ref.Name {
			return true
		}
	}
	return false
}

// SplitterPodAnnotation names the one container that receives the splitter
// configuration (KOSD-C-130).
const SplitterPodAnnotation = "kos.tsic.top/app-assets-splitter"

// Env names the splitter reads at startup (KOSD-C-130).
const (
	EnvAssetUpstream        = "KOS_APP_ASSET_UPSTREAM"
	EnvAssetUpstreamCA      = "KOS_APP_ASSET_UPSTREAM_CA_PEM"
	EnvAssetConfigUID       = "KOS_APP_ASSET_CONFIG_UID"
	EnvAssetConfigVersion   = "KOS_APP_ASSET_CONFIG_VERSION"
	EnvAssetPodUID          = "KOS_APP_ASSET_POD_UID"
	AssetStatusPortName     = "asset-status"
	AssetHTTPPortName       = "http"
	AssetStatusPath         = "/internal/app-assets/status"
	AssetReadyPath          = "/internal/app-assets/ready"
	AssetSubtree            = "/app-assets"
	assetStatusListenEnvKey = "KOS_APP_ASSET_STATUS_LISTEN"
)

// SplitterContainer validates the Pod template annotation and ports of one
// same-origin application workload. It returns the index of the single normal
// container the annotation names; missing annotation, unknown container or a
// missing/duplicate port is an assembly error.
func SplitterContainer(podTemplate map[string]any) (int, error) {
	metadata, _ := podTemplate["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]any)
	name, _ := annotations[SplitterPodAnnotation].(string)
	if strings.TrimSpace(name) == "" {
		return -1, fmt.Errorf("pod template annotation %s is missing", SplitterPodAnnotation)
	}
	spec, _ := podTemplate["spec"].(map[string]any)
	containers, _ := spec["containers"].([]any)
	index := -1
	for position, raw := range containers {
		container, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if containerName, _ := container["name"].(string); containerName == name {
			if index >= 0 {
				return -1, fmt.Errorf("container %q appears more than once", name)
			}
			index = position
		}
	}
	if index < 0 {
		return -1, fmt.Errorf("annotation %s names no container %q", SplitterPodAnnotation, name)
	}
	container, _ := containers[index].(map[string]any)
	ports, _ := container["ports"].([]any)
	httpPort, hasHTTP, err := uniqueContainerPort(ports, AssetHTTPPortName)
	if err != nil {
		return -1, fmt.Errorf("splitter container %q %v", name, err)
	}
	statusPort, hasStatus, err := uniqueContainerPort(ports, AssetStatusPortName)
	if err != nil {
		return -1, fmt.Errorf("splitter container %q %v", name, err)
	}
	if !hasHTTP {
		return -1, fmt.Errorf("splitter container %q declares no %s port", name, AssetHTTPPortName)
	}
	if !hasStatus {
		return -1, fmt.Errorf("splitter container %q declares no %s port", name, AssetStatusPortName)
	}
	if statusPort == httpPort {
		return -1, fmt.Errorf("splitter container %q shares port %d between %s and %s", name, statusPort, AssetHTTPPortName, AssetStatusPortName)
	}
	return index, nil
}

// splitterStatusPort returns the unique asset-status port of the annotated
// splitter container. The observer takes this port from the Pod spec, never
// from EndpointSlice ports (KOSD-C-130).
func splitterStatusPort(podTemplate map[string]any) (int64, error) {
	index, err := SplitterContainer(podTemplate)
	if err != nil {
		return 0, err
	}
	spec, _ := podTemplate["spec"].(map[string]any)
	containers, _ := spec["containers"].([]any)
	container, _ := containers[index].(map[string]any)
	ports, _ := container["ports"].([]any)
	port, ok, err := uniqueContainerPort(ports, AssetStatusPortName)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, fmt.Errorf("splitter container declares no %s port", AssetStatusPortName)
	}
	return port, nil
}

func uniqueContainerPort(ports []any, name string) (int64, bool, error) {
	var found int64
	count := 0
	for _, raw := range ports {
		port, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if text, _ := port["name"].(string); text != name {
			continue
		}
		switch value := port["containerPort"].(type) {
		case int64:
			found = value
		case int32:
			found = int64(value)
		case int:
			found = int64(value)
		case float64:
			found = int64(value)
		default:
			return 0, false, fmt.Errorf("declares %s port without a containerPort", name)
		}
		count++
	}
	if count > 1 {
		return 0, false, fmt.Errorf("declares more than one %s port", name)
	}
	return found, count == 1, nil
}

// SplitterValues is one authoritative routing snapshot injected into the
// splitter container.
type SplitterValues struct {
	Upstream      string
	UpstreamCA    string
	ConfigUID     string
	ConfigVersion string
}

// InjectSplitterEnv replaces any package- or spec-provided values of the five
// splitter environment names on the annotated container only, and injects the
// runtime Pod UID through the downward API (KOSD-C-130).
func InjectSplitterEnv(podTemplate map[string]any, values SplitterValues) error {
	index, err := SplitterContainer(podTemplate)
	if err != nil {
		return err
	}
	spec, _ := podTemplate["spec"].(map[string]any)
	containers, _ := spec["containers"].([]any)
	container, _ := containers[index].(map[string]any)
	existing, _ := container["env"].([]any)
	reserved := map[string]bool{
		EnvAssetUpstream: true, EnvAssetUpstreamCA: true, EnvAssetConfigUID: true,
		EnvAssetConfigVersion: true, EnvAssetPodUID: true,
	}
	kept := make([]any, 0, len(existing)+5)
	for _, raw := range existing {
		entry, ok := raw.(map[string]any)
		if !ok {
			kept = append(kept, raw)
			continue
		}
		name, _ := entry["name"].(string)
		if reserved[name] {
			continue
		}
		kept = append(kept, entry)
	}
	kept = append(kept,
		map[string]any{"name": EnvAssetUpstream, "value": values.Upstream},
		map[string]any{"name": EnvAssetUpstreamCA, "value": values.UpstreamCA},
		map[string]any{"name": EnvAssetConfigUID, "value": values.ConfigUID},
		map[string]any{"name": EnvAssetConfigVersion, "value": values.ConfigVersion},
		map[string]any{"name": EnvAssetPodUID, "valueFrom": map[string]any{
			"fieldRef": map[string]any{"fieldPath": "metadata.uid"},
		}},
	)
	container["env"] = kept
	containers[index] = container
	spec["containers"] = containers
	podTemplate["spec"] = spec
	return nil
}

// StripSplitterEnv removes the five controller-managed splitter environment
// names from the annotated container so drift comparison ignores values the
// controller injects from ConfigMap/kosd-window-routing (KOSD-C-130).
func StripSplitterEnv(podTemplate map[string]any) error {
	index, err := SplitterContainer(podTemplate)
	if err != nil {
		return err
	}
	spec, _ := podTemplate["spec"].(map[string]any)
	containers, _ := spec["containers"].([]any)
	container, _ := containers[index].(map[string]any)
	existing, _ := container["env"].([]any)
	reserved := map[string]bool{
		EnvAssetUpstream: true, EnvAssetUpstreamCA: true, EnvAssetConfigUID: true,
		EnvAssetConfigVersion: true, EnvAssetPodUID: true,
	}
	kept := make([]any, 0, len(existing))
	for _, raw := range existing {
		entry, ok := raw.(map[string]any)
		if !ok {
			kept = append(kept, raw)
			continue
		}
		name, _ := entry["name"].(string)
		if reserved[name] {
			continue
		}
		kept = append(kept, entry)
	}
	container["env"] = kept
	containers[index] = container
	spec["containers"] = containers
	podTemplate["spec"] = spec
	return nil
}
