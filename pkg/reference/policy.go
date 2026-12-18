package reference

import (
	"encoding/base64"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/pkg/markers"
	writecfg "github.com/tsic404/kosd/pkg/write"
)

const (
	// WebhookConfigurationName names the one admission configuration KOS owns
	// (C-99). It is cluster scoped and carries every served class's reference
	// rule as one webhook entry.
	WebhookConfigurationName = "kos-reference"
	// WebhookNamePrefix names one class's webhook entry.
	WebhookNamePrefix = "reference."
	// WebhookPath is the route the control plane serves the admission review on.
	WebhookPath = "/api/v1/admission/references"
	// WebhookAnnotation names the pending write in the audit record of the
	// request (C-101). The admission response carries it as an audit annotation,
	// and the running kernel records it on the same request.
	WebhookAnnotation = "kos-reference-request"
	// WebhookFailurePolicy is the only policy that closes the gate (C-100).
	WebhookFailurePolicy = "Fail"
	// WebhookTimeoutSeconds bounds one admission call.
	WebhookTimeoutSeconds = 5
)

// WebhookGroup and WebhookVersion are the served version of the admission
// configuration (C-99).
const (
	WebhookGroup   = "admissionregistration.k8s.io"
	WebhookVersion = "v1"
)

// WebhookConfigResource is the cluster-scoped collection of validating webhook
// configurations.
const WebhookConfigResource = "validatingwebhookconfigurations"

// WebhookEndpoint is where the control plane serves the admission review and
// the CA the running kernel must trust (C-99, C-100). A cluster deployment
// names the endpoint by Service reference: the running kernel does not promise
// to resolve a cluster DNS name from a URL (C-100).
type WebhookEndpoint struct {
	// URL is the https address the running kernel calls when no Service is
	// configured.
	URL string
	// Service names the in-cluster Service the running kernel calls.
	Service *WebhookService
	// CABundle is the PEM bundle the running kernel trusts.
	CABundle []byte
}

// WebhookService is the in-cluster endpoint a webhook client config names.
type WebhookService struct {
	Namespace string
	Name      string
	Port      int32
	Path      string
}

// Class is one extension object class the reference gate covers: the class
// identity, the versions it is served in, and the references it declares.
type Class struct {
	Group      string
	Kind       string
	Versions   []string
	Resource   string
	Namespaced bool
	References []Reference
}

// WebhookName is the name of one class's webhook entry. It is derived from the
// class, so the control plane finds the entry a served class requires without
// keeping a second registry.
func WebhookName(class Class) string {
	return WebhookNamePrefix + strings.ToLower(class.Group) + "." + strings.ToLower(class.Resource) + ".kosd.tsic.top"
}

// WebhookConfiguration renders the single admission configuration KOS creates:
// one webhook entry per served class, matching only creates and updates of that
// class, only KOS-created instances, and only writes that introduce a declared
// reference (C-99). The rule that reads the referenced object lives in the
// control plane the entry points at (C-97).
func WebhookConfiguration(classes []Class, endpoint WebhookEndpoint) (*unstructured.Unstructured, error) {
	if (endpoint.URL == "" && endpoint.Service == nil) || len(endpoint.CABundle) == 0 {
		return nil, fmt.Errorf("reference webhook needs an address and a CA bundle")
	}
	served := make([]Class, 0, len(classes))
	for _, class := range classes {
		if len(class.References) == 0 {
			continue
		}
		served = append(served, class)
	}
	if len(served) == 0 {
		return nil, nil
	}
	sort.SliceStable(served, func(left, right int) bool {
		if served[left].Group != served[right].Group {
			return served[left].Group < served[right].Group
		}
		return served[left].Resource < served[right].Resource
	})
	webhooks := make([]any, 0, len(served))
	for _, class := range served {
		if class.Group == "" || class.Resource == "" || class.Kind == "" {
			return nil, fmt.Errorf("reference webhook needs a class group, kind and resource")
		}
		if len(class.Versions) == 0 {
			return nil, fmt.Errorf("reference webhook of %s/%s needs at least one served version", class.Group, class.Resource)
		}
		expression, err := IntroducesExpression(class.References)
		if err != nil {
			return nil, err
		}
		versions := make([]any, 0, len(class.Versions))
		for _, version := range class.Versions {
			versions = append(versions, version)
		}
		scope := "Namespaced"
		if !class.Namespaced {
			scope = "Cluster"
		}
		webhooks = append(webhooks, map[string]any{
			"name":                    WebhookName(class),
			"admissionReviewVersions": []any{"v1"},
			"sideEffects":             "None",
			"failurePolicy":           WebhookFailurePolicy,
			"timeoutSeconds":          int64(WebhookTimeoutSeconds),
			"clientConfig":            clientConfig(endpoint),
			"rules": []any{map[string]any{
				"operations":  []any{"CREATE", "UPDATE"},
				"apiGroups":   []any{class.Group},
				"apiVersions": versions,
				"resources":   []any{class.Resource},
				"scope":       scope,
			}},
			// Only a write that introduces a declared reference is judged: a
			// retained or removed reference and a write to another field do not
			// match, so the class's other writes stay independent of the gate
			// (C-99).
			"matchConditions": []any{map[string]any{
				"name":       "introduces-reference",
				"expression": expression,
			}},
			"objectSelector": map[string]any{
				"matchLabels": map[string]any{markers.ManagedBy: writecfg.ManagedByValue},
			},
		})
	}
	configuration := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": WebhookGroup + "/" + WebhookVersion,
		"kind":       "ValidatingWebhookConfiguration",
		"metadata": map[string]any{
			"name":   WebhookConfigurationName,
			"labels": map[string]any{markers.ManagedBy: writecfg.ManagedByValue},
		},
		"webhooks": webhooks,
	}}
	return configuration, nil
}

// clientConfig renders the admission client config: a Service reference for an
// in-cluster endpoint, a URL otherwise (C-100).
func clientConfig(endpoint WebhookEndpoint) map[string]any {
	config := map[string]any{"caBundle": base64.StdEncoding.EncodeToString(endpoint.CABundle)}
	if endpoint.Service != nil {
		config["service"] = map[string]any{
			"namespace": endpoint.Service.Namespace,
			"name":      endpoint.Service.Name,
			"port":      int64(endpoint.Service.Port),
			"path":      endpoint.Service.Path,
		}
		return config
	}
	config["url"] = endpoint.URL
	return config
}

// IntroducesExpression renders the match condition of one class: true when the
// write adds a reference edge to the class's declared paths that the stored
// object does not already carry. The cell compares the edge's identity — group,
// kind, namespace and name, plus the target UID when the path opted into UID
// matching — so refreshing the basis of a retained edge and removing an edge
// do not match, exactly as Introduced treats them (C-19, C-98, C-99). A value
// of another class, and a value that is not a reference, do not match either.
func IntroducesExpression(declarations []Reference) (string, error) {
	if len(declarations) == 0 {
		return "", fmt.Errorf("a reference match condition needs at least one declared path")
	}
	parts := make([]string, 0, len(declarations))
	for _, declaration := range declarations {
		expression, err := introducesExpression(declaration)
		if err != nil {
			return "", err
		}
		parts = append(parts, expression)
	}
	return strings.Join(parts, " || "), nil
}

// introducesExpression renders one declared path's "this write introduces an
// edge to the declared class" test.
func introducesExpression(declaration Reference) (string, error) {
	segments := strings.Split(declaration.Path, ".")
	if declaration.Path == "" {
		return "", fmt.Errorf("a reference match condition needs a declared path")
	}
	if declaration.Kind != "" && !IsKind(declaration.Kind) {
		return "", fmt.Errorf("reference path %q declares an invalid target kind %q", declaration.Path, declaration.Kind)
	}
	for _, segment := range segments {
		if !IsIdentifier(segment) {
			return "", fmt.Errorf("reference path %s cannot be checked by an admission condition: segment %q is not a field name", declaration.Path, segment)
		}
	}
	access := "object." + strings.Join(segments, ".")
	oldAccess := "oldObject." + strings.Join(segments, ".")
	guards := make([]string, 0, len(segments))
	oldGuards := make([]string, 0, len(segments))
	for index := range segments {
		guards = append(guards, "has("+("object."+strings.Join(segments[:index+1], "."))+")")
		if index < len(segments)-1 {
			oldGuards = append(oldGuards, "has("+("oldObject."+strings.Join(segments[:index+1], "."))+")")
		}
	}
	prefix := strings.Join(guards, " && ")
	oldPrefix := "oldObject != null && "
	if len(oldGuards) > 0 {
		oldPrefix += strings.Join(oldGuards, " && ") + " && "
	}
	classMatch := func(value string) string {
		match := "has(" + value + ".kind) && has(" + value + ".name)"
		if declaration.Kind != "" {
			match += " && " + value + ".kind == " + strconv.Quote(declaration.Kind)
		}
		if declaration.Group != "" {
			match += " && ((has(" + value + ".group) && " + value + ".group == " + strconv.Quote(declaration.Group) + ") || (has(" + value + ".apiVersion) && " + value + ".apiVersion.startsWith(" + strconv.Quote(declaration.Group+"/") + ")))"
		}
		return "(" + match + ")"
	}
	key := func(value string) string {
		expression := "((has(" + value + ".group) ? " + value + ".group : \"\") + \"/\" + " + value + ".kind + \"/\" + (has(" + value + ".namespace) ? " + value + ".namespace : \"\") + \"/\" + " + value + ".name)"
		if declaration.MatchTargetUID {
			expression += " + (has(" + value + ".uid) && " + value + ".uid != \"\" ? \"|\" + " + value + ".uid : \"\")"
		}
		return expression
	}
	retained := oldPrefix + "has(" + oldAccess + ") && type(" + oldAccess + ") == list && " +
		oldAccess + ".exists(previous, " + classMatch("previous") + " && " + key("previous") + " == " + key("item") + ")"
	listMatch := "type(" + access + ") == list && " +
		access + ".exists(item, " + classMatch("item") + " && !(" + retained + "))"
	singleRetained := oldPrefix + "has(" + oldAccess + ") && type(" + oldAccess + ") != list && " +
		key(access) + " == " + key(oldAccess)
	singleMatch := "type(" + access + ") != list && " + classMatch(access) + " && !(" + singleRetained + ")"
	return "(" + prefix + " && (" + listMatch + " || " + singleMatch + "))", nil
}

// Gate states. A gate that is not Available makes a reference introduction fail
// with the control plane's retryable answer, because the running kernel would
// not deny the write it cannot judge (C-97, C-100).
const (
	// ReasonConfigMissing means KOS owns no admission configuration.
	ReasonConfigMissing = "config_missing"
	// ReasonConfigDisabled means the class's webhook entry is absent.
	ReasonConfigDisabled = "config_disabled"
	// ReasonFailureOpen means the entry is configured to allow a failed call, or
	// matches writes it cannot judge.
	ReasonFailureOpen = "failure_open"
	// ReasonNotMatching means the entry's rules, selector or match conditions do
	// not select this write.
	ReasonNotMatching = "not_matching"
	// ReasonEndpointMismatch means the entry does not point at this control
	// plane's admission endpoint.
	ReasonEndpointMismatch = "endpoint_mismatch"
	// ReasonEndpointNotReady means this process no longer serves the endpoint
	// the configuration points at.
	ReasonEndpointNotReady = "endpoint_not_ready"
	// ReasonConfigUnreadable means the configuration could not be read.
	ReasonConfigUnreadable = "config_unreadable"
	// ReasonRegistryUnavailable means the pending writes cannot be recorded, so
	// the gate could not decide this write (C-100, C-101).
	ReasonRegistryUnavailable = "registry_unavailable"
)

// Gate is the observed state of the cluster's reference gate for one write.
type Gate struct {
	// Available reports that the running kernel denies what the control plane
	// would refuse.
	Available bool
	// Reason names why the gate is unavailable; empty when it is available.
	Reason string
}

// Write names the request a gate has to cover.
type Write struct {
	Group     string
	Version   string
	Resource  string
	Operation string
	Namespace string
}

// GateState reads one class's webhook entry from the admission configuration
// and judges whether it covers the write. The entry must be the one this
// process renders for the class — rule, selector, match condition, endpoint and
// failure policy — because an entry that exists but does not select this write
// would let the running kernel skip the judgment (C-99, C-100).
func GateState(configuration *unstructured.Unstructured, class Class, write Write, endpoint WebhookEndpoint) Gate {
	if configuration == nil {
		return Gate{Reason: ReasonConfigMissing}
	}
	if labels, _, _ := unstructured.NestedStringMap(configuration.Object, "metadata", "labels"); labels[markers.ManagedBy] != writecfg.ManagedByValue {
		return Gate{Reason: ReasonConfigMissing}
	}
	webhooks, found, err := unstructured.NestedSlice(configuration.Object, "webhooks")
	if err != nil || !found {
		return Gate{Reason: ReasonConfigMissing}
	}
	name := WebhookName(class)
	for _, raw := range webhooks {
		entry, _ := raw.(map[string]any)
		if entry == nil {
			continue
		}
		entryName, _ := entry["name"].(string)
		if entryName == name {
			return gateEntry(entry, class, write, endpoint)
		}
	}
	return Gate{Reason: ReasonConfigDisabled}
}

// gateEntry judges one entry against the configuration this process renders for
// the class.
func gateEntry(entry map[string]any, class Class, write Write, endpoint WebhookEndpoint) Gate {
	failurePolicy, _, _ := unstructured.NestedString(entry, "failurePolicy")
	if failurePolicy != WebhookFailurePolicy {
		return Gate{Reason: ReasonFailureOpen}
	}
	if !endpointMatches(entry, endpoint) {
		return Gate{Reason: ReasonEndpointMismatch}
	}
	if !canonicalEntry(entry, class) {
		return Gate{Reason: ReasonNotMatching}
	}
	if !entryCovers(entry, write) {
		return Gate{Reason: ReasonNotMatching}
	}
	return Gate{Available: true}
}

// endpointMatches reports whether the entry calls the endpoint this process
// published: the Service reference (or URL) and the entry path exactly.
func endpointMatches(entry map[string]any, endpoint WebhookEndpoint) bool {
	if endpoint.Service != nil {
		service, found, _ := unstructured.NestedMap(entry, "clientConfig", "service")
		if !found {
			return false
		}
		port, _, _ := unstructured.NestedInt64(service, "port")
		return service["namespace"] == endpoint.Service.Namespace && service["name"] == endpoint.Service.Name &&
			port == int64(endpoint.Service.Port) && service["path"] == endpoint.Service.Path
	}
	url, _, _ := unstructured.NestedString(entry, "clientConfig", "url")
	return url != "" && url == endpoint.URL
}

// canonicalEntry reports whether the entry is exactly the one this process
// renders for the class. A changed expression, an extra rule, a looser selector
// or a different review shape would let the running kernel judge (or skip)
// writes differently than the control plane expects (C-99).
func canonicalEntry(entry map[string]any, class Class) bool {
	expression, err := IntroducesExpression(class.References)
	if err != nil {
		return false
	}
	versions, _, _ := unstructured.NestedStringSlice(entry, "admissionReviewVersions")
	if !slices.Equal(versions, []string{"v1"}) {
		return false
	}
	if sideEffects, _, _ := unstructured.NestedString(entry, "sideEffects"); sideEffects != "None" {
		return false
	}
	if timeout, found, _ := unstructured.NestedInt64(entry, "timeoutSeconds"); !found || timeout != int64(WebhookTimeoutSeconds) {
		return false
	}
	conditions, found, _ := unstructured.NestedSlice(entry, "matchConditions")
	if !found || len(conditions) != 1 {
		return false
	}
	condition, _ := conditions[0].(map[string]any)
	if condition == nil || condition["name"] != "introduces-reference" || condition["expression"] != expression {
		return false
	}
	selector, found, _ := unstructured.NestedMap(entry, "objectSelector")
	if !found || !reflect.DeepEqual(selector, map[string]any{"matchLabels": map[string]any{markers.ManagedBy: writecfg.ManagedByValue}}) {
		return false
	}
	rules, found, _ := unstructured.NestedSlice(entry, "rules")
	if !found || len(rules) != 1 {
		return false
	}
	rule, _ := rules[0].(map[string]any)
	if rule == nil {
		return false
	}
	groups, _, _ := unstructured.NestedStringSlice(rule, "apiGroups")
	resources, _, _ := unstructured.NestedStringSlice(rule, "resources")
	operations, _, _ := unstructured.NestedStringSlice(rule, "operations")
	ruleVersions, _, _ := unstructured.NestedStringSlice(rule, "apiVersions")
	scope, _, _ := unstructured.NestedString(rule, "scope")
	expectedScope := "Namespaced"
	if !class.Namespaced {
		expectedScope = "Cluster"
	}
	return slices.Equal(groups, []string{class.Group}) && slices.Equal(resources, []string{class.Resource}) &&
		slices.Equal(operations, []string{"CREATE", "UPDATE"}) && slices.Equal(ruleVersions, class.Versions) &&
		scope == expectedScope
}

// entryCovers reports whether one webhook entry's rule selects the write.
func entryCovers(entry map[string]any, write Write) bool {
	rules, found, _ := unstructured.NestedSlice(entry, "rules")
	if !found {
		return false
	}
	for _, raw := range rules {
		rule, _ := raw.(map[string]any)
		if ruleMatches(rule, write) {
			return true
		}
	}
	return false
}

// ruleMatches reports whether one admission rule names the write.
func ruleMatches(rule map[string]any, write Write) bool {
	groups, _, _ := unstructured.NestedStringSlice(rule, "apiGroups")
	versions, _, _ := unstructured.NestedStringSlice(rule, "apiVersions")
	resources, _, _ := unstructured.NestedStringSlice(rule, "resources")
	operations, _, _ := unstructured.NestedStringSlice(rule, "operations")
	return namesMatch(groups, write.Group) && namesMatch(versions, write.Version) &&
		namesMatch(resources, write.Resource) && namesMatch(operations, write.Operation)
}

// namesMatch reports whether a rule list names one value, honouring "*".
func namesMatch(names []string, value string) bool {
	for _, name := range names {
		if name == "*" || name == value {
			return true
		}
	}
	return false
}

// IsIdentifier reports whether a path segment can be read as a field name by the
// admission condition's expression language.
func IsIdentifier(segment string) bool {
	if segment == "" {
		return false
	}
	for index, character := range segment {
		switch {
		case character >= 'a' && character <= 'z', character >= 'A' && character <= 'Z', character == '_':
		case character >= '0' && character <= '9' && index > 0:
		default:
			return false
		}
	}
	return true
}

// IsKind reports whether a name is a kind: a leading capital letter followed by
// letters and digits, which is the shape the kernel and the extensions use.
func IsKind(name string) bool {
	if name == "" {
		return false
	}
	for index, character := range name {
		switch {
		case character >= 'A' && character <= 'Z', character >= 'a' && character <= 'z':
		case character >= '0' && character <= '9' && index > 0:
		default:
			return false
		}
	}
	return true
}
