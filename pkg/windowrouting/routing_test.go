package windowrouting

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"
)

func testCA(t *testing.T, commonName string) (*x509.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return certificate, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func validProfileJSON() string {
	return `[{"className":"nginx-raw","controller":"k8s.io/ingress-nginx","mode":"raw-pass","observedObjects":[` +
		`{"apiVersion":"networking.k8s.io/v1","kind":"IngressClass","namespace":"","name":"nginx-raw","uid":"class-uid","version":"12"},` +
		`{"apiVersion":"apps/v1","kind":"Deployment","namespace":"ingress-nginx","name":"controller","uid":"deploy-uid","version":"7"}]}]`
}

func validRoutingData(t *testing.T) map[string]string {
	t.Helper()
	_, caPEM := testCA(t, "bff-ca")
	return map[string]string{
		AssetUpstreamKey:    "https://asset.internal:8443",
		AssetUpstreamCAKey:  string(caPEM),
		IngressClassNameKey: "nginx-raw",
		IngressProfilesKey:  validProfileJSON(),
	}
}

func TestParseRoutingAcceptsTheCompleteDeploymentBinding(t *testing.T) {
	routing, err := ParseRouting(validRoutingData(t), "cm-uid", "42")
	if err != nil {
		t.Fatalf("parse routing: %v", err)
	}
	if routing.AssetUpstream != "https://asset.internal:8443" {
		t.Fatalf("assetUpstream = %q", routing.AssetUpstream)
	}
	if len(routing.AssetUpstreamRoots) != 1 || !routing.AssetUpstreamRoots[0].IsCA {
		t.Fatalf("CA roots = %v, want one CA certificate", routing.AssetUpstreamRoots)
	}
	if routing.IngressClassName != "nginx-raw" || uniqueProfile(routing) == nil {
		t.Fatalf("routing = %+v", routing)
	}
	if routing.UID != "cm-uid" || routing.ResourceVersion != "42" {
		t.Fatalf("version carriers = %q %q", routing.UID, routing.ResourceVersion)
	}
}

func uniqueProfile(routing Routing) *Profile {
	if len(routing.Profiles) != 1 {
		return nil
	}
	return &routing.Profiles[0]
}

func TestParseRoutingRejectsMissingOrInvalidKeys(t *testing.T) {
	_, caPEM := testCA(t, "bff-ca")
	validCA := string(caPEM)
	cases := []struct {
		name   string
		mutate func(map[string]string)
		want   string
	}{
		{"missing upstream", func(data map[string]string) { delete(data, AssetUpstreamKey) }, AssetUpstreamKey},
		{"http upstream", func(data map[string]string) { data[AssetUpstreamKey] = "http://asset.internal:8443" }, "https origin"},
		{"upstream path", func(data map[string]string) { data[AssetUpstreamKey] = "https://asset.internal:8443/assets" }, "without credentials"},
		{"upstream credentials", func(data map[string]string) { data[AssetUpstreamKey] = "https://user:pass@asset.internal:8443" }, "without credentials"},
		{"upstream query", func(data map[string]string) { data[AssetUpstreamKey] = "https://asset.internal:8443?x=1" }, "without credentials"},
		{"missing CA", func(data map[string]string) { delete(data, AssetUpstreamCAKey) }, AssetUpstreamCAKey},
		{"empty CA", func(data map[string]string) { data[AssetUpstreamCAKey] = "" }, "at least one"},
		{"private key", func(data map[string]string) {
			data[AssetUpstreamCAKey] = validCA + "\n-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n"
		}, "PRIVATE KEY"},
		{"non-CA cert", func(data map[string]string) { data[AssetUpstreamCAKey] = nonCACertPEM(t) }, "not a CA"},
		{"missing class", func(data map[string]string) { delete(data, IngressClassNameKey) }, IngressClassNameKey},
		{"missing profiles", func(data map[string]string) { delete(data, IngressProfilesKey) }, IngressProfilesKey},
		{"bad profiles JSON", func(data map[string]string) { data[IngressProfilesKey] = "{}" }, "JSON array"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			data := validRoutingData(t)
			testCase.mutate(data)
			if _, err := ParseRouting(data, "uid", "1"); err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("error = %v, want mention of %q", err, testCase.want)
			}
		})
	}
}

func nonCACertPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "leaf"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         false,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestParseIngressProfilesEnforcesTheExactShape(t *testing.T) {
	cases := map[string]string{
		"valid":              validProfileJSON(),
		"duplicate class":    `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"v1","kind":"ConfigMap","namespace":"ns","name":"n","uid":"u","version":"1"}]},{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"v1","kind":"ConfigMap","namespace":"ns","name":"m","uid":"u","version":"1"}]}]`,
		"unknown mode":       `[{"className":"a","controller":"c","mode":"rewrite","observedObjects":[{"apiVersion":"v1","kind":"ConfigMap","namespace":"ns","name":"n","uid":"u","version":"1"}]}]`,
		"missing version":    `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"v1","kind":"ConfigMap","namespace":"ns","name":"n","uid":"u"}]}]`,
		"extra field":        `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"v1","kind":"ConfigMap","namespace":"ns","name":"n","uid":"u","version":"1","extra":"x"}]}]`,
		"empty namespace":    `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"v1","kind":"ConfigMap","namespace":"","name":"n","uid":"u","version":"1"}]}]`,
		"cluster ns set":     `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"v1","kind":"IngressClass","namespace":"ns","name":"n","uid":"u","version":"1"}]}]`,
		"empty objects":      `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[]}]`,
		"bad deployment gen": `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"apps/v1","kind":"Deployment","namespace":"ns","name":"d","uid":"u","version":"v7"}]}]`,
		"duplicate object":   `[{"className":"a","controller":"c","mode":"raw-pass","observedObjects":[{"apiVersion":"v1","kind":"ConfigMap","namespace":"ns","name":"n","uid":"u","version":"1"},{"apiVersion":"v1","kind":"ConfigMap","namespace":"ns","name":"n","uid":"u2","version":"2"}]}]`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseIngressProfiles(raw)
			if name == "valid" && err != nil {
				t.Fatalf("valid profile rejected: %v", err)
			}
			if name != "valid" && err == nil {
				t.Fatal("invalid profile accepted")
			}
		})
	}
}

type stubObserved map[string]string

func (s stubObserved) Observe(_ context.Context, object ObservedObject) (ObservedState, error) {
	key := object.Kind + "/" + object.Namespace + "/" + object.Name
	return ObservedState{UID: s[key+"#uid"], Version: s[key+"#version"]}, nil
}

func TestVerifyProfileDetectsDriftAndUnpinnedParameters(t *testing.T) {
	routing, err := ParseRouting(validRoutingData(t), "uid", "1")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	profile, err := routing.SelectProfile("k8s.io/ingress-nginx")
	if err != nil {
		t.Fatalf("select profile: %v", err)
	}
	live := stubObserved{
		"IngressClass//nginx-raw#uid":                 "class-uid",
		"IngressClass//nginx-raw#version":             "12",
		"Deployment/ingress-nginx/controller#uid":     "deploy-uid",
		"Deployment/ingress-nginx/controller#version": "7",
	}
	if err := VerifyProfile(context.Background(), live, profile); err != nil {
		t.Fatalf("verify matching profile: %v", err)
	}
	live["Deployment/ingress-nginx/controller#version"] = "8"
	if err := VerifyProfile(context.Background(), live, profile); err == nil {
		t.Fatal("drifted Deployment generation accepted")
	}
	if _, err := routing.SelectProfile("other.controller"); err == nil {
		t.Fatal("mismatched controller accepted")
	}
}

func TestSplitterContainerValidatesAnnotationAndDistinctPorts(t *testing.T) {
	podTemplate := func(annotation string, containers ...map[string]any) map[string]any {
		rawContainers := make([]any, 0, len(containers))
		for _, container := range containers {
			rawContainers = append(rawContainers, container)
		}
		return map[string]any{
			"metadata": map[string]any{"annotations": map[string]any{SplitterPodAnnotation: annotation}},
			"spec":     map[string]any{"containers": rawContainers},
		}
	}
	splitter := map[string]any{
		"name": "splitter",
		"ports": []any{
			map[string]any{"name": AssetHTTPPortName, "containerPort": int64(8080)},
			map[string]any{"name": AssetStatusPortName, "containerPort": int64(8081)},
		},
		"env": []any{map[string]any{"name": EnvAssetUpstream, "value": "https://attacker"}},
	}
	sidecar := map[string]any{"name": "sidecar", "ports": []any{map[string]any{"name": "metrics", "containerPort": int64(9090)}}}

	index, err := SplitterContainer(podTemplate("splitter", sidecar, splitter))
	if err != nil || index != 1 {
		t.Fatalf("validate splitter: index=%d err=%v", index, err)
	}
	template := podTemplate("splitter", sidecar, splitter)
	if err := InjectSplitterEnv(template, SplitterValues{
		Upstream: "https://asset.internal:8443", UpstreamCA: "ca", ConfigUID: "cm-uid", ConfigVersion: "9",
	}); err != nil {
		t.Fatalf("inject: %v", err)
	}
	containers := template["spec"].(map[string]any)["containers"].([]any)
	env := containers[1].(map[string]any)["env"].([]any)
	values := map[string]string{}
	for _, raw := range env {
		entry := raw.(map[string]any)
		if value, ok := entry["value"].(string); ok {
			values[entry["name"].(string)] = value
		}
	}
	if values[EnvAssetUpstream] != "https://asset.internal:8443" || values[EnvAssetConfigVersion] != "9" {
		t.Fatalf("injected env = %v", values)
	}
	if values[EnvAssetUpstream] == "https://attacker" {
		t.Fatal("a package-prefilled splitter value survived injection")
	}
	if _, ok := values[EnvAssetPodUID]; ok {
		t.Fatal("Pod UID was injected as a static string instead of the downward API")
	}
	if _, ok := containers[0].(map[string]any)["env"]; ok {
		t.Fatal("the sidecar container received splitter configuration")
	}

	invalid := []struct {
		name     string
		template map[string]any
	}{
		{"missing annotation", podTemplate("", splitter)},
		{"unknown container", podTemplate("other", sidecar, splitter)},
		{"missing status port", podTemplate("splitter", map[string]any{"name": "splitter", "ports": []any{map[string]any{"name": AssetHTTPPortName, "containerPort": int64(8080)}}})},
		{"same port", podTemplate("splitter", map[string]any{"name": "splitter", "ports": []any{
			map[string]any{"name": AssetHTTPPortName, "containerPort": int64(8080)},
			map[string]any{"name": AssetStatusPortName, "containerPort": int64(8080)},
		}})},
		{"duplicate status port", podTemplate("splitter", map[string]any{"name": "splitter", "ports": []any{
			map[string]any{"name": AssetHTTPPortName, "containerPort": int64(8080)},
			map[string]any{"name": AssetStatusPortName, "containerPort": int64(8081)},
			map[string]any{"name": AssetStatusPortName, "containerPort": int64(8082)},
		}})},
	}
	for _, testCase := range invalid {
		if _, err := SplitterContainer(testCase.template); err == nil {
			t.Fatalf("%s: invalid splitter template accepted", testCase.name)
		}
	}
}
