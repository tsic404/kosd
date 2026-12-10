// Package unknown_annotation verifies that an annotation outside the marker keys changes
// nothing: adding and removing it leaves phase, health and the rendered objects
// identical (KOSD-AC-23, KOSD-TC-47, F15).
package unknown_annotation

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/app"
	"github.com/tsic404/kosd/pkg/reconcile"
	"github.com/tsic404/kosd/tests/integration/harness"
)

const (
	targetNamespace = "apps"
	applicationName = "web"
	// definitionName is the definition the case installs from.
	definitionName = "web"
	// unknownAnnotation is outside the marker keys and carries no meaning (C-02).
	unknownAnnotation = "example.test/unrelated"
)

// definitionTemplate renders the Deployment and Service the case observes.
const definitionTemplate = `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  replicas: {{ .Config.replicas }}
  selector:
    matchLabels:
      app: {{ .Name }}
  template:
    metadata:
      labels:
        app: {{ .Name }}
    spec:
      containers:
        - name: {{ .Name }}
          image: example.test/web:1
---
apiVersion: v1
kind: Service
metadata:
  name: {{ .Name }}
  namespace: {{ .Namespace }}
spec:
  selector:
    app: {{ .Name }}
  ports:
    - port: 80
      targetPort: 80
`

// definition is the package the case installs (KOSD-C-32).
func definition(t *testing.T) *v1beta1.ApplicationDefinition {
	t.Helper()
	return harness.DefinitionContent(t, definitionName, "", definitionTemplate, nil, []v1beta1.ConfigField{
		{Name: "replicas", Type: app.TypeInteger, Default: new("1"), Minimum: new("1"), Maximum: new("10")},
	})
}

func TestUnknownAnnotation__changes_nothing(t *testing.T) {
	cluster := harness.Start(t)
	cluster.InstallDefinition(t, definition(t))
	cluster.EnsureNamespace(t, targetNamespace)
	gateway := cluster.StartControlPlane(t, nil)
	if status, body := gateway.Call(t, "POST", "/api/v1/resources/Application",
		harness.ApplicationManifest(applicationName, harness.Namespace, definitionName, targetNamespace, nil, nil), nil); status != 202 {
		t.Fatalf("create application: status %d, body %v", status, body)
	}
	if status, body := gateway.Call(t, "POST", "/api/v1/resources/Volume",
		harness.Manifest("Volume", harness.Namespace, "data", map[string]string{"managed-by": "kosd"}, nil), nil); status != 202 {
		t.Fatalf("create volume: status %d, body %v", status, body)
	}

	controller := cluster.ApplicationController(t, app.Options{})
	install(t, cluster, controller)
	baseline := observe(t, cluster)

	annotate(t, cluster, "Application", harness.Namespace, applicationName, unknownAnnotation, "one")
	annotate(t, cluster, "Volume", harness.Namespace, "data", unknownAnnotation, "one")
	round(t, controller)
	withAnnotation := observe(t, cluster)

	annotate(t, cluster, "Application", harness.Namespace, applicationName, unknownAnnotation, "")
	annotate(t, cluster, "Volume", harness.Namespace, "data", unknownAnnotation, "")
	round(t, controller)
	withoutAnnotation := observe(t, cluster)

	for name, observed := range map[string]map[string]string{
		"with the annotation":    withAnnotation,
		"without the annotation": withoutAnnotation,
	} {
		for path, value := range baseline {
			if observed[path] != value {
				t.Errorf("%s: %s = %q, want %q", name, path, observed[path], value)
			}
		}
		// A field that only appears after the annotation is just as much a
		// behavior change as one that disappears; compare both directions.
		for path := range observed {
			if _, found := baseline[path]; !found {
				t.Errorf("%s: %s appeared outside the baseline", name, path)
			}
		}
	}
}

// install drives rounds until the application reaches Ready.
func install(t *testing.T, cluster *harness.Cluster, controller *app.Controller) {
	t.Helper()
	for range 5 {
		request(t, controller)
		phase, _, err := unstructured.NestedString(cluster.Get(t, "v1beta1", "Application", applicationName).Object, "status", "phase")
		if err != nil {
			t.Fatalf("read the phase: %v", err)
		}
		if phase == app.PhaseReady {
			return
		}
	}
	t.Fatal("the application did not reach Ready")
}

// round drives one reconcile round.
func round(t *testing.T, controller *app.Controller) {
	t.Helper()
	request(t, controller)
}

// request reconciles the case's application once.
func request(t *testing.T, controller *app.Controller) {
	t.Helper()
	if _, err := controller.Reconcile(context.Background(), reconcile.Request{
		Kind: "Application", Namespace: harness.Namespace, Name: applicationName,
	}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

// observe captures the phase, health and rendered objects of the application.
func observe(t *testing.T, cluster *harness.Cluster) map[string]string {
	t.Helper()
	fields := make(map[string]string)
	application := cluster.Get(t, "v1beta1", "Application", applicationName)
	for path, value := range harness.Flatten(application.Object) {
		if strings.HasPrefix(path, "metadata.annotations") || path == "metadata.resourceVersion" {
			continue
		}
		if strings.HasPrefix(path, "status.conditions") {
			continue
		}
		fields["Application."+path] = value
	}
	for _, kind := range []string{"Deployment", "Service"} {
		group, version := "apps", "v1"
		if kind == "Service" {
			group, version = "", "v1"
		}
		object, err := cluster.Direct(t, group, version, kind, targetNamespace).Get(context.Background(), applicationName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("read the rendered %s: %v", kind, err)
		}
		for path, value := range harness.Flatten(object.Object) {
			if path == "metadata.resourceVersion" || path == "metadata.generation" {
				continue
			}
			fields[kind+"."+path] = value
		}
	}
	volume := cluster.Get(t, "v1beta1", "Volume", "data")
	for path, value := range harness.Flatten(volume.Object) {
		if strings.HasPrefix(path, "metadata.annotations") || path == "metadata.resourceVersion" {
			continue
		}
		fields["Volume."+path] = value
	}
	return fields
}

// annotate sets or removes one annotation directly, as a client outside KOS
// would.
func annotate(t *testing.T, cluster *harness.Cluster, kind, namespace, name, key, value string) {
	t.Helper()
	resource := cluster.Direct(t, api.Group, "v1beta1", kind, namespace)
	object, err := resource.Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read %s %s: %v", kind, name, err)
	}
	annotations := object.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	if value == "" {
		delete(annotations, key)
	} else {
		annotations[key] = value
	}
	object.SetAnnotations(annotations)
	if _, err := resource.Update(context.Background(), object, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("annotate %s %s: %v", kind, name, err)
	}
}
