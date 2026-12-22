package kernel

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/install"
	"github.com/tsic404/kosd/pkg/write"
)

// runtimeKubeInNamespace seeds the registration seam in one namespace, so a
// case can show which namespace the manager reads (KOSD-C-116).
func runtimeKubeInNamespace(t *testing.T, namespace string, pki runtimePKI, endpoint string, registrations []ControllerRegistration) *k8sfake.Clientset {
	t.Helper()
	objects := make([]runtime.Object, 0, 2)
	if registrations != nil {
		raw, err := json.Marshal(registrations)
		if err != nil {
			t.Fatalf("encode registrations: %v", err)
		}
		objects = append(objects, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeConfigMap, Namespace: namespace},
			Data:       map[string]string{ControllerRuntimeConfigKey: string(raw)},
		})
	}
	if endpoint != "" {
		objects = append(objects, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ControllerRuntimeClientSecret, Namespace: namespace},
			Data: map[string][]byte{
				"tls.crt": pki.clientCert,
				"tls.key": pki.clientKey,
			},
		})
	}
	return k8sfake.NewSimpleClientset(objects...)
}

// TestRuntimeManagerReadsRegistrationAndIdentityFromTheInstallationNamespace
// covers KOSD-C-116: the runtime registration ConfigMap and the client
// certificate Secret are read from the installation's own namespace, with the
// empty option still selecting kos-system.
func TestRuntimeManagerReadsRegistrationAndIdentityFromTheInstallationNamespace(t *testing.T) {
	cases := []struct {
		name       string
		configured string
		seed       string
	}{
		{name: "default fallback", configured: "", seed: api.SystemNamespace},
		{name: "configured non-default", configured: "ops-system", seed: "ops-system"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			pki := newRuntimePKI(t)
			server := startRuntimeServer(t, pki, http.StatusNoContent, nil, nil)
			kube := runtimeKubeInNamespace(t, test.seed, pki, server.URL,
				[]ControllerRegistration{runtimeRegistration(server.URL, pki)})
			manager := NewRuntimeManager(RuntimeManagerOptions{
				Kube:      kube,
				Namespace: test.configured,
				Resources: map[schema.GroupKind]string{
					{Group: runtimeWidgetGroup, Kind: "Widget"}: "widgets",
					{Group: "", Kind: "ConfigMap"}:              "configmaps",
				},
				Log: slog.New(slog.DiscardHandler),
			})
			manager.Refresh(context.Background())
			condition := manager.ControllerReady(context.Background(), runtimeComponent())
			if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != extension.ReasonControllerReady {
				t.Fatalf("condition = %+v, want ready from the registration in %s", condition, test.seed)
			}
		})
	}
}

// TestInstallInstallerUsesTheConfiguredInstallationNamespace covers the loop
// assembly: the installer and the rest of the loops carry the installation
// namespace, falling back to kos-system when none is configured.
func TestInstallInstallerUsesTheConfiguredInstallationNamespace(t *testing.T) {
	cases := []struct {
		name       string
		configured string
		want       string
	}{
		{name: "default fallback", configured: "", want: api.SystemNamespace},
		{name: "configured non-default", configured: "ops-system", want: "ops-system"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{})
			loops, err := newKernelLoops(loopConfig{
				Dynamic:    client,
				Namespace:  test.configured,
				Writer:     &write.Writer{Dynamic: client, Scope: write.Scope{SystemNamespace: test.want}},
				Projection: NewProjection(),
			})
			if err != nil {
				t.Fatalf("assemble the kernel loops: %v", err)
			}
			if got := loops.config.systemNamespace(); got != test.want {
				t.Fatalf("loop namespace = %q, want %q", got, test.want)
			}
			if got := loops.installInstaller().Namespace; got != test.want {
				t.Fatalf("installer namespace = %q, want %q", got, test.want)
			}
		})
	}
}

// TestControlPlaneAssembly__usesTheInstallationNamespaceOfAuthorizeReads
// covers KOSD-C-116 and ADM-C-54's assembly: the installer hands
// authorize-reads --namespace plan.Namespace. The rendered control plane passes
// the same namespace explicitly, and a deployment that omits the flag (as the
// current installer renders it) resolves the pod's mounted ServiceAccount
// namespace; both forms must agree with authorize-reads and with the loops'
// installer.
func TestControlPlaneAssembly__usesTheInstallationNamespaceOfAuthorizeReads(t *testing.T) {
	for _, namespace := range []string{api.SystemNamespace, "ops-system"} {
		t.Run(namespace, func(t *testing.T) {
			documents, err := install.Render(install.Plan{
				Mode:      install.ModeExisting,
				Owner:     "owner",
				Namespace: namespace,
			})
			if err != nil {
				t.Fatalf("render the installation: %v", err)
			}
			args := controlPlaneArguments(t, documents)
			authorizeReadsNamespace := namespace

			directory := t.TempDir()
			mounted := filepath.Join(directory, "namespace")
			if err := os.WriteFile(mounted, []byte(namespace), 0o600); err != nil {
				t.Fatalf("write the mounted ServiceAccount namespace: %v", err)
			}

			explicit, err := parseOptions(args, filepath.Join(directory, "missing"))
			if err != nil {
				t.Fatalf("parse the rendered arguments: %v", err)
			}
			if explicit.Namespace != authorizeReadsNamespace {
				t.Fatalf("explicit control-plane namespace = %q, want the authorize-reads namespace %q", explicit.Namespace, authorizeReadsNamespace)
			}

			omitted, err := parseOptions(withoutNamespaceFlag(t, args), mounted)
			if err != nil {
				t.Fatalf("parse the arguments without -namespace: %v", err)
			}
			if omitted.Namespace != authorizeReadsNamespace {
				t.Fatalf("service-account control-plane namespace = %q, want the authorize-reads namespace %q", omitted.Namespace, authorizeReadsNamespace)
			}

			for name, options := range map[string]Options{"explicit": explicit, "service account": omitted} {
				t.Run(name, func(t *testing.T) {
					client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{})
					loops, err := newKernelLoops(loopConfig{
						Dynamic:    client,
						Namespace:  options.Namespace,
						Writer:     &write.Writer{Dynamic: client, Scope: write.Scope{SystemNamespace: options.Namespace}},
						Projection: NewProjection(),
					})
					if err != nil {
						t.Fatalf("assemble the kernel loops: %v", err)
					}
					if got := loops.config.systemNamespace(); got != authorizeReadsNamespace {
						t.Fatalf("loop namespace = %q, want the authorize-reads namespace %q", got, authorizeReadsNamespace)
					}
					if got := loops.installInstaller().Namespace; got != authorizeReadsNamespace {
						t.Fatalf("installer namespace = %q, want the authorize-reads namespace %q", got, authorizeReadsNamespace)
					}
				})
			}
		})
	}
}

// controlPlaneArguments reads the container arguments of the rendered
// control-plane Deployment.
func controlPlaneArguments(t *testing.T, documents []install.Document) []string {
	t.Helper()
	for _, document := range documents {
		if document.Object.GetKind() != "Deployment" || document.Object.GetName() != install.ControlPlaneName {
			continue
		}
		containers, found, err := unstructured.NestedSlice(document.Object.Object, "spec", "template", "spec", "containers")
		if err != nil || !found || len(containers) == 0 {
			t.Fatalf("control-plane containers = %v (found %v, err %v)", containers, found, err)
		}
		container, ok := containers[0].(map[string]any)
		if !ok {
			t.Fatalf("control-plane container = %v, want an object", containers[0])
		}
		raw, _ := container["args"].([]any)
		args := make([]string, 0, len(raw))
		for _, argument := range raw {
			value, ok := argument.(string)
			if !ok {
				t.Fatalf("control-plane argument = %v, want a string", argument)
			}
			args = append(args, value)
		}
		return args
	}
	t.Fatal("the rendered installation carries no control-plane Deployment")
	return nil
}

// withoutNamespaceFlag removes the explicit -namespace pair, leaving the
// arguments a deployment that relies on the pod's ServiceAccount namespace
// passes.
func withoutNamespaceFlag(t *testing.T, args []string) []string {
	t.Helper()
	stripped := make([]string, 0, len(args))
	removed := false
	for index := 0; index < len(args); index++ {
		if args[index] == "-namespace" && index+1 < len(args) {
			index++
			removed = true
			continue
		}
		stripped = append(stripped, args[index])
	}
	if !removed {
		t.Fatal("the rendered control-plane arguments pass no -namespace")
	}
	return stripped
}
