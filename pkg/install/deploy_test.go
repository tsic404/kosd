package install

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"github.com/tsic404/kosd/pkg/windowverification"
)

// TestDeployManifestMatchesRenderer pins the shipped deployment path to the
// installation renderer: applying config/deploy/kos-control-plane.yaml must put
// the same control-plane objects in the cluster an installation writes
// (KOSD-AC-73, ADM-C-54). An operator reads one workload, not two shapes.
func TestDeployManifestMatchesRenderer(t *testing.T) {
	manifests := readDeployManifest(t, "../../config/deploy/kos-control-plane.yaml")
	documents, err := Render(Plan{Mode: ModeExisting, Owner: "owner"})
	if err != nil {
		t.Fatalf("render an existing-cluster plan: %v", err)
	}
	if len(manifests) != len(documents) {
		t.Fatalf("the shipped manifest carries %d objects, the renderer produces %d", len(manifests), len(documents))
	}
	for _, document := range documents {
		key := objectKey(document.Object.Object)
		shipped, found := manifests[key]
		if !found {
			t.Fatalf("the shipped manifest does not carry %s", key)
		}
		rendered, err := json.Marshal(document.Object.Object)
		if err != nil {
			t.Fatalf("encode %s: %v", key, err)
		}
		encoded, err := json.Marshal(shipped)
		if err != nil {
			t.Fatalf("encode the shipped %s: %v", key, err)
		}
		if !bytes.Equal(rendered, encoded) {
			t.Fatalf("%s differs from the renderer:\nrendered: %s\nshipped:  %s", key, rendered, encoded)
		}
	}

	deployment := manifests["apps/v1/Deployment/kos-control-plane"]
	spec, _ := deployment["spec"].(map[string]any)
	if image, _ := containerField(spec, "image").(string); image != DefaultImage {
		t.Fatalf("the shipped Deployment runs %q, the installation renders %q", image, DefaultImage)
	}
	if replicas, _ := spec["replicas"].(float64); replicas != 1 {
		t.Fatalf("the shipped Deployment runs %v replicas, an installation promises one", replicas)
	}
	strategy, _ := spec["strategy"].(map[string]any)
	if kind, _ := strategy["type"].(string); kind != "Recreate" {
		t.Fatalf("the shipped Deployment uses the %q strategy, an installation renders Recreate", kind)
	}
}

// TestControlPlaneDeploymentCarriesThePackageVolume pins the deployable delivery
// channel: every install form mounts the host directory an operator drops
// packages in and tells the process to read it (KOSD-C-17, KOSD-NG-7).
func TestControlPlaneDeploymentCarriesThePackageVolume(t *testing.T) {
	plans := map[string]Plan{
		"existing-cluster": {Mode: ModeExisting, Owner: "owner"},
		"non-default-namespace": {
			Mode: ModeExisting, Owner: "owner", Namespace: "ops-system",
		},
		"external-control-plane": {
			Mode: ModeExternal, Owner: "owner",
			Managed: ManagedEndpoint{Server: "https://managed.example"},
		},
	}
	for name, plan := range plans {
		normalized, err := plan.Normalize()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		deployment := controlPlaneDeployment(normalized, map[string]any{})
		containers, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
		if err != nil || len(containers) != 1 {
			t.Fatalf("%s: containers = %v (%v), want one", name, containers, err)
		}
		container, _ := containers[0].(map[string]any)
		if args, _ := container["args"].([]any); !hasArgument(args, "-packages", PackageDirectory) ||
			!hasArgument(args, "-namespace", normalized.Namespace) ||
			!hasArgument(args, "-window-verification-address", ":"+strconv.Itoa(windowverification.Port)) ||
			!hasArgument(args, "-database", DatabasePath) {
			t.Fatalf("%s: args = %v, want -packages %s, -namespace %s, -window-verification-address :%d and -database %s",
				name, container["args"], PackageDirectory, normalized.Namespace, windowverification.Port, DatabasePath)
		}
		mounts, _ := container["volumeMounts"].([]any)
		if !hasPackageMount(mounts) {
			t.Fatalf("%s: volumeMounts = %v, want the package directory read-only", name, mounts)
		}
		if !hasWindowVerificationMounts(mounts) {
			t.Fatalf("%s: volumeMounts = %v, want the window-verification identities mounted", name, mounts)
		}
		volumes, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
		if err != nil || !hasPackageVolume(volumes) {
			t.Fatalf("%s: volumes = %v (%v), want the host package directory", name, volumes, err)
		}
		if !hasWindowVerificationVolumes(volumes) {
			t.Fatalf("%s: volumes = %v, want the window-verification identities", name, volumes)
		}
	}
}

// TestControlPlaneDeploymentPersistsTheDatabase pins KOSD-C-56/C-61/C-63: every
// form mounts a claim at the state directory, so a rebuilt pod opens the same
// database and keeps accounts, sessions, preferences and the audit trail. The
// claim is namespaced, so two installations never share a database, and it is a
// separate volume from the read-only package input.
func TestControlPlaneDeploymentPersistsTheDatabase(t *testing.T) {
	plans := map[string]Plan{
		"existing-cluster": {Mode: ModeExisting, Owner: "owner"},
		"external-control-plane": {
			Mode: ModeExternal, Owner: "owner",
			Managed: ManagedEndpoint{Server: "https://managed.example"},
		},
	}
	for name, plan := range plans {
		normalized, err := plan.Normalize()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		deployment := controlPlaneDeployment(normalized, map[string]any{})
		containers, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
		if err != nil || len(containers) != 1 {
			t.Fatalf("%s: containers = %v (%v), want one", name, containers, err)
		}
		container, _ := containers[0].(map[string]any)
		mounts, _ := container["volumeMounts"].([]any)
		if !hasDataMount(mounts) {
			t.Fatalf("%s: volumeMounts = %v, want the state directory on a writable volume", name, mounts)
		}
		volumes, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
		if err != nil || !hasDataVolume(volumes) {
			t.Fatalf("%s: volumes = %v (%v), want the state claim", name, volumes, err)
		}
		if !hasPackageMount(mounts) || !hasPackageVolume(volumes) {
			t.Fatalf("%s: the package input is not a separate read-only volume", name)
		}
		if value := argValue(container, "-database"); value != DatabasePath {
			t.Fatalf("%s: -database = %q, want %q", name, value, DatabasePath)
		}
		// The volume backup/restore root stays where deployments already keep
		// their volume data; the database does not move it (C-42).
		if value := argValue(container, "-backup-root"); value != "" {
			t.Fatalf("%s: the database change repointed -backup-root to %q", name, value)
		}
		podSpec, _, err := unstructured.NestedMap(deployment.Object, "spec", "template", "spec")
		if err != nil {
			t.Fatalf("%s: pod spec: %v", name, err)
		}
		securityContext, _ := podSpec["securityContext"].(map[string]any)
		// The image runs as group 65532 (Dockerfile); the claim needs that group
		// or the unprivileged process cannot create the database.
		if group, _ := securityContext["fsGroup"].(int64); group != 65532 {
			t.Fatalf("%s: pod fsGroup = %v, want 65532", name, securityContext["fsGroup"])
		}
	}
}

// TestTwoInstallationsRenderTheirOwnStateClaim pins the isolation C-61 needs
// when one node runs more than one installation: the claim is namespaced, so
// each control plane opens only the database of its own installation.
func TestTwoInstallationsRenderTheirOwnStateClaim(t *testing.T) {
	for _, namespace := range []string{"install-a", "install-b"} {
		documents, err := Render(Plan{Mode: ModeExisting, Owner: "owner", Namespace: namespace})
		if err != nil {
			t.Fatalf("%s: render: %v", namespace, err)
		}
		claim := documentByKind(t, documents, "PersistentVolumeClaim")
		if claim.GetName() != DataClaimName || claim.GetNamespace() != namespace {
			t.Fatalf("claim = %s/%s, want %s/%s", claim.GetNamespace(), claim.GetName(), namespace, DataClaimName)
		}
		deployment := documentByKind(t, documents, "Deployment")
		volumes, _, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "volumes")
		if err != nil {
			t.Fatalf("%s: volumes: %v", namespace, err)
		}
		if !hasDataVolume(volumes) {
			t.Fatalf("%s: the deployment does not mount its own namespace's claim", namespace)
		}
	}
}

// hasDataMount reports whether one mount carries the state directory writable.
func hasDataMount(mounts []any) bool {
	for _, raw := range mounts {
		mount, _ := raw.(map[string]any)
		if mount["name"] != DataVolume || mount["mountPath"] != StateDirectory {
			continue
		}
		readOnly, _ := mount["readOnly"].(bool)
		return !readOnly
	}
	return false
}

// hasDataVolume reports whether one volume is the state claim.
func hasDataVolume(volumes []any) bool {
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		claim, _ := volume["persistentVolumeClaim"].(map[string]any)
		if volume["name"] == DataVolume && claim["claimName"] == DataClaimName {
			return true
		}
	}
	return false
}

// argValue reads one flag's value from the container arguments.
func argValue(container map[string]any, flag string) string {
	args, _ := container["args"].([]any)
	for index := 0; index+1 < len(args); index += 2 {
		if name, _ := args[index].(string); name == flag {
			value, _ := args[index+1].(string)
			return value
		}
	}
	return ""
}

// hasPackageMount reports whether one mount carries the package directory
// read-only.
func hasPackageMount(mounts []any) bool {
	for _, raw := range mounts {
		mount, _ := raw.(map[string]any)
		if mount["name"] == PackageVolume && mount["mountPath"] == PackageDirectory && mount["readOnly"] == true {
			return true
		}
	}
	return false
}

// hasArgument reports whether one flag and its value appear next to each other.
func hasArgument(args []any, flag, value string) bool {
	for index := 0; index+1 < len(args); index++ {
		if args[index] == flag && args[index+1] == value {
			return true
		}
	}
	return false
}

// hasPackageVolume reports whether one volume is the host package directory.
func hasPackageVolume(volumes []any) bool {
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		hostPath, _ := volume["hostPath"].(map[string]any)
		if volume["name"] == PackageVolume && hostPath["path"] == PackageDirectory && hostPath["type"] == "DirectoryOrCreate" {
			return true
		}
	}
	return false
}

// hasWindowVerificationMounts reports whether the mounts carry the private
// window-verification serving identity and trust bundle.
func hasWindowVerificationMounts(mounts []any) bool {
	server := false
	authority := false
	for _, raw := range mounts {
		mount, _ := raw.(map[string]any)
		if mount["name"] == "window-verification-server" && mount["mountPath"] == "/var/run/kos/window-verification" {
			server = true
		}
		if mount["name"] == "window-verification-client-ca" && mount["mountPath"] == "/var/run/kos/window-verification-ca" {
			authority = true
		}
	}
	return server && authority
}

// hasWindowVerificationVolumes reports whether the volumes project the private
// window-verification serving identity and trust bundle.
func hasWindowVerificationVolumes(volumes []any) bool {
	server := false
	authority := false
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		secret, _ := volume["secret"].(map[string]any)
		if volume["name"] == "window-verification-server" && secret["secretName"] == windowverification.ServerSecret {
			server = true
		}
		if volume["name"] == "window-verification-client-ca" && secret["secretName"] == windowverification.ClientCASecret {
			authority = true
		}
	}
	return server && authority
}

// containerField reads one field of the first container, which is where an
// operator looks for the image a workload runs.
func containerField(spec map[string]any, field string) any {
	containers, _ := spec["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)
	if len(containers) == 0 {
		return nil
	}
	container, _ := containers[0].(map[string]any)
	return container[field]
}

// readDeployManifest decodes every document of the shipped manifest, indexed by
// its kind, version and name.
func readDeployManifest(t *testing.T, path string) map[string]map[string]any {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the shipped manifest: %v", err)
	}
	manifests := map[string]map[string]any{}
	for _, document := range strings.Split(string(content), "\n---\n") {
		object := map[string]any{}
		if err := yaml.Unmarshal([]byte(document), &object); err != nil {
			t.Fatalf("decode a shipped document: %v", err)
		}
		if len(object) == 0 {
			continue
		}
		manifests[objectKey(object)] = object
	}
	return manifests
}

// objectKey names one object the way a reader compares it across the two
// sources.
func objectKey(object map[string]any) string {
	metadata, _ := object["metadata"].(map[string]any)
	name, _ := metadata["name"].(string)
	apiVersion, _ := object["apiVersion"].(string)
	kind, _ := object["kind"].(string)
	return fmt.Sprintf("%s/%s/%s", apiVersion, kind, name)
}
