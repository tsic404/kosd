package install

import (
	"fmt"
	"sort"
	"strconv"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controllerbackend"
	"github.com/tsic404/kosd/pkg/credential"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/windowverification"
	"github.com/tsic404/kosd/pkg/write"
)

// controlPlaneGroup is the group the control-plane image runs as. The Dockerfile
// builds the process for user and group 65532; the pod asks the state claim's
// provisioner for that group so the unprivileged process can write its database
// (KOSD-C-61).
const controlPlaneGroup int64 = 65532

// Document is one rendered object and the resource the install writes it
// through.
type Document struct {
	// GVR is the resource the object is served under.
	GVR schema.GroupVersionResource
	// Object is the manifest.
	Object *unstructured.Unstructured
}

// Render turns a plan into the manifests an installation writes into the
// cluster it reconciles (C-54). Object definitions are not rendered here: the
// release ships them as generated CRD manifests and install applies those
// unchanged, so the definitions cannot drift from the API types they describe.
//
// The external form renders only what the managed cluster keeps: its namespace,
// the identity the control plane acts as and that identity's permissions. The
// workload, its service and the credential to this cluster live on the
// control-plane side (RenderControlPlane).
func Render(plan Plan) ([]Document, error) {
	plan, err := plan.Normalize()
	if err != nil {
		return nil, err
	}
	labels := map[string]any{markers.ManagedBy: write.ManagedByValue}
	documents := []Document{
		{
			GVR: schema.GroupVersionResource{Version: "v1", Resource: "namespaces"},
			Object: object("v1", "Namespace", plan.Namespace, "", map[string]any{
				"metadata": map[string]any{"labels": labels},
			}),
		},
		{
			GVR: schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"},
			Object: object("v1", "ServiceAccount", ControlPlaneServiceAccount, plan.Namespace, map[string]any{
				"metadata": map[string]any{"labels": labels},
			}),
		},
		{
			GVR:    schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"},
			Object: clusterRole(labels),
		},
		{
			GVR:    schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"},
			Object: clusterRoleBinding(plan, labels),
		},
	}
	for _, namespace := range grantNamespaces(plan) {
		documents = append(documents, Document{
			GVR:    schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"},
			Object: namespaceRole(plan, namespace, labels),
		})
		documents = append(documents, Document{
			GVR:    schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"},
			Object: namespaceRoleBinding(plan, namespace, labels),
		})
	}
	if plan.Mode != ModeExternal {
		documents = append(documents, controlPlaneDocuments(plan, labels)...)
	}
	documents = sortedDocuments(documents)
	return documents, nil
}

// RenderControlPlane turns an external-form plan into the manifests the
// control-plane cluster holds (C-54): its own namespace, the workload and the
// service. The credential to the managed cluster is written by the install run,
// because only the run can mint it.
func RenderControlPlane(plan Plan) ([]Document, error) {
	plan, err := plan.Normalize()
	if err != nil {
		return nil, err
	}
	if plan.Mode != ModeExternal {
		return nil, fmt.Errorf("install form %q keeps its control plane in the cluster it reconciles", plan.Mode)
	}
	labels := map[string]any{markers.ManagedBy: write.ManagedByValue}
	documents := append([]Document{{
		GVR: schema.GroupVersionResource{Version: "v1", Resource: "namespaces"},
		Object: object("v1", "Namespace", plan.Namespace, "", map[string]any{
			"metadata": map[string]any{"labels": labels},
		}),
	}}, controlPlaneDocuments(plan, labels)...)
	return sortedDocuments(documents), nil
}

// controlPlaneDocuments renders the state claim, the workload and the service
// that serves the API, wherever the plan puts them. The claim is written with
// the workload so a control plane always has somewhere to keep its database
// (KOSD-C-61); it is namespaced, so two installations never share a database.
func controlPlaneDocuments(plan Plan, labels map[string]any) []Document {
	return []Document{
		{
			GVR:    schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"},
			Object: controlPlaneDataClaim(plan, labels),
		},
		{
			GVR:    schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
			Object: controlPlaneDeployment(plan, labels),
		},
		{
			GVR:    schema.GroupVersionResource{Version: "v1", Resource: "services"},
			Object: controlPlaneService(plan, labels),
		},
	}
}

// controlPlaneDataClaim is the storage the control-plane state directory keeps
// its database on. It carries no storage class, so the cluster's default
// decides the backend; a node-local backend pins the pod to the node holding
// the data, and a replacement pod then never starts on another node with an
// empty volume (KOSD-C-56, KOSD-C-61).
func controlPlaneDataClaim(plan Plan, labels map[string]any) *unstructured.Unstructured {
	return object("v1", "PersistentVolumeClaim", DataClaimName, plan.Namespace, map[string]any{
		"metadata": map[string]any{"labels": labels},
		"spec": map[string]any{
			"accessModes": []any{"ReadWriteOnce"},
			"resources": map[string]any{
				"requests": map[string]any{"storage": DataClaimSize},
			},
		},
	})
}

// grantNamespaces lists the namespaces the installation may write namespaced
// permissions in: its own and the namespaces the applications declared. C-04
// allocates that write, and the granted role is bound to the control-plane
// identity only, so it never carries cluster-scoped rights.
func grantNamespaces(plan Plan) []string {
	namespaces := append([]string{plan.Namespace}, plan.Applications...)
	sort.Strings(namespaces)
	return namespaces
}

// sortedDocuments orders by render order, then namespace and name, so the
// output is deterministic.
func sortedDocuments(documents []Document) []Document {
	sort.SliceStable(documents, func(left, right int) bool {
		if renderOrder(documents[left]) != renderOrder(documents[right]) {
			return renderOrder(documents[left]) < renderOrder(documents[right])
		}
		if documents[left].Object.GetNamespace() != documents[right].Object.GetNamespace() {
			return documents[left].Object.GetNamespace() < documents[right].Object.GetNamespace()
		}
		return documents[left].Object.GetName() < documents[right].Object.GetName()
	})
	return documents
}

// renderOrder keeps namespaces and permissions ahead of the workload, so an
// interrupted install never leaves a deployment whose namespace is missing.
func renderOrder(document Document) int {
	switch document.GVR.Resource {
	case "namespaces":
		return 0
	case "serviceaccounts":
		return 1
	case "clusterroles":
		return 2
	case "clusterrolebindings":
		return 3
	case "roles":
		return 4
	case "rolebindings":
		return 5
	case "persistentvolumeclaims":
		return 6
	case "deployments":
		return 7
	default:
		return 8
	}
}

// object builds a document around metadata and the fields a caller adds.
func object(apiVersion, kind, name, namespace string, fields map[string]any) *unstructured.Unstructured {
	manifest := map[string]any{
		"apiVersion": apiVersion,
		"kind":       kind,
	}
	metadata := map[string]any{"name": name}
	if namespace != "" {
		metadata["namespace"] = namespace
	}
	manifest["metadata"] = metadata
	for key, value := range fields {
		if key == "metadata" {
			for metadataKey, metadataValue := range value.(map[string]any) {
				metadata[metadataKey] = metadataValue
			}
			continue
		}
		manifest[key] = value
	}
	return &unstructured.Unstructured{Object: manifest}
}

// clusterRole grants the control plane its cluster-scoped reach: the kernel
// objects it reconciles and read access to the cluster facts a projection
// shows. Cluster-scoped writes belong to the install path, never to the
// control plane (C-04), so namespaces, nodes, volumes, services, events and
// routes stay read-only here. Events are cluster-wide because the overview and
// the detail page read them across namespaces (C-64). Services and ingresses
// are cluster-wide because the endpoint reconciler's startup rebuild lists
// every route object to release the ones a removed endpoint left behind
// (KOSD-C-43, KOSD-C-44).
func clusterRole(labels map[string]any) *unstructured.Unstructured {
	return object("rbac.authorization.k8s.io/v1", "ClusterRole", ControlPlaneName, "", map[string]any{
		"metadata": map[string]any{"labels": labels},
		"rules": []any{
			rule([]string{api.Group}, []string{"*"}, []string{"*"}),
			rule([]string{""}, []string{
				"events", "namespaces", "nodes", "persistentvolumes", "serviceaccounts", "services",
			}, []string{"get", "list", "watch"}),
			rule([]string{"apiextensions.k8s.io"}, []string{"customresourcedefinitions"}, []string{"get", "list", "watch"}),
			rule([]string{"storage.k8s.io"}, []string{"storageclasses"}, []string{"get", "list", "watch"}),
			rule([]string{"networking.k8s.io"}, []string{"ingressclasses", "ingresses"}, []string{"get", "list", "watch"}),
			rule([]string{"rbac.authorization.k8s.io"}, []string{"clusterroles", "clusterrolebindings"}, []string{"get", "list", "watch"}),
			// The reference gate: the control plane reads the admission
			// configuration that orders reference introduction, and the install
			// pass writes it for every served declaration (C-97, C-98, C-99).
			rule([]string{"admissionregistration.k8s.io"}, []string{"validatingwebhookconfigurations"},
				[]string{"get", "list", "watch", "create", "update", "patch", "delete"}),
		},
	})
}

// namespaceRole grants the control plane the namespaced writes C-04 allocates
// to its reconcilers inside one granted namespace: rendered workloads, the
// route objects, claims, action records and backups. It never grants
// cluster-scoped kinds, because a Role cannot, and it is bound only to the
// control-plane identity.
func namespaceRole(plan Plan, namespace string, labels map[string]any) *unstructured.Unstructured {
	return object("rbac.authorization.k8s.io/v1", "Role", ControlPlaneName, namespace, map[string]any{
		"metadata": map[string]any{"labels": labels},
		"rules": []any{
			rule([]string{""}, []string{
				"configmaps", "endpoints", "events", "persistentvolumeclaims", "pods", "pods/log",
				"secrets", "services",
			}, []string{"get", "list", "watch", "create", "update", "patch", "delete"}),
			rule([]string{"apps"}, []string{"deployments", "statefulsets", "daemonsets", "replicasets"}, []string{"get", "list", "watch", "create", "update", "patch", "delete"}),
			rule([]string{"batch"}, []string{"jobs", "cronjobs"}, []string{"get", "list", "watch", "create", "update", "patch", "delete"}),
			rule([]string{"networking.k8s.io"}, []string{"ingresses"}, []string{"get", "list", "watch", "create", "update", "patch", "delete"}),
			rule([]string{"policy"}, []string{"poddisruptionbudgets"}, []string{"get", "list", "watch"}),
			rule([]string{""}, []string{"limitranges"}, []string{"get", "list", "watch"}),
			rule([]string{"rbac.authorization.k8s.io"}, []string{"roles", "rolebindings"}, []string{"get", "list", "watch"}),
		},
	})
}

// namespaceRoleBinding binds the control plane identity to its namespaced role.
func namespaceRoleBinding(plan Plan, namespace string, labels map[string]any) *unstructured.Unstructured {
	return object("rbac.authorization.k8s.io/v1", "RoleBinding", ControlPlaneName, namespace, map[string]any{
		"metadata": map[string]any{"labels": labels},
		"roleRef": map[string]any{
			"apiGroup": "rbac.authorization.k8s.io",
			"kind":     "Role",
			"name":     ControlPlaneName,
		},
		"subjects": []any{map[string]any{
			"kind":      "ServiceAccount",
			"name":      ControlPlaneServiceAccount,
			"namespace": plan.Namespace,
		}},
	})
}

// rule builds one policy rule.
func rule(groups, resources, verbs []string) map[string]any {
	return map[string]any{"apiGroups": anySlice(groups), "resources": anySlice(resources), "verbs": anySlice(verbs)}
}

// anySlice converts a string slice to the []any an unstructured object holds.
func anySlice(values []string) []any {
	converted := make([]any, 0, len(values))
	for _, value := range values {
		converted = append(converted, value)
	}
	return converted
}

// clusterRoleBinding binds the control plane identity to its role.
func clusterRoleBinding(plan Plan, labels map[string]any) *unstructured.Unstructured {
	return object("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", ControlPlaneName, "", map[string]any{
		"metadata": map[string]any{"labels": labels},
		"roleRef": map[string]any{
			"apiGroup": "rbac.authorization.k8s.io",
			"kind":     "ClusterRole",
			"name":     ControlPlaneName,
		},
		"subjects": []any{map[string]any{
			"kind":      "ServiceAccount",
			"name":      ControlPlaneServiceAccount,
			"namespace": plan.Namespace,
		}},
	})
}

// controlPlaneDeployment renders the single control-plane replica. C-54 and
// F13 permit no second replica, so the count is not a plan value. The external
// form mounts the credential to the managed cluster: the secret is written by
// the install run and never leaves the control-plane cluster (C-14). Every form
// mounts the state claim the database lives on, so a pod rebuild keeps
// accounts, sessions, preferences and the audit trail (KOSD-C-56, KOSD-C-61);
// the package directory is a separate read-only host input (C-17, KOSD-NG-7).
func controlPlaneDeployment(plan Plan, labels map[string]any) *unstructured.Unstructured {
	selector := map[string]any{"app": ControlPlaneName}
	mounts := []any{
		map[string]any{
			"name":      DataVolume,
			"mountPath": StateDirectory,
		},
		map[string]any{
			"name":      "credential-server",
			"mountPath": "/var/run/kos/credential",
			"readOnly":  true,
		},
		map[string]any{
			"name":      "credential-client-ca",
			"mountPath": "/var/run/kos/credential-ca",
			"readOnly":  true,
		},
		map[string]any{
			"name":      "window-verification-server",
			"mountPath": "/var/run/kos/window-verification",
			"readOnly":  true,
		},
		map[string]any{
			"name":      "window-verification-client-ca",
			"mountPath": "/var/run/kos/window-verification-ca",
			"readOnly":  true,
		},
		map[string]any{
			"name":      PackageVolume,
			"mountPath": PackageDirectory,
			"readOnly":  true,
		},
		map[string]any{
			"name":      AuditVolume,
			"mountPath": AuditDirectory,
			"readOnly":  true,
		},
	}
	volumes := []any{
		map[string]any{
			"name": DataVolume,
			"persistentVolumeClaim": map[string]any{
				"claimName": DataClaimName,
			},
		},
		map[string]any{
			"name": "credential-server",
			"secret": map[string]any{
				"secretName": controllerbackend.CredentialServerSecret,
				"items": []any{
					map[string]any{"key": controllerbackend.CredentialClientCertKey, "path": "tls.crt"},
					map[string]any{"key": controllerbackend.CredentialClientKeyKey, "path": "tls.key"},
				},
			},
		},
		map[string]any{
			"name": "credential-client-ca",
			"secret": map[string]any{
				"secretName": controllerbackend.CredentialClientCASecret,
				"items": []any{
					map[string]any{"key": controllerbackend.CredentialClientCAKey, "path": "ca.crt"},
				},
			},
		},
		map[string]any{
			"name": "window-verification-server",
			"secret": map[string]any{
				"secretName": windowverification.ServerSecret,
				"items": []any{
					map[string]any{"key": windowverification.ServerCertKey, "path": "tls.crt"},
					map[string]any{"key": windowverification.ServerKeyKey, "path": "tls.key"},
				},
			},
		},
		map[string]any{
			"name": "window-verification-client-ca",
			"secret": map[string]any{
				"secretName": windowverification.ClientCASecret,
				"items": []any{
					map[string]any{"key": windowverification.ClientCAKey, "path": "ca.crt"},
				},
			},
		},
		map[string]any{
			"name": PackageVolume,
			"hostPath": map[string]any{
				"path": PackageDirectory,
				"type": "DirectoryOrCreate",
			},
		},
		map[string]any{
			"name": AuditVolume,
			"hostPath": map[string]any{
				"path": AuditDirectory,
				"type": "DirectoryOrCreate",
			},
		},
	}
	container := map[string]any{
		"name":  ControlPlaneName,
		"image": plan.Image,
		"ports": []any{
			map[string]any{"containerPort": int64(8080)},
			map[string]any{"containerPort": int64(9443)},
		},
		"args": []any{
			"-packages", PackageDirectory,
			"-namespace", plan.Namespace,
			"-webhook-address", ":9443",
			"-webhook-service", plan.Namespace + "/" + ControlPlaneName + ":9443",
			"-audit-log", AuditLogPath,
			"-extension-writer-url", "http://" + WriteExecutorName + "." + plan.Namespace + ".svc:9444",
			"-database", DatabasePath,
			// The private single-use credential entry serves the controller
			// backends, including one a component declares after the
			// installation (KOSD-C-112 to KOSD-C-116). The names, keys and
			// paths come from the same implementation the resident loop
			// renders with, so the two entries cannot drift.
			"-credential-address", ":" + strconv.Itoa(controllerbackend.CredentialPort),
			"-credential-cert-file", "/var/run/kos/credential/tls.crt",
			"-credential-key-file", "/var/run/kos/credential/tls.key",
			"-credential-client-ca-file", "/var/run/kos/credential-ca/ca.crt",
			// The private window token check serves the approved own-backend
			// data planes (KOSD-C-131). Its entry, registration and identity
			// are separate from the credential channel above.
			"-window-verification-address", ":" + strconv.Itoa(windowverification.Port),
			"-window-verification-cert-file", "/var/run/kos/window-verification/tls.crt",
			"-window-verification-key-file", "/var/run/kos/window-verification/tls.key",
			"-window-verification-client-ca-file", "/var/run/kos/window-verification-ca/ca.crt",
		},
	}
	if plan.Mode == ModeExternal {
		mounts = append(mounts, map[string]any{
			"name":      "managed-credential",
			"mountPath": ManagedCredentialDirectory,
			"readOnly":  true,
		}, map[string]any{
			"name":      "credential-record-access",
			"mountPath": credential.AccessDirectory,
			"readOnly":  true,
		})
		args, _ := container["args"].([]any)
		args = append(args,
			"-kubeconfig", ManagedCredentialDirectory+"/"+ManagedCredentialKey,
		)
		container["args"] = args
		volumes = append(volumes, map[string]any{
			"name":   "managed-credential",
			"secret": map[string]any{"secretName": ManagedCredentialSecret},
		}, map[string]any{
			"name":   "credential-record-access",
			"secret": map[string]any{"secretName": credential.AccessSecretName},
		})
	}
	container["volumeMounts"] = mounts
	podSpec := map[string]any{
		"serviceAccountName": ControlPlaneServiceAccount,
		// The image runs as an unprivileged user, so the pod asks the claim's
		// provisioner for that group on the state volume; without it the process
		// cannot create the database (KOSD-C-61).
		"securityContext": map[string]any{"fsGroup": controlPlaneGroup},
		"containers":      []any{container},
		"volumes":         volumes,
	}
	return object("apps/v1", "Deployment", ControlPlaneName, plan.Namespace, map[string]any{
		"metadata": map[string]any{"labels": labels},
		"spec": map[string]any{
			"replicas": int64(1),
			"selector": map[string]any{"matchLabels": selector},
			"strategy": map[string]any{"type": "Recreate"},
			"template": map[string]any{
				"metadata": map[string]any{"labels": selector},
				"spec":     podSpec,
			},
		},
	})
}

// controlPlaneService exposes the control-plane API inside the cluster.
func controlPlaneService(plan Plan, labels map[string]any) *unstructured.Unstructured {
	return object("v1", "Service", ControlPlaneName, plan.Namespace, map[string]any{
		"metadata": map[string]any{"labels": labels},
		"spec": map[string]any{
			"selector": map[string]any{"app": ControlPlaneName},
			"ports": []any{
				map[string]any{"name": "http", "port": int64(8080), "targetPort": int64(8080)},
				map[string]any{"name": "reference-admission", "port": int64(9443), "targetPort": int64(9443)},
				// The private credential entry is reachable in every
				// single-cluster form, because a backend may appear after the
				// installation rendered it (KOSD-C-112 to KOSD-C-116).
				map[string]any{"name": "channel-credential", "port": int64(controllerbackend.CredentialPort), "targetPort": int64(controllerbackend.CredentialPort)},
				map[string]any{"name": "window-verification", "port": int64(windowverification.Port), "targetPort": int64(windowverification.Port)},
			},
		},
	})
}
