package extension

import (
	"context"
	"encoding/json"
	"sort"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/tsic404/kosd/api"
)

const (
	// ControlPlaneRoleName is the cluster role the installation renders for
	// the control-plane identity. The kernel reads it to decide which
	// extension classes its read grant covers (KOSD-C-79).
	ControlPlaneRoleName = "kos-control-plane"
	// ReadGroupsConfigMap publishes the API groups the installed object
	// classes declare. The kernel writes it in the KOS namespace, a namespaced
	// write its role already allows; the installation reads it to render the
	// cluster-scoped read grant (KOSD-C-04).
	ReadGroupsConfigMap = "kos-extension-read-groups"
	// ReadGroupsKey is the ConfigMap key carrying the sorted group list.
	ReadGroupsKey = "groups"
)

// DeclaredGroups returns the API groups the served object classes declare,
// sorted and deduplicated. The kernel group is not an extension group and core
// has no declared class, so neither appears (KOSD-C-19).
func DeclaredGroups(classes []ObjectClass) []string {
	seen := make(map[string]bool, len(classes))
	groups := make([]string, 0, len(classes))
	for _, class := range classes {
		if class.Group == "" || class.Group == api.Group || seen[class.Group] {
			continue
		}
		seen[class.Group] = true
		groups = append(groups, class.Group)
	}
	sort.Strings(groups)
	return groups
}

// ReadGroups publishes the extension API groups the declared classes name.
// The installation is the only writer of the cluster-scoped read grant, so the
// kernel hands it the groups through a namespaced object (KOSD-C-04).
func ReadGroups(ctx context.Context, kube kubernetes.Interface, namespace string, classes []ObjectClass) error {
	if kube == nil {
		return nil
	}
	encoded, err := json.Marshal(DeclaredGroups(classes))
	if err != nil {
		return err
	}
	configMaps := kube.CoreV1().ConfigMaps(namespace)
	current, err := configMaps.Get(ctx, ReadGroupsConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err := configMaps.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: ReadGroupsConfigMap, Namespace: namespace},
			Data:       map[string]string{ReadGroupsKey: string(encoded)},
		}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if current.Data[ReadGroupsKey] == string(encoded) {
		return nil
	}
	updated := current.DeepCopy()
	if updated.Data == nil {
		updated.Data = map[string]string{}
	}
	updated.Data[ReadGroupsKey] = string(encoded)
	_, err = configMaps.Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

// ReadGrantedGroups reads the API groups the control-plane role grants reads
// on. The sweep only lists a class whose group is present: before the
// installation has written the grant there is nothing to deliver, and the
// absence is a state to wait out, not a failed sweep (KOSD-C-79).
func ReadGrantedGroups(ctx context.Context, kube kubernetes.Interface, roleName string) (map[string]bool, error) {
	granted := map[string]bool{}
	if kube == nil {
		return granted, nil
	}
	role, err := kube.RbacV1().ClusterRoles().Get(ctx, roleName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	for _, rule := range role.Rules {
		if !containsVerb(rule.Verbs, "list") {
			continue
		}
		for _, group := range rule.APIGroups {
			granted[group] = true
		}
	}
	return granted, nil
}

// containsVerb reports whether verbs includes want.
func containsVerb(verbs []string, want string) bool {
	for _, verb := range verbs {
		if verb == want || verb == "*" {
			return true
		}
	}
	return false
}
