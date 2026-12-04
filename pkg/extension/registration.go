package extension

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/write"
)

// The contribution inventory one readable declaration established, kept so an
// unreadable declaration's uninstall can still judge its dependents and name
// the data it must retain (C-102). It is not the declaration: only the facts
// the kernel already registered, never a reread of a broken package.
const (
	// ContributionLabel binds the stored inventory to the component UID.
	ContributionLabel = "kos.tsic.top/extension-contribution"
	// ContributionKey is the inventory field carrying the registered facts.
	ContributionKey    = "registration"
	contributionPrefix = "kos-extension-contribution-"
)

// Registered is the contribution inventory of one component: what its last
// readable declaration registered.
type Registered struct {
	// Identifier is the extension identifier the declaration named.
	Identifier string `json:"identifier,omitempty"`
	// Contributions are the classes, capabilities, pages and settings the
	// declaration registered.
	Contributions Contributions `json:"contributions,omitempty"`
	// Retention is the declared fate each class asked for. An unreadable
	// declaration cannot be judged by it, but the entry records what was last
	// declared.
	Retention []Retention `json:"retention,omitempty"`
}

// Loaded projects the inventory into the shape the dependency scan reads. The
// retention and permissions a declaration carried do not decide an edge.
func (r Registered) Loaded() Loaded {
	return Loaded{
		Identifier:    r.Identifier,
		Contributions: r.Contributions,
		Retention:     r.Retention,
	}
}

// ContributionName is the inventory object name of one component.
func ContributionName(uid types.UID) string {
	return contributionPrefix + string(uid)
}

// writeRegistered records the inventory a readable declaration established. A
// component without a verified package never overwrites it: an unreadable
// package is the case this record exists for.
func writeRegistered(ctx context.Context, writer *write.Writer, uid types.UID, registered Registered) error {
	if writer == nil || uid == "" {
		return nil
	}
	// An unchanged declaration keeps the round write-free (C-06).
	if current, found, err := readRegistered(ctx, writer.Dynamic, uid); err != nil {
		return err
	} else if found && reflect.DeepEqual(current, registered) {
		return nil
	}
	encoded, err := json.Marshal(registered)
	if err != nil {
		return fmt.Errorf("encode the contribution inventory: %w", err)
	}
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      ContributionName(uid),
			"namespace": api.SystemNamespace,
			"labels": map[string]any{
				ContributionLabel: string(uid),
			},
		},
		"data": map[string]any{ContributionKey: string(encoded)},
	}}
	if _, err := writer.Apply(ctx, write.SubjectInstaller, write.Session{}, write.PartObject, document); err != nil {
		return fmt.Errorf("write the contribution inventory: %w", err)
	}
	return nil
}

// readRegistered reads one component's inventory. A component without one
// returns false and no error: the release then judges what it can see.
func readRegistered(ctx context.Context, client dynamic.Interface, uid types.UID) (Registered, bool, error) {
	if client == nil || uid == "" {
		return Registered{}, false, nil
	}
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(api.SystemNamespace).Get(ctx, ContributionName(uid), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return Registered{}, false, nil
	}
	if err != nil {
		return Registered{}, false, fmt.Errorf("read the contribution inventory: %w", err)
	}
	encoded, found, err := unstructured.NestedString(object.Object, "data", ContributionKey)
	if err != nil {
		return Registered{}, false, fmt.Errorf("read the contribution inventory: %w", err)
	}
	if !found {
		return Registered{}, false, nil
	}
	registered := Registered{}
	if err := json.Unmarshal([]byte(encoded), &registered); err != nil {
		return Registered{}, false, fmt.Errorf("decode the contribution inventory: %w", err)
	}
	return registered, true, nil
}

// clearRegistered drops one component's inventory once its uninstall wrote the
// abandonment manifest that carries the same facts in their final shape.
func clearRegistered(ctx context.Context, client dynamic.Interface, writer *write.Writer, uid types.UID) error {
	if client == nil || writer == nil || uid == "" {
		return nil
	}
	ref := write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: api.SystemNamespace, Name: ContributionName(uid)}
	if err := writer.Delete(ctx, write.SubjectInstaller, write.Session{}, ref); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete the contribution inventory: %w", err)
	}
	return nil
}

// retainedData lists every object of the registered classes as retained: an
// unreadable declaration leaves the retention undecidable, so no object is
// deleted and each one is named in the manifest (C-102).
func retainedData(ctx context.Context, client dynamic.Interface, classes []ObjectClass) ([]Residual, error) {
	residuals := make([]Residual, 0)
	for _, class := range classes {
		objects, err := listClassObjects(ctx, client, class)
		if err != nil {
			return nil, err
		}
		for _, object := range objects {
			residuals = append(residuals, Residual{Object: objectRefOf(object, class), Disposition: ResidualRetained})
		}
	}
	return residuals, nil
}
