package reference

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/util/retry"

	"github.com/tsic404/kosd/api"
)

// RegistryConfigMap is the collection the pending writes live in. The object is
// cluster state, not a process file: a restarted process reads the same records
// (C-101).
const (
	RegistryNamespace = api.SystemNamespace
	RegistryName      = "kos-reference-pending"
	RegistryKey       = "pending"
)

// ConfigMapRegistry persists pending writes in one ConfigMap. Writes rewrite the
// whole set under a resource version, so a concurrent admission call retries
// against the stored version; the in-process mutex keeps one process from
// contending with itself.
type ConfigMapRegistry struct {
	// Dynamic reads and writes the ConfigMap.
	Dynamic dynamic.Interface
	// Namespace and Name locate the ConfigMap; empty values use the defaults.
	Namespace string
	Name      string

	mu sync.Mutex
}

// gvr is the ConfigMap resource.
func (r *ConfigMapRegistry) gvr() schema.GroupVersionResource {
	return schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
}

// Put records one request's pending writes in one write. The whole group is
// stored or none of it is (C-101).
func (r *ConfigMapRegistry) Put(ctx context.Context, pendings []Pending) error {
	return r.change(ctx, func(entries map[string]Pending) {
		for _, pending := range pendings {
			entries[pending.ID+"|"+pending.Target] = pending
		}
	})
}

// Delete removes one pending record of one request.
func (r *ConfigMapRegistry) Delete(ctx context.Context, requestID, target string) error {
	return r.change(ctx, func(entries map[string]Pending) {
		delete(entries, requestID+"|"+target)
	})
}

// List returns the stored pending writes in creation order.
func (r *ConfigMapRegistry) List(ctx context.Context) ([]Pending, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entries, _, err := r.read(ctx)
	if err != nil {
		return nil, err
	}
	pendings := make([]Pending, 0, len(entries))
	for _, pending := range entries {
		pendings = append(pendings, pending)
	}
	sort.SliceStable(pendings, func(left, right int) bool {
		return pendings[left].CreatedAt.Before(pendings[right].CreatedAt)
	})
	return pendings, nil
}

// change rewrites the pending set under the stored resource version.
func (r *ConfigMapRegistry) change(ctx context.Context, mutate func(map[string]Pending)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		entries, object, err := r.read(ctx)
		if err != nil {
			return err
		}
		mutate(entries)
		return r.write(ctx, entries, object)
	})
}

// read loads the pending set. A missing ConfigMap is an empty set.
func (r *ConfigMapRegistry) read(ctx context.Context) (map[string]Pending, *unstructured.Unstructured, error) {
	resource := r.Dynamic.Resource(r.gvr())
	object, err := resource.Namespace(r.namespace()).Get(ctx, r.name(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return map[string]Pending{}, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	encoded, _, _ := unstructured.NestedString(object.Object, "data", RegistryKey)
	entries := map[string]Pending{}
	if encoded != "" {
		if err := json.Unmarshal([]byte(encoded), &entries); err != nil {
			return nil, nil, fmt.Errorf("decode the reference pending registry: %w", err)
		}
	}
	return entries, object, nil
}

// write stores the pending set, creating the ConfigMap the first time.
func (r *ConfigMapRegistry) write(ctx context.Context, entries map[string]Pending, current *unstructured.Unstructured) error {
	encoded, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	resource := r.Dynamic.Resource(r.gvr())
	if current == nil {
		object := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      r.name(),
				"namespace": r.namespace(),
			},
			"data": map[string]any{RegistryKey: string(encoded)},
		}}
		_, err := resource.Namespace(r.namespace()).Create(ctx, object, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("the reference pending registry appeared concurrently")
		}
		return err
	}
	updated := current.DeepCopy()
	if err := unstructured.SetNestedField(updated.Object, string(encoded), "data", RegistryKey); err != nil {
		return err
	}
	_, err = resource.Namespace(r.namespace()).Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

// namespace is the ConfigMap's namespace.
func (r *ConfigMapRegistry) namespace() string {
	if r.Namespace != "" {
		return r.Namespace
	}
	return RegistryNamespace
}

// name is the ConfigMap's name.
func (r *ConfigMapRegistry) name() string {
	if r.Name != "" {
		return r.Name
	}
	return RegistryName
}
