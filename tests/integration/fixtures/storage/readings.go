package kosstorage

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/write"
)

// Readings is the minimal reader the two kernel cases need: it lists the
// cluster objects the storage page asserts and states that no metric source is
// wired. It does not reproduce the product's inventory, freshness or
// session-based entry judgement; those live in tsic404/kos-storage.
type Readings struct {
	// Dynamic reads the cluster.
	Dynamic dynamic.Interface
	// Now supplies the read clock; defaults to time.Now.
	Now func() time.Time
}

// Read implements pages.Readings. The two modification items are row-wise: each
// existing volume reaches the shell as one row carrying the target identity and
// the session's write judgement, and a read with no visible target still returns
// a row collection so the item stays row-wise (KOSD-C-53).
func (r *Readings) Read(ctx context.Context, session identity.Session, item extension.PageItem) (pages.Reading, *controlplane.Error) {
	switch item.ID {
	case ItemDeletion:
		rows, failure := r.volumeTargets(ctx, session)
		if failure != nil {
			return pages.Reading{}, failure
		}
		values := make([]any, 0, len(rows))
		for _, row := range rows {
			values = append(values, row.Value)
		}
		return pages.Reading{Value: map[string]any{"volumes": values}, ObservedAt: r.clock(), Rows: rows}, nil
	case ItemMigration:
		// This double offers no migration target, so the collection is empty and
		// the item keeps the row semantics the page declared.
		return pages.Reading{Value: map[string]any{"targets": []any{}}, ObservedAt: r.clock(), Rows: []pages.Row{}}, nil
	}
	value, failure := r.value(ctx, item)
	if failure != nil {
		return pages.Reading{}, failure
	}
	return pages.Reading{Value: value, ObservedAt: r.clock()}, nil
}

// volumeTargets renders the volumes as row-wise modification targets: the row
// value is the identity the write route needs, and the row states whether this
// session may write that one volume (KOSD-C-53, KOSD-C-59).
func (r *Readings) volumeTargets(ctx context.Context, session identity.Session) ([]pages.Row, *controlplane.Error) {
	objects, failure := r.list(ctx, kernelResource("Volume"), metav1.NamespaceAll)
	if failure != nil {
		return nil, failure
	}
	rows := make([]pages.Row, 0, len(objects))
	for _, object := range objects {
		writable, reason := volumeWrite(session, object)
		rows = append(rows, pages.Row{
			Value:    map[string]any{"namespace": object.GetNamespace(), "name": object.GetName()},
			Writable: writable,
			Reason:   reason,
		})
	}
	return rows, nil
}

// volumeWrite judges one target: the Owner writes every volume, a Member only
// the volume it owns, and any other session gets the explicit refusal.
func volumeWrite(session identity.Session, object unstructured.Unstructured) (bool, string) {
	switch session.Role {
	case write.RoleOwner:
		return true, ""
	case write.RoleMember:
		if text(object, "spec", "owner") == session.Username {
			return true, ""
		}
	}
	return false, "当前会话无权修改该目标"
}

// value returns the one value the page item needs.
func (r *Readings) value(ctx context.Context, item extension.PageItem) (any, *controlplane.Error) {
	switch item.ID {
	case ItemDevicesAndPolicies:
		devices, failure := r.list(ctx, kernelResource("NodeDevice"), metav1.NamespaceAll)
		if failure != nil {
			return nil, failure
		}
		classes, failure := r.list(ctx, storageClassResource, "")
		if failure != nil {
			return nil, failure
		}
		deviceRows := make([]any, 0, len(devices))
		for _, object := range devices {
			deviceRows = append(deviceRows, map[string]any{
				"node": text(object, "spec", "node"),
				"name": object.GetName(),
			})
		}
		classRows := make([]any, 0, len(classes))
		for _, object := range classes {
			classRows = append(classRows, map[string]any{"name": object.GetName()})
		}
		return map[string]any{"devices": deviceRows, "storageClasses": classRows}, nil
	case ItemVolumes:
		return r.volumes(ctx)
	case ItemUsage:
		return map[string]any{
			"available": false,
			"reason":    "存储使用量没有接入指标来源，本项不可测量",
		}, nil
	case ItemBackups:
		return r.backups(ctx)
	default:
		return nil, unknownItem(item.ID)
	}
}

// volumes lists every Volume object in the cluster.
func (r *Readings) volumes(ctx context.Context) (any, *controlplane.Error) {
	objects, failure := r.list(ctx, kernelResource("Volume"), metav1.NamespaceAll)
	if failure != nil {
		return nil, failure
	}
	rows := make([]any, 0, len(objects))
	for _, object := range objects {
		rows = append(rows, map[string]any{
			"name": object.GetName(), "namespace": object.GetNamespace(),
		})
	}
	return map[string]any{"volumes": rows}, nil
}

// backups lists every BackupPolicy with the two drill results the case asserts.
func (r *Readings) backups(ctx context.Context) (any, *controlplane.Error) {
	objects, failure := r.list(ctx, kernelResource("BackupPolicy"), metav1.NamespaceAll)
	if failure != nil {
		return nil, failure
	}
	rows := make([]any, 0, len(objects))
	for _, object := range objects {
		rows = append(rows, map[string]any{
			"name":       object.GetName(),
			"lastBackup": statusField(object, "lastBackup"),
			"lastDrill":  statusField(object, "lastDrill"),
		})
	}
	return map[string]any{"policies": rows}, nil
}

// list reads one resource across a namespace.
func (r *Readings) list(ctx context.Context, resource schema.GroupVersionResource, namespace string) ([]unstructured.Unstructured, *controlplane.Error) {
	result, err := r.Dynamic.Resource(resource).Namespace(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, readFailure(err, resource.Resource)
	}
	return result.Items, nil
}

// kernelResource resolves one kernel kind to its API resource.
func kernelResource(kind string) schema.GroupVersionResource {
	name, _ := api.ResourceName(kind)
	return schema.GroupVersionResource{Group: api.Group, Version: "v1beta1", Resource: name}
}

// storageClassResource is the native class a volume resolves against.
var storageClassResource = schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}

// statusField reads one status field of an object.
func statusField(object unstructured.Unstructured, field string) any {
	value, found, err := unstructured.NestedFieldNoCopy(object.Object, "status", field)
	if !found || err != nil {
		return nil
	}
	return value
}

// text reads one nested string field of an object.
func text(object unstructured.Unstructured, path ...string) string {
	value, found, err := unstructured.NestedString(object.Object, path...)
	if !found || err != nil {
		return ""
	}
	return value
}

// clock is the read clock.
func (r *Readings) clock() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// readFailure reports a cluster read the page cannot serve.
func readFailure(err error, resource string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInternal,
		Message:     "读取 " + resource + " 失败：" + err.Error(),
		Stage:       controlplane.StageRead,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// unknownItem marks an item this double does not serve.
func unknownItem(id string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeCapabilityMissing,
		Message:     "页面条目 " + id + " 没有测试替身来源",
		Stage:       controlplane.StageCapability,
		SideEffects: controlplane.SideEffectsNone,
	}
}
