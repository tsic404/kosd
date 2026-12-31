package databasevolume

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/tsic404/kosd/pkg/write"
)

// Store is the object access one database volume round needs. NewWriterStore
// is the production implementation; a test substitutes its own to inject a
// failure or a same-name replacement.
type Store interface {
	// Get reads one object; a missing one is reported as NotFound.
	Get(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error)
	// List reads one resource in one namespace with a label selector.
	List(ctx context.Context, resource schema.GroupVersionResource, namespace, selector string) ([]unstructured.Unstructured, error)
	// Create creates the database Volume or an adoption snapshot record.
	Create(ctx context.Context, object *unstructured.Unstructured) (*unstructured.Unstructured, error)
	// CreateClaim creates the database claim in the volume reconciler's bound
	// claim row (C-04, KOSD-C-146).
	CreateClaim(ctx context.Context, object *unstructured.Unstructured) (*unstructured.Unstructured, error)
	// Apply writes the status and evidence keys of the operation object.
	Apply(ctx context.Context, part write.Part, document *unstructured.Unstructured) (*unstructured.Unstructured, error)
	// ApplyStatus writes the install database volume status (KOSD-C-38).
	ApplyStatus(ctx context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error)
	// MarkOn writes markers and the request claim annotation on exactly the
	// object the caller read.
	MarkOn(ctx context.Context, current *unstructured.Unstructured, set map[string]string, remove []string) (*unstructured.Unstructured, error)
	// Delete removes an object only while it still has the given UID and
	// resourceVersion (KOSD-C-39).
	Delete(ctx context.Context, ref write.Ref, uid types.UID, resourceVersion string) error
	// DeleteClaim removes the database claim under the same identity
	// preconditions.
	DeleteClaim(ctx context.Context, ref write.Ref, uid types.UID, resourceVersion string) error
}

// WriterStore is the production Store: every write runs through the admitted
// write path as the volume reconciler.
type WriterStore struct {
	writer *write.Writer
}

// NewWriterStore builds a store over one write path.
func NewWriterStore(writer *write.Writer) *WriterStore {
	return &WriterStore{writer: writer}
}

// Get implements Store.
func (s *WriterStore) Get(ctx context.Context, ref write.Ref) (*unstructured.Unstructured, error) {
	return s.writer.Get(ctx, ref)
}

// List implements Store.
func (s *WriterStore) List(ctx context.Context, resource schema.GroupVersionResource, namespace, selector string) ([]unstructured.Unstructured, error) {
	var readable = s.writer.Dynamic.Resource(resource)
	if namespace != "" {
		list, err := readable.Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return nil, err
		}
		return list.Items, nil
	}
	list, err := readable.List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

// Create implements Store.
func (s *WriterStore) Create(ctx context.Context, object *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	return s.writer.Create(ctx, write.SubjectVolumeReconciler, write.Session{}, object)
}

// CreateClaim implements Store.
func (s *WriterStore) CreateClaim(ctx context.Context, object *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	return s.writer.CreateClaim(ctx, write.SubjectVolumeReconciler, write.Session{}, write.ClaimBound, object)
}

// Apply implements Store.
func (s *WriterStore) Apply(ctx context.Context, part write.Part, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	return s.writer.Apply(ctx, write.SubjectVolumeReconciler, write.Session{}, part, document)
}

// ApplyStatus implements Store.
func (s *WriterStore) ApplyStatus(ctx context.Context, document *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	return s.writer.Apply(ctx, write.SubjectVolumeReconciler, write.Session{}, write.PartStatus, document)
}

// MarkOn implements Store.
func (s *WriterStore) MarkOn(ctx context.Context, current *unstructured.Unstructured, set map[string]string, remove []string) (*unstructured.Unstructured, error) {
	return s.writer.MarkOn(ctx, write.SubjectVolumeReconciler, write.Session{}, current, set, remove)
}

// Delete implements Store.
func (s *WriterStore) Delete(ctx context.Context, ref write.Ref, uid types.UID, resourceVersion string) error {
	return s.writer.DeleteObserved(ctx, write.SubjectVolumeReconciler, write.Session{}, "", ref, uid, resourceVersion)
}

// DeleteClaim implements Store.
func (s *WriterStore) DeleteClaim(ctx context.Context, ref write.Ref, uid types.UID, resourceVersion string) error {
	return s.writer.DeleteObserved(ctx, write.SubjectVolumeReconciler, write.Session{}, write.ClaimBound, ref, uid, resourceVersion)
}
