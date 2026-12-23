package catalogue

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/tsic404/kosd/api"
	"github.com/tsic404/kosd/api/v1beta1"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"
)

// SnapshotNamePrefix prefixes every catalogue upgrade snapshot object
// (KOSD-C-141).
const SnapshotNamePrefix = "upgrade-"

// SnapshotName is the name of the upgrade snapshot of one (source, entry,
// digest) triple: the prefix plus the RFC 4648 base32 lowercase, unpadded
// SHA-256 of the RFC 8785 UTF-8 serialization of the JSON string array
// [source, entry, digest] (KOSD-C-141).
func SnapshotName(source, entry, digest string) string {
	encoded, err := json.Marshal([]string{source, entry, digest})
	if err != nil {
		// Marshal of a string slice only fails for impossible input; fall back
		// to the unencoded triple so the name stays deterministic.
		encoded = []byte(`["` + source + `","` + entry + `","` + digest + `"]`)
	}
	sum := sha256.Sum256(encoded)
	return SnapshotNamePrefix + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum[:]))
}

// SnapshotObject renders the definition object of one upgrade snapshot: the
// offered spec under the deterministic snapshot name, with the source and entry
// labels so the triple can be verified on read (KOSD-C-141).
func SnapshotObject(source, entry string, offer extension.CatalogueEntry) (*unstructured.Unstructured, error) {
	digest := offer.Definition.Package.Digest
	if digest == "" {
		return nil, errors.New("catalogue: a snapshot needs a package digest")
	}
	definition := &v1beta1.ApplicationDefinition{
		TypeMeta: metav1.TypeMeta{
			APIVersion: api.Group + "/" + v1beta1.GroupVersion.Version,
			Kind:       "ApplicationDefinition",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: SnapshotName(source, entry, digest),
			Labels: map[string]string{
				SourceLabel:       source,
				EntryLabel:        entry,
				markers.ManagedBy: write.ManagedByValue,
			},
		},
		Spec: offer.Definition,
	}
	document, err := runtime.DefaultUnstructuredConverter.ToUnstructured(definition)
	if err != nil {
		return nil, fmt.Errorf("catalogue: render the snapshot: %w", err)
	}
	return &unstructured.Unstructured{Object: document}, nil
}

// writeSnapshot writes one catalogue upgrade snapshot, refusing to overwrite a
// name that belongs to another source, entry or digest (KOSD-C-141). An
// identical triple is left alone so a repeated sync only re-reads the stored
// snapshot. It returns the stored object's UID (or name when the cluster did
// not assign one), which the offer record carries for confirmation ordering.
func (s *Service) writeSnapshot(ctx context.Context, source, entry string, offer extension.CatalogueEntry) (string, error) {
	object, err := SnapshotObject(source, entry, offer)
	if err != nil {
		return "", err
	}
	name := object.GetName()
	current, err := s.dynamic.Resource(applicationDefinitions()).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return "", err
		}
		writer := &write.Writer{Dynamic: s.dynamic, Resources: kernelResources()}
		applied, err := writer.Apply(ctx, write.SubjectCatalogueSync, write.Session{}, write.PartSpec, object)
		if err != nil {
			return "", err
		}
		uid := string(applied.GetUID())
		if uid == "" {
			uid = name
		}
		return string(uid), nil
	}
	sourceLabel, entryLabel := current.GetLabels()[SourceLabel], current.GetLabels()[EntryLabel]
	currentDigest, _, digestErr := unstructured.NestedString(current.Object, "spec", "package", "digest")
	if sourceLabel != source || entryLabel != entry || digestErr != nil || currentDigest != offer.Definition.Package.Digest {
		return "", fmt.Errorf("catalogue: upgrade snapshot %q is occupied by source %q entry %q digest %q",
			name, sourceLabel, entryLabel, currentDigest)
	}
	uid := string(current.GetUID())
	if uid == "" {
		uid = name
	}
	return string(uid), nil
}

// preserveSnapshot keeps the previous version of one definition as its upgrade
// snapshot before the sync overwrites the ordinary definition, so an instance
// already running the old digest can still reference its snapshot
// (KOSD-C-141). A legacy definition written before labels existed is attributed
// to the entry being synced so its applied digest stays recoverable. It is a
// no-op when the stored definition has no usable attribution or already carries
// the new digest.
func (s *Service) preserveSnapshot(ctx context.Context, stored *unstructured.Unstructured, newOffer extension.CatalogueEntry, fallbackSource, fallbackEntry string) error {
	source, entry := stored.GetLabels()[SourceLabel], stored.GetLabels()[EntryLabel]
	if source == "" && entry == "" {
		source, entry = fallbackSource, fallbackEntry
	}
	oldDigest, _, err := unstructured.NestedString(stored.Object, "spec", "package", "digest")
	if err != nil || source == "" || entry == "" || oldDigest == "" || oldDigest == newOffer.Definition.Package.Digest {
		return nil
	}
	spec, found, err := unstructured.NestedMap(stored.Object, "spec")
	if err != nil || !found {
		return nil
	}
	offer := extension.CatalogueEntry{
		ID:         entry,
		Definition: v1beta1.ApplicationDefinitionSpec{},
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(spec, &offer.Definition); err != nil {
		return fmt.Errorf("catalogue: read the stored definition: %w", err)
	}
	if offer.Definition.Package.Digest != oldDigest {
		return nil
	}
	_, err = s.writeSnapshot(ctx, source, entry, offer)
	return err
}
