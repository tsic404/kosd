package extension

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kosd/pkg/markers"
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
	// Version is the declaration version this record was served from, so a
	// failed upgrade can keep serving the version it replaced (KOSD-C-73:19).
	Version string `json:"version,omitempty"`
	// FrameworkVersion is the target framework range the served declaration
	// named. The restored page projection and framework status follow from it
	// (KOSD-C-16, KOSD-C-53).
	FrameworkVersion string `json:"frameworkVersion,omitempty"`
	// Permissions are the read scopes and object writer sets the served
	// declaration registered (KOSD-C-18, KOSD-C-59, KOSD-C-85).
	Permissions []Permission `json:"permissions,omitempty"`
	// FactsRecorded reports that this record was written from a readable
	// declaration and carries its version, framework range and permissions,
	// including an explicitly empty permissions set. A record written before
	// those facts were recorded cannot stand in as a complete served snapshot
	// even when it names a version: the loader recovers the missing facts from
	// the artifact its digest names instead of serving defaults (KOSD-C-73:19,
	// KOSD-C-102).
	FactsRecorded bool `json:"factsRecorded,omitempty"`
	// Dependencies are the edges the declaration named. They are registered so
	// a later unreadable package still answers who depends on whom (C-28).
	Dependencies Dependencies `json:"dependencies,omitempty"`
	// Contributions are the classes, capabilities, pages and settings the
	// declaration registered.
	Contributions Contributions `json:"contributions,omitempty"`
	// Retention is the declared fate each class asked for. An unreadable
	// declaration cannot be judged by it, but the entry records what was last
	// declared.
	Retention []Retention `json:"retention,omitempty"`
	// EdgesRecorded reports whether this record carries the declaration's
	// dependency edges. An inventory written before the field existed cannot
	// answer them, so a reader treats its edges as unknown rather than empty
	// (C-28).
	EdgesRecorded bool `json:"edgesRecorded,omitempty"`
	// Served reports that this installation instance actually contributed in at
	// least one pass. A record written before serving has it false, and only a
	// served record may be restored while a deletion is held (C-102).
	Served bool `json:"served,omitempty"`
	// ServedKnown reports that Served was written by a kernel that kept the
	// distinction. Its absence is read through the record's shape: a record that
	// knows its edges but no served flag is a pre-registration, and a record
	// with neither is the baseline inventory, which was written after serving.
	ServedKnown bool `json:"servedKnown,omitempty"`
	// Digest is the package digest this record was written for, so a reader can
	// tell the recorded service from the currently declared package.
	Digest string `json:"digest,omitempty"`
}

// ServedFacts reports whether this record describes a served installation.
// Three shapes exist: the baseline inventory (written after serving, no served
// or edges field), the pre-registration of a kernel that recorded before
// serving (edges known, served false), and the current shape, which carries
// ServedKnown and means exactly what Served says.
func (r Registered) ServedFacts() bool {
	switch {
	case r.ServedKnown:
		return r.Served
	case r.EdgesRecorded:
		return r.Served
	default:
		return true
	}
}

// Loaded projects the inventory into the shape the install pipeline serves.
// The page projection is derived from the served framework range and the
// declaration's role sets, so a page read back from the inventory keeps the
// projection it was served under (KOSD-C-53).
func (r Registered) Loaded() Loaded {
	contributions := r.Contributions
	if len(contributions.Pages) > 0 {
		pages := make([]Page, len(contributions.Pages))
		copy(pages, contributions.Pages)
		projection12 := pageActionProjection(r.FrameworkVersion)
		for index := range pages {
			pages[index].Projection12 = projection12 || declaresRoleSet(pages[index])
		}
		contributions.Pages = pages
	}
	return Loaded{
		Identifier:       r.Identifier,
		Version:          r.Version,
		FrameworkVersion: r.FrameworkVersion,
		Contributions:    contributions,
		Dependencies:     r.Dependencies,
		Permissions:      append([]Permission(nil), r.Permissions...),
		Retention:        r.Retention,
	}
}

// ContributionName is the inventory object name of one component.
func ContributionName(uid types.UID) string {
	return contributionPrefix + string(uid)
}

// writeRegistered records the inventory a readable declaration established. A
// component without a verified package never overwrites it: an unreadable
// package is the case this record exists for.
func writeRegistered(ctx context.Context, writer *write.Writer, namespace string, uid types.UID, registered Registered) error {
	if writer == nil || uid == "" {
		return nil
	}
	// Every write records the fact that its edges are known and that Served is
	// meaningful and the declaration facts are complete, so a reader can tell
	// this record's shape from the older ones.
	registered.EdgesRecorded = true
	registered.ServedKnown = true
	registered.FactsRecorded = true
	stored, current, found, err := readRegisteredObject(ctx, writer.Dynamic, namespace, uid)
	if err != nil {
		return err
	}
	// A served record is this installation's history: a later pre-registration
	// never downgrades it, so a crash between the two writes cannot make a
	// served component look never-served.
	if found && current.ServedFacts() && !registered.Served {
		return nil
	}
	// An unchanged declaration keeps the round write-free (C-06).
	if found && reflect.DeepEqual(current, registered) {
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
			"namespace": namespace,
			"labels":    map[string]any{ContributionLabel: string(uid)},
		},
		"data": map[string]any{ContributionKey: string(encoded)},
	}}
	if found && attributionOf(stored) != markers.AttributionManaged {
		// An earlier kernel created the record without the marker this subject
		// may not add, so the record cannot be rewritten. It stands in for this
		// round only when it already carries the facts the round would write;
		// otherwise the component would serve under a record naming something
		// else, and it stays out of service until the record can be written
		// (C-02, C-102).
		if sameRegisteredFacts(current, registered) {
			return nil
		}
		return errInventoryUnmanaged
	}
	// The creator stamps the attribution marker and every later apply keeps it,
	// because the same manager owns the label it does not repeat (C-02).
	if _, err := writer.Apply(ctx, write.SubjectInstaller, write.Session{}, write.PartObject, document); err != nil {
		return fmt.Errorf("write the contribution inventory: %w", err)
	}
	return nil
}

// sameRegisteredFacts reports whether one stored inventory already describes
// what a round would write: the same component, the same package when the record
// names a digest, and the same served state. The package digest pins the
// declaration, so a record naming another package never stands in for this one
// (C-102).
func sameRegisteredFacts(current, wanted Registered) bool {
	if current.Identifier != wanted.Identifier {
		return false
	}
	if current.Digest != "" && current.Digest != wanted.Digest {
		// A record that names another package never describes this one.
		return false
	}
	if current.Version != "" && current.Version != wanted.Version {
		return false
	}
	if current.ServedFacts() != wanted.Served {
		return false
	}
	// A record without a digest still has to carry the same facts: an inventory
	// written before digests were recorded cannot prove equivalence to a
	// declaration that adds or drops contributions.
	leftFacts := current.Loaded()
	rightFacts := wanted.Loaded()
	if current.Version == "" {
		// A legacy record recorded no version, and one written by the baseline
		// kernel recorded neither the framework range nor the permissions. It
		// can stand in only when the wanted facts add nothing it could not
		// carry: a framework range or declared permissions (including an
		// explicit empty writer set) require the rewritten record.
		if rightFacts.FrameworkVersion != "" || len(rightFacts.Permissions) > 0 {
			return false
		}
		rightFacts.Version = ""
	}
	left, err := json.Marshal(leftFacts)
	if err != nil {
		return false
	}
	right, err := json.Marshal(rightFacts)
	if err != nil {
		return false
	}
	return bytes.Equal(left, right)
}

// errInventoryUnmanaged reports a contribution inventory an earlier kernel
// wrote without the attribution marker. The installer may not rewrite it, so the
// caller keeps it as history instead of treating the component as unrecorded.
var errInventoryUnmanaged = errors.New("the contribution inventory carries no attribution marker")

// attributionOf reports how one stored object was attributed, reading an
// unreadable combination as unmanaged so a caller never writes over it.
func attributionOf(object *unstructured.Unstructured) markers.Attribution {
	if object == nil {
		return markers.AttributionUnmanaged
	}
	attribution, err := markers.AttributionOf(object.GetLabels())
	if err != nil {
		return markers.AttributionUnmanaged
	}
	return attribution
}

// readRegistered reads one component's inventory. A component without one
// returns false and no error: the release then judges what it can see.
func readRegistered(ctx context.Context, client dynamic.Interface, namespace string, uid types.UID) (Registered, bool, error) {
	_, registered, found, err := readRegisteredObject(ctx, client, namespace, uid)
	return registered, found, err
}

// readRegisteredObject reads one component's inventory together with the stored
// object, so a writer can tell how it was attributed before writing it again.
func readRegisteredObject(ctx context.Context, client dynamic.Interface, namespace string, uid types.UID) (*unstructured.Unstructured, Registered, bool, error) {
	if client == nil || uid == "" {
		return nil, Registered{}, false, nil
	}
	object, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace(namespace).Get(ctx, ContributionName(uid), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, Registered{}, false, nil
	}
	if err != nil {
		return nil, Registered{}, false, fmt.Errorf("read the contribution inventory: %w", err)
	}
	encoded, found, err := unstructured.NestedString(object.Object, "data", ContributionKey)
	if err != nil {
		return nil, Registered{}, false, fmt.Errorf("read the contribution inventory: %w", err)
	}
	if !found {
		return object, Registered{}, false, nil
	}
	registered := Registered{}
	if err := json.Unmarshal([]byte(encoded), &registered); err != nil {
		return nil, Registered{}, false, fmt.Errorf("decode the contribution inventory: %w", err)
	}
	return object, registered, true, nil
}

// clearRegistered drops one component's inventory once its uninstall wrote the
// abandonment manifest that carries the same facts in their final shape.
func clearRegistered(ctx context.Context, client dynamic.Interface, writer *write.Writer, namespace string, uid types.UID) error {
	if client == nil || writer == nil || uid == "" {
		return nil
	}
	ref := write.Ref{Version: "v1", Kind: "ConfigMap", Namespace: namespace, Name: ContributionName(uid)}
	if err := writer.Delete(ctx, write.SubjectInstaller, write.Session{}, ref); err != nil && !apierrors.IsNotFound(err) {
		if object, _, found, readErr := readRegisteredObject(ctx, client, namespace, uid); readErr == nil && found && attributionOf(object) != markers.AttributionManaged {
			// A record an earlier kernel wrote without the marker is not the
			// installer's to delete; the manifest written just before it already
			// carries the same facts (C-102).
			return nil
		}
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

// The installation epoch is the first moment a kernel recorded installations
// before serving them. A component created before it has no provable history,
// so a missing served record cannot prove that it never served (C-102).
const (
	installationEpochName = "kos-installation-epoch"
	installationEpochKey  = "epoch"
)

// ensureInstallationEpoch records the boundary and returns it. An existing
// record is authoritative: only the earliest kernel that recorded installations
// fixes the boundary, so a restart never moves it.
func ensureInstallationEpoch(ctx context.Context, writer *write.Writer, namespace string) (time.Time, bool, error) {
	if writer == nil || writer.Dynamic == nil {
		return time.Time{}, false, nil
	}
	if epoch, found, err := readInstallationEpoch(ctx, writer.Dynamic, namespace); err != nil || found {
		return epoch, found, err
	}
	epoch := time.Now().UTC()
	document := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      installationEpochName,
			"namespace": namespace,
		},
		"data": map[string]any{installationEpochKey: epoch.Format(time.RFC3339)},
	}}
	if _, err := writer.Apply(ctx, write.SubjectInstaller, write.Session{}, write.PartObject, document); err != nil {
		return time.Time{}, false, fmt.Errorf("record the installation epoch: %w", err)
	}
	return epoch, true, nil
}

// readInstallationEpoch reads the boundary. A missing record leaves the
// boundary unknown, which a reader must treat conservatively.
func readInstallationEpoch(ctx context.Context, client dynamic.Interface, namespace string) (time.Time, bool, error) {
	if client == nil {
		return time.Time{}, false, nil
	}
	object, err := client.Resource(configMapResource).Namespace(namespace).
		Get(ctx, installationEpochName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read the installation epoch: %w", err)
	}
	text, _, err := unstructured.NestedString(object.Object, "data", installationEpochKey)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read the installation epoch: %w", err)
	}
	epoch, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("parse the installation epoch: %w", err)
	}
	return epoch, true, nil
}
