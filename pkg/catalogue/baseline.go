package catalogue

import (
	"errors"

	"github.com/tsic404/kosd/api/v1beta1"
)

// Baseline is the verified applied definition of one catalogue instance and
// the attribution it carries (KOSD-C-141). ResolveBaseline is the single
// resolution path shared by the upgrade preflight and the app-center row
// projection, so both judge the same trusted facts.
type Baseline struct {
	Source     string
	Entry      string
	Version    string
	Definition *v1beta1.ApplicationDefinition
}

// BaselineReader reads one ApplicationDefinition by name. A missing object is
// (nil, false, nil); every other failure is returned as an error.
type BaselineReader func(name string) (*v1beta1.ApplicationDefinition, bool, error)

// ResolveBaseline resolves the verified applied baseline of one instance
// (KOSD-C-141). It returns (nil, nil) when the instance has no applied state
// or is explicitly not a catalogue instance. A current definition is usable
// only when its package digest still equals the applied digest and its source
// and entry do not conflict with the recorded attribution; otherwise the
// exact retained snapshot of the applied digest is required. Missing or
// conflicting trusted facts are returned as an error.
func ResolveBaseline(application *v1beta1.Application, read BaselineReader) (*Baseline, error) {
	if application == nil || application.Status.Applied == nil {
		return nil, nil
	}
	applied := application.Status.Applied
	if (applied.CatalogueSource == "") != (applied.CatalogueEntry == "") {
		return nil, errors.New("catalogue: the applied attribution is incomplete")
	}

	var current *v1beta1.ApplicationDefinition
	found := false
	if application.Spec.DefinitionRef != "" {
		definition, ok, err := read(application.Spec.DefinitionRef)
		if err != nil {
			return nil, err
		}
		current, found = definition, ok
	}
	currentSource, currentEntry := "", ""
	if found {
		currentSource = current.Labels[SourceLabel]
		currentEntry = current.Labels[EntryLabel]
		if (currentSource == "") != (currentEntry == "") {
			return nil, errors.New("catalogue: the current definition attribution is incomplete")
		}
	}

	source, entry := applied.CatalogueSource, applied.CatalogueEntry
	if source == "" && entry == "" {
		if !found {
			return nil, errors.New("catalogue: the current definition is missing")
		}
		if currentSource == "" && currentEntry == "" {
			return nil, nil
		}
		source, entry = currentSource, currentEntry
	} else if found && currentSource != "" && (currentSource != source || currentEntry != entry) {
		return nil, errors.New("catalogue: the current definition attribution conflicts with the applied attribution")
	}

	if applied.DefinitionDigest == "" {
		return nil, errors.New("catalogue: the applied definition digest is missing")
	}
	if found && current.Spec.Package.Digest == applied.DefinitionDigest {
		return &Baseline{
			Source:     source,
			Entry:      entry,
			Version:    current.Spec.Package.Version,
			Definition: current,
		}, nil
	}

	snapshotName := SnapshotName(source, entry, applied.DefinitionDigest)
	snapshot, ok, err := read(snapshotName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("catalogue: the retained snapshot of the applied version is missing")
	}
	if snapshot.Labels[SourceLabel] != source || snapshot.Labels[EntryLabel] != entry ||
		snapshot.Spec.Package.Digest != applied.DefinitionDigest {
		return nil, errors.New("catalogue: the retained snapshot conflicts with the applied version")
	}
	return &Baseline{
		Source:     source,
		Entry:      entry,
		Version:    snapshot.Spec.Package.Version,
		Definition: snapshot,
	}, nil
}
