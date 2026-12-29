package extension

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// maxArtifactBytes bounds one package file a directory source reads. The
// archive is untrusted input, so an oversized file is refused before it is
// loaded into memory.
const maxArtifactBytes int64 = 256 << 20

// DirectoryArtifacts serves extension packages from one directory: the
// reference a component names is the package's path below Root. The deployable
// control plane mounts that directory, so an operator delivers a package by
// dropping the file in it (C-17, KOSD-NG-7).
type DirectoryArtifacts struct {
	// Root is the directory package files are read from.
	Root string
}

// Fetch returns the bytes of the file the reference names. A missing or
// oversized artifact is an error: the component cannot install without it.
func (d DirectoryArtifacts) Fetch(_ context.Context, reference string) ([]byte, error) {
	if strings.TrimSpace(d.Root) == "" {
		return nil, errors.New("no package directory is configured")
	}
	file, err := d.file(reference)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(file)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("artifact %q is not available under %s", reference, d.Root)
		}
		return nil, fmt.Errorf("read artifact %q: %w", reference, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("artifact %q is not a regular file", reference)
	}
	if info.Size() > maxArtifactBytes {
		return nil, fmt.Errorf("artifact %q exceeds the %d byte limit", reference, maxArtifactBytes)
	}
	content, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("read artifact %q: %w", reference, err)
	}
	return content, nil
}

// FetchDigest returns the package in the directory whose verified digest is
// the named one. A legacy contribution inventory names only the served
// artifact's digest, so locating it proves the recovered declaration belongs
// to the version that was served (KOSD-C-73:19, KOSD-C-102).
func (d DirectoryArtifacts) FetchDigest(_ context.Context, digest string) ([]byte, error) {
	named, ok := parseDigest(digest)
	if !ok {
		return nil, fmt.Errorf("package digest %q is not sha256:<hex>", digest)
	}
	if strings.TrimSpace(d.Root) == "" {
		return nil, errors.New("no package directory is configured")
	}
	var found []byte
	err := filepath.WalkDir(d.Root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !entry.Type().IsRegular() {
			return nil
		}
		info, err := entry.Info()
		if err != nil || info.Size() > maxArtifactBytes {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		artifact, err := Read(content)
		if err != nil || artifact.Digest != named {
			return nil
		}
		found = content
		return fs.SkipAll
	})
	if err != nil {
		return nil, fmt.Errorf("search the package directory: %w", err)
	}
	if found == nil {
		return nil, fmt.Errorf("artifact %s is not available under %s", named, d.Root)
	}
	return found, nil
}

// file resolves one reference inside Root. A component names a clean relative
// path; an absolute path or one that climbs out of Root is refused, so a
// component can only read a package the directory holds.
func (d DirectoryArtifacts) file(reference string) (string, error) {
	name := path.Clean(strings.TrimSpace(reference))
	if name == "." || name == ".." || strings.HasPrefix(name, "../") ||
		path.IsAbs(name) || strings.ContainsRune(name, '\x00') {
		return "", fmt.Errorf("artifact reference %q is not a path inside the package directory", reference)
	}
	return filepath.Join(d.Root, filepath.FromSlash(name)), nil
}
