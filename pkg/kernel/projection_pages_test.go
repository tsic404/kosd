package kernel

import (
	"context"
	"testing"
	"time"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/pages"
	"github.com/tsic404/kosd/pkg/write"
)

// projectionTerminalRegistry builds one active projection whose component
// contributes the terminal page (KOSD-C-53).
func projectionTerminalRegistry(t *testing.T, name, identifier string, created time.Time) *extension.Registry {
	t.Helper()
	declaration := extension.Declaration{
		Identifier: identifier, Version: "1.0.0", FrameworkVersion: "1.2",
		Contributions: extension.Contributions{Pages: []extension.Page{{
			ID: "terminal", Title: "Terminal", Location: "native", ReadOnly: true,
			ReadOnlyReason: "终端页只读展示", RequiredRole: string(write.RoleMember),
			Items: []extension.PageItem{{
				ID: "sessions", Label: "Sessions", Source: extension.PageSourceComputed,
				Reference: "terminal/sessions",
			}},
		}}},
	}
	content, digest, err := extension.Pack(declaration, nil)
	if err != nil {
		t.Fatalf("pack %s declaration: %v", identifier, err)
	}
	registry := extension.Evaluate([]extension.Request{{
		Name: name, Created: created,
		Package: &extension.Package{Reference: name, Digest: digest, Content: content},
	}}).Registry
	if registry == nil {
		t.Fatalf("%s produced no registry", identifier)
	}
	return registry
}

// publishingOnRead publishes a replacement projection while one page read is
// in flight, so ownership looked up after the swap would see the replacement.
type publishingOnRead struct {
	publish func()
}

// Read implements pages.Readings.
func (r publishingOnRead) Read(context.Context, identity.Session, extension.PageItem) (pages.Reading, *controlplane.Error) {
	r.publish()
	return pages.Reading{Value: "ready", ObservedAt: time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC)}, nil
}

// TestProjectionRead__keepsTheTerminalMarkerWithTheSelectedPageAcrossPublish
// checks KOSD-C-53 on the production projection: a registry published during
// the page read cannot lend another component's same-ID page terminal-v1, and
// cannot take the marker away from the already selected kos-console page.
func TestProjectionRead__keepsTheTerminalMarkerWithTheSelectedPageAcrossPublish(t *testing.T) {
	console := projectionTerminalRegistry(t, "console", "kos-console", time.Unix(1, 0))
	other := projectionTerminalRegistry(t, "other", "other.terminal", time.Unix(2, 0))

	for _, testCase := range []struct {
		name     string
		selected *extension.Registry
		after    *extension.Registry
		marker   string
	}{
		{
			name:     "kos-console page selected before another projection is published",
			selected: console,
			after:    other,
			marker:   "terminal-v1",
		},
		{
			name:     "other component page selected before kos-console is published",
			selected: other,
			after:    console,
			marker:   "",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			projection := NewProjection()
			projection.Publish(testCase.selected)
			service := pages.New(projection, pages.Config{
				Readings: publishingOnRead{publish: func() { projection.Publish(testCase.after) }},
			})
			page, failure := service.Read(
				context.Background(), identity.Session{Username: "owner", Role: write.RoleOwner}, "terminal")
			if failure != nil {
				t.Fatalf("read terminal page: %v", failure)
			}
			if page.Presentation != testCase.marker {
				t.Fatalf("presentation = %q, want %q from the page selected before publish",
					page.Presentation, testCase.marker)
			}
		})
	}
}
