package pages

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
)

// unsupportedInstanceActionReason explains every read-only instance row when
// the negotiated contribution does not serve preview-confirm-v1
// (APPSTORE-C-87). An existing read-only reason wins over it.
const unsupportedInstanceActionReason = "当前部署不支持实例操作"

// instanceActionProtocolKey carries the negotiation result of one page read.
type instanceActionProtocolKey struct{}

// WithInstanceActionProtocol attaches the request's negotiation header result
// to the context one page read runs with.
func WithInstanceActionProtocol(ctx context.Context, negotiated controlplane.InstanceActionProtocol) context.Context {
	return context.WithValue(ctx, instanceActionProtocolKey{}, negotiated)
}

// instanceActionProtocolFrom returns the negotiation result of the call. A
// missing value is the missing header: neither present nor valid.
func instanceActionProtocolFrom(ctx context.Context) controlplane.InstanceActionProtocol {
	if ctx == nil {
		return controlplane.InstanceActionProtocol{}
	}
	negotiated, _ := ctx.Value(instanceActionProtocolKey{}).(controlplane.InstanceActionProtocol)
	return negotiated
}

// instanceReady reports whether this process serves the v1 projection for the
// page. It checks registration, declaration and assembly, never role or row
// count (APPSTORE-C-87).
func (s *Service) instanceReady(page extension.Page) bool {
	return s.instanceActions != nil && s.rowProjector != nil && s.instanceActions.Ready(page)
}

// isInstanceAction reports whether an action identity is one of the three
// per-instance actions C-84 puts behind preview-confirm-v1. `install` is not.
func isInstanceAction(id string) bool {
	switch id {
	case extension.InstanceActionUpgrade, extension.InstanceActionRollback, extension.InstanceActionUninstall:
		return true
	default:
		return false
	}
}

// isInstanceActionPage reports whether the page is the app-center contribution's
// instance action surface KOSD-C-18 and APPSTORE-C-87 put behind
// preview-confirm-v1: the page belongs to that contribution and either declares
// the protocol or carries the three legacy instance actions. Another page may
// reuse an action id such as `upgrade` for its own write and is not an instance
// action page (UPDATER-C-6).
func isInstanceActionPage(page extension.Page) bool {
	if page.Contributor != extension.InstanceActionContributor {
		return false
	}
	if page.InstanceActionProtocol != nil {
		return true
	}
	declared := map[string]bool{}
	for _, action := range page.Actions {
		declared[action.ID] = true
	}
	for _, id := range []string{extension.InstanceActionUpgrade, extension.InstanceActionRollback, extension.InstanceActionUninstall} {
		if !declared[id] {
			return false
		}
	}
	return true
}

// pageClosesInstanceActions reports whether the page's instance write surface
// closes on this read (APPSTORE-C-87).
func pageClosesInstanceActions(page extension.Page, instanceReady bool) bool {
	return isInstanceActionPage(page) && !instanceReady
}

// instanceRows projects the rows of an instance action item. Read-only and
// application-token reads never carry a write entry; a negotiated, ready
// contribution delegates the per-row decision to the row projector
// (APPSTORE-C-87).
func (s *Service) instanceRows(ctx context.Context, session identity.Session, page extension.Page, item extension.PageItem, rows []Row, ready, roleRefused bool, pageReason, itemReason string, appToken bool, admitted []string) []ItemRow {
	rendered := make([]ItemRow, 0, len(rows))
	for _, row := range rows {
		if appToken {
			rendered = append(rendered, ItemRow{
				Value:    stripInstanceBlock(appTokenValue(row.Value)),
				Writable: false,
				Reason:   appTokenReadOnlyReason,
			})
			continue
		}
		if roleRefused {
			rendered = append(rendered, ItemRow{
				Value:    stripLegacyInstanceRow(row.Value),
				Writable: false,
				Reason:   missingRowEntryReason,
			})
			continue
		}
		if pageReason != "" {
			rendered = append(rendered, ItemRow{
				Value:    stripLegacyInstanceRow(row.Value),
				Writable: false,
				Reason:   pageReason,
			})
			continue
		}
		if !ready || s.rowProjector == nil {
			rendered = append(rendered, ItemRow{
				Value:    stripLegacyInstanceRow(row.Value),
				Writable: false,
				Reason:   firstText(row.Reason, itemReason, unsupportedInstanceActionReason),
			})
			continue
		}
		projection := s.rowProjector.ProjectRow(ctx, session, page, item, row, ready, admitted)
		rendered = append(rendered, ItemRow{
			Value:    projection.Value,
			Writable: projection.Writable,
			Entry:    projection.Entry,
			Reason:   projection.Reason,
		})
	}
	return rendered
}

// stripInstanceBlock removes the business-block key from one row value without
// touching the links an application token may read. The write links are already
// filtered by appTokenValue, and a console row without a ready contribution
// clears the whole link group instead.
func stripInstanceBlock(value any) any {
	if value == nil {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return value
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return value
	}
	return stripBlockKeys(decoded)
}

func stripBlockKeys(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		cleaned := make(map[string]any, len(typed))
		for key, entry := range typed {
			if key == "blockedReason" {
				continue
			}
			cleaned[key] = stripBlockKeys(entry)
		}
		return cleaned
	case []any:
		cleaned := make([]any, len(typed))
		for index, entry := range typed {
			cleaned[index] = stripBlockKeys(entry)
		}
		return cleaned
	default:
		return value
	}
}

// stripLegacyInstanceRow removes the earlier projection's write links and
// business-block key before APPSTORE-C-87 decides what the row carries. The
// value is normalized through the JSON boundary so typed reader values and
// test maps project the same way.
func stripLegacyInstanceRow(value any) any {
	if value == nil {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return value
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return value
	}
	return stripLegacyKeys(decoded)
}

func stripLegacyKeys(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		cleaned := make(map[string]any, len(typed))
		for key, entry := range typed {
			if key == "entry" || key == "links" || key == "blockedReason" {
				continue
			}
			cleaned[key] = stripLegacyKeys(entry)
		}
		return cleaned
	case []any:
		cleaned := make([]any, len(typed))
		for index, entry := range typed {
			cleaned[index] = stripLegacyKeys(entry)
		}
		return cleaned
	default:
		return value
	}
}
