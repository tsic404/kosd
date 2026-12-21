// Package pages renders the pages active extensions declare (C-22, C-53). The
// shell exposes the page registry trimmed to the caller's role, resolves every
// declared item by its source type, marks reads beyond the one freshness bound
// C-13 fixes as stale, and carries the control-plane write entry of each
// action. A read-only page states why and exposes no modification entry.
//
// Migration: tsic404/kos-dashboard takes over the page shell in stage 2,
// including the cluster reader its page sources use (pkg/pages/cluster). kosd
// keeps the page, item and action shape an extension declares (pkg/extension,
// C-22, C-53).
package pages

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/degrade"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// Declarations reports the pages active components declare (C-22). A page
// absent from the projection is treated as absent for every caller, so a
// disabled component withdraws its pages with it (F16).
type Declarations interface {
	// Pages returns every declared page.
	Pages() []extension.Page
	// PageFor resolves one page a session role may see; false covers both an
	// unknown page and one the role may not see.
	PageFor(id string, role write.Role) (extension.Page, bool)
}

// pageContributors reports the verified component that contributed the page a
// session role resolves (KOSD-C-53). A declarations projection without this
// seam does not emit the reserved presentation marker.
type pageContributors interface {
	PageContributor(id string, role write.Role) (string, bool)
}

// Reading is one item's current value and the moment its source observed it
// (C-53). A source that reads at request time stamps the read time, which is
// what C-13's stale marker compares against StaleThreshold.
type Reading struct {
	// Value is the item's current value as its source judges it.
	Value any
	// ObservedAt is when the source observed the value; it must be set.
	ObservedAt time.Time
	// Rows are the item's per-row values when the source judges its
	// modification entry row by row (C-53). A nil slice keeps one entry for the
	// whole item and leaves the value in Value; a non-nil collection is row-wise
	// even when it is empty, so a source with no visible target still preserves
	// the row semantics the page declared.
	Rows []Row
}

// Row is one row of an item whose modification entry is judged per row
// (C-53): the value the row carries, whether this session may write it, and
// the reason a row it may not write stays read-only.
type Row struct {
	// Value is the row's value as its source judges it.
	Value any
	// Writable reports whether the session may write this row.
	Writable bool
	// Reason explains a row the session may not write.
	Reason string
}

// Readings resolves the current value of a server-source item. Local items
// never reach it: browser storage is not a control-plane projection (C-53).
// The session is the caller the page was rendered for, so a reader can judge
// the same visibility the read path does (C-59). A reader that groups the items
// of one page read calls ReadIdentity on the context it was handed; false means
// the read is over and nothing may be grouped.
type Readings interface {
	// Read returns the value of one declared item.
	Read(ctx context.Context, session identity.Session, item extension.PageItem) (Reading, *controlplane.Error)
}

// Banners reports the shell-level notice shown above every page, such as the
// global read-only banner of C-56. Nil shows no banner.
type Banners interface {
	Banner() *degrade.Notice
}

// Config carries what the page shell needs besides its declarations.
type Config struct {
	// Readings resolves server-source items. A nil value serves pages made of
	// local items only; a page declaring any server source then fails with a
	// capability missing rather than showing a made-up value.
	Readings Readings
	// Now supplies the read clock the stale marker compares against; defaults
	// to time.Now.
	Now func() time.Time
	// Banners supplies the shell-level notice; nil shows none.
	Banners Banners
	// InstanceActions reports whether this process serves the preview-confirm-v1
	// projection for one page: the six handlers and the bound row source
	// (APPSTORE-C-87).
	InstanceActions InstanceActions
	// RowProjector clears and projects the domain row value of the instance
	// rows (APPSTORE-C-87). Nil treats rows with the earlier C-53 projection.
	RowProjector RowProjector
}

// InstanceActions reports whether this process serves the v1 instance action
// projection of one page (APPSTORE-C-87). It checks registration, declaration
// and assembly, not role, row count or transient dependencies.
type InstanceActions interface {
	Ready(page extension.Page) bool
}

// RowProjection is the filtered state of one instance row after the framework
// cleared the legacy fields and applied the APPSTORE-C-87 table.
type RowProjection struct {
	Value    any
	Writable bool
	Reason   string
	Entry    *Entry
}

// RowProjector projects one domain row of an instance action item. The row it
// receives is the value the reader produced, still carrying the earlier
// projection's write links and blocked reason; the projector clears them and
// returns the row after the APPSTORE-C-87 table was applied.
type RowProjector interface {
	ProjectRow(ctx context.Context, session identity.Session, page extension.Page, item extension.PageItem, row Row, protocolReady bool, admitted []string) RowProjection
}

// Service renders the declared pages over a contribution projection.
type Service struct {
	declarations    Declarations
	readings        Readings
	banners         Banners
	now             func() time.Time
	instanceActions InstanceActions
	rowProjector    RowProjector
}

const (
	// terminalPageID and terminalPageContributor identify the one page that
	// selects the built-in terminal presentation (KOSD-C-53).
	terminalPageID          = "terminal"
	terminalPageContributor = "kos-console"
	// terminalPresentation is the only reserved presentation value this
	// version emits (KOSD-C-53).
	terminalPresentation = "terminal-v1"
)

// New builds the page shell.
func New(declarations Declarations, config Config) *Service {
	service := &Service{
		declarations:    declarations,
		readings:        config.Readings,
		banners:         config.Banners,
		now:             config.Now,
		instanceActions: config.InstanceActions,
		rowProjector:    config.RowProjector,
	}
	if service.now == nil {
		service.now = time.Now
	}
	return service
}

// Entry names the control-plane API write that carries out an action (C-22).
type Entry struct {
	// Method is the HTTP method of the write.
	Method string `json:"method"`
	// Path is the control-plane API path of the write.
	Path string `json:"path"`
	// Action names the instance action of a row entry (APPSTORE-C-84).
	Action string `json:"action,omitempty"`
	// Preflight describes the bound preflight request of a row entry.
	Preflight *Preflight `json:"preflight,omitempty"`
}

// Preflight describes one bound instance action preflight request.
type Preflight struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Body   any    `json:"body,omitempty"`
}

// Action is one executable page action as the shell offers it.
type Action struct {
	// ID is the action identity the page declared.
	ID string `json:"id"`
	// Entry is the control-plane write the browser submits.
	Entry Entry `json:"entry"`
}

// ItemSummary is one declared display item without its resolved value; the
// page list exposes the registry, the single page read resolves values.
type ItemSummary struct {
	// ID is the item identity the page declared.
	ID string `json:"id"`
	// Label is the display label.
	Label string `json:"label"`
	// Source is one of C-53's seven source types.
	Source string `json:"source"`
	// Store is the browser storage key of a local item.
	Store string `json:"store,omitempty"`
}

// Summary is one page entry as the registry lists it.
type Summary struct {
	// ID is the page identity.
	ID string `json:"id"`
	// Title is the display title.
	Title string `json:"title"`
	// Location is where the shell shows the page.
	Location string `json:"location"`
	// RequiredRole is the session role the page requires; empty admits every
	// signed-in role.
	RequiredRole string `json:"requiredRole,omitempty"`
	// ReadOnly marks a page that offers no modification entry.
	ReadOnly bool `json:"readOnly"`
	// ReadOnlyReason explains a read-only page (C-53).
	ReadOnlyReason string `json:"readOnlyReason,omitempty"`
	// Sources are the distinct source types the page's items declare.
	Sources []string `json:"sources"`
	// Items describes the declared display items.
	Items []ItemSummary `json:"items"`
	// Actions are the executable actions; a read-only page has none.
	Actions []Action `json:"actions,omitempty"`
	// Banner is the shell-level notice shown above the page (C-56).
	Banner *degrade.Notice `json:"banner,omitempty"`
}

// Item is one display item with its current value (C-53).
type Item struct {
	// ID is the item identity the page declared.
	ID string `json:"id"`
	// Label is the display label.
	Label string `json:"label"`
	// Source is one of C-53's seven source types.
	Source string `json:"source"`
	// Value is the current value of a server source; it is null for a local
	// item, which the browser resolves from Store.
	Value any `json:"value"`
	// Store is the browser storage key of a local item.
	Store string `json:"store,omitempty"`
	// ObservedAt is when the source observed a server value (C-13); a local
	// item has no control-plane observation.
	ObservedAt *time.Time `json:"observedAt,omitempty"`
	// Stale marks a server value observed beyond StaleThreshold (C-13).
	Stale bool `json:"stale"`
	// Action is the page action identity the item declares (C-22). The entry
	// names the write; the action names which one it is, so a caller can build
	// the request body instead of guessing it from a shared path.
	Action string `json:"action,omitempty"`
	// RowWise marks an item whose modification entry is judged per row: the
	// entry is then carried by each writable row and never by the item (C-53).
	RowWise bool `json:"rowWise,omitempty"`
	// Rows are the item's rows when it is row-wise.
	Rows []ItemRow `json:"rows,omitempty"`
	// Entry is the modification entry; a read-only page and an item without an
	// action have none.
	Entry *Entry `json:"entry,omitempty"`
	// Reason explains an item without a modification entry.
	Reason string `json:"reason,omitempty"`
}

// ItemRow is one row of an item whose modification entry is judged per row
// (C-53). The entry appears only on a row the session may write, so a row the
// session may not write carries its reason instead.
type ItemRow struct {
	// Value is the row's value.
	Value any `json:"value"`
	// Writable reports whether the session may write this row.
	Writable bool `json:"writable"`
	// Entry is the modification entry of a writable row.
	Entry *Entry `json:"entry,omitempty"`
	// Reason explains a row without a modification entry.
	Reason string `json:"reason,omitempty"`
}

// Page is one page with its items rendered.
type Page struct {
	// ID is the page identity.
	ID string `json:"id"`
	// Title is the display title.
	Title string `json:"title"`
	// Location is where the shell shows the page.
	Location string `json:"location"`
	// RequiredRole is the session role the page requires; empty admits every
	// signed-in role.
	RequiredRole string `json:"requiredRole,omitempty"`
	// ReadOnly marks a page that offers no modification entry.
	ReadOnly bool `json:"readOnly"`
	// ReadOnlyReason explains a read-only page (C-53).
	ReadOnlyReason string `json:"readOnlyReason,omitempty"`
	// Sources are the distinct source types the page's items declare.
	Sources []string `json:"sources"`
	// Items are the declared items with their current values.
	Items []Item `json:"items"`
	// Actions are the executable actions; a read-only page has none.
	Actions []Action `json:"actions,omitempty"`
	// Banner is the shell-level notice shown above the page (C-56).
	Banner *degrade.Notice `json:"banner,omitempty"`
	// InstanceActionProtocol is the negotiated protocol marker. It appears
	// only on the single-page response when the request negotiated exactly v1
	// and the owning contribution is ready (APPSTORE-C-87).
	InstanceActionProtocol string `json:"instanceActionProtocol,omitempty"`
	// Presentation selects the built-in terminal renderer (KOSD-C-53). It is
	// emitted only for the active terminal page contributed by kos-console.
	Presentation string `json:"presentation,omitempty"`
}

// List returns the pages a console session's role may see, ordered by
// identity. A page the role may not see is absent, exactly as if no component
// declared it (C-22, F16). A read that carries an application token uses
// ListForRead so the token receives no page actions (KOSD-C-85).
func (s *Service) List(session identity.Session) []Summary {
	return s.ListForRead(context.Background(), session)
}

// ListForRead returns the pages one read may see. An application token read
// omits page actions; a console session keeps the actions its role may submit
// (C-22, KOSD-C-53, KOSD-C-85).
func (s *Service) ListForRead(ctx context.Context, session identity.Session) []Summary {
	declared := s.declared().Pages()
	summaries := make([]Summary, 0, len(declared))
	seen := map[string]bool{}
	appToken := appTokenRead(ctx)
	negotiated := instanceActionProtocolFrom(ctx)
	for _, page := range declared {
		if !page.Allows(session.Role) || seen[page.ID] {
			continue
		}
		seen[page.ID] = true
		ready := !appToken && negotiated.Valid && isInstanceActionPage(page) && s.instanceReady(page)
		summary := summaryOf(page, session.Role, appToken, ready)
		summary.Banner = s.banner()
		summaries = append(summaries, summary)
	}
	sort.Slice(summaries, func(left, right int) bool {
		return summaries[left].ID < summaries[right].ID
	})
	return summaries
}

// Read renders one page for the session. A page the role may not see and a page
// no active component declares answer with the same failure, so an entry the
// caller cannot see is indistinguishable from one that does not exist (C-22).
func (s *Service) Read(ctx context.Context, session identity.Session, id string) (Page, *controlplane.Error) {
	declared := s.declared()
	page, found := declared.PageFor(id, session.Role)
	if !found {
		return Page{}, pageNotFound()
	}
	appToken := appTokenRead(ctx)
	negotiated := instanceActionProtocolFrom(ctx)
	ready := !appToken && negotiated.Valid && isInstanceActionPage(page) && s.instanceReady(page)
	// One read, one identity: the caller's context may be shared with another
	// read in flight, so each item read is handed the identity of this read.
	ctx, scope := startReadIdentity(ctx)
	defer scope.end()
	rendered := Page{
		ID:             page.ID,
		Title:          page.Title,
		Location:       page.Location,
		RequiredRole:   page.RequiredRole,
		ReadOnly:       page.ReadOnly,
		ReadOnlyReason: page.ReadOnlyReason,
		Banner:         s.banner(),
	}
	if ready {
		rendered.InstanceActionProtocol = extension.InstanceActionProtocolVersion
	}
	entries := map[string]Entry{}
	declaredActions := map[string]extension.Action{}
	for _, action := range page.Actions {
		declaredActions[action.ID] = action
	}
	admitted := make([]string, 0, len(page.Actions))
	if !page.ReadOnly && !appToken {
		rendered.Actions = actionsOf(page.Actions, session.Role, pageClosesInstanceActions(page, ready))
		for _, action := range rendered.Actions {
			entries[action.ID] = action.Entry
			admitted = append(admitted, action.ID)
		}
	}
	// The domain projection filters the target write links it puts into a row
	// value by the actions this read offers the session (KOSD-C-53).
	ctx = withAdmittedActions(ctx, admitted)
	// A read-only page keeps its own reason on every projected row, but only
	// where the API 1.2 projection applies: a 1.1 page keeps the row's own
	// reason, which is what C-53's earlier contract served (KOSD-C-18).
	pageRowReason := ""
	if page.Projection12 {
		pageRowReason = page.ReadOnlyReason
	}
	now := s.now()
	sources := map[string]bool{}
	for _, item := range page.Items {
		if !sources[item.Source] {
			sources[item.Source] = true
			rendered.Sources = append(rendered.Sources, item.Source)
		}
		instanceItem := isInstanceActionPage(page) && isInstanceAction(item.Action)
		renderedItem := Item{ID: item.ID, Label: item.Label, Source: item.Source, Action: item.Action, Reason: item.Reason}
		if instanceItem && !ready {
			renderedItem.Action = ""
		}
		if !page.ReadOnly {
			switch {
			case item.Action != "" && item.Reason != "":
				return Page{}, pageItemContradiction(item.ID)
			case item.Action == "" && strings.TrimSpace(item.Reason) == "":
				return Page{}, pageItemWithoutEntry(item.ID)
			}
		}
		entry, hasEntry := entries[item.Action]
		// KOSD-C-53: an action the role may not submit drops the item's
		// reference and entry with the action. A non-row-wise item states the
		// missing entry; a row-wise item states it on every row and keeps the
		// no-writable-row reason at the item level.
		declaredAction, declared := declaredActions[item.Action]
		roleRefused := page.Projection12 && !appToken && item.Action != "" && declared && !declaredAction.Allows(session.Role)
		if roleRefused {
			renderedItem.Action = ""
		}
		if appToken {
			hasEntry = false
		}
		if item.Source == extension.PageSourceLocal {
			renderedItem.Store = item.Store
			if hasEntry {
				renderedItem.Entry = &entry
			}
			switch {
			case roleRefused:
				renderedItem.Reason = missingRowEntryReason
			case appToken && renderedItem.Action != "" && strings.TrimSpace(renderedItem.Reason) == "":
				renderedItem.Reason = appTokenReadOnlyReason
			}
			rendered.Items = append(rendered.Items, renderedItem)
			continue
		}
		if s.readings == nil {
			return Page{}, sourceUnavailable(item.Source)
		}
		reading, failure := s.readings.Read(ctx, session, item)
		if failure != nil {
			return Page{}, failure
		}
		if reading.ObservedAt.IsZero() {
			return Page{}, sourceWithoutObservation(item.Source)
		}
		observedAt := reading.ObservedAt.UTC()
		value := reading.Value
		if appToken {
			value = appTokenValue(value)
		}
		renderedItem.Value = value
		renderedItem.ObservedAt = &observedAt
		renderedItem.Stale = now.Sub(reading.ObservedAt) > controlplane.StaleThreshold
		// The item's modification entry is judged row by row: an entry appears
		// only on the rows this session may write, and an item with no writable
		// row is presented read-only with a reason, without making the rest of
		// the page read-only (C-53). A zero-length row collection keeps the row
		// semantics, so a source with no visible target still says the item is
		// judged per row; the earlier projection read a missing entry into the
		// item instead. An application token receives every row read-only with
		// the fixed reason (KOSD-C-85).
		rowWise := reading.Rows != nil && (len(reading.Rows) > 0 || page.Projection12)
		if !rowWise {
			if hasEntry {
				renderedItem.Entry = &entry
			}
			switch {
			case roleRefused:
				renderedItem.Reason = missingRowEntryReason
			case appToken && renderedItem.Action != "" && strings.TrimSpace(renderedItem.Reason) == "":
				renderedItem.Reason = appTokenReadOnlyReason
			}
			rendered.Items = append(rendered.Items, renderedItem)
			continue
		}
		renderedItem.RowWise = true
		renderedItem.Action = ""
		renderedItem.Entry = nil
		if instanceItem {
			renderedItem.Rows = s.instanceRows(ctx, session, page, item, reading.Rows, ready, roleRefused, pageRowReason, item.Reason, appToken, admitted)
		} else {
			renderedItem.Rows = rowsOf(reading.Rows, entry, hasEntry, roleRefused, pageRowReason, item.Reason, appToken)
		}
		if appToken {
			if strings.TrimSpace(renderedItem.Reason) == "" {
				renderedItem.Reason = appTokenReadOnlyReason
			}
		} else if instanceItem && !ready && strings.TrimSpace(renderedItem.Reason) == "" {
			renderedItem.Reason = unsupportedInstanceActionReason
		} else if !anyWritableRow(renderedItem.Rows) && strings.TrimSpace(renderedItem.Reason) == "" {
			renderedItem.Reason = readOnlyRowsReason
		}
		rendered.Items = append(rendered.Items, renderedItem)
	}
	if page.ID == terminalPageID {
		if owners, ok := declared.(pageContributors); ok {
			if contributor, found := owners.PageContributor(page.ID, session.Role); found && contributor == terminalPageContributor {
				rendered.Presentation = terminalPresentation
			}
		}
	}
	return rendered, nil
}

// banner reads the current shell notice. The value is copied so a caller
// cannot change the shared state (C-56).
func (s *Service) banner() *degrade.Notice {
	if s.banners == nil {
		return nil
	}
	notice := s.banners.Banner()
	if notice == nil {
		return nil
	}
	copied := *notice
	return &copied
}

// declared reads the current projection; a shell without declarations serves no
// page.
func (s *Service) declared() Declarations {
	if s.declarations == nil {
		return emptyDeclarations{}
	}
	return s.declarations
}

// declaredPage resolves one page without a session role, which is what the
// write refusal before session determination needs for its read-only reason
// (KOSD-C-89).
func (s *Service) declaredPage(id string) (extension.Page, bool) {
	for _, page := range s.declared().Pages() {
		if page.ID == id {
			return page, true
		}
	}
	return extension.Page{}, false
}

// emptyDeclarations is the projection of a shell with no active component.
type emptyDeclarations struct{}

// Pages implements Declarations.
func (emptyDeclarations) Pages() []extension.Page { return nil }

// PageFor implements Declarations.
func (emptyDeclarations) PageFor(string, write.Role) (extension.Page, bool) {
	return extension.Page{}, false
}

// summaryOf describes one declared page without resolving item values. The
// instance actions appear only when the negotiated contribution is ready
// (APPSTORE-C-87).
func summaryOf(page extension.Page, role write.Role, appToken bool, instanceReady bool) Summary {
	summary := Summary{
		ID:             page.ID,
		Title:          page.Title,
		Location:       page.Location,
		RequiredRole:   page.RequiredRole,
		ReadOnly:       page.ReadOnly,
		ReadOnlyReason: page.ReadOnlyReason,
		Items:          make([]ItemSummary, 0, len(page.Items)),
	}
	seen := map[string]bool{}
	for _, item := range page.Items {
		if !seen[item.Source] {
			seen[item.Source] = true
			summary.Sources = append(summary.Sources, item.Source)
		}
		summary.Items = append(summary.Items, ItemSummary{
			ID: item.ID, Label: item.Label, Source: item.Source, Store: item.Store,
		})
	}
	if !page.ReadOnly && !appToken {
		summary.Actions = actionsOf(page.Actions, role, pageClosesInstanceActions(page, instanceReady))
	}
	return summary
}

// actionsOf renders the control-plane write entry of every action the session
// role may submit (C-22, C-59). An action narrowed to one role does not appear
// for the others, so an entry a role cannot use is indistinguishable from one
// that does not exist. On a page with the instance action surface (the
// protocol declaration or the three legacy instance actions), the three
// instance actions are omitted while the negotiated contribution is not ready
// (APPSTORE-C-87); another page's actions keep their ids (KOSD-C-18).
func actionsOf(declared []extension.Action, role write.Role, omitInstanceActions bool) []Action {
	actions := make([]Action, 0, len(declared))
	for _, action := range declared {
		if !action.Allows(role) {
			continue
		}
		if omitInstanceActions && isInstanceAction(action.ID) {
			continue
		}
		actions = append(actions, Action{
			ID:    action.ID,
			Entry: Entry{Method: action.Method, Path: action.Path},
		})
	}
	return actions
}

// pageNotFound is the one answer for an unknown page and for a page the session
// role may not see (C-22).
func pageNotFound() *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeNotFound,
		Message:     "页面不存在，或提供它的组件未生效",
		Stage:       controlplane.StageRead,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// sourceUnavailable marks a page whose declared source this shell cannot read.
func sourceUnavailable(source string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeCapabilityMissing,
		Message:     "页面来源 " + source + " 尚未接入控制面",
		Stage:       controlplane.StageCapability,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// sourceWithoutObservation marks a reader that returned a value with no
// observation time, which C-13 requires of every projection.
func sourceWithoutObservation(source string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInternal,
		Message:     "页面来源 " + source + " 没有给出观测时间",
		Stage:       controlplane.StageRead,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// pageItemWithoutEntry marks a writable page item that names neither a
// modification entry nor a reason, which C-53 does not allow.
func pageItemWithoutEntry(id string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInternal,
		Message:     "页面条目 " + id + " 既没有修改入口也没有原因",
		Stage:       controlplane.StageRead,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// pageItemContradiction marks an item that declares a modification entry and a
// reason at once, which C-53 does not allow.
func pageItemContradiction(id string) *controlplane.Error {
	return &controlplane.Error{
		Code:        controlplane.CodeInternal,
		Message:     "页面条目 " + id + " 同时声明修改入口与不可改原因",
		Stage:       controlplane.StageRead,
		SideEffects: controlplane.SideEffectsNone,
	}
}

// readOnlyRowsReason explains an item whose rows this session may not write
// (C-53).
const readOnlyRowsReason = "该会话没有可写的行"

// missingRowEntryReason explains a writable row whose action offers no entry to
// this role: the row is presented read-only instead of with an entry the role
// cannot use (C-53, C-59).
const missingRowEntryReason = "该动作对当前角色没有修改入口"

// rowsOf renders the rows of a row-judged item: the modification entry appears
// only on a row the session may write, and every other row carries a reason
// (C-53). A role the action does not admit overrides the target's own write
// state, a read-only page keeps its reason on every row, and an application
// token receives every row read-only with the window reason (KOSD-C-85).
func rowsOf(rows []Row, entry Entry, hasEntry, roleRefused bool, pageReason, itemReason string, appToken bool) []ItemRow {
	rendered := make([]ItemRow, 0, len(rows))
	for _, row := range rows {
		if appToken {
			rendered = append(rendered, ItemRow{
				Value:    appTokenValue(row.Value),
				Writable: false,
				Reason:   appTokenReadOnlyReason,
			})
			continue
		}
		item := ItemRow{Value: row.Value, Writable: row.Writable}
		switch {
		case roleRefused:
			// The role is not admitted to the action, which wins over the
			// target's write judgement (KOSD-C-53, KOSD-C-59).
			item.Writable = false
			item.Reason = missingRowEntryReason
		case pageReason != "":
			item.Writable = false
			item.Reason = pageReason
		case !row.Writable:
			item.Writable = false
			item.Reason = firstText(row.Reason, itemReason, readOnlyRowsReason)
		case !hasEntry:
			// The page offers no entry for this action to this role, so a row
			// it would not be able to write is read-only too.
			item.Writable = false
			item.Reason = firstText(row.Reason, missingRowEntryReason)
		default:
			copied := entry
			item.Entry = &copied
		}
		rendered = append(rendered, item)
	}
	return rendered
}

// anyWritableRow reports whether at least one row of an item offers a
// modification entry (C-53).
func anyWritableRow(rows []ItemRow) bool {
	for _, row := range rows {
		if row.Entry != nil {
			return true
		}
	}
	return false
}

// firstText returns the first non-empty value.
func firstText(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
