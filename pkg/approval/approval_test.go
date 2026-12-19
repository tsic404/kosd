package approval

import (
	"encoding/json"
	"strings"
	"testing"
)

func validEntry(component string) Entry {
	return Entry{
		Component:     component,
		PackageDigest: "sha256:" + strings.Repeat("a", 64),
		Controller:    "widgets",
		Group:         "widgets.example.test",
		Resource:      "gadgets",
		Namespace:     "team-a",
	}
}

func encodeEntries(t *testing.T, entries []Entry) []byte {
	t.Helper()
	data, err := json.Marshal(entries)
	if err != nil {
		t.Fatalf("marshal entries: %v", err)
	}
	return data
}

func TestParseFile__canonicalizes_valid_entries_and_accepts_empty_array(t *testing.T) {
	entries, err := ParseFile([]byte(`[]`))
	if err != nil {
		t.Fatalf("empty list: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("empty list returned %d entries", len(entries))
	}
	first := validEntry("zeta")
	second := validEntry("alpha")
	got, err := ParseFile(encodeEntries(t, []Entry{first, second}))
	if err != nil {
		t.Fatalf("valid list: %v", err)
	}
	if len(got) != 2 || got[0].Component != "alpha" || got[1].Component != "zeta" {
		t.Fatalf("canonical order = %+v, want alpha before zeta", got)
	}
}

func TestParseFile__rejects_invalid_input_with_shared_code(t *testing.T) {
	base := validEntry("demo")
	mutate := func(change func(*Entry)) []byte {
		entry := base
		change(&entry)
		return encodeEntries(t, []Entry{entry})
	}
	cases := map[string][]byte{
		"null":            []byte(`null`),
		"object":          []byte(`{}`),
		"trailing":        []byte(`[] []`),
		"unknown_field":   []byte(`[{"component":"demo","packageDigest":"sha256:` + strings.Repeat("a", 64) + `","controller":"widgets","group":"widgets.example.test","resource":"gadgets","namespace":"team-a","extra":"x"}]`),
		"missing_field":   []byte(`[{"component":"demo"}]`),
		"duplicate_key":   []byte(`[{"component":"demo","component":"other","packageDigest":"sha256:` + strings.Repeat("a", 64) + `","controller":"widgets","group":"widgets.example.test","resource":"gadgets","namespace":"team-a"}]`),
		"duplicate_entry": encodeEntries(t, []Entry{base, base}),
		"numeric_field":   []byte(`[{"component":7,"packageDigest":"sha256:` + strings.Repeat("a", 64) + `","controller":"widgets","group":"widgets.example.test","resource":"gadgets","namespace":"team-a"}]`),
		"empty_component": mutate(func(e *Entry) { e.Component = "" }),
		"bad_digest":      mutate(func(e *Entry) { e.PackageDigest = "sha256:" + strings.Repeat("A", 64) }),
		"wildcard":        mutate(func(e *Entry) { e.Controller = "wid*" }),
		"subresource":     mutate(func(e *Entry) { e.Resource = "gadgets/status" }),
		"bad_namespace":   mutate(func(e *Entry) { e.Namespace = "Team_A" }),
		"bad_group":       mutate(func(e *Entry) { e.Group = "-bad" }),
		"invalid_utf8":    []byte{0xff},
		"oversize":        []byte(strings.Repeat(" ", MaxJSONBytes+1)),
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseFile(input)
			if err == nil || !strings.Contains(err.Error(), CodeInvalid) {
				t.Fatalf("error = %v, want %s", err, CodeInvalid)
			}
		})
	}
}

func TestParseStartup__validates_revision_object_and_canonical_entries(t *testing.T) {
	first := validEntry("zeta")
	second := validEntry("alpha")
	raw := `{"revision":"1","entries":` + string(encodeEntries(t, []Entry{first, second})) + `}`
	input, err := ParseStartup(raw)
	if err != nil {
		t.Fatalf("valid argument: %v", err)
	}
	if input.Revision != "1" || len(input.Entries) != 2 || input.Entries[0].Component != "alpha" {
		t.Fatalf("parsed input = %+v", input)
	}
	canonical, err := CanonicalInput(*input)
	if err != nil {
		t.Fatalf("canonical: %v", err)
	}
	if strings.ContainsAny(canonical, " \n") || !strings.Contains(canonical, `"component":"alpha"`) ||
		strings.Index(canonical, `"component":"alpha"`) > strings.Index(canonical, `"component":"zeta"`) {
		t.Fatalf("canonical = %q", canonical)
	}
	if _, err := ParseStartup(`{"revision":"9223372036854775807","entries":[]}`); err != nil {
		t.Fatalf("maximum revision: %v", err)
	}
	invalid := map[string]string{
		"zero":              `{"revision":"0","entries":[]}`,
		"leading_zero":      `{"revision":"01","entries":[]}`,
		"negative":          `{"revision":"-1","entries":[]}`,
		"overflow":          `{"revision":"9223372036854775808","entries":[]}`,
		"number_revision":   `{"revision":1,"entries":[]}`,
		"missing_entries":   `{"revision":"1"}`,
		"unknown_field":     `{"revision":"1","entries":[],"extra":true}`,
		"duplicate_key":     `{"revision":"1","revision":"2","entries":[]}`,
		"trailing":          `{"revision":"1","entries":[]} trailing`,
		"oversize_argument": `{"revision":"1","entries":[]}` + strings.Repeat(" ", MaxJSONBytes),
	}
	for name, raw := range invalid {
		t.Run(name, func(t *testing.T) {
			_, err := ParseStartup(raw)
			if err == nil || !strings.Contains(err.Error(), CodeInvalid) {
				t.Fatalf("error = %v, want %s", err, CodeInvalid)
			}
		})
	}
}

func TestValidateNamespaceScope__refuses_namespace_outside_installation(t *testing.T) {
	if err := ValidateNamespaceScope([]Entry{validEntry("demo")}, "kos-system", []string{"team-a"}); err != nil {
		t.Fatalf("in-scope namespace: %v", err)
	}
	outside := validEntry("demo")
	outside.Namespace = "team-b"
	err := ValidateNamespaceScope([]Entry{outside}, "kos-system", []string{"team-a"})
	if err == nil || !strings.Contains(err.Error(), CodeNamespaceDenied) {
		t.Fatalf("error = %v, want %s", err, CodeNamespaceDenied)
	}
}

func TestLedger__round_trip_and_detects_incomplete_or_noncanonical_state(t *testing.T) {
	initial, err := LedgerData(*InitialLedger())
	if err != nil {
		t.Fatalf("initial ledger data: %v", err)
	}
	parsed, present, err := ParseLedger(initial)
	if err != nil || !present || parsed.LastAcceptedRevision != "0" {
		t.Fatalf("parse initial = %+v/%v/%v", parsed, present, err)
	}
	entry := validEntry("demo")
	ledger := Ledger{
		LastAcceptedRevision: "1",
		Entries:              []Entry{entry},
		States:               map[string]string{entry.CanonicalKey(): StateActive},
		Bindings: []Binding{{
			Entry: entry, Revision: "1", ComponentUID: "uid-demo",
			PackageDigest: entry.PackageDigest, Controller: entry.Controller,
			ServiceAccount: "demo-controller", Namespace: entry.Namespace, Enabled: true,
		}},
	}
	data, err := LedgerData(ledger)
	if err != nil {
		t.Fatalf("ledger data: %v", err)
	}
	parsed, present, err = ParseLedger(data)
	if err != nil || !present || len(parsed.Entries) != 1 || parsed.States[entry.CanonicalKey()] != StateActive {
		t.Fatalf("parse ledger = %+v/%v/%v", parsed, present, err)
	}
	if _, present, _ := ParseLedger(map[string]string{"controllers": "[]"}); present {
		t.Fatal("a legacy registration without approval keys must be absent, not present")
	}
	corrupt := map[string]map[string]string{
		"missing_entries": {RevisionKey: "1"},
		"bad_revision":    {RevisionKey: "01", EntriesKey: "[]", StatesKey: "{}", BindingsKey: "[]"},
		"zero_nonempty":   {RevisionKey: "0", EntriesKey: "[" + entry.CanonicalKey() + "]", StatesKey: "{}", BindingsKey: "[]"},
		"missing_state":   {RevisionKey: "1", EntriesKey: "[" + entry.CanonicalKey() + "]", StatesKey: "{}", BindingsKey: "[]"},
		"bad_state":       {RevisionKey: "1", EntriesKey: "[" + entry.CanonicalKey() + "]", StatesKey: `{"` + strings.ReplaceAll(entry.CanonicalKey(), `"`, `\"`) + `":"gone"}`, BindingsKey: "[]"},
		"noncanonical":    {RevisionKey: "1", EntriesKey: "[" + entry.CanonicalKey() + " ]", StatesKey: "{}", BindingsKey: "[]"},
	}
	for name, values := range corrupt {
		t.Run(name, func(t *testing.T) {
			if _, present, err := ParseLedger(values); err == nil || !present {
				t.Fatalf("present/error = %v/%v, want present corruption", present, err)
			}
		})
	}
}

func TestDiagnostics__sort_by_total_order_and_encode_empty_as_array(t *testing.T) {
	if got := DiagnosticsJSON(nil); got != "[]" {
		t.Fatalf("empty diagnostics = %q, want []", got)
	}
	diagnostics := []Diagnostic{
		{Revision: "2", Code: CodeMissing, Component: "beta", Verb: "delete"},
		{Revision: "2", Code: CodeMissing, Component: "alpha", Verb: "delete"},
		{Revision: "1", Code: CodeUnverified, Component: "zeta", Verb: "delete"},
	}
	SortDiagnostics(diagnostics)
	if diagnostics[0].Revision != "1" || diagnostics[1].Component != "alpha" || diagnostics[2].Component != "beta" {
		t.Fatalf("sorted diagnostics = %+v", diagnostics)
	}
}

func TestNextRevision__advances_but_refuses_overflow(t *testing.T) {
	next, err := NextRevision("1")
	if err != nil || next != "2" {
		t.Fatalf("next = %q/%v, want 2", next, err)
	}
	if _, err := NextRevision("9223372036854775807"); err == nil {
		t.Fatal("overflow must be refused")
	}
}

func TestCanonicalInput__refuses_invalid_revision_entries_and_duplicates(t *testing.T) {
	entry := Entry{
		Component: "demo", PackageDigest: "sha256:" + strings.Repeat("a", 64),
		Controller: "widget", Group: "widgets.example.test", Resource: "widgets", Namespace: "team-a",
	}
	valid := Input{Revision: "1", Entries: []Entry{entry}}
	if _, err := CanonicalInput(valid); err != nil {
		t.Fatalf("valid input refused: %v", err)
	}
	badRevision := valid
	badRevision.Revision = "0"
	if _, err := CanonicalInput(badRevision); err == nil {
		t.Fatal("revision 0 must be refused")
	}
	badRevision.Revision = "01"
	if _, err := CanonicalInput(badRevision); err == nil {
		t.Fatal("leading zero revision must be refused")
	}
	duplicate := Input{Revision: "1", Entries: []Entry{entry, entry}}
	if _, err := CanonicalInput(duplicate); err == nil {
		t.Fatal("duplicate entries must be refused")
	}
	invalidEntry := entry
	invalidEntry.PackageDigest = "sha256:not-a-digest"
	if _, err := CanonicalInput(Input{Revision: "1", Entries: []Entry{invalidEntry}}); err == nil {
		t.Fatal("invalid entry fields must be refused")
	}
}
