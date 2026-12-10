package settings

import (
	"context"
	"strings"
	"testing"

	"github.com/tsic404/kosd/pkg/controlplane"
	"github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/identity"
	"github.com/tsic404/kosd/pkg/write"
)

// writableSetting is one cluster item only the user writes.
func writableSetting() extension.Setting {
	return extension.Setting{ID: "cluster-drain-timeout", Scope: extension.SettingScopeCluster, Writer: extension.SettingWriterUser, Editable: true}
}

// TestSet__StoresANodeValueUnderTheNamedNode covers KOSD-TC-7 / KOSD-AC-3: a
// node-scoped write is stored for the node the caller names, and the item reads
// it back.
func TestSet__StoresANodeValueUnderTheNamedNode(t *testing.T) {
	values := &memoryValues{stored: map[string]string{}}
	service := New(declarations{nodeSetting()}, values, Config{})

	item, failure := service.Set(context.Background(), session, nodeSetting().ID, "node-a", "8080")
	if failure != nil {
		t.Fatalf("write the node value: %v", failure)
	}
	if item.Value != "8080" || item.Entry == nil {
		t.Fatalf("written item = %+v, want the stored value and its entry", item)
	}
	if stored := values.stored[extension.SettingScopeNode+"\x00node-a\x00"+nodeSetting().ID]; stored != "8080" {
		t.Fatalf("stored value = %q, want it under node-a", stored)
	}
}

// TestSet__RejectsAValueOverTheStoredBound covers KOSD-TC-7 / KOSD-AC-3: one
// request cannot fill the control-plane database, and a refused value is not
// stored.
func TestSet__RejectsAValueOverTheStoredBound(t *testing.T) {
	values := &memoryValues{stored: map[string]string{}}
	service := New(declarations{writableSetting()}, values, Config{})

	value := strings.Repeat("x", maxValueLength+1)
	_, failure := service.Set(context.Background(), session, writableSetting().ID, "", value)
	if failure == nil || failure.Code != controlplane.CodeInvalidField || !failure.RequiresUserAction {
		t.Fatalf("write = %v, want a correctable invalid field", failure)
	}
	if len(values.stored) != 0 {
		t.Fatalf("stored = %v, want the refused value left unstored", values.stored)
	}
}

// TestSet__RefusesAGuestWrite covers KOSD-TC-7 / KOSD-AC-3 with C-59: a Guest is
// read-only, so a user-writer item is refused and nothing is stored.
func TestSet__RefusesAGuestWrite(t *testing.T) {
	values := &memoryValues{stored: map[string]string{}}
	service := New(declarations{writableSetting()}, values, Config{})
	guest := identity.Session{Username: "guest", Role: write.RoleGuest}

	_, failure := service.Set(context.Background(), guest, writableSetting().ID, "", "42")
	if failure == nil || failure.Code != controlplane.CodePermissionDenied || !failure.RequiresUserAction {
		t.Fatalf("guest write = %v, want the permission refusal", failure)
	}
	if len(values.stored) != 0 {
		t.Fatalf("stored = %v, want the refused guest write left unstored", values.stored)
	}
}

// TestSet__RefusesATerminalIdleValueTheContractDoesNotAccept covers KOSD-TC-7
// with KOSD-C-94: the terminal idle bound takes an integer inside its accepted
// range from the global Owner only.
func TestSet__RefusesATerminalIdleValueTheContractDoesNotAccept(t *testing.T) {
	declared := extension.Setting{
		ID: controlplane.TerminalIdleSettingID, Scope: extension.SettingScopeCluster,
		Writer: extension.SettingWriterUser, Editable: true,
	}
	values := &memoryValues{stored: map[string]string{}}
	service := New(declarations{declared}, values, Config{})

	if _, failure := service.Set(context.Background(), session, declared.ID, "", "0"); failure == nil ||
		failure.Code != controlplane.CodeInvalidField || !strings.Contains(failure.Message, "1 至 60") {
		t.Fatalf("write 0 = %v, want the accepted range named", failure)
	}
	if _, failure := service.Set(context.Background(), session, declared.ID, "", "30"); failure != nil {
		t.Fatalf("write 30: %v", failure)
	}
	if stored := values.stored[extension.SettingScopeCluster+"\x00\x00"+declared.ID]; stored != "30" {
		t.Fatalf("stored = %q, want the accepted 30", stored)
	}
}

// TestItems__RefusesAnUnknownScopeAsInternalMisuse covers KOSD-TC-7 / KOSD-AC-3:
// an item whose scope no reader can resolve is reported instead of being
// projected against a guessed target.
func TestItems__RefusesAnUnknownScopeAsInternalMisuse(t *testing.T) {
	service := New(declarations{{ID: "future", Scope: "future", Writer: extension.SettingWriterUser}}, &memoryValues{stored: map[string]string{}}, Config{})

	if _, failure := service.Items(context.Background(), session, ""); failure == nil || failure.Code != controlplane.CodeInternal {
		t.Fatalf("items = %v, want the internal misuse refusal", failure)
	}
}

// TestSetAs__NamesTheUnknownDeclaredWriterInARefusal covers KOSD-TC-7 / KOSD-AC-3:
// a refusal names the writer the declaration assigns, even when that writer kind
// is one the service does not know.
func TestSetAs__NamesTheUnknownDeclaredWriterInARefusal(t *testing.T) {
	service := New(declarations{{ID: "device", Scope: extension.SettingScopeCluster, Writer: "device-plugin"}},
		&memoryValues{stored: map[string]string{}}, Config{})

	_, failure := service.Set(context.Background(), session, "device", "", "1")
	if failure == nil || failure.Code != controlplane.CodeInvalidField || !strings.Contains(failure.Message, "device-plugin") {
		t.Fatalf("write = %v, want the refusal naming the declared writer", failure)
	}
}
