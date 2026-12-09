package identity

import (
	"context"
	"errors"
	"testing"
)

// TestChangePasswordDuringOutage__refuses_as_unavailable covers C-61's write
// split on the account path (KOSD-TC-118 / KOSD-AC-58): a password change that cannot be written is
// refused instead of reported as done.
func TestChangePasswordDuringOutage__refuses_as_unavailable(t *testing.T) {
	ctx := context.Background()
	service, _, store := newTestServiceWithStore(t, &fakeOwned{})
	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	login, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("stop the database: %v", err)
	}
	if err := service.ChangePassword(ctx, login.Token, bootstrap.OneTimePassword, "owner-password"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("a password change with the database down = %v, want unavailability", err)
	}
}

// TestCreateAccount__holds_an_installer_supplied_one_time_password covers C-54's install
// form and KOSD-TC-118 / KOSD-AC-58's one-time password rule:
// form: a supplied password is never echoed back and still forces a change on
// first login, while one outside the bound is refused.
func TestCreateAccount__holds_an_installer_supplied_one_time_password(t *testing.T) {
	service, _ := newTestService(t, &fakeOwned{})
	ctx := context.Background()
	ownerName, ownerPassword := bootstrapOwner(t, service)
	ownerLogin, err := service.Login(ctx, ownerName, ownerPassword)
	if err != nil {
		t.Fatalf("login owner: %v", err)
	}

	created, err := service.CreateAccount(ctx, ownerLogin.Session, NewAccount{
		Username: "carol", Role: "Member", OneTimePassword: "carol-password",
	})
	if err != nil {
		t.Fatalf("create with a supplied password: %v", err)
	}
	if created.OneTimePassword != "" {
		t.Fatalf("the answer echoed the supplied password %q", created.OneTimePassword)
	}
	login, err := service.Login(ctx, "carol", "carol-password")
	if err != nil {
		t.Fatalf("login with the supplied password: %v", err)
	}
	if !login.Session.MustChangePassword {
		t.Fatal("a supplied one-time password did not force a change")
	}
	var validation *ValidationError
	if _, err := service.CreateAccount(ctx, ownerLogin.Session, NewAccount{
		Username: "dave", Role: "Member", OneTimePassword: "short",
	}); !errors.As(err, &validation) {
		t.Fatalf("create with a password outside the bound = %v, want a validation refusal", err)
	}
}

// TestLogoutWithABrokenTokenTable__refuses_as_unavailable covers KOSD-C-75
// (KOSD-TC-153 / KOSD-AC-71): a
// sign-out that cannot end the account's window tokens fails instead of
// silently leaving them usable.
func TestLogoutWithABrokenTokenTable__refuses_as_unavailable(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, tokens := openTokenTable(t, clock, nil)
	service := New(store, Config{Now: clock.Now, AppTokens: tokens})
	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	login, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	if err := tokens.Close(); err != nil {
		t.Fatalf("stop the token table: %v", err)
	}
	if err := service.Logout(ctx, login.Token); err == nil {
		t.Fatal("a sign-out that could not end the account's window tokens reported success")
	}
	if _, err := service.Authenticate(ctx, login.Token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("the signed-out session = %v, want it revoked", err)
	}
}

// TestAccountDisableWithoutATokenTable__reports_the_token_table_failure is
// KOSD-C-75's disable rule (KOSD-TC-118 / KOSD-AC-58): when the account's window tokens cannot be ended,
// the change is reported as unavailable rather than as complete.
func TestAccountDisableWithoutATokenTable__reports_the_token_table_failure(t *testing.T) {
	ctx := context.Background()
	clock := newTestClock()
	store, tokens := openTokenTable(t, clock, nil)
	service := New(store, Config{Now: clock.Now, Owned: &fakeOwned{}, AppTokens: tokens})
	bootstrap, err := service.BootstrapOwner(ctx, "owner")
	if err != nil {
		t.Fatalf("bootstrap owner: %v", err)
	}
	login, err := service.Login(ctx, "owner", bootstrap.OneTimePassword)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	if err := service.ChangePassword(ctx, login.Token, bootstrap.OneTimePassword, "owner-password"); err != nil {
		t.Fatalf("replace the one-time password: %v", err)
	}
	session, err := service.Login(ctx, "owner", "owner-password")
	if err != nil {
		t.Fatalf("login with the new password: %v", err)
	}
	created, err := service.CreateAccount(ctx, session.Session, NewAccount{Username: "alice", Role: "Member"})
	if err != nil {
		t.Fatalf("create alice: %v", err)
	}
	if created.OneTimePassword == "" {
		t.Fatal("create alice returned no one-time password")
	}
	alice, err := service.Login(ctx, "alice", created.OneTimePassword)
	if err != nil {
		t.Fatalf("login alice: %v", err)
	}
	if err := tokens.Close(); err != nil {
		t.Fatalf("stop the token table: %v", err)
	}
	disabled := true
	if _, err := service.UpdateAccount(ctx, session.Session, "alice", AccountChange{Disabled: &disabled}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("disable with the token table down = %v, want unavailability", err)
	}
	// The sessions were ended before the token revocation failed, so the
	// console the account held cannot keep reading.
	if _, err := service.Authenticate(ctx, alice.Token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("the disabled account's session = %v, want it revoked", err)
	}
}

// TestAccountManagementDuringOutage__refuses_as_unavailable covers C-61 on the
// administrative routes (KOSD-TC-118 / KOSD-AC-58): with the database stopped, listing, changing,
// deleting and reading preferences report unavailability instead of an empty
// success or a missing account.
func TestAccountManagementDuringOutage__refuses_as_unavailable(t *testing.T) {
	ctx := context.Background()
	service, _, store := newTestServiceWithStore(t, &fakeOwned{objects: map[string][]OwnedObject{}})
	owner, password := bootstrapOwner(t, service)
	login, err := service.Login(ctx, owner, password)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	disabled := true
	if _, err := service.CreateAccount(ctx, login.Session, NewAccount{Username: "alice", Role: "Member"}); err != nil {
		t.Fatalf("create alice: %v", err)
	}
	service.preferences = schemaSet{"demo.dock": {"view"}}
	if err := store.Close(); err != nil {
		t.Fatalf("stop the database: %v", err)
	}

	if _, err := service.ListAccounts(ctx, login.Session); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("list accounts with the database down = %v, want unavailability", err)
	}
	if _, err := service.UpdateAccount(ctx, login.Session, "alice", AccountChange{Disabled: &disabled}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("disable an account with the database down = %v, want unavailability", err)
	}
	if err := service.DeleteAccount(ctx, login.Session, "alice"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("delete an account with the database down = %v, want unavailability", err)
	}
	if _, err := service.Preferences(ctx, login.Session, "demo.dock"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("read preferences with the database down = %v, want unavailability", err)
	}
}
