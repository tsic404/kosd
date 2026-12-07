package kernel

import (
	"context"

	"github.com/tsic404/kosd/pkg/identity"
)

// memberSource reads the accounts the user page shows from the control-plane
// database (SETTINGS-C-1). The page read is not role-gated: every signed-in
// account reads it, and only the writes converge by role (KOSD-C-59).
type memberSource struct {
	store *identity.Store
}

// ListAccounts implements kossettings.MemberSource.
func (m memberSource) ListAccounts(ctx context.Context) ([]identity.Account, error) {
	users, err := m.store.ListUsers(ctx)
	if err != nil {
		return nil, err
	}
	accounts := make([]identity.Account, 0, len(users))
	for _, user := range users {
		accounts = append(accounts, identity.Account{
			Username:           user.Username,
			Role:               user.Role,
			Disabled:           user.Disabled,
			MustChangePassword: user.MustChangePassword,
			CreatedAt:          user.CreatedAt,
		})
	}
	return accounts, nil
}
