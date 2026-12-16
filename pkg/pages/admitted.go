package pages

import "context"

// admittedActionsKey marks the context value carrying the action identities one
// page read offers the session.
type admittedActionsKey struct{}

// AdmittedActions returns the page actions this read offers the session: the
// page is not read-only and the role is in each action's declared set. A domain
// projection filters the target write links it puts into a row value with this
// result, judging each link by its own action (KOSD-C-53). A reader that gets
// false is outside a page read and must not filter by an empty answer.
func AdmittedActions(ctx context.Context) ([]string, bool) {
	if ctx == nil {
		return nil, false
	}
	admitted, found := ctx.Value(admittedActionsKey{}).([]string)
	return admitted, found
}

// withAdmittedActions attaches the admitted set to one page read's context. The
// empty set is carried explicitly, because a page whose role gets no action
// still answers every link question with "not admitted".
func withAdmittedActions(ctx context.Context, admitted []string) context.Context {
	return context.WithValue(ctx, admittedActionsKey{}, admitted)
}
