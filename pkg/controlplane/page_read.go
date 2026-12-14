package controlplane

import "context"

// pageReadAuthorizerKey marks the authorizer one page read carries.
type pageReadAuthorizerKey struct{}

// WithPageReadAuthorizer records the authorizer a page read judges its
// projected objects with (KOSD-C-85). The surface that admitted the read puts
// the same rule set here, so a reader never judges a projection with a weaker
// policy than the request it serves: an application token's current
// declaration, issue-time grants, role and object range apply to every class
// the page projects, not only to the class the page is named after.
func WithPageReadAuthorizer(ctx context.Context, authorizer Authorizer) context.Context {
	if authorizer == nil {
		return ctx
	}
	return context.WithValue(ctx, pageReadAuthorizerKey{}, authorizer)
}

// PageReadAuthorizer returns the authorizer a page read carries, and whether it
// carries one.
func PageReadAuthorizer(ctx context.Context) (Authorizer, bool) {
	authorizer, ok := ctx.Value(pageReadAuthorizerKey{}).(Authorizer)
	return authorizer, ok
}
