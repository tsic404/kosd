package reference

import (
	"context"
	"net/http"
)

// AuditIDHeader is the request header the running kernel's audit layer reads
// to stamp one request's audit events with a caller-chosen identifier. The
// kernel records the value as the audit event's auditID, which is the
// authoritative terminal record of that storage request (KOSD-C-101,
// KOSD-C-141).
const AuditIDHeader = "Audit-ID"

// requestIDKey carries the storage request correlation identifier through one
// confirmation's storage calls.
type requestIDKey struct{}

// WithRequestID attaches the storage request correlation identifier to a
// context. The transport wrapper turns it into the kernel audit header so the
// authoritative terminal record can be found after a restart (KOSD-C-101,
// KOSD-C-141).
func WithRequestID(ctx context.Context, id string) context.Context {
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestIDFromContext returns the storage request correlation identifier
// carried by a context.
func RequestIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	id, ok := ctx.Value(requestIDKey{}).(string)
	return id, ok && id != ""
}

// WrapTransport returns a RoundTripper that sends the context's request
// identifier as the kernel's Audit-ID header. A request without an identifier
// passes through unchanged.
func WrapTransport(rt http.RoundTripper) http.RoundTripper {
	if rt == nil {
		rt = http.DefaultTransport
	}
	return roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		id, ok := RequestIDFromContext(request.Context())
		if !ok {
			return rt.RoundTrip(request)
		}
		cloned := request.Clone(request.Context())
		cloned.Header.Set(AuditIDHeader, id)
		return rt.RoundTrip(cloned)
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
