package identity

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// ConsoleSessionCookieName is the host-only, secure, HttpOnly session cookie
// issued on login when KOSD_CONSOLE_ORIGIN is configured (KOSD-C-136).
const ConsoleSessionCookieName = "__Host-kos_console_session"

// ConsoleOriginEnv is the runtime environment variable naming the browser's
// serialized console HTTPS origin (KOSD-C-137).
const ConsoleOriginEnv = "KOSD_CONSOLE_ORIGIN"

// consoleCookieBytes is the fixed entropy length of one console session cookie
// value; raw base64url encodes 32 bytes to 43 canonical ASCII characters.
const (
	consoleCookieBytes  = 32
	consoleCookieLength = 43
)

// newConsoleCookie mints a 32-byte random cookie value and its stored digest
// (KOSD-C-136).
func newConsoleCookie() (value, digest string, err error) {
	raw := make([]byte, consoleCookieBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", "", err
	}
	value = base64.RawURLEncoding.EncodeToString(raw)
	sum := sha256.Sum256([]byte(value))
	return value, hex.EncodeToString(sum[:]), nil
}

// consoleCookieHash validates the canonical 43-character raw base64url encoding
// of 32 bytes and returns its SHA-256 hex digest.
func consoleCookieHash(value string) (string, bool) {
	if len(value) != consoleCookieLength {
		return "", false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil || len(raw) != consoleCookieBytes {
		return "", false
	}
	if base64.RawURLEncoding.EncodeToString(raw) != value {
		return "", false
	}
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:]), true
}

// ExtractConsoleSessionCookie returns the value of __Host-kos_console_session
// only when the request carries that cookie name once with a canonical value
// (KOSD-C-136). Duplicate cookies—even with identical values—are rejected.
func ExtractConsoleSessionCookie(r *http.Request) (string, bool) {
	if r == nil {
		return "", false
	}
	headers := r.Header.Values("Cookie")
	if len(headers) == 0 {
		return "", false
	}
	found := ""
	count := 0
	for _, header := range headers {
		for _, part := range strings.Split(header, ";") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			name, value, ok := strings.Cut(trimmed, "=")
			if !ok {
				continue
			}
			if name != ConsoleSessionCookieName {
				continue
			}
			count++
			found = value
		}
	}
	if count != 1 {
		return "", false
	}
	if _, ok := consoleCookieHash(found); !ok {
		return "", false
	}
	return found, true
}

// SetConsoleSessionCookie writes the KOSD-C-136 Set-Cookie header on login.
func SetConsoleSessionCookie(w http.ResponseWriter, value string) {
	if value == "" {
		return
	}
	w.Header().Add("Set-Cookie", ConsoleSessionCookieName+"="+value+"; Path=/; Secure; HttpOnly; SameSite=Strict")
}

// ClearConsoleSessionCookie writes the KOSD-C-136 Set-Cookie deletion header on
// logout. Its attributes match issuance so __Host- compliant browsers accept
// the removal.
func ClearConsoleSessionCookie(w http.ResponseWriter) {
	w.Header().Add("Set-Cookie", ConsoleSessionCookieName+"=; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=0")
}

// ParseConsoleOrigin validates KOSD_CONSOLE_ORIGIN (KOSD-C-137). An empty value
// means the seam is unconfigured; any non-empty value must equal the browser's
// canonical lowercase HTTPS origin serialization.
func ParseConsoleOrigin(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, " \t\r\n,;*") {
		return "", fmt.Errorf("%s is invalid: must be one canonical https origin", ConsoleOriginEnv)
	}
	if !strings.HasPrefix(raw, "https://") {
		return "", fmt.Errorf("%s is invalid: must use lowercase https:// scheme", ConsoleOriginEnv)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%s is invalid: %w", ConsoleOriginEnv, err)
	}
	if parsed.Scheme != "https" || parsed.User != nil || parsed.Host == "" ||
		parsed.Path != "" || parsed.RawPath != "" || parsed.RawQuery != "" ||
		parsed.ForceQuery || parsed.Fragment != "" {
		return "", fmt.Errorf("%s is invalid: must contain only https://host[:port]", ConsoleOriginEnv)
	}
	host := parsed.Hostname()
	port := parsed.Port()
	if host == "" || strings.ToLower(host) != host {
		return "", fmt.Errorf("%s is invalid: host must be lowercase", ConsoleOriginEnv)
	}
	if strings.Contains(host, ":") {
		ip := net.ParseIP(host)
		if ip == nil || ip.To4() != nil || ip.String() != host {
			return "", fmt.Errorf("%s is invalid: IPv6 host must be canonical", ConsoleOriginEnv)
		}
	} else if ip := net.ParseIP(host); ip != nil {
		if ip.String() != host {
			return "", fmt.Errorf("%s is invalid: IPv4 host must be canonical", ConsoleOriginEnv)
		}
	} else if strings.HasSuffix(host, ".") {
		return "", fmt.Errorf("%s is invalid: host must not have a trailing dot", ConsoleOriginEnv)
	}
	if port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number <= 0 || number > 65535 || strconv.Itoa(number) != port {
			return "", fmt.Errorf("%s is invalid: port %q is out of range", ConsoleOriginEnv, port)
		}
		if number == 443 {
			return "", fmt.Errorf("%s is invalid: default port 443 must be omitted", ConsoleOriginEnv)
		}
	}
	canonical := "https://" + host
	if strings.Contains(host, ":") {
		canonical = "https://[" + host + "]"
	}
	if port != "" {
		canonical += ":" + port
	}
	if canonical != raw {
		return "", fmt.Errorf("%s is invalid: must equal canonical origin %q", ConsoleOriginEnv, canonical)
	}
	return canonical, nil
}
