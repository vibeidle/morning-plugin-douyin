package auth

import (
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"
)

var (
	ErrNotConfigured          = errors.New("auth: credentials not configured")
	ErrInvalidInput           = errors.New("auth: invalid cookie input")
	ErrMissingSessionID       = errors.New("auth: missing required sessionid cookie")
	ErrAccountMismatch        = errors.New("auth: account mismatch: instance is bound to another douyin account")
	ErrDaemonLockHeld         = errors.New("auth: daemon lock already held by another instance")
	ErrAccountLockHeld        = errors.New("auth: account lock already held by another instance")
	ErrServiceUnreachable     = errors.New("auth: daemon instance is running; offline write forbidden")
	ErrConcurrentModification = errors.New("auth: credentials changed concurrently; retry load")
)

const expiringSoonThreshold = 7 * 24 * time.Hour

// SIDGuardInfo holds parsed non-secret lifetime metadata extracted from Douyin's sid_guard cookie.
type SIDGuardInfo struct {
	IssuedAt   time.Time `json:"issued_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	TTLSeconds int64     `json:"ttl_seconds"`
}

// RemainingDays returns remaining validity in days (may be negative if expired).
func (s *SIDGuardInfo) RemainingDays(now time.Time) float64 {
	if s == nil || s.ExpiresAt.IsZero() {
		return 0
	}
	return s.ExpiresAt.Sub(now).Hours() / 24.0
}

// ExpiringSoon reports whether fewer than 7 days remain before expiry.
func (s *SIDGuardInfo) ExpiringSoon(now time.Time) bool {
	if s == nil || s.ExpiresAt.IsZero() {
		return false
	}
	return s.ExpiresAt.Sub(now) < expiringSoonThreshold
}

// Expired reports whether the cookie is at or past ExpiresAt.
func (s *SIDGuardInfo) Expired(now time.Time) bool {
	if s == nil || s.ExpiresAt.IsZero() {
		return false
	}
	return !now.Before(s.ExpiresAt)
}

// Credentials stores Douyin cookies and monotonic generation metadata on disk (0600).
// String and GoString strictly redact all cookie values.
type Credentials struct {
	Generation uint64            `json:"generation"`
	BoundUID   string            `json:"bound_uid,omitempty"`
	Cookies    map[string]string `json:"cookies"`
	SIDGuard   *SIDGuardInfo     `json:"sid_guard,omitempty"`
	UpdatedAt  time.Time         `json:"updated_at"`
}

// Clone returns a deep copy of Credentials.
func (c *Credentials) Clone() *Credentials {
	if c == nil {
		return nil
	}
	cp := &Credentials{
		Generation: c.Generation,
		BoundUID:   c.BoundUID,
		Cookies:    make(map[string]string, len(c.Cookies)),
		UpdatedAt:  c.UpdatedAt,
	}
	maps.Copy(cp.Cookies, c.Cookies)
	if c.SIDGuard != nil {
		sg := *c.SIDGuard
		cp.SIDGuard = &sg
	}
	return cp
}

// String returns a safe redacted summary with zero secret material.
// Uses a value receiver so both Credentials and *Credentials are always redacted.
func (c Credentials) String() string {
	var exp string
	if c.SIDGuard != nil && !c.SIDGuard.ExpiresAt.IsZero() {
		exp = c.SIDGuard.ExpiresAt.UTC().Format(time.RFC3339)
	} else {
		exp = "unknown"
	}
	return fmt.Sprintf("Credentials{generation=%d bound_uid=%q cookie_keys=%d has_sessionid=%t expires_at=%s}",
		c.Generation, c.BoundUID, len(c.Cookies), c.Cookies["sessionid"] != "", exp)
}

// GoString implements fmt.GoStringer to guarantee %#v never leaks secrets for values or pointers.
func (c Credentials) GoString() string {
	return c.String()
}

// CookieHeader formats cookies as a deterministic HTTP Cookie header value.
// Callers must never log the returned string.
func (c *Credentials) CookieHeader() string {
	if c == nil || len(c.Cookies) == 0 {
		return ""
	}
	keys := make([]string, 0, len(c.Cookies))
	for k, v := range c.Cookies {
		if k != "" && v != "" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+c.Cookies[k])
	}
	return strings.Join(parts, "; ")
}

// HasSessionID reports whether a non-empty sessionid cookie is present.
func (c *Credentials) HasSessionID() bool {
	return c != nil && strings.TrimSpace(c.Cookies["sessionid"]) != ""
}
