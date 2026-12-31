package auth

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// IsDouyinDomain reports whether domain or hostname belongs to douyin.com or any subdomain.
func IsDouyinDomain(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	h = strings.TrimPrefix(h, ".")
	if idx := strings.IndexByte(h, ':'); idx >= 0 {
		h = h[:idx]
	}
	return h == "douyin.com" || strings.HasSuffix(h, ".douyin.com")
}

// ParseCookies parses Douyin cookies from one of three formats:
//  1. cookie-editor JSON array (filters strictly to douyin.com / .douyin.com / *.douyin.com)
//  2. Chrome Copy as cURL (-b/--cookie, -H/--header 'cookie:', POSIX quotes, $'...' escapes)
//  3. Raw Cookie header string (optional leading "Cookie:")
//
// Errors never echo input text or secret values.
func ParseCookies(raw []byte) (map[string]string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty input", ErrInvalidInput)
	}

	var cookies map[string]string
	var err error

	switch {
	case strings.HasPrefix(trimmed, "["):
		cookies, err = parseJSONCookies(trimmed)
	case isCurlCommand(trimmed):
		cookies, err = parseCurlCookies(trimmed)
	default:
		cookies, err = parseRawCookieHeader(trimmed)
	}
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(cookies["sessionid"]) == "" {
		return nil, ErrMissingSessionID
	}
	return cookies, nil
}

func isCurlCommand(s string) bool {
	if len(s) < 5 {
		return false
	}
	if !strings.HasPrefix(s, "curl") {
		return false
	}
	c := s[4]
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func parseJSONCookies(src string) (map[string]string, error) {
	var items []struct {
		Name   string `json:"name"`
		Value  string `json:"value"`
		Domain string `json:"domain"`
	}
	if err := json.Unmarshal([]byte(src), &items); err != nil {
		return nil, fmt.Errorf("%w: invalid cookie JSON array", ErrInvalidInput)
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("%w: empty cookie JSON array", ErrInvalidInput)
	}
	out := make(map[string]string, len(items))
	for _, it := range items {
		name := strings.TrimSpace(it.Name)
		val := strings.TrimSpace(it.Value)
		if name == "" || val == "" {
			continue
		}
		if it.Domain != "" && !IsDouyinDomain(it.Domain) {
			continue
		}
		out[name] = val
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: no douyin.com cookies in JSON array", ErrInvalidInput)
	}
	return out, nil
}

func parseCurlCookies(src string) (map[string]string, error) {
	tokens, err := tokenizeShell(src)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed cURL quoting", ErrInvalidInput)
	}
	var cookieChunks []string
	var targetURL string
	for i := 1; i < len(tokens); i++ {
		tok := tokens[i]
		next := func() (string, bool) {
			if i+1 < len(tokens) {
				i++
				return tokens[i], true
			}
			return "", false
		}
		switch tok {
		case "-H", "--header":
			if v, ok := next(); ok {
				if k, val, found := strings.Cut(v, ":"); found {
					if strings.EqualFold(strings.TrimSpace(k), "cookie") {
						cookieChunks = append(cookieChunks, strings.TrimSpace(val))
					}
				}
			}
		case "-b", "--cookie":
			if v, ok := next(); ok {
				cookieChunks = append(cookieChunks, v)
			}
		case "--url":
			if v, ok := next(); ok && targetURL == "" {
				targetURL = v
			}
		case "-X", "--request", "-A", "--user-agent", "-e", "--referer", "-d", "--data", "--data-raw", "--data-binary", "--data-ascii":
			_, _ = next()
		default:
			if strings.HasPrefix(tok, "http://") || strings.HasPrefix(tok, "https://") {
				if targetURL == "" {
					targetURL = tok
				}
			}
		}
	}
	if targetURL != "" {
		u, err := url.Parse(targetURL)
		if err != nil || !IsDouyinDomain(u.Hostname()) {
			return nil, fmt.Errorf("%w: cURL target host is not douyin.com", ErrInvalidInput)
		}
	}
	if len(cookieChunks) == 0 {
		return nil, fmt.Errorf("%w: cURL command contains no cookie header", ErrInvalidInput)
	}
	return parseCookiePairs(strings.Join(cookieChunks, "; "))
}

func parseRawCookieHeader(src string) (map[string]string, error) {
	cookie := src
	if len(cookie) >= len("cookie:") && strings.EqualFold(cookie[:len("cookie:")], "cookie:") {
		cookie = strings.TrimSpace(cookie[len("cookie:"):])
	}
	cookie = strings.ReplaceAll(cookie, "\r", "")
	cookie = strings.ReplaceAll(cookie, "\n", "")
	if !strings.Contains(cookie, "=") {
		return nil, fmt.Errorf("%w: unrecognized cookie format", ErrInvalidInput)
	}
	return parseCookiePairs(cookie)
}

func parseCookiePairs(s string) (map[string]string, error) {
	out := make(map[string]string)
	for _, part := range strings.Split(s, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "" && v != "" {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: no valid cookie key=value pairs found", ErrInvalidInput)
	}
	return out, nil
}

// ParseSIDGuard parses Douyin's sid_guard cookie lifetime metadata without retaining its secret token.
// Expected format (URL-encoded or raw): <token>|<issued_unix_sec>|<ttl_sec>|<expires_http_date>
func ParseSIDGuard(val string) (*SIDGuardInfo, error) {
	val = strings.TrimSpace(val)
	if val == "" {
		return nil, fmt.Errorf("%w: empty sid_guard", ErrInvalidInput)
	}
	decoded, err := url.QueryUnescape(val)
	if err != nil {
		decoded = val
	}
	parts := strings.Split(decoded, "|")
	if len(parts) < 3 {
		return nil, fmt.Errorf("%w: unexpected sid_guard structure", ErrInvalidInput)
	}
	issuedUnix, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if err != nil || issuedUnix <= 0 {
		return nil, fmt.Errorf("%w: invalid sid_guard issued timestamp", ErrInvalidInput)
	}
	issuedAt := time.Unix(issuedUnix, 0).UTC()

	ttlSec, ttlErr := strconv.ParseInt(strings.TrimSpace(parts[2]), 10, 64)
	var expiresAt time.Time
	if ttlErr == nil && ttlSec > 0 {
		expiresAt = issuedAt.Add(time.Duration(ttlSec) * time.Second)
	} else if len(parts) >= 4 {
		dateStr := strings.TrimSpace(parts[3])
		for _, layout := range []string{http.TimeFormat, time.RFC1123, "Mon, 02-Jan-2006 15:04:05 MST", time.RFC850} {
			if t, e := time.Parse(layout, dateStr); e == nil {
				expiresAt = t.UTC()
				ttlSec = int64(expiresAt.Sub(issuedAt).Seconds())
				break
			}
		}
	}
	if expiresAt.IsZero() {
		return nil, fmt.Errorf("%w: invalid sid_guard expiry", ErrInvalidInput)
	}
	return &SIDGuardInfo{
		IssuedAt:   issuedAt,
		ExpiresAt:  expiresAt,
		TTLSeconds: ttlSec,
	}, nil
}

// tokenizeShell handles POSIX single quotes, double quotes, $'...' ANSI-C escapes, and backslash line continuations.
func tokenizeShell(s string) ([]string, error) {
	s = strings.ReplaceAll(s, "\\\r\n", " ")
	s = strings.ReplaceAll(s, "\\\n", " ")

	var tokens []string
	var cur bytes.Buffer
	inToken := false
	i := 0
	for i < len(s) {
		ch := s[i]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			if inToken {
				tokens = append(tokens, cur.String())
				cur.Reset()
				inToken = false
			}
			i++
			continue
		}
		inToken = true
		switch {
		case ch == '$' && i+1 < len(s) && s[i+1] == '\'':
			i += 2
			for i < len(s) && s[i] != '\'' {
				if s[i] == '\\' && i+1 < len(s) {
					b, advance := decodeANSIEscape(s[i+1:])
					cur.Write(b)
					i += 1 + advance
				} else {
					cur.WriteByte(s[i])
					i++
				}
			}
			if i >= len(s) {
				return nil, fmt.Errorf("unterminated ansi-c string")
			}
			i++
		case ch == '\'':
			i++
			for i < len(s) && s[i] != '\'' {
				cur.WriteByte(s[i])
				i++
			}
			if i >= len(s) {
				return nil, fmt.Errorf("unterminated single-quoted string")
			}
			i++
		case ch == '"':
			i++
			for i < len(s) && s[i] != '"' {
				if s[i] == '\\' && i+1 < len(s) {
					next := s[i+1]
					if next == '"' || next == '\\' || next == '$' || next == '`' {
						cur.WriteByte(next)
						i += 2
						continue
					}
				}
				cur.WriteByte(s[i])
				i++
			}
			if i >= len(s) {
				return nil, fmt.Errorf("unterminated double-quoted string")
			}
			i++
		case ch == '\\' && i+1 < len(s):
			cur.WriteByte(s[i+1])
			i += 2
		default:
			cur.WriteByte(ch)
			i++
		}
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	return tokens, nil
}

func decodeANSIEscape(s string) ([]byte, int) {
	if len(s) == 0 {
		return nil, 0
	}
	switch s[0] {
	case 'n':
		return []byte{'\n'}, 1
	case 'r':
		return []byte{'\r'}, 1
	case 't':
		return []byte{'\t'}, 1
	case '\\':
		return []byte{'\\'}, 1
	case '\'':
		return []byte{'\''}, 1
	case '"':
		return []byte{'"'}, 1
	case 'a':
		return []byte{'\a'}, 1
	case 'b':
		return []byte{'\b'}, 1
	case 'f':
		return []byte{'\f'}, 1
	case 'v':
		return []byte{'\v'}, 1
	case 'x':
		if len(s) >= 3 {
			if v, err := strconv.ParseUint(s[1:3], 16, 8); err == nil {
				return []byte{byte(v)}, 3
			}
		}
	case 'u':
		if len(s) >= 5 {
			if v, err := strconv.ParseUint(s[1:5], 16, 32); err == nil {
				var buf [4]byte
				n := utf8.EncodeRune(buf[:], rune(v))
				return buf[:n], 5
			}
		}
	case '0', '1', '2', '3', '4', '5', '6', '7':
		end := 1
		for end < len(s) && end < 3 && s[end] >= '0' && s[end] <= '7' {
			end++
		}
		if v, err := strconv.ParseUint(s[:end], 8, 8); err == nil {
			return []byte{byte(v)}, end
		}
	}
	return []byte{s[0]}, 1
}
