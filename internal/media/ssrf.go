package media

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/proxy"
)

const (
	MaxImageBytes   int64 = 50 << 20  // 50 MiB
	MaxForwardBytes int64 = 16 << 20  // 16 MiB
	MaxVideoBytes   int64 = 512 << 20 // 512 MiB
	MaxFileBytes    int64 = 512 << 20 // 512 MiB
	maxRedirects          = 5
)

var allowedCDNSuffixes = []string{
	"douyinpic.com",
	"douyincdn.com",
	"douyinvod.com",
	"douyinstatic.com",
	"douyin.com",
	"iesdouyin.com",
	"amemv.com",
	"byteimg.com",
	"bytetos.com",
	"ibytedtos.com",
	"bytedance.com",
	"bytednsdoc.com",
	"bytedstatic.com",
	"bytegoofy.com",
	"bytecdn.cn",
	"snssdk.com",
	"pstatp.com",
	"toutiaopic.com",
	"zjcdn.com",
	"zijieapi.com",
}

var specialIPPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
	netip.MustParsePrefix("64:ff9b::/96"),
}

// MaxBodyBytes returns the maximum allowed upstream download size for a media kind.
func MaxBodyBytes(kind string) int64 {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "video":
		return MaxVideoBytes
	case "file":
		return MaxFileBytes
	case "forward":
		return MaxForwardBytes
	default:
		return MaxImageBytes
	}
}

// NormalizeCDNURL upgrades plain http:// URLs on allowlisted ByteDance/Douyin CDN hosts
// (without userinfo) to https:// while keeping ValidateHopURL strictly HTTPS-only.
func NormalizeCDNURL(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return rawURL
	}
	u, err := url.Parse(trimmed)
	if err != nil || u == nil {
		return rawURL
	}
	if strings.EqualFold(u.Scheme, "http") && u.User == nil && IsAllowedCDNHost(u.Hostname()) {
		u.Scheme = "https"
		return u.String()
	}
	return rawURL
}

// IsAllowedCDNHost checks whether host matches the ByteDance/Douyin CDN domain allowlist.
func IsAllowedCDNHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	h = strings.TrimSuffix(h, ".")
	if h == "" {
		return false
	}
	if _, err := netip.ParseAddr(h); err == nil {
		return false
	}
	for _, suffix := range allowedCDNSuffixes {
		if h == suffix || strings.HasSuffix(h, "."+suffix) {
			return true
		}
	}
	return false
}

// IsPublicIP reports whether ip is a globally routable public unicast IP address.
func IsPublicIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return false
	}
	ip = ip.Unmap()
	if ip.Zone() != "" || !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return false
	}
	if ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip) {
		return false
	}
	for _, p := range specialIPPrefixes {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

// ValidateHopURL enforces HTTPS-only, no credentials/userinfo, and ByteDance/Douyin CDN allowlist.
func ValidateHopURL(u *url.URL) error {
	if u == nil {
		return fmt.Errorf("%w: empty url", ErrSSRFBlocked)
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return fmt.Errorf("%w: scheme must be https", ErrSSRFBlocked)
	}
	if u.User != nil {
		return fmt.Errorf("%w: userinfo forbidden", ErrSSRFBlocked)
	}
	host := u.Hostname()
	if !IsAllowedCDNHost(host) {
		return fmt.Errorf("%w: host not in CDN allowlist", ErrSSRFBlocked)
	}
	return nil
}

func newSafeHTTPClient(
	testDial func(ctx context.Context, network, addr string) (net.Conn, error),
	testTLS *tls.Config,
	testResolve func(ctx context.Context, host string) ([]netip.Addr, error),
) *http.Client {
	dialContext := testDial
	if dialContext == nil {
		resolve := testResolve
		if resolve == nil {
			resolve = func(ctx context.Context, host string) ([]netip.Addr, error) {
				return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			}
		}
		baseDialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			// When a configured OS/env system proxy is active, Transport dials the proxy endpoint
			// while ValidateHopURL already enforced HTTPS + ByteDance/Douyin CDN allowlist on every hop.
			if proxy.IsConfiguredEndpoint(address) {
				conn, err := baseDialer.DialContext(ctx, network, address)
				if err != nil && ctx.Err() == nil {
					proxy.InvalidateCache()
				}
				return conn, err
			}
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid address", ErrSSRFBlocked)
			}
			if !IsAllowedCDNHost(host) {
				return nil, fmt.Errorf("%w: disallowed dial host", ErrSSRFBlocked)
			}
			addrs, err := resolve(ctx, host)
			if err != nil || len(addrs) == 0 {
				return nil, fmt.Errorf("media: dns lookup failed: %w", err)
			}
			for _, ip := range addrs {
				if !IsPublicIP(ip) {
					return nil, fmt.Errorf("%w: non-public IP resolved", ErrSSRFBlocked)
				}
			}
			var lastErr error
			for _, ip := range addrs {
				conn, derr := baseDialer.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
				if derr == nil {
					return conn, nil
				}
				lastErr = derr
			}
			return nil, lastErr
		}
	}

	transport := &http.Transport{
		DialContext:           dialContext,
		TLSClientConfig:       testTLS,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		DisableKeepAlives:     false,
		MaxIdleConns:          32,
	}
	if testDial == nil && testResolve == nil {
		transport.Proxy = proxy.ProxyFunc()
	}

	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxRedirects {
				return fmt.Errorf("%w: too many redirects", ErrSSRFBlocked)
			}
			if err := ValidateHopURL(req.URL); err != nil {
				return err
			}
			req.Header.Del("Cookie")
			req.Header.Del("Authorization")
			return nil
		},
	}
}

type httpStatusError struct {
	Code int
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("media: upstream HTTP %d", e.Code)
}

func isHTTPStatus(err error, codes ...int) bool {
	var se *httpStatusError
	if !errors.As(err, &se) {
		return false
	}
	for _, c := range codes {
		if se.Code == c {
			return true
		}
	}
	return false
}
