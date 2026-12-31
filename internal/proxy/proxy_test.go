package proxy

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func withMockProxyEnv(t *testing.T) {
	t.Helper()
	origLookup, origOS, origNow := lookupEnvFunc, readOSProxyFunc, nowFunc
	t.Cleanup(func() {
		lookupEnvFunc, readOSProxyFunc, nowFunc = origLookup, origOS, origNow
		InvalidateCache()
	})
}

func TestSystemProxy_EnvOverridesOSAndRedactsCredentials(t *testing.T) {
	withMockProxyEnv(t)

	readOSProxyFunc = func() SystemProxy {
		return SystemProxy{
			HTTP: &Endpoint{Scheme: "http", Host: "127.0.0.1", Port: 6152},
		}
	}

	// 1. Env with credentials overrides OS proxy and redacts user/pass from EffectiveSummary & String.
	lookupEnvFunc = func(k string) (string, bool) {
		switch k {
		case "HTTPS_PROXY":
			return "http://alice:supersecret@127.0.0.1:7890", true
		case "ALL_PROXY":
			return "socks5://bob:s3cr3t@127.0.0.1:7891", true
		case "NO_PROXY":
			return "internal.local,.example.org", true
		default:
			return "", false
		}
	}
	ResetCache()
	sp := ResolveSystemProxy()
	summary := sp.EffectiveSummary()
	if summary != "http://127.0.0.1:7890 · socks5://127.0.0.1:7891" {
		t.Fatalf("unexpected summary: %q", summary)
	}
	if strings.Contains(summary, "supersecret") || strings.Contains(summary, "alice") || strings.Contains(sp.HTTP.String(), "supersecret") {
		t.Fatalf("proxy credentials leaked in summary/String: %q / %q", summary, sp.HTTP.String())
	}

	// Loopback ALWAYS bypasses proxy.
	for _, raw := range []string{"http://127.0.0.1:8080/x", "http://localhost:9000/y", "http://[::1]:1234/z"} {
		u, _ := url.Parse(raw)
		if got := sp.ForHTTP(u); got != nil {
			t.Fatalf("loopback %s must bypass proxy, got %v", raw, got)
		}
	}
	// NO_PROXY bypasses.
	uNoProxy, _ := url.Parse("https://api.example.org/v1")
	if got := sp.ForHTTP(uNoProxy); got != nil {
		t.Fatalf("NO_PROXY target must bypass proxy, got %v", got)
	}
	// External Douyin URL uses HTTP proxy.
	uDouyin, _ := url.Parse("https://www.douyin.com/aweme/v1/web/user/profile/self/")
	if got := sp.ForHTTP(uDouyin); got == nil || got.Address() != "127.0.0.1:7890" {
		t.Fatalf("expected 127.0.0.1:7890 for douyin.com, got %v", got)
	}

	// 2. When env is unset, falls back to OS proxy.
	lookupEnvFunc = func(string) (string, bool) { return "", false }
	ResetCache()
	spOS := ResolveSystemProxy()
	if spOS.EffectiveSummary() != "http://127.0.0.1:6152" {
		t.Fatalf("expected OS fallback http://127.0.0.1:6152, got %q", spOS.EffectiveSummary())
	}
}

func TestParseScutilAndWindowsProxy(t *testing.T) {
	scutilOut := `<dictionary> {
  ExceptionsList : <array> {
    0 : *.local
    1 : 169.254/16
  }
  HTTPEnable : 1
  HTTPPort : 7890
  HTTPProxy : 127.0.0.1
  HTTPSEnable : 1
  HTTPSPort : 7890
  HTTPSProxy : 127.0.0.1
  SOCKSEnable : 1
  SOCKSPort : 7891
  SOCKSProxy : 127.0.0.1
}`
	sp := ParseScutilProxy(scutilOut)
	if sp.HTTP == nil || sp.HTTP.Address() != "127.0.0.1:7890" || sp.SOCKS5 == nil || sp.SOCKS5.Address() != "127.0.0.1:7891" {
		t.Fatalf("unexpected ParseScutilProxy: %+v", sp)
	}
	if !strings.Contains(sp.NoProxy, "*.local") {
		t.Fatalf("expected ExceptionsList in NoProxy, got %q", sp.NoProxy)
	}

	wp := ParseWindowsProxy("http=127.0.0.1:7890;https=127.0.0.1:7892;socks=127.0.0.1:7891", "localhost;*.corp.local;<local>")
	if wp.HTTP == nil || wp.HTTP.Address() != "127.0.0.1:7892" || wp.SOCKS5 == nil || wp.SOCKS5.Address() != "127.0.0.1:7891" {
		t.Fatalf("unexpected ParseWindowsProxy: %+v", wp)
	}
	if !strings.Contains(wp.NoProxy, "*.corp.local") || strings.Contains(wp.NoProxy, "<local>") {
		t.Fatalf("unexpected Windows NoProxy: %q", wp.NoProxy)
	}
}

func TestM3_HTTPSProxyPreservesSchemePortAndPerformsTLSHandshakeBeforeAuth(t *testing.T) {
	ep := ParseEndpoint("https://alice:topsecret@proxy.example.com")
	if ep == nil {
		t.Fatal("expected valid HTTPS proxy endpoint")
	}
	if ep.Scheme != "https" || ep.Host != "proxy.example.com" || ep.Port != 443 {
		t.Fatalf("M3: expected https://proxy.example.com:443, got %+v", ep)
	}
	if got := ep.SafeLabel(); got != "https://proxy.example.com:443" {
		t.Fatalf("M3: SafeLabel mismatch: %q", got)
	}
	if strings.Contains(ep.String(), "topsecret") || strings.Contains(ep.String(), "alice") {
		t.Fatalf("M3: credentials leaked in String(): %q", ep.String())
	}

	origLookup := lookupEnvFunc
	origOS := readOSProxyFunc
	t.Cleanup(func() {
		lookupEnvFunc = origLookup
		readOSProxyFunc = origOS
		ResetCache()
	})
	readOSProxyFunc = func() SystemProxy { return SystemProxy{} }

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	firstBytesCh := make(chan []byte, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		buf := make([]byte, 256)
		n, _ := io.ReadAtLeast(conn, buf, 5)
		firstBytesCh <- append([]byte(nil), buf[:n]...)
	}()

	proxyAddr := ln.Addr().String()
	lookupEnvFunc = func(k string) (string, bool) {
		if k == "HTTPS_PROXY" {
			return "https://alice:topsecret@" + proxyAddr, true
		}
		return "", false
	}
	ResetCache()

	sp := ResolveSystemProxy()
	if got := sp.EffectiveSummary(); got != "https://"+proxyAddr {
		t.Fatalf("M3: EffectiveSummary expected https://%s, got %q", proxyAddr, got)
	}

	// Send an HTTPS request through proxy.NewTransport() -> listener MUST receive a TLS ClientHello (0x16, 0x03),
	// NEVER plaintext CONNECT or Proxy-Authorization!
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/manifest.json", nil)
	if err != nil {
		t.Fatal(err)
	}
	tr := NewTransport()
	defer tr.CloseIdleConnections()
	_, _ = tr.RoundTrip(req)

	select {
	case first := <-firstBytesCh:
		if len(first) < 2 || first[0] != 0x16 || first[1] != 0x03 {
			t.Fatalf("M3: expected TLS ClientHello (0x16 0x03) on HTTPS proxy, got plaintext/unexpected bytes: %q", string(first))
		}
		if bytes.Contains(first, []byte("CONNECT")) || bytes.Contains(first, []byte("Proxy-Authorization")) || bytes.Contains(first, []byte("topsecret")) {
			t.Fatalf("M3: plaintext CONNECT or proxy credentials sent before TLS handshake!")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("M3: timed out waiting for connection to local HTTPS proxy listener")
	}
}

func TestProxyCache_60sTTLAndDialFailureInvalidation(t *testing.T) {
	if osProxyTTL != 60*time.Second {
		t.Fatalf("expected default osProxyTTL=60s, got %v", osProxyTTL)
	}
	withMockProxyEnv(t)
	lookupEnvFunc = func(string) (string, bool) { return "", false }

	curTime := time.Unix(1700000000, 0)
	nowFunc = func() time.Time { return curTime }

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedPort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	var probes atomic.Int64
	activeProxy := SystemProxy{HTTP: &Endpoint{Scheme: "http", Host: "127.0.0.1", Port: closedPort}}
	readOSProxyFunc = func() SystemProxy {
		probes.Add(1)
		return activeProxy
	}
	InvalidateCache()

	if sp := ResolveSystemProxy(); sp.HTTP == nil || sp.HTTP.Port != closedPort || probes.Load() != 1 {
		t.Fatalf("initial probe failed: sp=%+v probes=%d", sp, probes.Load())
	}
	curTime = curTime.Add(59 * time.Second)
	_ = ResolveSystemProxy()
	if probes.Load() != 1 {
		t.Fatalf("expected cache hit at 59s, got probes=%d", probes.Load())
	}
	curTime = curTime.Add(2 * time.Second)
	_ = ResolveSystemProxy()
	if probes.Load() != 2 {
		t.Fatalf("expected cache expiry at 61s, got probes=%d", probes.Load())
	}
	curTime = curTime.Add(5 * time.Second)
	InvalidateCache()
	_ = ResolveSystemProxy()
	if probes.Load() != 3 {
		t.Fatalf("expected immediate re-probe after InvalidateCache, got probes=%d", probes.Load())
	}

	activeProxy = SystemProxy{}
	tr := NewTransport()
	defer tr.CloseIdleConnections()
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.com/health", nil)
	if _, err := tr.RoundTrip(req); err == nil {
		t.Fatalf("expected dial failure against closed port %d", closedPort)
	}
	if spAfter := ResolveSystemProxy(); probes.Load() != 4 || spAfter.EffectiveSummary() != "direct" {
		t.Fatalf("dial failure recovery failed: probes=%d summary=%q", probes.Load(), spAfter.EffectiveSummary())
	}
}

func TestProxyCache_StaleConcurrentProbeCannotOverwriteInvalidation(t *testing.T) {
	withMockProxyEnv(t)
	lookupEnvFunc = func(string) (string, bool) { return "", false }
	curTime := time.Unix(1700000000, 0)
	nowFunc = func() time.Time { return curTime }

	probe1Entered, releaseProbe1 := make(chan struct{}), make(chan struct{})
	var callNum atomic.Int64
	readOSProxyFunc = func() SystemProxy {
		if callNum.Add(1) == 1 {
			close(probe1Entered)
			<-releaseProbe1
			return SystemProxy{HTTP: &Endpoint{Scheme: "http", Host: "127.0.0.1", Port: 7890}}
		}
		return SystemProxy{}
	}
	InvalidateCache()

	probe1Done := make(chan SystemProxy, 1)
	go func() { probe1Done <- ResolveSystemProxy() }()
	select {
	case <-probe1Entered:
	case <-time.After(2 * time.Second):
		t.Fatal("probe 1 did not enter readOSProxyFunc")
	}

	InvalidateCache()
	if sp3 := ResolveSystemProxy(); sp3.EffectiveSummary() != "direct" {
		t.Fatalf("probe 3 expected direct, got %q", sp3.EffectiveSummary())
	}
	close(releaseProbe1)
	<-probe1Done
	if sp4 := ResolveSystemProxy(); sp4.EffectiveSummary() != "direct" {
		t.Fatalf("stale probe 1 overwrote post-invalidation cache: got %q want direct", sp4.EffectiveSummary())
	}
}
