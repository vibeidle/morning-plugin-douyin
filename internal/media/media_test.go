package media

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
)

type memStore struct {
	mu     sync.Mutex
	assets map[string]AssetRecord
}

func newMemStore() *memStore {
	return &memStore{assets: make(map[string]AssetRecord)}
}

func (m *memStore) Put(a AssetRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.assets[a.FileID] = a
}

func (m *memStore) GetAsset(_ context.Context, fileID string) (*AssetRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assets[fileID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := a
	return &cp, nil
}

func (m *memStore) MarkAssetCached(_ context.Context, fileID, localPath, mimeType, ext, sha256Hex string, sizeBytes int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assets[fileID]
	if !ok {
		return ErrNotFound
	}
	a.LocalPath = localPath
	a.MIMEType = mimeType
	a.Ext = ext
	a.SHA256 = sha256Hex
	a.SizeBytes = sizeBytes
	a.Status = StatusCached
	a.LastAccessedAt = time.Now().UnixMilli()
	m.assets[fileID] = a
	return nil
}

func (m *memStore) UpdateAssetURL(_ context.Context, fileID, originURL, skey string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assets[fileID]
	if !ok {
		return ErrNotFound
	}
	a.OriginURL = originURL
	if skey != "" {
		a.SKey = skey
	}
	m.assets[fileID] = a
	return nil
}

func (m *memStore) MarkAssetStatus(_ context.Context, fileID, status string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assets[fileID]
	if !ok {
		return ErrNotFound
	}
	a.Status = status
	m.assets[fileID] = a
	return nil
}

func (m *memStore) TouchAsset(_ context.Context, fileID string, accessedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assets[fileID]
	if !ok {
		return ErrNotFound
	}
	a.LastAccessedAt = accessedAt.UnixMilli()
	m.assets[fileID] = a
	return nil
}

func (m *memStore) ListEvictableAssets(_ context.Context, kinds []string) ([]AssetRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	allowed := map[string]bool{}
	for _, k := range kinds {
		allowed[k] = true
	}
	var out []AssetRecord
	for _, a := range m.assets {
		if a.Status == StatusCached && a.LocalPath != "" && (len(allowed) == 0 || allowed[a.Kind]) {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].LastAccessedAt < out[j].LastAccessedAt
	})
	return out, nil
}

func (m *memStore) DeleteAssetCache(_ context.Context, fileID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assets[fileID]
	if !ok {
		return ErrNotFound
	}
	a.LocalPath = ""
	a.Status = StatusPending
	m.assets[fileID] = a
	return nil
}

func encryptTestAESGCM(t *testing.T, plaintext []byte) (ciphertext []byte, skeyHex string) {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, 12)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	sealed := gcm.Seal(nil, nonce, plaintext, nil)
	return append(nonce, sealed...), hex.EncodeToString(key)
}

func makeSyntheticJPEG(size int) []byte {
	b := make([]byte, size)
	b[0], b[1], b[2], b[3] = 0xFF, 0xD8, 0xFF, 0xE0
	for i := 4; i < size-2; i++ {
		b[i] = byte(i % 251)
	}
	b[size-2], b[size-1] = 0xFF, 0xD9
	return b
}

func tlsServerDialer(srv *httptest.Server) func(ctx context.Context, network, addr string) (net.Conn, error) {
	target := srv.Listener.Addr().String()
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, target)
	}
}

func testServerTLSConfig(srv *httptest.Server) *tls.Config {
	cfg := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	cfg.ServerName = "example.com"
	return cfg
}

func TestDecryptAESGCM_AndSniffMagic(t *testing.T) {
	plain := makeSyntheticJPEG(4096)
	cipherBytes, skeyHex := encryptTestAESGCM(t, plain)

	got, err := DecryptAESGCM(cipherBytes, skeyHex)
	if err != nil {
		t.Fatalf("DecryptAESGCM error: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("decrypted plaintext mismatch")
	}
	mime, ext := SniffMagic(got)
	if mime != "image/jpeg" || ext != "jpg" {
		t.Fatalf("SniffMagic=(%q,%q) want (image/jpeg,jpg)", mime, ext)
	}

	// Wrong key error must NEVER leak skeyHex
	badKey := strings.Repeat("a", 64)
	_, err = DecryptAESGCM(cipherBytes, badKey)
	if err == nil {
		t.Fatalf("expected error on wrong key")
	}
	if strings.Contains(err.Error(), badKey) {
		t.Fatalf("skey leaked in decrypt error: %v", err)
	}

	// Verify all required magic byte types
	cases := []struct {
		name     string
		data     []byte
		wantMIME string
		wantExt  string
	}{
		{"png", []byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}, "image/png", "png"},
		{"gif", []byte("GIF89a000000"), "image/gif", "gif"},
		{"webp", []byte("RIFF\x00\x00\x00\x00WEBP"), "image/webp", "webp"},
		{"heic", []byte{0, 0, 0, 24, 'f', 't', 'y', 'p', 'h', 'e', 'i', 'c'}, "image/heic", "heic"},
		{"mp4", []byte{0, 0, 0, 24, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm'}, "video/mp4", "mp4"},
	}
	for _, tc := range cases {
		m, e := SniffMagic(tc.data)
		if m != tc.wantMIME || e != tc.wantExt {
			t.Errorf("%s: SniffMagic=(%q,%q) want (%q,%q)", tc.name, m, e, tc.wantMIME, tc.wantExt)
		}
	}
}

func TestSSRFPolicy_AllowlistAndPublicIPAndRedirects(t *testing.T) {
	// Domain allowlist checks
	for _, okHost := range []string{"p3-sign.douyinpic.com", "sf3-cdn.bytedance.com", "v26-web.douyinvod.com", "lf3-static.bytetos.com"} {
		if !IsAllowedCDNHost(okHost) {
			t.Errorf("expected allowed CDN host: %s", okHost)
		}
	}
	for _, badHost := range []string{"evil.com", "notdouyinpic.com", "douyinpic.com.evil.com", "127.0.0.1", "localhost"} {
		if IsAllowedCDNHost(badHost) {
			t.Errorf("expected disallowed host: %s", badHost)
		}
	}

	// Public IP checks
	for _, priv := range []string{"127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1", "::1", "fc00::1", "fe80::1"} {
		if IsPublicIP(netip.MustParseAddr(priv)) {
			t.Errorf("expected non-public IP: %s", priv)
		}
	}
	if !IsPublicIP(netip.MustParseAddr("1.1.1.1")) {
		t.Errorf("expected 1.1.1.1 to be public")
	}

	// HTTP (non-HTTPS) rejected
	uHTTP, _ := url.Parse("http://p3-sign.douyinpic.com/a.jpg")
	if err := ValidateHopURL(uHTTP); !errors.Is(err, ErrSSRFBlocked) {
		t.Fatalf("HTTP URL err=%v want ErrSSRFBlocked", err)
	}

	// Production default dialer rejects CDN hostname resolving to private IP (127.0.0.1)
	store := newMemStore()
	fileID := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    fileID,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/private-dns.jpg",
		Status:    StatusPending,
	})
	svcPriv := NewService(context.Background(), Config{
		MediaDir: t.TempDir(),
		Store:    store,
		TestResolveIP: func(context.Context, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/files/"+fileID+".jpg", nil)
	svcPriv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected private IP resolution to be blocked with 403, got HTTP %d", rec.Code)
	}

	// Hop-by-hop 302 redirect to non-allowlisted host MUST be blocked (and hop 1 WAS hit)
	var hitStart, hitEvil atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			hitStart.Add(1)
			http.Redirect(w, r, "https://evil.example.com/secret", http.StatusFound)
			return
		}
		if r.URL.Path == "/start-http" {
			http.Redirect(w, r, "http://p3-sign.douyinpic.com/downgrade.jpg", http.StatusFound)
			return
		}
		hitEvil.Add(1)
		w.WriteHeader(200)
	}))
	defer srv.Close()

	fileID2 := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    fileID2,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/start",
		Status:    StatusPending,
	})
	svcRedir := NewService(context.Background(), Config{
		MediaDir:        t.TempDir(),
		Store:           store,
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})
	rec2 := httptest.NewRecorder()
	svcRedir.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/files/"+fileID2+".jpg", nil))
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("expected non-allowlisted 302 redirect to be blocked with 403, got %d", rec2.Code)
	}
	if hitStart.Load() != 1 || hitEvil.Load() != 0 {
		t.Fatalf("unexpected redirect hits: start=%d evil=%d", hitStart.Load(), hitEvil.Load())
	}

	// Hop-by-hop 302 redirect downgrading HTTPS->HTTP MUST also be blocked
	fileID3 := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    fileID3,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/start-http",
		Status:    StatusPending,
	})
	rec3 := httptest.NewRecorder()
	svcRedir.ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/files/"+fileID3+".jpg", nil))
	if rec3.Code != http.StatusForbidden {
		t.Fatalf("expected HTTP downgrade redirect to be blocked with 403, got %d", rec3.Code)
	}
}

func TestHandler_HEADNoDownload_ConcurrentSingleflightCancelFirst_AndRange206(t *testing.T) {
	plain := makeSyntheticJPEG(4096)
	cipherBytes, skeyHex := encryptTestAESGCM(t, plain)

	var upstreamHits atomic.Int32
	releaseDownload := make(chan struct{})
	downloadStarted := make(chan struct{})
	var startOnce sync.Once

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		startOnce.Do(func() { close(downloadStarted) })
		<-releaseDownload
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(cipherBytes)
	}))
	defer srv.Close()

	store := newMemStore()
	fileID := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    fileID,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/encrypted.bin",
		SKey:      skeyHex,
		Ext:       "jpg",
		Status:    StatusPending,
	})

	mediaDir := t.TempDir()
	svc := NewService(context.Background(), Config{
		MediaDir:        mediaDir,
		Store:           store,
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})

	// 1. HEAD must NEVER trigger upstream download
	headRec := httptest.NewRecorder()
	svc.ServeHTTP(headRec, httptest.NewRequest(http.MethodHead, "/files/"+fileID+".jpg", nil))
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD status=%d bodyLen=%d want 200 empty", headRec.Code, headRec.Body.Len())
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("HEAD triggered upstream download (%d hits)", upstreamHits.Load())
	}

	// 2. Launch request #0 FIRST and wait until it initiates upstream download; then launch
	// requests #1..#4 to join the same singleflight, cancel request #0, and release upstream.
	// Background download MUST continue and requests #1..#4 MUST succeed with 206 Partial Content.
	req1Ctx, cancelReq1 := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	results := make([]*httptest.ResponseRecorder, 5)
	startReq := func(idx int, ctx context.Context) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/files/"+fileID+".jpg", nil).WithContext(ctx)
			req.Header.Set("Range", "bytes=0-1023")
			rr := httptest.NewRecorder()
			svc.ServeHTTP(rr, req)
			results[idx] = rr
		}()
	}

	startReq(0, req1Ctx)
	select {
	case <-downloadStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for download to start")
	}
	for i := 1; i < 5; i++ {
		startReq(i, context.Background())
	}
	time.Sleep(20 * time.Millisecond)
	cancelReq1()
	time.Sleep(20 * time.Millisecond)
	close(releaseDownload)
	wg.Wait()

	if hits := upstreamHits.Load(); hits != 1 {
		t.Fatalf("singleflight expected exactly 1 upstream download, got %d", hits)
	}
	for i := 1; i < 5; i++ {
		rr := results[i]
		if rr.Code != http.StatusPartialContent {
			t.Fatalf("req[%d] status=%d want 206", i, rr.Code)
		}
		if !bytes.Equal(rr.Body.Bytes(), plain[:1024]) {
			t.Fatalf("req[%d] range body mismatch (len=%d)", i, rr.Body.Len())
		}
	}

	// Verify cached file on disk has 0600 permission
	a, _ := store.GetAsset(context.Background(), fileID)
	st, err := os.Stat(a.LocalPath)
	if err != nil {
		t.Fatalf("cached file missing: %v", err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("cached media file perm=%o want 0600", st.Mode().Perm())
	}

	// Verify 416 Range Not Satisfiable on out-of-bounds range
	oobRec := httptest.NewRecorder()
	oobReq := httptest.NewRequest(http.MethodGet, "/files/"+fileID+".jpg", nil)
	oobReq.Header.Set("Range", "bytes=999999-1000000")
	svc.ServeHTTP(oobRec, oobReq)
	if oobRec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("out-of-bounds range status=%d want 416", oobRec.Code)
	}

	// Verify 304 Not Modified via If-Modified-Since
	imsRec := httptest.NewRecorder()
	imsReq := httptest.NewRequest(http.MethodGet, "/files/"+fileID+".jpg", nil)
	imsReq.Header.Set("If-Modified-Since", st.ModTime().UTC().Add(time.Minute).Format(http.TimeFormat))
	svc.ServeHTTP(imsRec, imsReq)
	if imsRec.Code != http.StatusNotModified {
		t.Fatalf("If-Modified-Since status=%d want 304", imsRec.Code)
	}
}

func TestHandler_403RefreshOnce_AndClientWaitTimeout503(t *testing.T) {
	plain := makeSyntheticJPEG(2048)
	cipherBytes, skeyHex := encryptTestAESGCM(t, plain)

	var srvCalls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srvCalls.Add(1)
		if r.URL.Path == "/expired.bin" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.URL.Path == "/slow.bin" {
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(cipherBytes)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(cipherBytes)
	}))
	defer srv.Close()

	store := newMemStore()
	fileID := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    fileID,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/expired.bin",
		SKey:      skeyHex,
		Ext:       "jpg",
		Status:    StatusPending,
	})

	var refreshed atomic.Int32
	svcRefresh := NewService(context.Background(), Config{
		MediaDir: t.TempDir(),
		Store:    store,
		Refresher: func(_ context.Context, _ *AssetRecord) (string, string, error) {
			refreshed.Add(1)
			return "https://p3-sign.douyinpic.com/fresh.bin", skeyHex, nil
		},
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})

	// 403 triggers refresher once and succeeds on retry (without tight client wait cap)
	rec := httptest.NewRecorder()
	svcRefresh.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/files/"+fileID+".jpg", nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), plain) {
		t.Fatalf("after 403 refresh: status=%d len=%d want 200 len=%d", rec.Code, rec.Body.Len(), len(plain))
	}
	if refreshed.Load() != 1 {
		t.Fatalf("expected refresher called once, got %d", refreshed.Load())
	}

	// Dedicated service with short ClientWaitTimeout to test 503 wait-timeout & background completion
	svc := NewService(context.Background(), Config{
		MediaDir:          t.TempDir(),
		Store:             store,
		ClientWaitTimeout: 40 * time.Millisecond,
		TestDialContext:   tlsServerDialer(srv),
		TestTLSConfig:     testServerTLSConfig(srv),
	})

	// 403 + refresher returns ErrAuthExpired -> HTTP 503 with channel.action_required
	authID := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    authID,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/expired.bin",
		SKey:      skeyHex,
		Ext:       "jpg",
		Status:    StatusPending,
	})
	svcAuth := NewService(context.Background(), Config{
		MediaDir: t.TempDir(),
		Store:    store,
		Refresher: func(context.Context, *AssetRecord) (string, string, error) {
			return "", "", douyin.ErrAuthExpired
		},
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})
	recAuth := httptest.NewRecorder()
	svcAuth.ServeHTTP(recAuth, httptest.NewRequest(http.MethodGet, "/files/"+authID+".jpg", nil))
	if recAuth.Code != http.StatusServiceUnavailable {
		t.Fatalf("auth expired status=%d want 503", recAuth.Code)
	}
	var errResp map[string]any
	if err := json.Unmarshal(recAuth.Body.Bytes(), &errResp); err != nil || errResp["code"] != "channel.action_required" {
		t.Fatalf("expected channel.action_required payload, got %s", recAuth.Body.String())
	}

	// Slow upstream exceeding ClientWaitTimeout returns retryable 503 while background fetch completes!
	slowID := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    slowID,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/slow.bin",
		SKey:      skeyHex,
		Ext:       "jpg",
		Status:    StatusPending,
	})
	recSlow := httptest.NewRecorder()
	svc.ServeHTTP(recSlow, httptest.NewRequest(http.MethodGet, "/files/"+slowID+".jpg", nil))
	if recSlow.Code != http.StatusServiceUnavailable {
		t.Fatalf("wait timeout status=%d want 503", recSlow.Code)
	}
	// After background fetch finishes, subsequent GET hits local cache immediately with 200
	time.Sleep(250 * time.Millisecond)
	recRetry := httptest.NewRecorder()
	svc.ServeHTTP(recRetry, httptest.NewRequest(http.MethodGet, "/files/"+slowID+".jpg", nil))
	if recRetry.Code != http.StatusOK || !bytes.Equal(recRetry.Body.Bytes(), plain) {
		t.Fatalf("retry after background completion: status=%d want 200", recRetry.Code)
	}
}

func TestResolveFiles_AndRetentionPolicy_AndNoSecretLeak(t *testing.T) {
	mediaDir := t.TempDir()
	store := newMemStore()

	// Seed a chat image (must NOT be evicted by default) and 2 avatars exceeding tiny LRU cap
	imgID := id.NewTypeID("file")
	av1ID := id.NewTypeID("file")
	av2ID := id.NewTypeID("file")
	av3ID := id.NewTypeID("file")

	writeFile := func(name string, sz int) string {
		p := filepath.Join(mediaDir, name)
		_ = os.WriteFile(p, bytes.Repeat([]byte("x"), sz), 0o600)
		return p
	}
	secretSKey := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	now := time.Now().UTC()
	store.Put(AssetRecord{FileID: imgID, Kind: "image", OriginURL: "https://p3-sign.douyinpic.com/secret?sig=999", SKey: secretSKey, LocalPath: writeFile(imgID+".jpg", 1024), SizeBytes: 1024, Status: StatusCached, LastAccessedAt: now.Add(-10 * time.Hour).UnixMilli()})
	store.Put(AssetRecord{FileID: av1ID, Kind: "avatar", OriginURL: "https://p3-sign.douyinpic.com/av1.jpg", LocalPath: writeFile(av1ID+".jpg", 600), SizeBytes: 600, Status: StatusCached, LastAccessedAt: now.Add(-3 * time.Hour).UnixMilli()})
	store.Put(AssetRecord{FileID: av2ID, Kind: "avatar", OriginURL: "https://p3-sign.douyinpic.com/av2.jpg", LocalPath: writeFile(av2ID+".jpg", 600), SizeBytes: 600, Status: StatusCached, LastAccessedAt: now.Add(-2 * time.Hour).UnixMilli()})

	// New avatar triggers LRU eviction with AvatarCoverMaxBytes=1000
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(makeSyntheticJPEG(600))
	}))
	defer srv.Close()
	store.Put(AssetRecord{FileID: av3ID, Kind: "avatar", OriginURL: "https://p3-sign.douyinpic.com/av3.jpg", Ext: "jpg", Status: StatusPending})

	svc := NewService(context.Background(), Config{
		MediaDir:            mediaDir,
		Store:               store,
		AvatarCoverMaxBytes: 1000,
		TestDialContext:     tlsServerDialer(srv),
		TestTLSConfig:       testServerTLSConfig(srv),
	})

	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/files/"+av3ID+".jpg", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("av3 GET status=%d want 200", rec.Code)
	}

	// Oldest avatars evicted until <= 1000 bytes, but chat image MUST remain intact!
	imgRec, _ := store.GetAsset(context.Background(), imgID)
	if imgRec.Status != StatusCached {
		t.Fatalf("chat image was evicted! status=%s", imgRec.Status)
	}
	av1Rec, _ := store.GetAsset(context.Background(), av1ID)
	if av1Rec.Status == StatusCached {
		t.Fatalf("oldest avatar should have been LRU evicted")
	}

	// ResolveFiles returns empty URL for known assets (no CDN URL / no skey), not_found for unknown, invalid for malformed
	knownRef := "media://" + imgID + ".jpg"
	unknownRef := "media://" + id.NewTypeID("file") + ".jpg"
	resp := svc.ResolveFiles(context.Background(), model.FileResolveRequest{
		Refs: []string{knownRef, unknownRef, "not-a-media-ref"},
	})
	if len(resp.Items) != 3 {
		t.Fatalf("expected 3 resolve items, got %d", len(resp.Items))
	}
	if resp.Items[0].URL != "" || resp.Items[0].Error != "" {
		t.Fatalf("known file should return empty URL & empty error, got %+v", resp.Items[0])
	}
	if resp.Items[1].Error != model.FileErrorNotFound {
		t.Fatalf("unknown file error=%q want not_found", resp.Items[1].Error)
	}
	if resp.Items[2].Error != model.FileErrorInvalid {
		t.Fatalf("malformed ref error=%q want invalid", resp.Items[2].Error)
	}

	// AssetRecord redaction check
	if s := fmt.Sprintf("%v %#v", imgRec, imgRec); strings.Contains(s, secretSKey) || strings.Contains(s, "sig=999") {
		t.Fatalf("AssetRecord leaked secret: %s", s)
	}
}

func TestHandler_OversizedBodyRejected(t *testing.T) {
	var hit atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit.Add(1)
		w.WriteHeader(http.StatusOK)
		// Stream more than forward limit (16 MiB)
		chunk := bytes.Repeat([]byte("A"), 1<<20)
		for range 17 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	store := newMemStore()
	fid := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    fid,
		Kind:      "forward",
		OriginURL: "https://p3-sign.douyinpic.com/huge-forward.bin",
		Status:    StatusPending,
	})
	svc := NewService(context.Background(), Config{
		MediaDir:        t.TempDir(),
		Store:           store,
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})
	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/files/"+fid+".bin", nil))
	if rec.Code != http.StatusBadGateway || hit.Load() != 1 {
		t.Fatalf("expected oversized forward (>16MiB) to be rejected with 502 after hitting server, got code=%d hits=%d", rec.Code, hit.Load())
	}
	if MaxBodyBytes("image") != 50<<20 || MaxBodyBytes("forward") != 16<<20 || MaxBodyBytes("video") != 512<<20 {
		t.Fatalf("unexpected body caps: image=%d forward=%d video=%d", MaxBodyBytes("image"), MaxBodyBytes("forward"), MaxBodyBytes("video"))
	}
	_ = io.Discard
}

func TestM8_EncodedFilenamesWithPercentAndHashInGETAndHEAD(t *testing.T) {
	mediaDir := t.TempDir()
	store := newMemStore()
	fileID := id.NewTypeID("file")
	plain := makeSyntheticJPEG(512)
	localPath := filepath.Join(mediaDir, fileID+".jpg")
	if err := os.WriteFile(localPath, plain, 0o600); err != nil {
		t.Fatal(err)
	}
	store.Put(AssetRecord{
		FileID:    fileID,
		Kind:      "image",
		MIMEType:  "image/jpeg",
		Ext:       "jpg",
		SizeBytes: int64(len(plain)),
		LocalPath: localPath,
		Status:    StatusCached,
	})

	svc := NewService(context.Background(), Config{
		MediaDir: mediaDir,
		Store:    store,
	})

	for _, encodedName := range []string{"100%25.jpg", "test%231.jpg"} {
		path := "/files/" + fileID + ".jpg/" + encodedName
		// GET
		rr := httptest.NewRecorder()
		svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		if rr.Code != http.StatusOK || !bytes.Equal(rr.Body.Bytes(), plain) {
			t.Fatalf("GET %s: status=%d len=%d want 200 len=%d", path, rr.Code, rr.Body.Len(), len(plain))
		}
		// HEAD
		hr := httptest.NewRecorder()
		svc.ServeHTTP(hr, httptest.NewRequest(http.MethodHead, path, nil))
		if hr.Code != http.StatusOK || hr.Body.Len() != 0 {
			t.Fatalf("HEAD %s: status=%d bodyLen=%d want 200 empty", path, hr.Code, hr.Body.Len())
		}
	}
}

func TestM9_ErrorResponsesUseJSONEnvelopeAndHEADHasEmptyBody(t *testing.T) {
	slowDone := make(chan struct{})
	slowExited := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/gone":
			w.WriteHeader(http.StatusGone)
		case "/slow":
			defer close(slowExited)
			<-slowDone
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeSyntheticJPEG(256))
		}
	}))
	defer srv.Close()

	store := newMemStore()
	goneID := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    goneID,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/gone",
		Ext:       "jpg",
		Status:    StatusPending,
	})
	slowID := id.NewTypeID("file")
	store.Put(AssetRecord{
		FileID:    slowID,
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/slow",
		Ext:       "jpg",
		Status:    StatusPending,
	})

	svcCtx, cancelSvc := context.WithCancel(context.Background())
	svc := NewService(svcCtx, Config{
		MediaDir:          t.TempDir(),
		Store:             store,
		ClientWaitTimeout: 150 * time.Millisecond,
		TestDialContext:   tlsServerDialer(srv),
		TestTLSConfig:     testServerTLSConfig(srv),
	})

	assertJSONError := func(t *testing.T, rr *httptest.ResponseRecorder, wantStatus int) map[string]any {
		t.Helper()
		if rr.Code != wantStatus {
			t.Fatalf("status=%d want %d (body=%s)", rr.Code, wantStatus, rr.Body.String())
		}
		if ct := rr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("Content-Type=%q want application/json", ct)
		}
		var obj map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &obj); err != nil {
			t.Fatalf("error body is not valid JSON (%v): %q", err, rr.Body.String())
		}
		if code, _ := obj["code"].(string); code == "" {
			t.Fatalf("JSON error envelope missing non-empty code: %v", obj)
		}
		return obj
	}

	// 404 on unknown valid file ID (GET -> JSON envelope, HEAD -> empty body)
	missingID := id.NewTypeID("file")
	rr404 := httptest.NewRecorder()
	svc.ServeHTTP(rr404, httptest.NewRequest(http.MethodGet, "/files/"+missingID+".jpg", nil))
	assertJSONError(t, rr404, http.StatusNotFound)

	hr404 := httptest.NewRecorder()
	svc.ServeHTTP(hr404, httptest.NewRequest(http.MethodHead, "/files/"+missingID+".jpg", nil))
	if hr404.Code != http.StatusNotFound || hr404.Body.Len() != 0 {
		t.Fatalf("HEAD 404: status=%d bodyLen=%d want 404 empty", hr404.Code, hr404.Body.Len())
	}

	// 410 on expired upstream
	rr410 := httptest.NewRecorder()
	svc.ServeHTTP(rr410, httptest.NewRequest(http.MethodGet, "/files/"+goneID+".jpg", nil))
	assertJSONError(t, rr410, http.StatusGone)

	// 503 wait timeout -> JSON envelope + Retry-After header
	rr503 := httptest.NewRecorder()
	svc.ServeHTTP(rr503, httptest.NewRequest(http.MethodGet, "/files/"+slowID+".jpg", nil))
	assertJSONError(t, rr503, http.StatusServiceUnavailable)
	if rr503.Header().Get("Retry-After") == "" {
		t.Fatalf("wait timeout 503 missing Retry-After header")
	}

	// Cancel service context and unblock handler before TempDir cleanup runs
	cancelSvc()
	close(slowDone)
	<-slowExited
}

type countingCachedSizeStore struct {
	*memStore
	cachedBytesCalls   atomic.Int64
	listEvictableCalls atomic.Int64
}

func (c *countingCachedSizeStore) CachedBytesByKinds(_ context.Context, kinds []string) (int64, error) {
	c.cachedBytesCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	allowed := map[string]bool{}
	for _, k := range kinds {
		allowed[k] = true
	}
	var total int64
	for _, a := range c.assets {
		if a.Status == StatusCached && (len(allowed) == 0 || allowed[a.Kind]) {
			total += a.SizeBytes
		}
	}
	return total, nil
}

func (c *countingCachedSizeStore) ListEvictableAssets(ctx context.Context, kinds []string) ([]AssetRecord, error) {
	c.listEvictableCalls.Add(1)
	return c.memStore.ListEvictableAssets(ctx, kinds)
}

func TestEviction_BelowCapSkipsListEvictableAssets(t *testing.T) {
	ctx := context.Background()
	mediaDir := t.TempDir()
	st := &countingCachedSizeStore{memStore: newMemStore()}
	svc := NewService(ctx, Config{MediaDir: mediaDir, Store: st, AvatarCoverMaxBytes: 1000})

	seed := func(id string, sz int64, ts int64) {
		p := filepath.Join(mediaDir, id+".jpg")
		if err := os.WriteFile(p, make([]byte, sz), 0o600); err != nil {
			t.Fatal(err)
		}
		st.Put(AssetRecord{FileID: id, Kind: "avatar", Status: StatusCached, LocalPath: p, SizeBytes: sz, LastAccessedAt: ts})
	}
	seed("av_1", 200, time.Unix(1700000000, 0).UnixMilli())
	seed("av_2", 200, time.Unix(1700000010, 0).UnixMilli())

	svc.maybeEvict(ctx, "avatar", "av_2")
	if st.cachedBytesCalls.Load() != 1 || st.listEvictableCalls.Load() != 0 {
		t.Fatalf("below cap: cachedBytesCalls=%d listEvictableCalls=%d want 1, 0", st.cachedBytesCalls.Load(), st.listEvictableCalls.Load())
	}

	seed("av_3", 900, time.Unix(1700000030, 0).UnixMilli())
	svc.maybeEvict(ctx, "avatar", "av_3")
	if st.listEvictableCalls.Load() != 1 {
		t.Fatalf("over cap: listEvictableCalls=%d want 1", st.listEvictableCalls.Load())
	}
	for _, tc := range []struct {
		id   string
		want string
	}{{"av_1", StatusPending}, {"av_2", StatusPending}, {"av_3", StatusCached}} {
		if a, _ := st.GetAsset(ctx, tc.id); a.Status != tc.want {
			t.Fatalf("%s status=%s want %s", tc.id, a.Status, tc.want)
		}
	}
}
