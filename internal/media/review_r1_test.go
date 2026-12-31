package media

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func encryptChunksForTest(t *testing.T, plain []byte, key []byte, chunkSize uint32) []byte {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	hdr := make([]byte, 256)
	copy(hdr[0:16], []byte("aes256gcm-chunks"))
	binary.LittleEndian.PutUint32(hdr[24:28], chunkSize)

	out := append([]byte(nil), hdr...)
	if len(plain) == 0 {
		nonce := make([]byte, 12)
		_, _ = rand.Read(nonce)
		ct := gcm.Seal(nil, nonce, nil, nil)
		out = append(out, nonce...)
		out = append(out, ct...)
		return out
	}
	for off := 0; off < len(plain); off += int(chunkSize) {
		end := min(off+int(chunkSize), len(plain))
		nonce := make([]byte, 12)
		_, _ = rand.Read(nonce)
		ct := gcm.Seal(nil, nonce, plain[off:end], nil)
		out = append(out, nonce...)
		out = append(out, ct...)
	}
	return out
}

func makeMinimalWebP(t *testing.T) []byte {
	t.Helper()
	// Minimal valid RIFF....WEBP header recognized by SniffMagic as image/webp.
	b := []byte("RIFF\x10\x00\x00\x00WEBPVP8 \x04\x00\x00\x00\x00\x00\x00\x00")
	return b
}

// M5 (media side): OpenLocalFile / downloadWithCap must NEVER leak raw CDN URL or query params on transport error.
func TestReviewR1_M5_DownloadTransportErrorRedactsURL(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	a, err := st.EnsureMediaAsset(context.Background(), store.MediaAsset{
		SourceKey: "image:m5",
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/private/img.jpg?x-signature=SECRET_MARKER_XYZ",
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}

	svc := NewService(context.Background(), Config{
		MediaDir: dir,
		Store:    st,
		TestResolveIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		TestDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return nil, errors.New("synthetic dial offline")
		},
	})

	_, _, err = svc.OpenLocalFile(context.Background(), a.FileID)
	if err == nil {
		t.Fatalf("expected OpenLocalFile error when dial fails")
	}
	if strings.Contains(err.Error(), "douyinpic.com") || strings.Contains(err.Error(), "SECRET_MARKER_XYZ") || strings.Contains(err.Error(), "https://") {
		t.Fatalf("OpenLocalFile leaked private CDN URL/query in error: %v", err)
	}
}

// M7: Truncated aes256gcm-chunks file (missing trailing chunk) must NOT be cached when data_size disagrees.
func TestReviewR1_M7_ChunkedFileVerifiesExpectedSize(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	skeyHex := hex.EncodeToString(key)

	// Full plaintext: 2061 bytes (2 full 1024-byte chunks + 13-byte final chunk).
	fullPlain := make([]byte, 2061)
	for i := range fullPlain {
		fullPlain[i] = byte('A' + (i % 26))
	}
	fullCipher := encryptChunksForTest(t, fullPlain, key, 1024)
	// Truncate the entire 3rd chunk: 256 header + 2 * (12 + 1024 + 16) = 2360 bytes.
	truncatedCipher := fullCipher[:256+2*(12+1024+16)]

	// Also prepare a valid 0-byte empty file.
	emptyCipher := encryptChunksForTest(t, nil, key, 1024)

	var serveTruncated atomic.Bool
	serveTruncated.Store(true)

	cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/file-2061.bin":
			if serveTruncated.Load() {
				_, _ = w.Write(truncatedCipher)
			} else {
				_, _ = w.Write(fullCipher)
			}
		case "/file-empty.bin":
			_, _ = w.Write(emptyCipher)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdn.Close()
	cdnAddr := strings.TrimPrefix(cdn.URL, "https://")

	ctx := context.Background()
	// Seed conversation and messages with raw_json containing data_size (like cmd=301).
	if err := st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1:2", ShortID: 10, ConvType: 1}}, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, err = st.UpsertConversationMessages(ctx, "0:1:1:2", []store.Message{
		{
			ServerID: "501", ConvID: "0:1:1:2", MsgType: "file", AweType: 15001, Visible: true,
			RawJSON: `{"aweType":15001,"name":"report.txt","data_size":2061,"skey":"` + skeyHex + `","uri":"tos-cn-o/r1"}`,
		},
		{
			ServerID: "502", ConvID: "0:1:1:2", MsgType: "file", AweType: 15001, Visible: true,
			RawJSON: `{"aweType":15001,"name":"empty.txt","data_size":0,"skey":"` + skeyHex + `","uri":"tos-cn-o/r2"}`,
		},
	}, store.CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}

	fileAsset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey:   "file:501",
		Kind:        "file",
		ConvID:      "0:1:1:2",
		MsgServerID: "501",
		TOSKey:      "tos-cn-o/r1",
		SKey:        skeyHex,
		Ext:         "txt",
	})
	if err != nil {
		t.Fatal(err)
	}
	emptyAsset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey:   "file:502",
		Kind:        "file",
		ConvID:      "0:1:1:2",
		MsgServerID: "502",
		TOSKey:      "tos-cn-o/r2",
		SKey:        skeyHex,
		Ext:         "txt",
	})
	if err != nil {
		t.Fatal(err)
	}

	svc := NewService(ctx, Config{
		MediaDir: dir,
		Store:    st,
		FileURLResolver: func(ctx context.Context, convID, msgServerID, tosKey string) (string, error) {
			if msgServerID == "502" {
				return "https://lf3-im-files-sign.douyinstatic.com/file-empty.bin", nil
			}
			return "https://lf3-im-files-sign.douyinstatic.com/file-2061.bin", nil
		},
		TestResolveIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		TestDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", cdnAddr)
		},
		TestTLSConfig: &tls.Config{InsecureSkipVerify: true},
	})

	// 1. Truncated response MUST fail and MUST NOT cache!
	if _, err := svc.EnsureCached(ctx, fileAsset); err == nil {
		t.Fatalf("expected truncated file (2048 vs expected 2061) to fail, got nil")
	}
	afterTrunc, _ := st.GetAsset(ctx, fileAsset.FileID)
	if afterTrunc.Status == StatusCached {
		t.Fatalf("truncated file must NOT be marked cached")
	}

	// 2. Full response succeeds and caches full 2061 bytes.
	serveTruncated.Store(false)
	cached, err := svc.EnsureCached(ctx, afterTrunc)
	if err != nil {
		t.Fatalf("full file EnsureCached failed: %v", err)
	}
	if cached.SizeBytes != 2061 {
		t.Fatalf("cached.SizeBytes=%d, want 2061", cached.SizeBytes)
	}

	// 3. Legitimate 0-byte empty file succeeds.
	cachedEmpty, err := svc.EnsureCached(ctx, emptyAsset)
	if err != nil {
		t.Fatalf("valid 0-byte empty file should succeed, got %v", err)
	}
	if cachedEmpty.SizeBytes != 0 {
		t.Fatalf("empty file SizeBytes=%d, want 0", cachedEmpty.SizeBytes)
	}
}

// M8: (1) Re-signed image returning 503 must fall back to inline_pic WebP (and NOT persist bad URL before download);
// (2) Without inline_pic, transient resign ErrDegraded must NOT mark StatusExpired (410) so retry succeeds.
func TestReviewR1_M8_Resign503InlineFallbackAndTransientNotExpired(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	webpBytes := makeMinimalWebP(t)
	cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/old-403.jpg":
			w.WriteHeader(http.StatusForbidden)
		case "/resigned-503.jpg":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/resigned-ok.jpg":
			w.Header().Set("Content-Type", "image/webp")
			_, _ = w.Write(webpBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdn.Close()
	cdnAddr := strings.TrimPrefix(cdn.URL, "https://")

	ctx := context.Background()

	// Case 1: Old URL 403 -> refresher returns same URL -> resign returns 503 URL -> MUST fall back to inline_pic!
	a1, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "image:m8-inline",
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/old-403.jpg",
		TOSKey:    "tos-cn-o/img-inline",
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}

	var resignCalls1 atomic.Int32
	svc1 := NewService(ctx, Config{
		MediaDir: dir,
		Store:    st,
		Refresher: func(ctx context.Context, asset *AssetRecord) (string, string, error) {
			return asset.OriginURL, "", nil
		},
		ImageResigner: func(ctx context.Context, tosKey string) (string, error) {
			resignCalls1.Add(1)
			return "https://p3-sign.douyinpic.com/resigned-503.jpg", nil
		},
		InlineFallback: func(ctx context.Context, asset *AssetRecord) ([]byte, error) {
			return webpBytes, nil
		},
		TestResolveIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		TestDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", cdnAddr)
		},
		TestTLSConfig: &tls.Config{InsecureSkipVerify: true},
	})

	rec1 := httptest.NewRecorder()
	svc1.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/files/"+a1.FileID+".jpg", nil))
	if rec1.Code != http.StatusOK {
		t.Fatalf("case 1: expected 200 inline_pic fallback when resigned URL 503s, got %d (%s)", rec1.Code, rec1.Body.String())
	}
	if rec1.Body.Len() != len(webpBytes) {
		t.Fatalf("case 1: expected %d inline webp bytes, got %d", len(webpBytes), rec1.Body.Len())
	}

	// Case 2: No inline_pic, old URL 403, resign fails transiently with ErrDegraded -> MUST NOT mark StatusExpired (410);
	// HEAD returns 200 (not 410) and second GET retries resign and returns 200!
	a2, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "image:m8-transient",
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/old-403.jpg",
		TOSKey:    "tos-cn-o/img-transient",
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}

	var resignCalls2 atomic.Int32
	svc2 := NewService(ctx, Config{
		MediaDir: dir,
		Store:    st,
		ImageResigner: func(ctx context.Context, tosKey string) (string, error) {
			if resignCalls2.Add(1) == 1 {
				return "", douyin.ErrDegraded
			}
			return "https://p3-sign.douyinpic.com/resigned-ok.jpg", nil
		},
		TestResolveIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		TestDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", cdnAddr)
		},
		TestTLSConfig: &tls.Config{InsecureSkipVerify: true},
	})

	rec2a := httptest.NewRecorder()
	svc2.ServeHTTP(rec2a, httptest.NewRequest(http.MethodGet, "/files/"+a2.FileID+".jpg", nil))
	if rec2a.Code == http.StatusGone {
		t.Fatalf("case 2: transient resign ErrDegraded must NOT return 410 Gone")
	}
	if rec2a.Code != http.StatusBadGateway {
		t.Fatalf("case 2: expected 502 on transient resign failure, got %d", rec2a.Code)
	}
	afterTransient, _ := st.GetAsset(ctx, a2.FileID)
	if afterTransient.Status == StatusExpired {
		t.Fatalf("case 2: transient resign error must NOT mark StatusExpired")
	}
	recHead := httptest.NewRecorder()
	svc2.ServeHTTP(recHead, httptest.NewRequest(http.MethodHead, "/files/"+a2.FileID+".jpg", nil))
	if recHead.Code != http.StatusOK {
		t.Fatalf("case 2: HEAD after transient error should be 200 (retryable), got %d", recHead.Code)
	}
	rec2b := httptest.NewRecorder()
	svc2.ServeHTTP(rec2b, httptest.NewRequest(http.MethodGet, "/files/"+a2.FileID+".jpg", nil))
	if rec2b.Code != http.StatusOK {
		t.Fatalf("case 2: second GET after resign recovers should return 200, got %d (%s)", rec2b.Code, rec2b.Body.String())
	}
}

// M17 (media side): CacheLocalBytes must enforce GlobalMaxBytes eviction budget.
func TestReviewR1_M17_CacheLocalBytesEnforcesGlobalBudget(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	svc := NewService(ctx, Config{
		MediaDir:       dir,
		Store:          st,
		GlobalMaxBytes: 1024,
	})

	payload := make([]byte, 700)
	for i := range payload {
		payload[i] = 'x'
	}

	var fileIDs []string
	for i := 0; i < 3; i++ {
		a, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
			SourceKey: "file:m17:" + string(rune('a'+i)),
			Kind:      "file",
			Ext:       "bin",
		})
		if err != nil {
			t.Fatal(err)
		}
		fileIDs = append(fileIDs, a.FileID)
		if err := svc.CacheLocalBytes(ctx, a.FileID, "bin", "application/octet-stream", payload); err != nil {
			t.Fatalf("CacheLocalBytes(%d) failed: %v", i, err)
		}
		time.Sleep(2 * time.Millisecond)
	}

	total, err := st.CachedMediaBytesByKinds(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if total > 1024 {
		t.Fatalf("cached bytes=%d exceeds GlobalMaxBytes=1024", total)
	}
	// Oldest files should have been evicted from disk too.
	if _, err := os.Stat(filepath.Join(dir, fileIDs[0]+".bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected evicted oldest file %s to be removed from disk", fileIDs[0])
	}
}
