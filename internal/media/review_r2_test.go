package media

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func encryptImageGCMForR2Test(t *testing.T, plain, key []byte) []byte {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, 12)
	_, _ = rand.Read(nonce)
	return append(nonce, gcm.Seal(nil, nonce, plain, nil)...)
}

// R2-M7: When raw_json has data_size=0 and size=2061, expectedFileSize must match normalize.go
// and use size=2061 so truncated 2048 B files are rejected (while 2061 B full & 0 B empty succeed).
func TestReviewR2_M7_ExpectedFileSizeMatchesNormalizeFallback(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 7)
	}
	skeyHex := hex.EncodeToString(key)

	fullPlain := make([]byte, 2061)
	for i := range fullPlain {
		fullPlain[i] = byte('a' + (i % 26))
	}
	fullCipher := encryptChunksForTest(t, fullPlain, key, 1024)
	truncatedCipher := fullCipher[:256+2*(12+1024+16)]

	for _, tc := range []struct {
		name    string
		rawJSON string
	}{
		{
			name:    "data_size_zero_with_positive_size",
			rawJSON: `{"aweType":15001,"name":"doc.txt","data_size":0,"size":2061,"skey":"` + skeyHex + `","uri":"tos-cn-o/r2m7-1"}`,
		},
		{
			name:    "only_size_positive",
			rawJSON: `{"aweType":15001,"name":"doc.txt","size":2061,"skey":"` + skeyHex + `","uri":"tos-cn-o/r2m7-2"}`,
		},
		{
			name:    "only_data_size_positive",
			rawJSON: `{"aweType":15001,"name":"doc.txt","data_size":2061,"skey":"` + skeyHex + `","uri":"tos-cn-o/r2m7-3"}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			st, err := store.Open(filepath.Join(dir, "douyin.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			var serveTruncated atomic.Bool
			serveTruncated.Store(true)
			cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if serveTruncated.Load() {
					_, _ = w.Write(truncatedCipher)
				} else {
					_, _ = w.Write(fullCipher)
				}
			}))
			defer cdn.Close()
			cdnAddr := strings.TrimPrefix(cdn.URL, "https://")

			ctx := context.Background()
			_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1:2", ShortID: 10, ConvType: 1}}, nil, nil, nil)
			_, err = st.UpsertConversationMessages(ctx, "0:1:1:2", []store.Message{{
				ServerID: "601", ConvID: "0:1:1:2", MsgType: "file", AweType: 15001, Visible: true, RawJSON: tc.rawJSON,
			}}, store.CoverageUpdate{})
			if err != nil {
				t.Fatal(err)
			}

			asset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
				SourceKey:   "file:601",
				Kind:        "file",
				ConvID:      "0:1:1:2",
				MsgServerID: "601",
				TOSKey:      "tos-cn-o/r2m7",
				SKey:        skeyHex,
				Ext:         "txt",
				SizeBytes:   2061,
			})
			if err != nil {
				t.Fatal(err)
			}

			svc := NewService(ctx, Config{
				MediaDir: dir,
				Store:    st,
				FileURLResolver: func(ctx context.Context, convID, msgServerID, tosKey string) (string, error) {
					return "https://lf3-im-files-sign.douyinstatic.com/file.bin", nil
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
			svc.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/files/"+asset.FileID+".txt", nil))
			if rec1.Code != http.StatusBadGateway {
				t.Fatalf("truncated file must return 502, got %d (len=%d)", rec1.Code, rec1.Body.Len())
			}
			afterTrunc, _ := st.GetAsset(ctx, asset.FileID)
			if afterTrunc.Status == StatusCached {
				t.Fatalf("truncated file must NOT be cached")
			}

			serveTruncated.Store(false)
			rec2 := httptest.NewRecorder()
			svc.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/files/"+asset.FileID+".txt", nil))
			if rec2.Code != http.StatusOK || rec2.Body.Len() != 2061 {
				t.Fatalf("full file expected 200 len=2061, got %d len=%d", rec2.Code, rec2.Body.Len())
			}
		})
	}
}

// R2-M8 (key rotation): Old URL 403 -> Refresher returns new URL (still 403) AND rotated newSKey ->
// ImageResigner returns new HD URL encrypted with newSKey -> MUST decrypt with newSKey and persist BOTH winning URL and newSKey!
func TestReviewR2_M8_KeyRotationPreservedAcrossRefreshToResign(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	oldKey := make([]byte, 32)
	newKey := make([]byte, 32)
	for i := range oldKey {
		oldKey[i] = byte(i + 1)
		newKey[i] = byte(i + 100)
	}
	oldKeyHex := hex.EncodeToString(oldKey)
	newKeyHex := hex.EncodeToString(newKey)

	webpPlain := makeMinimalWebP(t)
	newEncrypted := encryptImageGCMForR2Test(t, webpPlain, newKey)

	cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/old-403.jpg", "/refreshed-still-403.jpg":
			w.WriteHeader(http.StatusForbidden)
		case "/resigned-hd-newkey.jpg":
			_, _ = w.Write(newEncrypted)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdn.Close()
	cdnAddr := strings.TrimPrefix(cdn.URL, "https://")

	ctx := context.Background()
	asset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "image:r2m8-keyrot",
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/old-403.jpg",
		TOSKey:    "tos-cn-o/img-keyrot",
		SKey:      oldKeyHex,
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}

	svc := NewService(ctx, Config{
		MediaDir: dir,
		Store:    st,
		Refresher: func(ctx context.Context, a *AssetRecord) (string, string, error) {
			return "https://p3-sign.douyinpic.com/refreshed-still-403.jpg", newKeyHex, nil
		},
		ImageResigner: func(ctx context.Context, tosKey string) (string, error) {
			return "https://p3-sign.douyinpic.com/resigned-hd-newkey.jpg", nil
		},
		TestResolveIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		TestDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", cdnAddr)
		},
		TestTLSConfig: &tls.Config{InsecureSkipVerify: true},
	})

	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/files/"+asset.FileID+".jpg", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 after refresh key rotation -> resign download, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != len(webpPlain) {
		t.Fatalf("expected %d decrypted webp bytes, got %d", len(webpPlain), rec.Body.Len())
	}
	persisted, err := st.GetAsset(ctx, asset.FileID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.SKey != newKeyHex {
		t.Fatalf("persisted SKey=%q, want rotated newKeyHex %q", persisted.SKey, newKeyHex)
	}
	if persisted.OriginURL != "https://p3-sign.douyinpic.com/resigned-hd-newkey.jpg" {
		t.Fatalf("persisted OriginURL=%q, want resigned HD URL", persisted.OriginURL)
	}
}

// R2-M8 (refresh 503 + resign ErrDegraded -> retryable): Refresher returns 503 URL, 1st resign returns ErrDegraded,
// 2nd GET must retry and succeed once resign recovers!
func TestReviewR2_M8_Refresh503ThenResignDegradedRecoversOnRetry(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	webpPlain := makeMinimalWebP(t)
	cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/old-403.jpg":
			w.WriteHeader(http.StatusForbidden)
		case "/refreshed-503.jpg":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/resigned-ok.jpg":
			_, _ = w.Write(webpPlain)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdn.Close()
	cdnAddr := strings.TrimPrefix(cdn.URL, "https://")

	ctx := context.Background()
	asset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "image:r2m8-503",
		Kind:      "image",
		OriginURL: "https://p3-sign.douyinpic.com/old-403.jpg",
		TOSKey:    "tos-cn-o/img-503",
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}

	var resignCalls atomic.Int32
	svc := NewService(ctx, Config{
		MediaDir: dir,
		Store:    st,
		Refresher: func(ctx context.Context, a *AssetRecord) (string, string, error) {
			return "https://p3-sign.douyinpic.com/refreshed-503.jpg", "", nil
		},
		ImageResigner: func(ctx context.Context, tosKey string) (string, error) {
			if resignCalls.Add(1) == 1 {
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

	rec1 := httptest.NewRecorder()
	svc.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/files/"+asset.FileID+".jpg", nil))
	if rec1.Code != http.StatusBadGateway {
		t.Fatalf("first GET expected 502 on transient resign failure, got %d", rec1.Code)
	}

	rec2 := httptest.NewRecorder()
	svc.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/files/"+asset.FileID+".jpg", nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("second GET expected 200 after resign recovers, got %d (%s)", rec2.Code, rec2.Body.String())
	}
	if resignCalls.Load() < 2 {
		t.Fatalf("expected second GET to invoke ImageResigner again, got %d calls", resignCalls.Load())
	}
}
