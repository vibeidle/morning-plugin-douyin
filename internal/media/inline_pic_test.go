package media

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/vibeidle/morning/pkg/id"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
)

func syntheticWebPBytes() []byte {
	return []byte{
		'R', 'I', 'F', 'F', 0x10, 0x00, 0x00, 0x00,
		'W', 'E', 'B', 'P', 'V', 'P', '8', ' ',
		0x04, 0x00, 0x00, 0x00, 0x30, 0x01, 0x00, 0x9d,
	}
}

func newTestTLS403Service(t *testing.T, st *memStore, refresher URLRefresher, inlineFallback func(context.Context, *AssetRecord) ([]byte, error)) (*Service, string) {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	srvAddr := srv.Listener.Addr().String()
	tlsCfg := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsCfg.InsecureSkipVerify = true
	svc := NewService(context.Background(), Config{
		MediaDir:       t.TempDir(),
		Store:          st,
		Refresher:      refresher,
		InlineFallback: inlineFallback,
		TestDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, srvAddr)
		},
		TestTLSConfig: tlsCfg,
		TestResolveIP: func(context.Context, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		},
	})
	return svc, "https://p3-sign.douyinpic.com/expired/img.enc"
}

func TestInlineFallback_CDN403_UnchangedOrNotFoundRefresher_ServesPlainWebP(t *testing.T) {
	webp := syntheticWebPBytes()
	// Use a real 64-hex SKey so if AES-GCM decryption were mistakenly invoked on plaintext WebP, it would fail!
	fakeSKey := strings.Repeat("aa", 32)

	for _, tc := range []struct {
		name      string
		refresher URLRefresher
	}{
		{
			name: "refresher_returns_unchanged_url",
			refresher: func(_ context.Context, a *AssetRecord) (string, string, error) {
				return a.OriginURL, a.SKey, nil
			},
		},
		{
			name: "refresher_returns_not_found",
			refresher: func(_ context.Context, _ *AssetRecord) (string, string, error) {
				return "", "", ErrNotFound
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newMemStore()
			svc, originURL := newTestTLS403Service(t, st, tc.refresher, func(_ context.Context, _ *AssetRecord) ([]byte, error) {
				return webp, nil
			})
			fid := id.NewTypeID("file")
			st.Put(AssetRecord{
				FileID:      fid,
				SourceKey:   "image:" + fid,
				MsgServerID: "msg_1",
				ConvID:      "conv_1",
				Kind:        "image",
				OriginURL:   originURL,
				SKey:        fakeSKey,
				Ext:         "jpg",
				Status:      StatusPending,
			})

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/files/"+fid+".jpg", nil)
			svc.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d want 200 body=%s", rec.Code, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); ct != "image/webp" {
				t.Fatalf("Content-Type=%q want image/webp", ct)
			}
			if !bytes.Equal(rec.Body.Bytes(), webp) {
				t.Fatalf("body bytes mismatch: got %x want %x", rec.Body.Bytes(), webp)
			}
			cached, err := st.GetAsset(context.Background(), fid)
			if err != nil || cached.Status != StatusCached || cached.MIMEType != "image/webp" || cached.Ext != "webp" {
				t.Fatalf("unexpected cached asset metadata: %+v err=%v", cached, err)
			}
		})
	}
}

func TestInlineFallback_CDN403_AuthExpiredRefresher_StillReturns503ActionRequired(t *testing.T) {
	webp := syntheticWebPBytes()
	st := newMemStore()
	fallbackCalled := false
	svc, originURL := newTestTLS403Service(t, st,
		func(_ context.Context, _ *AssetRecord) (string, string, error) {
			return "", "", douyin.ErrAuthExpired
		},
		func(_ context.Context, _ *AssetRecord) ([]byte, error) {
			fallbackCalled = true
			return webp, nil
		},
	)
	fid := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:    fid,
		SourceKey: "image:" + fid,
		Kind:      "image",
		OriginURL: originURL,
		Ext:       "jpg",
		Status:    StatusPending,
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/files/"+fid+".jpg", nil)
	svc.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d want 503 body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if env["code"] != "channel.action_required" {
		t.Fatalf("code=%v want channel.action_required body=%s", env["code"], rec.Body.String())
	}
	if fallbackCalled {
		t.Fatalf("InlineFallback MUST NOT mask ErrAuthExpired")
	}
}

func TestInlineFallback_EmptyOriginURL_ServesPlainWebP(t *testing.T) {
	webp := syntheticWebPBytes()
	st := newMemStore()
	svc := NewService(context.Background(), Config{
		MediaDir: t.TempDir(),
		Store:    st,
		InlineFallback: func(_ context.Context, _ *AssetRecord) ([]byte, error) {
			return webp, nil
		},
	})
	fid := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:    fid,
		SourceKey: "image:" + fid,
		Kind:      "image",
		OriginURL: "",
		SKey:      strings.Repeat("bb", 32),
		Ext:       "webp",
		Status:    StatusPending,
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/files/"+fid+".webp", nil)
	svc.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200 body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "image/webp" {
		t.Fatalf("Content-Type=%q want image/webp", ct)
	}
	if !bytes.Equal(rec.Body.Bytes(), webp) {
		t.Fatalf("body bytes mismatch")
	}
}

func TestInlineFallback_CDN403_NoInlinePic_MarksExpired(t *testing.T) {
	st := newMemStore()
	svc, originURL := newTestTLS403Service(t, st,
		func(_ context.Context, a *AssetRecord) (string, string, error) {
			return a.OriginURL, a.SKey, nil
		},
		func(_ context.Context, _ *AssetRecord) ([]byte, error) {
			return nil, ErrNotFound
		},
	)
	fid := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:    fid,
		SourceKey: "image:" + fid,
		Kind:      "image",
		OriginURL: originURL,
		Ext:       "jpg",
		Status:    StatusPending,
	})

	_, err := svc.EnsureCached(context.Background(), &AssetRecord{
		FileID:    fid,
		SourceKey: "image:" + fid,
		Kind:      "image",
		OriginURL: originURL,
		Ext:       "jpg",
		Status:    StatusPending,
	})
	if !errors.Is(err, ErrExpired) {
		t.Fatalf("expected ErrExpired, got %v", err)
	}
	stored, _ := st.GetAsset(context.Background(), fid)
	if stored.Status != StatusExpired {
		t.Fatalf("expected StatusExpired, got %q", stored.Status)
	}
}
