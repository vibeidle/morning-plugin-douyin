package media

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/vibeidle/morning/pkg/id"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
)

func TestBugC_DouyinstaticAllowlistAndHTTPToHTTPSUpgrade(t *testing.T) {
	if !IsAllowedCDNHost("lf3-im-files-sign.douyinstatic.com") {
		t.Fatalf("expected lf3-im-files-sign.douyinstatic.com to be in CDN allowlist")
	}

	// ValidateHopURL must stay strictly HTTPS-only.
	uHTTP, _ := url.Parse("http://p3-aweme-im-img.byteimg.com/avatar.jpg")
	if err := ValidateHopURL(uHTTP); !errors.Is(err, ErrSSRFBlocked) {
		t.Fatalf("ValidateHopURL must reject http://, got %v", err)
	}

	// Existing DB row with http:// allowlisted CDN URL serves cleanly via HTTPS upgrade.
	plain := makeSyntheticJPEG(512)
	var seenScheme, seenHost string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenScheme = "https"
		seenHost = r.Host
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(plain)
	}))
	defer srv.Close()

	st := newMemStore()
	okID := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:    okID,
		Kind:      "avatar",
		OriginURL: "http://p3-aweme-im-img.byteimg.com/tos-cn-i-av/group.jpg",
		Ext:       "jpg",
		Status:    StatusPending,
	})
	evilID := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:    evilID,
		Kind:      "avatar",
		OriginURL: "http://evil.example.com/group.jpg",
		Ext:       "jpg",
		Status:    StatusPending,
	})
	userinfoID := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:    userinfoID,
		Kind:      "avatar",
		OriginURL: "http://user:pass@p3-aweme-im-img.byteimg.com/group.jpg",
		Ext:       "jpg",
		Status:    StatusPending,
	})

	svc := NewService(context.Background(), Config{
		MediaDir:        t.TempDir(),
		Store:           st,
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})

	rr := httptest.NewRecorder()
	svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/files/"+okID+".jpg", nil))
	if rr.Code != http.StatusOK || !bytes.Equal(rr.Body.Bytes(), plain) {
		t.Fatalf("allowlisted http:// upgrade failed: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if seenScheme != "https" || seenHost != "p3-aweme-im-img.byteimg.com" {
		t.Fatalf("unexpected upstream request: scheme=%q host=%q", seenScheme, seenHost)
	}

	rrEvil := httptest.NewRecorder()
	svc.ServeHTTP(rrEvil, httptest.NewRequest(http.MethodGet, "/files/"+evilID+".jpg", nil))
	if rrEvil.Code != http.StatusForbidden {
		t.Fatalf("non-allowlisted http:// must be blocked with 403, got %d", rrEvil.Code)
	}

	rrUser := httptest.NewRecorder()
	svc.ServeHTTP(rrUser, httptest.NewRequest(http.MethodGet, "/files/"+userinfoID+".jpg", nil))
	if rrUser.Code != http.StatusForbidden {
		t.Fatalf("userinfo http:// must be blocked with 403, got %d", rrUser.Code)
	}

	// Direct NormalizeCDNURL contract checks.
	if got := NormalizeCDNURL("http://p3-aweme-im-img.byteimg.com/a.jpg?x=1"); got != "https://p3-aweme-im-img.byteimg.com/a.jpg?x=1" {
		t.Fatalf("NormalizeCDNURL allowlisted http=%q", got)
	}
	if got := NormalizeCDNURL("http://evil.example.com/a.jpg"); got != "http://evil.example.com/a.jpg" {
		t.Fatalf("NormalizeCDNURL non-allowlisted should stay unchanged, got %q", got)
	}
	if got := NormalizeCDNURL("http://u:p@p3-aweme-im-img.byteimg.com/a.jpg"); got != "http://u:p@p3-aweme-im-img.byteimg.com/a.jpg" {
		t.Fatalf("NormalizeCDNURL userinfo should stay unchanged, got %q", got)
	}
}

func encryptTestAESGCMChunks(t *testing.T, plaintext []byte, chunkSize uint32) (payload []byte, skeyHex string) {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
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
	hdr := make([]byte, 256)
	copy(hdr[0:16], "aes256gcm-chunks")
	binary.LittleEndian.PutUint32(hdr[24:28], chunkSize)

	out := append([]byte(nil), hdr...)
	if len(plaintext) == 0 {
		nonce := make([]byte, 12)
		_, _ = rand.Read(nonce)
		out = append(out, nonce...)
		out = append(out, gcm.Seal(nil, nonce, nil, nil)...)
		return out, hex.EncodeToString(key)
	}
	for pos := 0; pos < len(plaintext); pos += int(chunkSize) {
		end := min(pos+int(chunkSize), len(plaintext))
		nonce := make([]byte, 12)
		if _, err := rand.Read(nonce); err != nil {
			t.Fatal(err)
		}
		out = append(out, nonce...)
		out = append(out, gcm.Seal(nil, nonce, plaintext[pos:end], nil)...)
	}
	return out, hex.EncodeToString(key)
}

func TestBugA_DecryptAESGCMChunks(t *testing.T) {
	t.Run("single_chunk_1MiB_header", func(t *testing.T) {
		plain := []byte("douyin audit test file content!\n")
		enc, skey := encryptTestAESGCMChunks(t, plain, 1<<20)
		got, err := DecryptAESGCMChunks(enc, skey)
		if err != nil {
			t.Fatalf("DecryptAESGCMChunks single chunk error: %v", err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatalf("plaintext mismatch: got %q want %q", got, plain)
		}
	})

	t.Run("multi_chunk_2_5_chunks", func(t *testing.T) {
		plain := make([]byte, 2560) // 2 full 1024B chunks + 1 final 512B chunk
		for i := range plain {
			plain[i] = byte((i*31 + 7) % 256)
		}
		enc, skey := encryptTestAESGCMChunks(t, plain, 1024)
		got, err := DecryptAESGCMChunks(enc, skey)
		if err != nil {
			t.Fatalf("DecryptAESGCMChunks 2.5 chunks error: %v", err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatalf("2.5-chunk plaintext mismatch (got %d want %d bytes)", len(got), len(plain))
		}

		// Corrupt GCM tag in chunk 2 -> must reject.
		corrupt := append([]byte(nil), enc...)
		corrupt[256+1024+12+16+5] ^= 0xFF
		if _, err := DecryptAESGCMChunks(corrupt, skey); err == nil {
			t.Fatalf("expected error on corrupted chunk 2 tag/ciphertext")
		}

		// Wrong key -> must reject and NEVER leak skeyHex.
		badKey := strings.Repeat("f", 64)
		_, err = DecryptAESGCMChunks(enc, badKey)
		if err == nil {
			t.Fatalf("expected error on wrong key")
		}
		if strings.Contains(err.Error(), badKey) {
			t.Fatalf("skey leaked in error: %v", err)
		}
	})

	t.Run("header_and_chunksize_validation", func(t *testing.T) {
		plain := []byte("hello world")
		enc, skey := encryptTestAESGCMChunks(t, plain, 1024)

		// Short header
		if _, err := DecryptAESGCMChunks(enc[:100], skey); err == nil {
			t.Fatalf("expected error on <256B header")
		}
		// Corrupted magic
		badMagic := append([]byte(nil), enc...)
		badMagic[0] = 'X'
		if _, err := DecryptAESGCMChunks(badMagic, skey); err == nil {
			t.Fatalf("expected error on corrupted magic")
		}
		// Too small chunkSize (512 < 1024)
		smallChunk := append([]byte(nil), enc...)
		binary.LittleEndian.PutUint32(smallChunk[24:28], 512)
		if _, err := DecryptAESGCMChunks(smallChunk, skey); err == nil {
			t.Fatalf("expected error on chunkSize < 1024")
		}
		// Too large chunkSize (32 MiB > 16 MiB)
		hugeChunk := append([]byte(nil), enc...)
		binary.LittleEndian.PutUint32(hugeChunk[24:28], 32<<20)
		if _, err := DecryptAESGCMChunks(hugeChunk, skey); err == nil {
			t.Fatalf("expected error on chunkSize > 16 MiB")
		}
		// Header only (no chunks)
		if _, err := DecryptAESGCMChunks(enc[:256], skey); err == nil {
			t.Fatalf("expected error on missing data chunks")
		}
	})
}

func TestBugA_ServiceFileResolveDecryptAndServe(t *testing.T) {
	plain := []byte("hello douyin chunked encrypted file!\n" + strings.Repeat("line\n", 300))
	enc, skey := encryptTestAESGCMChunks(t, plain, 1024)

	var dlHits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dlHits.Add(1)
		if r.URL.Path == "/expired-file" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(enc)
	}))
	defer srv.Close()

	st := newMemStore()
	fileID := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:      fileID,
		SourceKey:   "file:" + fileID,
		ConvID:      "0:1:1001:2002",
		MsgServerID: "7600000199",
		Kind:        "file",
		OriginURL:   "",
		TOSKey:      "tos-cn-o-18249/test.txt",
		SKey:        skey,
		Ext:         "txt",
		Status:      StatusPending,
	})

	var resolveCalls atomic.Int32
	svc := NewService(context.Background(), Config{
		MediaDir: t.TempDir(),
		Store:    st,
		FileURLResolver: func(_ context.Context, convID, msgServerID, tosKey string) (string, error) {
			resolveCalls.Add(1)
			if convID != "0:1:1001:2002" || msgServerID != "7600000199" || tosKey != "tos-cn-o-18249/test.txt" {
				t.Errorf("unexpected FileURLResolver args: conv=%q msg=%q tos=%q", convID, msgServerID, tosKey)
			}
			return "https://lf3-im-files-sign.douyinstatic.com/fresh-file?x-expires=999", nil
		},
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})

	rr := httptest.NewRecorder()
	svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/files/"+fileID+".txt", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("file GET status=%d want 200 body=%s", rr.Code, rr.Body.String())
	}
	if !bytes.Equal(rr.Body.Bytes(), plain) {
		t.Fatalf("file GET decrypted body mismatch")
	}
	if ct := rr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("file GET Content-Type=%q want text/plain*", ct)
	}
	if resolveCalls.Load() != 1 || dlHits.Load() != 1 {
		t.Fatalf("expected 1 resolve + 1 download, got resolve=%d dl=%d", resolveCalls.Load(), dlHits.Load())
	}
	cached, _ := st.GetAsset(context.Background(), fileID)
	if cached.Status != StatusCached || cached.Ext != "txt" {
		t.Fatalf("unexpected cached file asset: %+v", cached)
	}

	// Expired signed URL (403) re-resolves via FileURLResolver and succeeds.
	fileID2 := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:      fileID2,
		SourceKey:   "file:" + fileID2,
		ConvID:      "0:1:1001:2002",
		MsgServerID: "7600000199",
		Kind:        "file",
		OriginURL:   "https://lf3-im-files-sign.douyinstatic.com/expired-file",
		TOSKey:      "tos-cn-o-18249/test.txt",
		SKey:        skey,
		Ext:         "txt",
		Status:      StatusPending,
	})
	rr2 := httptest.NewRecorder()
	svc.ServeHTTP(rr2, httptest.NewRequest(http.MethodGet, "/files/"+fileID2+".txt", nil))
	if rr2.Code != http.StatusOK || !bytes.Equal(rr2.Body.Bytes(), plain) {
		t.Fatalf("file 403 re-resolve failed: status=%d", rr2.Code)
	}

	// Auth error from FileURLResolver returns 503 channel.action_required.
	fileID3 := id.NewTypeID("file")
	st.Put(AssetRecord{
		FileID:      fileID3,
		SourceKey:   "file:" + fileID3,
		ConvID:      "0:1:1001:2002",
		MsgServerID: "7600000199",
		Kind:        "file",
		OriginURL:   "",
		TOSKey:      "tos-cn-o-18249/test.txt",
		SKey:        skey,
		Ext:         "txt",
		Status:      StatusPending,
	})
	svcAuth := NewService(context.Background(), Config{
		MediaDir: t.TempDir(),
		Store:    st,
		FileURLResolver: func(_ context.Context, _, _, _ string) (string, error) {
			return "", douyin.ErrAuthExpired
		},
		TestDialContext: tlsServerDialer(srv),
		TestTLSConfig:   testServerTLSConfig(srv),
	})
	rr3 := httptest.NewRecorder()
	svcAuth.ServeHTTP(rr3, httptest.NewRequest(http.MethodGet, "/files/"+fileID3+".txt", nil))
	if rr3.Code != http.StatusServiceUnavailable {
		t.Fatalf("auth error status=%d want 503", rr3.Code)
	}
	var env map[string]any
	_ = json.Unmarshal(rr3.Body.Bytes(), &env)
	if env["code"] != "channel.action_required" {
		t.Fatalf("expected channel.action_required, got %s", rr3.Body.String())
	}
}

func TestT11_ImageResigner_HDOriginalBeforeInlineFallback_AndAuthErrors(t *testing.T) {
	hdJPEG := makeSyntheticJPEG(2048)
	encHD, skey := encryptTestAESGCM(t, hdJPEG)
	webp := syntheticWebPBytes()

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/expired.enc", "/still-403.enc":
			w.WriteHeader(http.StatusForbidden)
		case "/resigned-hd.enc":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(encHD)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	t.Run("expired_403_resign_succeeds_serves_HD_not_inline_pic", func(t *testing.T) {
		st := newMemStore()
		fid := id.NewTypeID("file")
		st.Put(AssetRecord{
			FileID:    fid,
			SourceKey: "image:" + fid,
			Kind:      "image",
			OriginURL: "https://p3-sign.douyinpic.com/expired.enc",
			TOSKey:    "tos-cn-o-00061/hd1",
			SKey:      skey,
			Ext:       "jpg",
			Status:    StatusPending,
		})
		inlineCalled := false
		svc := NewService(context.Background(), Config{
			MediaDir: t.TempDir(),
			Store:    st,
			ImageResigner: func(_ context.Context, tosKey string) (string, error) {
				if tosKey != "tos-cn-o-00061/hd1" {
					t.Errorf("unexpected tosKey %q", tosKey)
				}
				return "https://p11-sign.douyinpic.com/resigned-hd.enc", nil
			},
			InlineFallback: func(_ context.Context, _ *AssetRecord) ([]byte, error) {
				inlineCalled = true
				return webp, nil
			},
			TestDialContext: tlsServerDialer(srv),
			TestTLSConfig:   testServerTLSConfig(srv),
		})
		rr := httptest.NewRecorder()
		svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/files/"+fid+".jpg", nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("status=%d want 200 body=%s", rr.Code, rr.Body.String())
		}
		if !bytes.Equal(rr.Body.Bytes(), hdJPEG) {
			t.Fatalf("expected decrypted HD JPEG original, got %d bytes", rr.Body.Len())
		}
		if inlineCalled {
			t.Fatalf("InlineFallback should NOT be called when ImageResigner succeeded")
		}
	})

	t.Run("empty_origin_url_resign_succeeds_serves_HD", func(t *testing.T) {
		st := newMemStore()
		fid := id.NewTypeID("file")
		st.Put(AssetRecord{
			FileID:    fid,
			SourceKey: "image:" + fid,
			Kind:      "image",
			OriginURL: "",
			TOSKey:    "tos-cn-o-00061/hd2",
			SKey:      skey,
			Ext:       "jpg",
			Status:    StatusPending,
		})
		svc := NewService(context.Background(), Config{
			MediaDir: t.TempDir(),
			Store:    st,
			ImageResigner: func(_ context.Context, _ string) (string, error) {
				return "https://p11-sign.douyinpic.com/resigned-hd.enc", nil
			},
			InlineFallback: func(_ context.Context, _ *AssetRecord) ([]byte, error) {
				return webp, nil
			},
			TestDialContext: tlsServerDialer(srv),
			TestTLSConfig:   testServerTLSConfig(srv),
		})
		rr := httptest.NewRecorder()
		svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/files/"+fid+".jpg", nil))
		if rr.Code != http.StatusOK || !bytes.Equal(rr.Body.Bytes(), hdJPEG) {
			t.Fatalf("empty-url resign failed: status=%d len=%d", rr.Code, rr.Body.Len())
		}
	})

	t.Run("resign_fails_or_403_falls_back_to_inline_pic", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			resigner func(context.Context, string) (string, error)
		}{
			{
				name: "resigner_returns_error",
				resigner: func(_ context.Context, _ string) (string, error) {
					return "", ErrNotFound
				},
			},
			{
				name: "resigned_url_still_403",
				resigner: func(_ context.Context, _ string) (string, error) {
					return "https://p11-sign.douyinpic.com/still-403.enc", nil
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				st := newMemStore()
				fid := id.NewTypeID("file")
				st.Put(AssetRecord{
					FileID:    fid,
					SourceKey: "image:" + fid,
					Kind:      "image",
					OriginURL: "https://p3-sign.douyinpic.com/expired.enc",
					TOSKey:    "tos-cn-o-00061/hd3",
					SKey:      skey,
					Ext:       "jpg",
					Status:    StatusPending,
				})
				svc := NewService(context.Background(), Config{
					MediaDir:      t.TempDir(),
					Store:         st,
					ImageResigner: tc.resigner,
					InlineFallback: func(_ context.Context, _ *AssetRecord) ([]byte, error) {
						return webp, nil
					},
					TestDialContext: tlsServerDialer(srv),
					TestTLSConfig:   testServerTLSConfig(srv),
				})
				rr := httptest.NewRecorder()
				svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/files/"+fid+".jpg", nil))
				if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "image/webp" || !bytes.Equal(rr.Body.Bytes(), webp) {
					t.Fatalf("%s: expected inline_pic webp fallback, got status=%d ct=%q", tc.name, rr.Code, rr.Header().Get("Content-Type"))
				}
			})
		}
	})

	t.Run("resign_auth_error_returns_503_never_masked_by_inline_pic", func(t *testing.T) {
		st := newMemStore()
		fid := id.NewTypeID("file")
		st.Put(AssetRecord{
			FileID:    fid,
			SourceKey: "image:" + fid,
			Kind:      "image",
			OriginURL: "https://p3-sign.douyinpic.com/expired.enc",
			TOSKey:    "tos-cn-o-00061/hd4",
			SKey:      skey,
			Ext:       "jpg",
			Status:    StatusPending,
		})
		inlineCalled := false
		svc := NewService(context.Background(), Config{
			MediaDir: t.TempDir(),
			Store:    st,
			ImageResigner: func(_ context.Context, _ string) (string, error) {
				return "", douyin.ErrAuthExpired
			},
			InlineFallback: func(_ context.Context, _ *AssetRecord) ([]byte, error) {
				inlineCalled = true
				return webp, nil
			},
			TestDialContext: tlsServerDialer(srv),
			TestTLSConfig:   testServerTLSConfig(srv),
		})
		rr := httptest.NewRecorder()
		svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/files/"+fid+".jpg", nil))
		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 on resign auth error, got %d body=%s", rr.Code, rr.Body.String())
		}
		var env map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &env)
		if env["code"] != "channel.action_required" {
			t.Fatalf("expected channel.action_required, got %s", rr.Body.String())
		}
		if inlineCalled {
			t.Fatalf("InlineFallback MUST NOT mask auth error from ImageResigner")
		}
	})

	t.Run("resign_403_without_inline_pic_marks_expired_410", func(t *testing.T) {
		st := newMemStore()
		fid := id.NewTypeID("file")
		st.Put(AssetRecord{
			FileID:    fid,
			SourceKey: "image:" + fid,
			Kind:      "image",
			OriginURL: "https://p3-sign.douyinpic.com/expired.enc",
			TOSKey:    "tos-cn-o-00061/hd5",
			SKey:      skey,
			Ext:       "jpg",
			Status:    StatusPending,
		})
		svc := NewService(context.Background(), Config{
			MediaDir: t.TempDir(),
			Store:    st,
			ImageResigner: func(_ context.Context, _ string) (string, error) {
				return "https://p11-sign.douyinpic.com/still-403.enc", nil
			},
			TestDialContext: tlsServerDialer(srv),
			TestTLSConfig:   testServerTLSConfig(srv),
		})
		rr := httptest.NewRecorder()
		svc.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/files/"+fid+".jpg", nil))
		if rr.Code != http.StatusGone {
			t.Fatalf("expected 410 Gone, got %d", rr.Code)
		}
		stored, _ := st.GetAsset(context.Background(), fid)
		if stored.Status != StatusExpired {
			t.Fatalf("expected StatusExpired, got %q", stored.Status)
		}
	})
}
