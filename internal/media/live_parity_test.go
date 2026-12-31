package media

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

// Item 2: File decryption must support BOTH aes256gcm-chunks (Douyin Web chunked uploader)
// AND single-block aes256gcm (Volcengine VOD CommitUploadInner Encryption), while STILL
// enforcing expectedFileSize and rejecting truncated chunked / tampered single-block files.
func TestLiveParity_FileDecryptChunkedAndSingleBlockAESGCM(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 33)
	}
	skeyHex := hex.EncodeToString(key)

	plain := make([]byte, 2061)
	for i := range plain {
		plain[i] = byte('A' + (i % 26))
	}

	chunkedFull := encryptChunksForTest(t, plain, key, 1024)
	chunkedTruncated := chunkedFull[:256+2*(12+1024+16)]
	singleFull := encryptImageGCMForR2Test(t, plain, key)
	singleTampered := append([]byte(nil), singleFull...)
	singleTampered[len(singleTampered)-1] ^= 0xff

	cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/chunked-full.bin":
			_, _ = w.Write(chunkedFull)
		case "/chunked-trunc.bin":
			_, _ = w.Write(chunkedTruncated)
		case "/single-full.bin":
			_, _ = w.Write(singleFull)
		case "/single-tampered.bin":
			_, _ = w.Write(singleTampered)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdn.Close()
	cdnAddr := strings.TrimPrefix(cdn.URL, "https://")

	cases := []struct {
		name     string
		cdnPath  string
		dataSize int
		wantOK   bool
	}{
		{name: "chunked_full_ok", cdnPath: "/chunked-full.bin", dataSize: 2061, wantOK: true},
		{name: "single_block_vod_full_ok", cdnPath: "/single-full.bin", dataSize: 2061, wantOK: true},
		{name: "chunked_truncated_rejected", cdnPath: "/chunked-trunc.bin", dataSize: 2061, wantOK: false},
		{name: "single_block_tampered_rejected", cdnPath: "/single-tampered.bin", dataSize: 2061, wantOK: false},
		{name: "single_block_size_mismatch_rejected", cdnPath: "/single-full.bin", dataSize: 4096, wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			st, err := store.Open(filepath.Join(dir, "douyin.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			ctx := context.Background()
			_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1:2", ShortID: 10, ConvType: 1}}, nil, nil, nil)
			_, err = st.UpsertConversationMessages(ctx, "0:1:1:2", []store.Message{{
				ServerID: "901", ConvID: "0:1:1:2", MsgType: "file", AweType: 15001, Visible: true,
				RawJSON: `{"aweType":15001,"name":"sample.txt","data_size":` + strings.TrimSpace(strconvItoa(tc.dataSize)) + `,"skey":"` + skeyHex + `","uri":"tos-cn-o/f"}`,
			}}, store.CoverageUpdate{})
			if err != nil {
				t.Fatal(err)
			}

			asset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
				SourceKey:   "file:901:" + tc.name,
				Kind:        "file",
				ConvID:      "0:1:1:2",
				MsgServerID: "901",
				TOSKey:      "tos-cn-o/f",
				SKey:        skeyHex,
				Ext:         "txt",
				SizeBytes:   int64(tc.dataSize),
			})
			if err != nil {
				t.Fatal(err)
			}

			svc := NewService(ctx, Config{
				MediaDir: dir,
				Store:    st,
				FileURLResolver: func(ctx context.Context, convID, msgServerID, tosKey string) (string, error) {
					return "https://lf3-im-files-sign.douyinstatic.com" + tc.cdnPath, nil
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
			svc.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/files/"+asset.FileID+".txt", nil))
			if tc.wantOK {
				if rec.Code != http.StatusOK {
					t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
				}
				if !bytes.Equal(rec.Body.Bytes(), plain) {
					t.Fatalf("decrypted plaintext mismatch: got %d bytes, want %d", rec.Body.Len(), len(plain))
				}
			} else {
				if rec.Code == http.StatusOK {
					t.Fatalf("expected failure, got 200 (len=%d)", rec.Body.Len())
				}
				after, _ := st.GetAsset(ctx, asset.FileID)
				if after.Status == StatusCached {
					t.Fatalf("rejected file must NOT be cached")
				}
			}
		})
	}
}

func strconvItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
