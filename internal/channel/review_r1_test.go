package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

// M5 (channel side): mapSyncErr & message.send (JSON & SSE) must strip private/signed URLs
// while preserving error classification and already-sent messageIDs on partial failure.
func TestReviewR1_M5_ChannelStripsURLsInJSONAndSSEErrors(t *testing.T) {
	// 1. Direct mapSyncErr redaction check.
	rawErr := errors.New(`Get "https://p3-sign.douyinpic.com/private/img.jpg?x-signature=SECRET_SIG_MARKER": dial tcp offline; Cookie: sessionid=S1; sid_tt=S2`)
	mapped := mapSyncErr(rawErr)
	if strings.Contains(mapped.Error(), "douyinpic.com") || strings.Contains(mapped.Error(), "SECRET_SIG_MARKER") || strings.Contains(mapped.Error(), "S1") || strings.Contains(mapped.Error(), "S2") {
		t.Fatalf("mapSyncErr leaked private URL/cookie: %v", mapped)
	}

	// 2. End-to-end message.send partial failure (block 1 text succeeds, block 2 uncached media:// fails) in JSON and SSE.
	for _, stream := range []bool{false, true} {
		mode := "json"
		if stream {
			mode = "sse"
		}
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			st, err := store.OpenMemory()
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self", SecUID: "sec_1001"})
			_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
				{ConvID: "0:1:1001:2002", ShortID: 778899, ConvType: 1, PeerUID: "2002"},
			})
			pendingAsset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
				SourceKey: "image:uncached-m5",
				Kind:      "image",
				OriginURL: "https://p3-sign.douyinpic.com/private/pic.jpg?sig=MARKER_999",
				Ext:       "jpg",
			})
			if err != nil {
				t.Fatal(err)
			}

			mediaSvc := media.NewService(ctx, media.Config{
				MediaDir: t.TempDir(),
				Store:    st,
				TestResolveIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
					return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
				},
				TestDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					return nil, errors.New("synthetic dial offline")
				},
			})

			authMgr := auth.NewManager(t.TempDir())
			defer authMgr.Close()
			_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "synth_sess"}, "", nil)

			rc := &recordingRichClient{stubSyncClient: &stubSyncClient{}}
			eng := synceng.NewEngine(synceng.Config{Store: st, Client: rc, Auth: authMgr})
			app, err := New(Config{
				MorningURL: "http://127.0.0.1:19999",
				Key:        "test-key",
				StateDir:   t.TempDir(),
				DataDir:    t.TempDir(),
				Store:      st,
				Sync:       eng,
				Media:      mediaSvc,
			})
			if err != nil {
				t.Fatal(err)
			}

			rawBody, _ := json.Marshal(map[string]any{
				"callID": id.NewTypeID("call"),
				"name":   model.ToolMessageSend,
				"stream": stream,
				"arguments": model.SendRequest{
					SessionID: "0:1:1001:2002",
					Contents: []model.SendContent{
						{Type: model.MessageTypeText, Content: "first block ok"},
						{Type: model.MessageTypeImage, Media: []model.SendMedia{{URL: "media://" + pendingAsset.FileID + ".jpg"}}},
					},
				},
			})
			req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(rawBody))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			app.Service().ServeHTTP(rec, req)

			respBody := rec.Body.String()
			if strings.Contains(respBody, "douyinpic.com") || strings.Contains(respBody, "MARKER_999") || strings.Contains(respBody, "https://") {
				t.Fatalf("mode=%s leaked private URL/query in tool response: %s", mode, respBody)
			}
			if !strings.Contains(respBody, "common.unavailable") {
				t.Fatalf("mode=%s expected common.unavailable error code, got status=%d body=%s", mode, rec.Code, respBody)
			}
			if !strings.Contains(respBody, "first block ok") {
				t.Fatalf("mode=%s must preserve already-delivered message on partial failure, got: %s", mode, respBody)
			}
		})
	}
}

// M17 (channel side): When local media cache write fails (e.g. unwritable media dir),
// message.send MUST preserve confirmed messageID and surface cacheSeeded=false + warnings.
func TestReviewR1_M17_ChannelSurfacesCacheSeedWarningWithoutLosingMessageID(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self", SecUID: "sec_1001"})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{ConvID: "0:1:1001:2002", ShortID: 778899, ConvType: 1, PeerUID: "2002"},
	})

	tmpDir := t.TempDir()
	srcMediaDir := filepath.Join(tmpDir, "src")
	if err := os.MkdirAll(srcMediaDir, 0o700); err != nil {
		t.Fatal(err)
	}
	srcAsset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "file:src-m17",
		Kind:      "file",
		Ext:       "txt",
	})
	if err != nil {
		t.Fatal(err)
	}
	srcPath := filepath.Join(srcMediaDir, srcAsset.FileID+".txt")
	if err := os.WriteFile(srcPath, []byte("outbound attachment bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkAssetCached(ctx, srcAsset.FileID, srcPath, "text/plain", "txt", "sha", 25); err != nil {
		t.Fatal(err)
	}

	// Point mediaSvc.MediaDir at a regular file path so writeCacheFileAtomic always fails (ENOTDIR)!
	blockedMediaDir := filepath.Join(tmpDir, "not-a-dir")
	if err := os.WriteFile(blockedMediaDir, []byte("blocker"), 0o600); err != nil {
		t.Fatal(err)
	}
	mediaSvc := media.NewService(ctx, media.Config{
		MediaDir: blockedMediaDir,
		Store:    st,
	})

	authMgr := auth.NewManager(t.TempDir())
	defer authMgr.Close()
	_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "synth_sess"}, "", nil)

	rc := &recordingRichClient{stubSyncClient: &stubSyncClient{}}
	eng := synceng.NewEngine(synceng.Config{Store: st, Client: rc, Auth: authMgr})
	app, err := New(Config{
		MorningURL: "http://127.0.0.1:19999",
		Key:        "test-key",
		StateDir:   t.TempDir(),
		DataDir:    t.TempDir(),
		Store:      st,
		Sync:       eng,
		Media:      mediaSvc,
	})
	if err != nil {
		t.Fatal(err)
	}

	rawBody, _ := json.Marshal(map[string]any{
		"callID": id.NewTypeID("call"),
		"name":   model.ToolMessageSend,
		"arguments": model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents: []model.SendContent{{
				Type:  model.MessageTypeFile,
				Media: []model.SendMedia{{URL: "media://" + srcAsset.FileID + ".txt", Name: "report.txt"}},
			}},
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(rawBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	app.Service().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200 preserving confirmed messageID, got %d (%s)", rec.Code, rec.Body.String())
	}
	var env struct {
		Code string `json:"code"`
		Data struct {
			Messages []model.Message `json:"messages"`
			Data     struct {
				CacheSeeded *bool    `json:"cacheSeeded"`
				Warnings    []string `json:"warnings"`
			} `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, rec.Body.String())
	}
	if len(env.Data.Messages) != 1 || env.Data.Messages[0].ID == "" {
		t.Fatalf("must return confirmed messageID, got %+v", env.Data.Messages)
	}
	if env.Data.Data.CacheSeeded == nil || *env.Data.Data.CacheSeeded != false || len(env.Data.Data.Warnings) == 0 {
		t.Fatalf("expected cacheSeeded=false and non-empty warnings on cache write failure, got body=%s", rec.Body.String())
	}
}
