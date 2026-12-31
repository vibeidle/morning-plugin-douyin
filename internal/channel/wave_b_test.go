package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

type recordingRichClient struct {
	*stubSyncClient
	mu          sync.Mutex
	textReqs    []douyin.SendMessageReq
	richReqs    []douyin.SendMessageInput
	imgUploads  [][]byte
	fileUploads [][]byte
	failRichOn  int
	richCount   int
}

func (r *recordingRichClient) SendMessage(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
	r.mu.Lock()
	r.textReqs = append(r.textReqs, req)
	r.mu.Unlock()
	return r.stubSyncClient.SendMessage(ctx, req)
}

func (r *recordingRichClient) SendMessageRich(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
	r.mu.Lock()
	r.richReqs = append(r.richReqs, in)
	r.richCount++
	shouldFail := r.failRichOn > 0 && r.richCount == r.failRichOn
	r.mu.Unlock()
	if shouldFail {
		return nil, &douyin.SendRejectedError{Status: 2, CheckCode: 88, Detail: "rich block rejected"}
	}
	return r.stubSyncClient.SendMessageRich(ctx, in)
}

func (r *recordingRichClient) UploadImage(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
	r.mu.Lock()
	r.imgUploads = append(r.imgUploads, append([]byte(nil), data...))
	r.mu.Unlock()
	return r.stubSyncClient.UploadImage(ctx, data)
}

func (r *recordingRichClient) UploadFile(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
	r.mu.Lock()
	r.fileUploads = append(r.fileUploads, append([]byte(nil), data...))
	r.mu.Unlock()
	return r.stubSyncClient.UploadFile(ctx, data)
}

func makeChannelTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 10, G: 200, B: 80, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func setupWaveBApp(t *testing.T) (*App, *store.Store, *media.Service, *recordingRichClient) {
	t.Helper()
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self", SecUID: "sec_1001"})
	_, _, _ = st.UpsertUsers(ctx, []store.User{
		{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"},
	})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{
			ConvID:       "0:1:1001:2002",
			ShortID:      778899,
			ConvType:     1,
			PeerUID:      "2002",
			MetaSyncedAt: time.Now().UnixMilli(),
		},
	})
	// Seed a target message for replyTo quoting.
	_, err = st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{{
		ServerID:     "7600001001",
		ConvID:       "0:1:1001:2002",
		SenderUID:    "2002",
		SenderSecUID: "sec_2002",
		CreatedAtUS:  1700000001000000,
		TimestampMS:  1700000001000,
		VersionMS:    1700000001000,
		MsgType:      model.MessageTypeText,
		AweType:      700,
		Visible:      true,
		Content:      "今晚吃什么",
		RawJSON:      `{"aweType":700,"text":"今晚吃什么"}`,
	}}, store.CoverageUpdate{
		UpdateHead:          true,
		HeadCoveredServerID: "7600001001",
		HeadCoveredTimeMS:   1700000001000,
	})
	if err != nil {
		t.Fatal(err)
	}

	rc := &recordingRichClient{stubSyncClient: &stubSyncClient{}}
	authMgr := auth.NewManager(t.TempDir())
	t.Cleanup(func() { _ = authMgr.Close() })
	if _, err := authMgr.SavePrepared(ctx, map[string]string{"sessionid": "synth_session_waveb", "ttwid": "synth_ttwid"}, "", nil); err != nil {
		t.Fatal(err)
	}

	mediaDir := t.TempDir()
	mediaSvc := media.NewService(ctx, media.Config{
		MediaDir: mediaDir,
		Store:    st,
	})
	eng := synceng.NewEngine(synceng.Config{
		Store:  st,
		Client: rc,
		Auth:   authMgr,
	})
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
	return app, st, mediaSvc, rc
}

func seedLocalMediaAsset(t *testing.T, st *store.Store, mediaSvc *media.Service, ext, mimeType string, data []byte) string {
	t.Helper()
	ctx := context.Background()
	a, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "test-local:" + id.NewTypeID("file"),
		Kind:      "file",
		Ext:       ext,
		MIMEType:  mimeType,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mediaSvc.CacheLocalBytes(ctx, a.FileID, ext, mimeType, data); err != nil {
		t.Fatal(err)
	}
	return "media://" + a.FileID + "." + ext
}

func TestWaveB_MessageSend_ReplyImageFileSticker_AndImmediateLocalRead(t *testing.T) {
	app, st, mediaSvc, rc := setupWaveBApp(t)
	h := app.Service()

	pngBytes := makeChannelTestPNG(t, 64, 48)
	txtBytes := []byte("wave-b outbound file content\n")
	imgRef := seedLocalMediaAsset(t, st, mediaSvc, "png", "image/png", pngBytes)
	fileRef := seedLocalMediaAsset(t, st, mediaSvc, "txt", "text/plain", txtBytes)

	code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents": []map[string]any{
			{
				"type":             "text",
				"content":          "吃火锅",
				"replyToMessageID": "7600001001",
			},
			{
				"type":             "image",
				"replyToMessageID": "7600001001",
				"media":            []map[string]any{{"url": imgRef, "type": "image", "name": "menu.png"}},
			},
			{
				"type":  "file",
				"media": []map[string]any{{"url": fileRef, "type": "file", "name": "notes.txt"}},
			},
			{
				"type":    "sticker",
				"content": "开心",
			},
			{
				"type":  "sticker",
				"media": []map[string]any{{"url": "https://p3-sign.douyinpic.com/stickers/direct.webp", "name": "比心"}},
			},
		},
	})
	if code != http.StatusOK {
		t.Fatalf("rich message.send status=%d body=%+v", code, resp)
	}
	data := unwrapToolData(t, resp)
	msgs := data["messages"].([]any)
	if len(msgs) != 5 {
		t.Fatalf("expected 5 sent messages, got %d", len(msgs))
	}

	// 1. Text reply verified: ReferenceInfo populated from local DB & quote persisted.
	rc.mu.Lock()
	if len(rc.textReqs) != 1 || rc.textReqs[0].Reference == nil || rc.textReqs[0].Reference.ServerMessageID != "7600001001" ||
		rc.textReqs[0].Reference.Nickname != "Alice" || rc.textReqs[0].Reference.Content != "今晚吃什么" {
		t.Fatalf("unexpected text reply Reference: %+v", rc.textReqs)
	}
	if len(rc.imgUploads) != 1 || !bytes.Equal(rc.imgUploads[0], pngBytes) {
		t.Fatalf("expected 1 image upload with exact PNG bytes")
	}
	if len(rc.fileUploads) != 1 || !bytes.Equal(rc.fileUploads[0], txtBytes) {
		t.Fatalf("expected 1 file upload with exact TXT bytes")
	}
	if len(rc.richReqs) != 4 ||
		rc.richReqs[0].MessageType != douyin.IMMsgTypeImage || rc.richReqs[0].Reference == nil ||
		rc.richReqs[1].MessageType != douyin.IMMsgTypeFile ||
		rc.richReqs[2].MessageType != douyin.IMMsgTypeSticker ||
		rc.richReqs[3].MessageType != douyin.IMMsgTypeSticker {
		t.Fatalf("unexpected rich cmd=100 sequence: %+v", rc.richReqs)
	}
	rc.mu.Unlock()

	m0 := msgs[0].(map[string]any)
	if m0["replyTo"] != "7600001001" {
		t.Fatalf("expected m0.replyTo=7600001001, got %+v", m0)
	}
	p0Bytes, _ := json.Marshal(m0["payload"])
	p0 := content.DecodePayload(jsontext.Value(p0Bytes))
	if p0 == nil || p0.Quote == nil || p0.Quote.MessageID != "7600001001" || p0.Quote.SenderName != "Alice" {
		t.Fatalf("expected quote payload on sent reply, got %s", string(p0Bytes))
	}

	// 2. Sent image & file are immediately cached and serve 200 via /files/* without upstream download!
	m1 := msgs[1].(map[string]any)
	m1Media := m1["media"].([]any)[0].(map[string]any)
	m1URL := m1Media["url"].(string)
	recImg := httptest.NewRecorder()
	h.ServeHTTP(recImg, httptest.NewRequest(http.MethodGet, "/files/"+strings.TrimPrefix(m1URL, "media://"), nil))
	if recImg.Code != http.StatusOK || !bytes.Equal(recImg.Body.Bytes(), pngBytes) {
		t.Fatalf("sent image immediate local GET failed: status=%d len=%d", recImg.Code, recImg.Body.Len())
	}

	m2 := msgs[2].(map[string]any)
	if m2["type"] != model.MessageTypeFile || m2["content"] != "[文件]" {
		t.Fatalf("unexpected sent file message: %+v", m2)
	}
	m2Media := m2["media"].([]any)[0].(map[string]any)
	if m2Media["name"] != "notes.txt" {
		t.Fatalf("expected sent file media name notes.txt, got %+v", m2Media)
	}
	m2URL := m2Media["url"].(string)
	recFile := httptest.NewRecorder()
	h.ServeHTTP(recFile, httptest.NewRequest(http.MethodGet, "/files/"+strings.TrimPrefix(m2URL, "media://"), nil))
	if recFile.Code != http.StatusOK || !bytes.Equal(recFile.Body.Bytes(), txtBytes) {
		t.Fatalf("sent file immediate local GET failed: status=%d body=%q", recFile.Code, recFile.Body.String())
	}
}

func TestWaveB_MessageSend_MixedBatchPartialFailure_JSONAndSSE(t *testing.T) {
	for _, stream := range []bool{false, true} {
		mode := "json"
		if stream {
			mode = "sse"
		}
		t.Run(mode, func(t *testing.T) {
			app, st, mediaSvc, rc := setupWaveBApp(t)
			rc.failRichOn = 2 // 1st rich block (image) succeeds, 2nd rich block (file) fails!
			h := app.Service()

			imgRef := seedLocalMediaAsset(t, st, mediaSvc, "png", "image/png", makeChannelTestPNG(t, 16, 16))
			fileRef := seedLocalMediaAsset(t, st, mediaSvc, "txt", "text/plain", []byte("fail me"))

			args := map[string]any{
				"sessionID": "0:1:1001:2002",
				"contents": []map[string]any{
					{"type": "text", "content": "block 1 ok"},
					{"type": "image", "media": []map[string]any{{"url": imgRef, "type": "image"}}},
					{"type": "file", "media": []map[string]any{{"url": fileRef, "type": "file", "name": "fail.txt"}}},
				},
			}
			rawBody, _ := json.Marshal(map[string]any{
				"callID":    id.NewTypeID("call"),
				"name":      model.ToolMessageSend,
				"arguments": args,
				"stream":    stream,
			})
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(rawBody))
			req.Header.Set("Content-Type", "application/json")
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("%s: expected 403 on partial failure, got %d body=%s", mode, rec.Code, rec.Body.String())
			}
			var out struct {
				Code string `json:"code"`
				Data struct {
					Messages []model.Message `json:"messages"`
				} `json:"data"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
				t.Fatalf("%s: decode partial failure response: %v body=%s", mode, err, rec.Body.String())
			}
			if out.Code != "common.permission_denied" || len(out.Data.Messages) != 2 ||
				out.Data.Messages[0].Content != "block 1 ok" || out.Data.Messages[1].Type != model.MessageTypeImage {
				t.Fatalf("%s: expected 2 preserved messages in partial failure data.messages, got %+v", mode, out)
			}
		})
	}
}

func TestWaveB_MessageSend_InvalidArgumentsRejected(t *testing.T) {
	app, _, _, _ := setupWaveBApp(t)
	h := app.Service()

	cases := []struct {
		name string
		args map[string]any
	}{
		{"video_unsupported", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "video", "media": []map[string]any{{"url": "media://file_1.mp4"}}}}}},
		{"voice_unsupported", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "voice", "media": []map[string]any{{"url": "media://file_1.mp3"}}}}}},
		{"non_numeric_replyTo", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "text", "content": "hi", "replyToMessageID": "not_a_number"}}}},
		{"image_missing_media", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "image", "content": "x"}}}},
		{"file_missing_media", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "file", "content": "x"}}}},
		{"sticker_empty", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "sticker"}}}},
		{"sticker_evil_host", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "sticker", "media": []map[string]any{{"url": "https://evil.example.com/s.webp"}}}}}},
		{"mentions_rejected", map[string]any{"sessionID": "0:1:1001:2002", "contents": []map[string]any{{"type": "text", "content": "hi", "mentions": []map[string]any{{"contactID": "2002"}}}}}},
		{"subsession_rejected", map[string]any{"sessionID": "0:1:1001:2002", "subsessionID": "sub1", "contents": []map[string]any{{"type": "text", "content": "hi"}}}},
		{"non_numeric_anchor", map[string]any{"sessionID": "0:1:1001:2002", "anchorMessageID": "not_a_number", "contents": []map[string]any{{"type": "text", "content": "hi"}}}},
		{"options_rejected", map[string]any{"sessionID": "0:1:1001:2002", "options": map[string]any{"silent": true}, "contents": []map[string]any{{"type": "text", "content": "hi"}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, resp := callToolJSON(t, h, model.ToolMessageSend, tc.args)
			if code != http.StatusBadRequest {
				t.Fatalf("%s: expected 400, got %d body=%+v", tc.name, code, resp)
			}
		})
	}
}

func TestWaveB_StickerTools_ListSearch22ToolsAndSkill(t *testing.T) {
	app, _, _, _ := setupWaveBApp(t)
	h := app.Service()

	// 1. /tools declares 22 tools including sticker.list & sticker.search with ReadOnly=true.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/tools", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /tools status=%d", rec.Code)
	}
	var toolList struct {
		Data struct {
			Items []model.ToolSpec `json:"items"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &toolList); err != nil {
		t.Fatal(err)
	}
	if len(toolList.Data.Items) != 24 {
		t.Fatalf("expected 24 declared tools, got %d", len(toolList.Data.Items))
	}
	byName := make(map[string]model.ToolSpec, len(toolList.Data.Items))
	for _, ts := range toolList.Data.Items {
		byName[ts.Name] = ts
	}
	for _, name := range []string{"sticker.list", "sticker.search"} {
		ts, ok := byName[name]
		if !ok || !ts.ReadOnly {
			t.Fatalf("expected ReadOnly tool %q in /tools, got %+v ok=%v", name, ts, ok)
		}
	}

	// 2. sticker.list & sticker.search execution + schema validation.
	code, listResp := callToolJSON(t, h, "sticker.list", map[string]any{})
	if code != http.StatusOK || len(unwrapToolData(t, listResp)["items"].([]any)) != 1 {
		t.Fatalf("sticker.list failed: code=%d body=%+v", code, listResp)
	}
	code, searchResp := callToolJSON(t, h, "sticker.search", map[string]any{"keyword": "开心"})
	if code != http.StatusOK || len(unwrapToolData(t, searchResp)["items"].([]any)) != 1 {
		t.Fatalf("sticker.search failed: code=%d body=%+v", code, searchResp)
	}
	if code, _ := callToolJSON(t, h, "sticker.search", map[string]any{"keyword": ""}); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty keyword, got %d", code)
	}
	if code, _ := callToolJSON(t, h, "sticker.list", map[string]any{"extra": 1}); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for extra property on sticker.list, got %d", code)
	}

	// 3. ChannelSkill documents rich sending and sticker tools.
	skillRec := httptest.NewRecorder()
	skillReq := httptest.NewRequest(http.MethodPost, "/resources/read", strings.NewReader(`{"uri":"skill://douyin/SKILL.md"}`))
	skillReq.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(skillRec, skillReq)
	if skillRec.Code != http.StatusOK {
		t.Fatalf("read skill status=%d", skillRec.Code)
	}
	for _, kw := range []string{"sticker.list", "sticker.search", "replyToMessageID", "`image`", "`file`", "`sticker`"} {
		if !strings.Contains(skillRec.Body.String(), kw) {
			t.Fatalf("ChannelSkill missing %q", kw)
		}
	}
}
