package channel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func TestReviewM21_M24_AndPolish_ChannelEndToEnd(t *testing.T) {
	t.Run("Polish1_message_send_declares_timeoutSeconds_300", func(t *testing.T) {
		app, _, _, _ := setupRoute2App(t, true)
		rec := httptest.NewRecorder()
		app.Service().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/tools", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /tools status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out struct {
			Data struct {
				Items []model.ToolSpec `json:"items"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode /tools: %v", err)
		}
		var found *model.ToolSpec
		for i := range out.Data.Items {
			if out.Data.Items[i].Name == model.ToolMessageSend {
				found = &out.Data.Items[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("message.send missing from /tools")
		}
		if found.TimeoutSeconds != 300 {
			t.Fatalf("message.send TimeoutSeconds=%d, want 300", found.TimeoutSeconds)
		}
		if found.ReadOnly || !found.Stream {
			t.Fatalf("message.send flags changed unexpectedly: ReadOnly=%v Stream=%v", found.ReadOnly, found.Stream)
		}
	})

	t.Run("M21_non_canonical_reply_and_anchor_ids_rejected_with_zero_sends", func(t *testing.T) {
		app, st, _, rc := setupWaveBApp(t)
		h := app.Service()
		ctx := context.Background()

		// Mark message 101 as recalled in SQLite.
		_, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{
			{
				ServerID: "101", ConvID: "0:1:1001:2002", SenderUID: "2002",
				TimestampMS: time.Now().UnixMilli() - 500, VersionMS: time.Now().UnixMilli() - 500,
				MsgType: model.MessageTypeRecall, AweType: 700, Visible: true,
				Content: "撤回了一条消息", IsRecalled: true,
				RawJSON: `{"aweType":700,"text":"RECALLED_SECRET"}`,
			},
		}, store.CoverageUpdate{})
		if err != nil {
			t.Fatal(err)
		}

		for _, badID := range []string{"0101", "+101", "00", "-101"} {
			code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
				"sessionID":       "0:1:1001:2002",
				"anchorMessageID": badID,
				"contents":        []map[string]any{{"type": "text", "content": "hi"}},
			})
			if code != http.StatusBadRequest {
				t.Fatalf("M21 anchorMessageID=%q: status=%d want 400 body=%+v", badID, code, resp)
			}

			code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
				"sessionID": "0:1:1001:2002",
				"contents":  []map[string]any{{"type": "text", "content": "hi", "replyToMessageID": badID}},
			})
			if code != http.StatusBadRequest {
				t.Fatalf("M21 replyToMessageID=%q: status=%d want 400 body=%+v", badID, code, resp)
			}
		}

		rc.mu.Lock()
		textCount := len(rc.textReqs)
		richCount := len(rc.richReqs)
		rc.mu.Unlock()
		if textCount != 0 || richCount != 0 {
			t.Fatalf("M21: expected 0 sends for non-canonical IDs, got text=%d rich=%d", textCount, richCount)
		}
	})

	t.Run("M22_conflicting_anchor_and_first_reply_rejected_before_side_effects_identical_merges", func(t *testing.T) {
		app, st, mediaSvc, rc := setupWaveBApp(t)
		h := app.Service()
		ctx := context.Background()

		_, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{
			{
				ServerID: "101", ConvID: "0:1:1001:2002", SenderUID: "2002",
				TimestampMS: time.Now().UnixMilli() - 500, VersionMS: time.Now().UnixMilli() - 500,
				MsgType: model.MessageTypeRecall, AweType: 700, Visible: true,
				Content: "撤回了一条消息", IsRecalled: true,
				RawJSON: `{"aweType":700,"text":"RECALLED_SECRET"}`,
			},
		}, store.CoverageUpdate{})
		if err != nil {
			t.Fatal(err)
		}

		// Seed a cached image so we verify zero uploads on conflict.
		imgRef := seedLocalMediaAsset(t, st, mediaSvc, "png", "image/png", []byte("png-data"))

		// Conflicting top-level anchor (recalled 101) vs contents[0].replyToMessageID (valid 7600001001) -> 400, 0 uploads, 0 sends.
		code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
			"sessionID":       "0:1:1001:2002",
			"anchorMessageID": "101",
			"contents": []map[string]any{{
				"type":             "image",
				"replyToMessageID": "7600001001",
				"media":            []map[string]any{{"url": imgRef, "type": "image"}},
			}},
		})
		if code != http.StatusBadRequest {
			t.Fatalf("M22 conflict: status=%d want 400 body=%+v", code, resp)
		}
		rc.mu.Lock()
		if len(rc.imgUploads) != 0 || len(rc.textReqs) != 0 || len(rc.richReqs) != 0 {
			rc.mu.Unlock()
			t.Fatalf("M22 conflict must have 0 uploads and 0 sends, got uploads=%d text=%d rich=%d", len(rc.imgUploads), len(rc.textReqs), len(rc.richReqs))
		}
		rc.mu.Unlock()

		// Identical top-level anchor & contents[0].replyToMessageID -> 200, merged cleanly, sent once.
		code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
			"sessionID":       "0:1:1001:2002",
			"anchorMessageID": "7600001001",
			"contents": []map[string]any{{
				"type":             "text",
				"content":          "same target",
				"replyToMessageID": "7600001001",
			}},
		})
		if code != http.StatusOK {
			t.Fatalf("M22 identical: status=%d want 200 body=%+v", code, resp)
		}
		rc.mu.Lock()
		if len(rc.textReqs) != 1 || rc.textReqs[0].Reference == nil || rc.textReqs[0].Reference.ServerMessageID != "7600001001" {
			rc.mu.Unlock()
			t.Fatalf("M22 identical: expected 1 send referencing 7600001001, got %+v", rc.textReqs)
		}
		rc.mu.Unlock()
	})

	t.Run("M23_whitespace_only_content_in_text_and_mixed_blocks", func(t *testing.T) {
		app, st, mediaSvc, rc := setupWaveBApp(t)
		h := app.Service()

		// 1. Whitespace-only mixed/text without media -> 400, 0 sends.
		for _, typ := range []string{"mixed", "text", ""} {
			code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
				"sessionID": "0:1:1001:2002",
				"contents":  []map[string]any{{"type": typ, "content": " \t\n", "media": []any{}}},
			})
			if code != http.StatusBadRequest {
				t.Fatalf("M23 whitespace type=%q without media: status=%d want 400 body=%+v", typ, code, resp)
			}
		}

		// 2. Whitespace-only text block with image + video + file + anchor -> 3 sends (0 text), quote on first media.
		imgRef := seedLocalMediaAsset(t, st, mediaSvc, "png", "image/png", []byte("png"))
		vidRef := seedLocalMediaAsset(t, st, mediaSvc, "mp4", "video/mp4", []byte("mp4"))
		docRef := seedLocalMediaAsset(t, st, mediaSvc, "txt", "text/plain", []byte("txt"))

		code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
			"sessionID":       "0:1:1001:2002",
			"anchorMessageID": "7600001001",
			"contents": []map[string]any{{
				"type":    "text",
				"content": " \t\n ",
				"media": []map[string]any{
					{"url": imgRef, "type": "image", "mimeType": "image/png", "name": "a.png"},
					{"url": vidRef, "type": "video", "mimeType": "video/mp4", "name": "b.mp4"},
					{"url": docRef, "type": "file", "mimeType": "text/plain", "name": "c.txt"},
				},
			}},
		})
		if code != http.StatusOK {
			t.Fatalf("M23 whitespace with media: status=%d want 200 body=%+v", code, resp)
		}
		rc.mu.Lock()
		defer rc.mu.Unlock()
		if len(rc.textReqs) != 0 {
			t.Fatalf("M23: whitespace-only content with media must emit 0 text sends, got %d (%+v)", len(rc.textReqs), rc.textReqs)
		}
		if len(rc.richReqs) != 3 {
			t.Fatalf("M23: expected 3 media sends, got %d", len(rc.richReqs))
		}
		if rc.richReqs[0].Reference == nil || rc.richReqs[0].Reference.ServerMessageID != "7600001001" {
			t.Fatalf("M23: first expanded media must carry quote 7600001001, got %+v", rc.richReqs[0].Reference)
		}
		if rc.richReqs[1].Reference != nil || rc.richReqs[2].Reference != nil {
			t.Fatalf("M23: subsequent expanded media must not carry quote")
		}
	})

	t.Run("M24_file_search_session_preview_and_channel_output_normalization", func(t *testing.T) {
		app, st, mediaSvc, _ := setupWaveBApp(t)
		h := app.Service()
		ctx := context.Background()

		// 1. Send a file named "枫叶Nimbus42.txt" via message.send.
		docRef := seedLocalMediaAsset(t, st, mediaSvc, "txt", "text/plain", []byte("maple-nimbus-content"))
		code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
			"sessionID": "0:1:1001:2002",
			"contents": []map[string]any{{
				"type":  "file",
				"media": []map[string]any{{"url": docRef, "type": "file", "name": "枫叶Nimbus42.txt", "mimeType": "text/plain"}},
			}},
		})
		if code != http.StatusOK {
			t.Fatalf("M24 send file failed: status=%d body=%+v", code, resp)
		}
		data, _ := resp["data"].(map[string]any)
		sentMsgs, _ := data["messages"].([]any)
		if len(sentMsgs) != 1 {
			t.Fatalf("M24 expected 1 sent message, got %+v", resp)
		}
		sent0 := sentMsgs[0].(map[string]any)
		if sent0["content"] != "[文件]" {
			t.Fatalf("M24 Channel message.send output Content=%q, want bare [文件]", sent0["content"])
		}
		sentMedia := sent0["media"].([]any)[0].(map[string]any)
		if sentMedia["name"] != "枫叶Nimbus42.txt" {
			t.Fatalf("M24 media[0].name=%q, want 枫叶Nimbus42.txt", sentMedia["name"])
		}

		// 2. session.get.content MUST retain "[文件] 枫叶Nimbus42.txt".
		code, sessResp := callToolJSON(t, h, model.ToolSessionGet, map[string]any{"sessionID": "0:1:1001:2002"})
		if code != http.StatusOK {
			t.Fatalf("M24 session.get failed: status=%d body=%+v", code, sessResp)
		}
		sessData, _ := sessResp["data"].(map[string]any)
		if sessData["content"] != "[文件] 枫叶Nimbus42.txt" {
			t.Fatalf("M24 session.get.content=%q, want %q", sessData["content"], "[文件] 枫叶Nimbus42.txt")
		}

		// 3. message.search(type=file) MUST match 1-rune, 2-rune, 3+-rune filename keywords AND "文件",
		// while still returning normalized Content="[文件]" + Media[0].Name="枫叶Nimbus42.txt"!
		for _, kw := range []string{"枫", "枫叶", "Nimbus42", "文件"} {
			code, searchResp := callToolJSON(t, h, model.ToolMessageSearch, map[string]any{
				"keyword": kw,
				"type":    "file",
			})
			if code != http.StatusOK {
				t.Fatalf("M24 message.search(%q) failed: status=%d body=%+v", kw, code, searchResp)
			}
			sData, _ := searchResp["data"].(map[string]any)
			items, _ := sData["items"].([]any)
			if len(items) != 1 {
				t.Fatalf("M24 message.search(%q, type=file) returned %d items, want 1 (body=%+v)", kw, len(items), searchResp)
			}
			hit := items[0].(map[string]any)
			if hit["content"] != "[文件]" {
				t.Fatalf("M24 search hit(%q) Content=%q, want bare [文件]", kw, hit["content"])
			}
			hitMedia := hit["media"].([]any)[0].(map[string]any)
			if hitMedia["name"] != "枫叶Nimbus42.txt" {
				t.Fatalf("M24 search hit(%q) media[0].name=%q, want 枫叶Nimbus42.txt", kw, hitMedia["name"])
			}
		}

		// 4. Legacy DB rows: "[文件] MapleNotes.txt" and bare "MapleNotes.txt" MUST both normalize to "[文件]"
		// on message.get/list/search while preserving media[0].name, and custom non-matching caption stays intact.
		_, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{
			{
				ServerID:    "legacy_file_1",
				ConvID:      "0:1:1001:2002",
				SenderUID:   "2002",
				TimestampMS: time.Now().UnixMilli() - 2000,
				VersionMS:   time.Now().UnixMilli() - 2000,
				MsgType:     model.MessageTypeFile,
				AweType:     15001,
				Visible:     true,
				Content:     "[文件] MapleNotes.txt",
				MediaJSON:   `[{"url":"media://file_0196f8f1a0b27c3d8e4f5a6b7c8d9e01.txt","type":"file","name":"MapleNotes.txt","size":12,"mimeType":"text/plain"}]`,
			},
			{
				ServerID:    "legacy_file_2",
				ConvID:      "0:1:1001:2002",
				SenderUID:   "2002",
				TimestampMS: time.Now().UnixMilli() - 1900,
				VersionMS:   time.Now().UnixMilli() - 1900,
				MsgType:     model.MessageTypeFile,
				AweType:     15001,
				Visible:     true,
				Content:     "PlainName.pdf",
				MediaJSON:   `[{"url":"media://file_0196f8f1a0b27c3d8e4f5a6b7c8d9e02.pdf","type":"file","name":"PlainName.pdf","size":20,"mimeType":"application/pdf"}]`,
			},
			{
				ServerID:    "custom_caption_file",
				ConvID:      "0:1:1001:2002",
				SenderUID:   "2002",
				TimestampMS: time.Now().UnixMilli() - 1800,
				VersionMS:   time.Now().UnixMilli() - 1800,
				MsgType:     model.MessageTypeFile,
				AweType:     15001,
				Visible:     true,
				Content:     "Important quarterly summary",
				MediaJSON:   `[{"url":"media://file_0196f8f1a0b27c3d8e4f5a6b7c8d9e03.pdf","type":"file","name":"q4.pdf","size":30,"mimeType":"application/pdf"}]`,
			},
		}, store.CoverageUpdate{})
		if err != nil {
			t.Fatal(err)
		}

		for _, tc := range []struct {
			id          string
			wantContent string
			wantName    string
		}{
			{"legacy_file_1", "[文件]", "MapleNotes.txt"},
			{"legacy_file_2", "[文件]", "PlainName.pdf"},
			{"custom_caption_file", "Important quarterly summary", "q4.pdf"},
		} {
			code, getResp := callToolJSON(t, h, model.ToolMessageGet, map[string]any{
				"sessionID": "0:1:1001:2002",
				"messageID": tc.id,
			})
			if code != http.StatusOK {
				t.Fatalf("M24 message.get(%s) failed: status=%d body=%+v", tc.id, code, getResp)
			}
			mData, _ := getResp["data"].(map[string]any)
			if mData["content"] != tc.wantContent {
				t.Fatalf("M24 message.get(%s) content=%q, want %q", tc.id, mData["content"], tc.wantContent)
			}
			mMedia := mData["media"].([]any)[0].(map[string]any)
			if mMedia["name"] != tc.wantName {
				t.Fatalf("M24 message.get(%s) media[0].name=%q, want %q", tc.id, mMedia["name"], tc.wantName)
			}
		}
	})
}
