package channel

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

func unwrapToolData(t *testing.T, out map[string]any) map[string]any {
	t.Helper()
	data, ok := out["data"].(map[string]any)
	if !ok {
		t.Fatalf("expected data object in response, got %+v", out)
	}
	return data
}

func TestV3SessionPayload_DirectAndGroup(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self"})
	_, _, _ = st.UpsertUsers(ctx, []store.User{
		{UID: "2002", SecUID: "sec_2002", UniqueID: "alice_handle", Nickname: "Alice"},
	})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{
			ConvID:          "0:1:1001:2002",
			ShortID:         111,
			ConvType:        1,
			PeerUID:         "2002",
			Name:            "Alice",
			UnreadCount:     3,
			LastMessageTime: 2000,
		},
		{
			ConvID:          "0:2:999",
			ShortID:         222,
			ConvType:        2,
			Name:            "Dev Group",
			OwnerUID:        "2002",
			ParticipantUIDs: []string{"1001", "2002"},
			MemberCount:     42,
			MembersPartial:  true,
			UnreadCount:     0,
			LastMessageTime: 3000,
		},
	})

	app, err := New(Config{
		MorningURL: "http://127.0.0.1:18080",
		Key:        "k",
		StateDir:   t.TempDir(),
		Store:      st,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Direct chat session payload
	code, dmOut := callToolJSON(t, app.Service(), model.ToolSessionGet, map[string]any{"sessionID": "0:1:1001:2002"})
	if code != http.StatusOK {
		t.Fatalf("session.get DM status=%d body=%+v", code, dmOut)
	}
	dmRaw := unwrapToolData(t, dmOut)
	dmPayloadBytes, _ := json.Marshal(dmRaw["payload"])
	var dmSP content.SessionPayload
	if err := json.Unmarshal(dmPayloadBytes, &dmSP); err != nil {
		t.Fatalf("unmarshal DM session payload: %v", err)
	}
	if dmSP.ChatType != "direct" || dmSP.Handle != "alice_handle" || dmSP.UnreadCount == nil || *dmSP.UnreadCount != 3 || dmSP.MemberCount != nil {
		t.Fatalf("unexpected DM SessionPayload: %+v raw=%s", dmSP, string(dmPayloadBytes))
	}
	// Verify custom douyin fields coexist without colliding
	var dmMap map[string]any
	_ = json.Unmarshal(dmPayloadBytes, &dmMap)
	if dy, ok := dmMap["douyin"].(map[string]any); !ok || dy["shortId"] != float64(111) {
		t.Fatalf("expected douyin.shortId=111 preserved alongside standard fields, got %s", string(dmPayloadBytes))
	}

	// Group chat session payload
	code, grpOut := callToolJSON(t, app.Service(), model.ToolSessionGet, map[string]any{"sessionID": "0:2:999"})
	if code != http.StatusOK {
		t.Fatalf("session.get group status=%d body=%+v", code, grpOut)
	}
	grpRaw := unwrapToolData(t, grpOut)
	grpPayloadBytes, _ := json.Marshal(grpRaw["payload"])
	var grpSP content.SessionPayload
	if err := json.Unmarshal(grpPayloadBytes, &grpSP); err != nil {
		t.Fatalf("unmarshal group session payload: %v", err)
	}
	if grpSP.ChatType != "group" || grpSP.MemberCount == nil || *grpSP.MemberCount != 42 || grpSP.UnreadCount == nil || *grpSP.UnreadCount != 0 {
		t.Fatalf("unexpected group SessionPayload: %+v raw=%s", grpSP, string(grpPayloadBytes))
	}
}

func TestV3MessagePayload_SenderMetaAndInlineEmojiUTF16Retroactive(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self"})
	avAsset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "avatar:owner2002",
		Kind:      "avatar",
		OriginURL: "https://p3-pc.douyinpic.com/owner2002.jpg",
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = st.UpsertUsers(ctx, []store.User{
		{UID: "2002", SecUID: "sec_2002", UniqueID: "owner_handle", Nickname: "OwnerAlice", AvatarFileID: avAsset.FileID},
		{UID: "3003", SecUID: "sec_3003", UniqueID: "member_handle", Nickname: "MemberBob"},
	})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{
			ConvID:           "0:2:888",
			ShortID:          888,
			ConvType:         2,
			Name:             "Emoji Group",
			OwnerUID:         "2002",
			ParticipantUIDs:  []string{"1001", "2002", "3003"},
			MemberCount:      3,
			HistoryExhausted: true,
		},
	})

	// Pre-populate SQLite messages BEFORE emoji catalog is loaded (verifying retroactive resolution!).
	tTrue := true
	_, err = st.UpsertConversationMessages(ctx, "0:2:888", []store.Message{
		{
			ServerID:    "m_emoji_1",
			ConvID:      "0:2:888",
			SenderUID:   "2002", // Group owner
			CreatedAtUS: 1700000001000000,
			TimestampMS: 1700000001000,
			MsgType:     model.MessageTypeText,
			Visible:     true,
			Content:     "嘿😀[捂脸]测试[赞]",
			PayloadJSON: `{"quote":{"messageID":"m_orig","senderName":"Bob","content":"哈哈[捂脸]"},"douyin":{"customTag":"keep_me"}}`,
		},
		{
			ServerID:    "m_emoji_2",
			ConvID:      "0:2:888",
			SenderUID:   "3003", // Regular member (not owner)
			CreatedAtUS: 1700000002000000,
			TimestampMS: 1700000002000,
			MsgType:     model.MessageTypeText,
			Visible:     true,
			Content:     "再来一个[捂脸]和[未知表情]",
		},
		{
			ServerID:    "m_recalled_old",
			ConvID:      "0:2:888",
			SenderUID:   "3003",
			CreatedAtUS: 1700000003000000,
			TimestampMS: 1700000003000,
			MsgType:     model.MessageTypeRecall,
			Visible:     true,
			IsRecalled:  true,
			Content:     "撤回了一条消息",
			PayloadJSON: `{"douyin":{"recallUid":"3003"}}`,
		},
	}, store.CoverageUpdate{
		UpdateHead:          true,
		HeadCoveredServerID: "m_recalled_old",
		HeadCoveredTimeMS:   1700000003000,
		UpdateOldest:        true,
		OldestCoveredTimeMS: 1700000001000,
		HistoryExhausted:    &tTrue,
		ClearHeadDirty:      true,
	})
	if err != nil {
		t.Fatal(err)
	}

	reg := synceng.NewEmojiRegistry(st)
	app, err := New(Config{
		MorningURL:    "http://127.0.0.1:18080",
		Key:           "k",
		StateDir:      t.TempDir(),
		Store:         st,
		EmojiRegistry: reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. With empty emoji catalog: graceful fallback (no entities, plain Content & existing fields intact).
	code, beforeOut := callToolJSON(t, app.Service(), model.ToolMessageGet, map[string]any{
		"sessionID": "0:2:888",
		"messageID": "m_emoji_1",
	})
	if code != http.StatusOK {
		t.Fatalf("message.get before catalog status=%d", code)
	}
	beforeRaw := unwrapToolData(t, beforeOut)
	beforePayloadBytes, _ := json.Marshal(beforeRaw["payload"])
	pBefore := content.DecodePayload(jsontext.Value(beforePayloadBytes))
	if pBefore == nil {
		t.Fatalf("expected non-nil payload before catalog")
	}
	if len(pBefore.Entities) != 0 {
		t.Fatalf("expected 0 entities with empty catalog, got %+v", pBefore.Entities)
	}
	if pBefore.Sender == nil || pBefore.Sender.Handle != "owner_handle" || pBefore.Sender.Role != "owner" || !strings.HasPrefix(pBefore.Sender.Avatar, "media://file_") {
		t.Fatalf("expected owner sender metadata, got %+v", pBefore.Sender)
	}

	// 2. Register official emoji catalog AFTER messages were already stored in SQLite!
	n, err := reg.Register(ctx, []douyin.EmojiItem{
		{DisplayName: "[捂脸]", URI: "emoji/wulian.png", URL: "https://p3-pc-sign.douyinpic.com/emoji/wulian.png"},
		{DisplayName: "[赞]", URI: "emoji/zan.png", URL: "https://p3-pc-sign.douyinpic.com/emoji/zan.png"},
	})
	if err != nil || n != 2 {
		t.Fatalf("Register emojis: n=%d err=%v", n, err)
	}

	// 3. Re-read messages via message.list -> retroactive emoji entities + exact UTF-16 surrogate pair offsets!
	code, listOut := callToolJSON(t, app.Service(), model.ToolMessageList, map[string]any{
		"sessionID": "0:2:888",
		"limit":     10,
	})
	if code != http.StatusOK {
		t.Fatalf("message.list status=%d body=%+v", code, listOut)
	}
	listRaw := unwrapToolData(t, listOut)
	items := listRaw["items"].([]any)
	if len(items) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(items))
	}

	// Check message 1: "嘿😀[捂脸]测试[赞]"
	// '嘿' (1) + '😀' (2 UTF-16 units) -> "[捂脸]" starts at UTF-16 offset 3, length 4!
	// "测试" (2) -> "[赞]" starts at UTF-16 offset 9, length 3!
	m1 := items[0].(map[string]any)
	if m1["content"] != "嘿😀[捂脸]测试[赞]" {
		t.Fatalf("plain text content MUST stay intact for search/AI, got %q", m1["content"])
	}
	m1PayloadBytes, _ := json.Marshal(m1["payload"])
	p1 := content.DecodePayload(jsontext.Value(m1PayloadBytes))
	if p1 == nil || len(p1.Entities) != 2 {
		t.Fatalf("expected 2 emoji entities on m1, got %+v raw=%s", p1, string(m1PayloadBytes))
	}
	if p1.Entities[0].Type != "emoji" || p1.Entities[0].Offset != 3 || p1.Entities[0].Length != 4 || !strings.HasPrefix(p1.Entities[0].Image, "media://file_") || !strings.HasSuffix(p1.Entities[0].Image, ".png") {
		t.Fatalf("unexpected entity[0] (UTF-16 surrogate pair offset check): %+v", p1.Entities[0])
	}
	if p1.Entities[1].Type != "emoji" || p1.Entities[1].Offset != 9 || p1.Entities[1].Length != 3 || !strings.HasPrefix(p1.Entities[1].Image, "media://file_") || !strings.HasSuffix(p1.Entities[1].Image, ".png") {
		t.Fatalf("unexpected entity[1]: %+v", p1.Entities[1])
	}
	// Quote.Content "哈哈[捂脸]" -> offset 2, length 4, SAME media:// ref as m1!
	if p1.Quote == nil || len(p1.Quote.Entities) != 1 || p1.Quote.Entities[0].Offset != 2 || p1.Quote.Entities[0].Length != 4 || p1.Quote.Entities[0].Image != p1.Entities[0].Image {
		t.Fatalf("unexpected quote emoji entities: %+v", p1.Quote)
	}
	// Existing douyin custom payload field preserved!
	var m1Map map[string]any
	_ = json.Unmarshal(m1PayloadBytes, &m1Map)
	if dy, ok := m1Map["douyin"].(map[string]any); !ok || dy["customTag"] != "keep_me" {
		t.Fatalf("expected douyin.customTag preserved, got %s", string(m1PayloadBytes))
	}

	// Check message 2: deduplicated file_id across messages & non-owner has empty Role!
	m2 := items[1].(map[string]any)
	m2PayloadBytes, _ := json.Marshal(m2["payload"])
	p2 := content.DecodePayload(jsontext.Value(m2PayloadBytes))
	if p2 == nil || len(p2.Entities) != 1 || p2.Entities[0].Image != p1.Entities[0].Image {
		t.Fatalf("expected deduplicated [捂脸] mediaRef across messages: m2=%+v want=%s", p2.Entities, p1.Entities[0].Image)
	}
	if p2.Sender == nil || p2.Sender.Handle != "member_handle" || p2.Sender.Role != "" {
		t.Fatalf("expected non-owner sender handle without owner role, got %+v", p2.Sender)
	}

	// Check message 3: retroactive Meta.Recalled=true on previously stored recalled row!
	m3 := items[2].(map[string]any)
	m3PayloadBytes, _ := json.Marshal(m3["payload"])
	p3 := content.DecodePayload(jsontext.Value(m3PayloadBytes))
	if p3 == nil || p3.Meta == nil || !p3.Meta.Recalled {
		t.Fatalf("expected retroactive payload.meta.recalled=true on m3, got %+v raw=%s", p3, string(m3PayloadBytes))
	}
}

func TestV3MessageList_StartMSEqualTimestampPagination_NoInfiniteLoop(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self"})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{ConvID: "0:1:1001:2002", ShortID: 555, ConvType: 1, PeerUID: "2002", Name: "Alice"},
	})

	// 5 messages ALL sharing the exact same TimestampMS == StartMS, with history_exhausted=false!
	sameTS := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC).UnixMilli()
	msgs := make([]store.Message, 0, 5)
	for i := 0; i < 5; i++ {
		msgs = append(msgs, store.Message{
			ServerID:    fmt.Sprintf("m_eq_%02d", i),
			ConvID:      "0:1:1001:2002",
			SenderUID:   "2002",
			CreatedAtUS: sameTS*1000 + int64(i),
			TimestampMS: sameTS,
			MsgType:     model.MessageTypeText,
			Visible:     true,
			Content:     fmt.Sprintf("eq %d", i),
		})
	}
	exhaustedFalse := false
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", msgs, store.CoverageUpdate{
		UpdateHead:          true,
		HeadCoveredServerID: "m_eq_04",
		HeadCoveredTimeMS:   sameTS,
		UpdateOldest:        true,
		OldestCoveredCursor: sameTS*1000 - 1,
		OldestCoveredTimeMS: sameTS,
		HistoryExhausted:    &exhaustedFalse,
		ClearHeadDirty:      true,
	}); err != nil {
		t.Fatal(err)
	}

	app, err := New(Config{
		MorningURL: "http://127.0.0.1:18080",
		Key:        "k",
		StateDir:   t.TempDir(),
		Store:      st,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Backward pagination with start == sameTS, end == sameTS + 1s, limit == 2 MUST terminate cleanly in 3 pages with zero duplicates!
	startStr := time.UnixMilli(sameTS).UTC().Format(time.RFC3339)
	endStr := time.UnixMilli(sameTS + 1000).UTC().Format(time.RFC3339)

	cursor := "END"
	seen := make(map[string]bool)
	pages := 0
	for {
		pages++
		if pages > 10 {
			t.Fatalf("infinite loop detected in equal-timestamp StartMS pagination!")
		}
		code, respOut := callToolJSON(t, app.Service(), model.ToolMessageList, map[string]any{
			"sessionID": "0:1:1001:2002",
			"start":     startStr,
			"end":       endStr,
			"before":    cursor,
			"limit":     2,
		})
		if code != http.StatusOK {
			t.Fatalf("page %d status=%d body=%+v", pages, code, respOut)
		}
		resp := unwrapToolData(t, respOut)
		items := resp["items"].([]any)
		for _, it := range items {
			id := it.(map[string]any)["id"].(string)
			if seen[id] {
				t.Fatalf("duplicate message %s returned on page %d", id, pages)
			}
			seen[id] = true
		}
		pag := resp["pagination"].(map[string]any)
		hasMore, _ := pag["has_more_before"].(bool)
		if !hasMore {
			hasMore, _ = pag["hasMoreBefore"].(bool)
		}
		if !hasMore {
			break
		}
		nextCursor, _ := pag["before_cursor"].(string)
		if nextCursor == "" {
			nextCursor, _ = pag["beforeCursor"].(string)
		}
		if nextCursor == "" || nextCursor == cursor {
			t.Fatalf("stalled cursor %q on page %d (pag=%+v)", nextCursor, pages, pag)
		}
		cursor = nextCursor
	}
	if len(seen) != 5 {
		t.Fatalf("expected all 5 equal-timestamp messages collected, got %d", len(seen))
	}
}

// TestForwardMessage_PreservesIngestedForwardCount verifies that normalized merged-forward
// payloads written with payload.forward.count at ingest time are served verbatim by message.get
// for both truncated previews (3 total / 2 preview) and zero-preview records (3 total / 0 preview).
func TestForwardMessage_PreservesIngestedForwardCount(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self"})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{ConvID: "0:1:1001:2002", ShortID: 777, ConvType: 1, PeerUID: "2002", Name: "Alice", HistoryExhausted: true},
	})

	twoSubsJSON, _ := json.Marshal([]model.Submessage{
		{SenderName: "Alice", Type: model.MessageTypeText, Content: "第一条"},
		{SenderName: "Bob", Type: model.MessageTypeText, Content: "第二条"},
	})
	tTrue := true
	_, err = st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{
		{
			ServerID:        "fwd_3total_2preview",
			ConvID:          "0:1:1001:2002",
			SenderUID:       "2002",
			CreatedAtUS:     1700000010000000,
			TimestampMS:     1700000010000,
			MsgType:         model.MessageTypeForward,
			Visible:         true,
			Content:         "项目讨论记录",
			SubmessagesJSON: string(twoSubsJSON),
			PayloadJSON:     `{"forward":{"title":"项目讨论记录","count":3},"douyin":{"kind":"forward","count":3}}`,
		},
		{
			ServerID:        "fwd_3total_0preview",
			ConvID:          "0:1:1001:2002",
			SenderUID:       "2002",
			CreatedAtUS:     1700000011000000,
			TimestampMS:     1700000011000,
			MsgType:         model.MessageTypeForward,
			Visible:         true,
			Content:         "无预览记录",
			SubmessagesJSON: "",
			PayloadJSON:     `{"forward":{"title":"无预览记录","count":3},"douyin":{"kind":"forward","count":3}}`,
		},
	}, store.CoverageUpdate{
		UpdateHead:          true,
		HeadCoveredServerID: "fwd_3total_0preview",
		HeadCoveredTimeMS:   1700000011000,
		UpdateOldest:        true,
		OldestCoveredTimeMS: 1700000010000,
		HistoryExhausted:    &tTrue,
		ClearHeadDirty:      true,
	})
	if err != nil {
		t.Fatal(err)
	}

	app, err := New(Config{
		MorningURL: "http://127.0.0.1:18080",
		Key:        "k",
		StateDir:   t.TempDir(),
		Store:      st,
	})
	if err != nil {
		t.Fatal(err)
	}

	assertForwardCount := func(msgID string, wantCount int64, wantSubLen int) {
		t.Helper()
		code, out := callToolJSON(t, app.Service(), model.ToolMessageGet, map[string]any{
			"sessionID": "0:1:1001:2002",
			"messageID": msgID,
		})
		if code != http.StatusOK {
			t.Fatalf("message.get(%s) status=%d body=%+v", msgID, code, out)
		}
		data := unwrapToolData(t, out)
		subCount, _ := data["submessageCount"].(float64)
		if int(subCount) != wantSubLen {
			t.Fatalf("%s: submessageCount=%v want %d", msgID, subCount, wantSubLen)
		}
		payloadBytes, _ := json.Marshal(data["payload"])
		p := content.DecodePayload(jsontext.Value(payloadBytes))
		if p == nil || p.Forward == nil || p.Forward.Count == nil || *p.Forward.Count != wantCount {
			t.Fatalf("%s: forward.count mismatch, got %+v raw=%s want %d", msgID, p, string(payloadBytes), wantCount)
		}
	}

	assertForwardCount("fwd_3total_2preview", 3, 2)
	assertForwardCount("fwd_3total_0preview", 3, 0)
}
