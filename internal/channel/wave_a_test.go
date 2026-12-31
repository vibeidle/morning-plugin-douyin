package channel

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"net/http"
	"strings"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

func TestT12_EnrichMessagePayload_ReactionEmojiImage(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self"})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{ConvID: "0:1:1001:2002", ShortID: 111, ConvType: 1, PeerUID: "2002", Name: "Alice", HistoryExhausted: true},
	})
	tTrue := true
	_, err = st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{
		{
			ServerID:    "m_react_1",
			ConvID:      "0:1:1001:2002",
			SenderUID:   "2002",
			CreatedAtUS: 1700000001000000,
			TimestampMS: 1700000001000,
			MsgType:     model.MessageTypeText,
			Visible:     true,
			Content:     "测试表情回应",
			PayloadJSON: `{"reactions":[{"name":"[微笑]","count":2,"chosen":true},{"emoji":"👍","name":"👍","count":1},{"name":"[未知]","count":1}]}`,
		},
	}, store.CoverageUpdate{
		UpdateHead:          true,
		HeadCoveredServerID: "m_react_1",
		HeadCoveredTimeMS:   1700000001000,
		UpdateOldest:        true,
		OldestCoveredTimeMS: 1700000001000,
		HistoryExhausted:    &tTrue,
		ClearHeadDirty:      true,
	})
	if err != nil {
		t.Fatal(err)
	}

	reg := synceng.NewEmojiRegistry(st)
	if _, err := reg.Register(ctx, []douyin.EmojiItem{
		{DisplayName: "[微笑]", URI: "emoji/weixiao.png", URL: "https://p3-pc-sign.douyinpic.com/emoji/weixiao.png"},
	}); err != nil {
		t.Fatal(err)
	}
	wantRef, ok := reg.Lookup("[微笑]")
	if !ok || !strings.HasPrefix(wantRef, "media://file_") {
		t.Fatalf("expected [微笑] in EmojiRegistry, got %q ok=%v", wantRef, ok)
	}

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

	code, out := callToolJSON(t, app.Service(), model.ToolMessageGet, map[string]any{
		"sessionID": "0:1:1001:2002",
		"messageID": "m_react_1",
	})
	if code != http.StatusOK {
		t.Fatalf("message.get status=%d body=%+v", code, out)
	}
	raw := unwrapToolData(t, out)
	payloadBytes, _ := json.Marshal(raw["payload"])
	p := content.DecodePayload(jsontext.Value(payloadBytes))
	if p == nil || len(p.Reactions) != 3 {
		t.Fatalf("expected 3 reactions, got %s", string(payloadBytes))
	}
	if p.Reactions[0].Image != wantRef || p.Reactions[0].Count != 2 || !p.Reactions[0].Chosen {
		t.Fatalf("reaction[0] not enriched with EmojiRegistry image: got %+v want image=%q", p.Reactions[0], wantRef)
	}
	if p.Reactions[1].Emoji != "👍" || p.Reactions[1].Image != "" {
		t.Fatalf("reaction[1] unexpected: %+v", p.Reactions[1])
	}
	if p.Reactions[2].Name != "[未知]" || p.Reactions[2].Image != "" {
		t.Fatalf("reaction[2] unexpected: %+v", p.Reactions[2])
	}
}
