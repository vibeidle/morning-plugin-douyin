package channel

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

// TestToModelMessage_ServesStoredImageDimensionsWithoutRawJSON verifies that image Width/Height
// persisted into media_json at ingest time are served verbatim by message.list without touching message_raw.
func TestToModelMessage_ServesStoredImageDimensionsWithoutRawJSON(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self"})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{ConvID: "0:1:1001:2002", ShortID: 1, ConvType: 1, PeerUID: "2002", Name: "Peer", HistoryExhausted: true},
	})

	mediaSized, _ := json.Marshal([]model.Media{{
		URL:    "media://file_01test00000000000000000001.jpg",
		Type:   model.MediaTypeImage,
		Width:  640,
		Height: 1632,
	}})
	mediaZero, _ := json.Marshal([]model.Media{{
		URL:  "media://file_01test00000000000000000002.jpg",
		Type: model.MediaTypeImage,
	}})
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{
		{
			ServerID:    "m_sized",
			ConvID:      "0:1:1001:2002",
			SenderUID:   "2002",
			TimestampMS: 1000,
			VersionMS:   1000,
			MsgType:     model.MessageTypeImage,
			Visible:     true,
			Content:     "[图片]",
			MediaJSON:   string(mediaSized),
			RawJSON:     `{"aweType":2702,"cover_width":640,"cover_height":1632}`,
		},
		{
			ServerID:    "m_zero",
			ConvID:      "0:1:1001:2002",
			SenderUID:   "2002",
			TimestampMS: 2000,
			VersionMS:   2000,
			MsgType:     model.MessageTypeImage,
			Visible:     true,
			Content:     "[图片]",
			MediaJSON:   string(mediaZero),
			RawJSON:     `{"aweType":2702}`,
		},
	}, store.CoverageUpdate{}); err != nil {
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

	page, err := st.ListMessages(ctx, store.MessageListQuery{SessionID: "0:1:1001:2002", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	byID := make(map[string]model.Message, len(page.Items))
	for _, m := range page.Items {
		if m.RawJSON != "" {
			t.Fatalf("ListMessages must not load raw_json, got non-empty RawJSON on %s", m.ServerID)
		}
		byID[m.ServerID] = app.toModelMessage(ctx, m, "1001", nil, nil)
	}

	if got := byID["m_sized"].Media; len(got) != 1 || got[0].Width != 640 || got[0].Height != 1632 {
		t.Fatalf("m_sized: expected (640, 1632), got %+v", got)
	}
	if got := byID["m_zero"].Media; len(got) != 1 || got[0].Width != 0 || got[0].Height != 0 {
		t.Fatalf("m_zero: expected (0, 0), got %+v", got)
	}
}
