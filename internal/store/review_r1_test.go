package store

import (
	"context"
	"path/filepath"
	"testing"
)

// M14 (store side): UpsertConversationMessages must report UpdatedVisible when payload_json (reactions) changes
// on an existing visible message, and report 0 UpdatedVisible on identical repeat pages.
func TestReviewR1_M14_UpsertReportsUpdatedVisibleOnReactionChange(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	if err := st.ApplyInboxBatch(ctx, 0, 1, []DiscoveredConversation{
		{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1},
	}, nil, nil, nil); err != nil {
		t.Fatal(err)
	}

	baseMsg := Message{
		ServerID:    "100",
		ConvID:      "0:1:1001:2002",
		SenderUID:   "1001",
		TimestampMS: 1700000001000,
		VersionMS:   1700000001000,
		MsgType:     "text",
		AweType:     700,
		Visible:     true,
		Content:     "hello",
		MediaJSON:   "[]",
		PayloadJSON: `{}`,
	}
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{baseMsg}, CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	// 1. Add reaction -> payload_json changes -> UpdatedVisible must contain message 100.
	withReaction := baseMsg
	withReaction.VersionMS = 1700000002000
	withReaction.PayloadJSON = `{"reactions":[{"name":"[微笑]","count":1,"chosen":true}]}`
	res1, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{withReaction}, CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res1.UpdatedVisible) != 1 || res1.UpdatedVisible[0].ServerID != "100" {
		t.Fatalf("after adding reaction, UpdatedVisible=%+v, want [100]", res1.UpdatedVisible)
	}

	// 2. Identical repeat page -> 0 UpdatedVisible.
	resRepeat, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{withReaction}, CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resRepeat.UpdatedVisible) != 0 {
		t.Fatalf("repeat identical page must produce 0 UpdatedVisible, got %+v", resRepeat.UpdatedVisible)
	}

	// 3. Remove reaction -> UpdatedVisible must contain message 100 again.
	removedReaction := baseMsg
	removedReaction.VersionMS = 1700000003000
	removedReaction.PayloadJSON = `{}`
	res2, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{removedReaction}, CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.UpdatedVisible) != 1 || res2.UpdatedVisible[0].ServerID != "100" {
		t.Fatalf("after removing reaction, UpdatedVisible=%+v, want [100]", res2.UpdatedVisible)
	}

	// 4. Recall -> RecalledVisible contains 100 AND UpdatedVisible must NOT duplicate 100.
	recalled := removedReaction
	recalled.VersionMS = 1700000004000
	recalled.MsgType = "recall"
	recalled.Content = "撤回了一条消息"
	recalled.IsRecalled = true
	recalled.PayloadJSON = `{"meta":{"recalled":true}}`
	res3, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{recalled}, CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res3.RecalledVisible) != 1 || res3.RecalledVisible[0].ServerID != "100" {
		t.Fatalf("after recall, RecalledVisible=%+v, want [100]", res3.RecalledVisible)
	}
	if len(res3.UpdatedVisible) != 0 {
		t.Fatalf("recalled message must not be duplicated in UpdatedVisible, got %+v", res3.UpdatedVisible)
	}
}
