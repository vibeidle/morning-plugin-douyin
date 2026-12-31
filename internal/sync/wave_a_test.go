package sync

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func TestBugB_Cmd301RecallControlAndTargetStoresOnlyOneVisibleRecallRow(t *testing.T) {
	h := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
	h.seedSingleDM(testDMConv, 100, "7600000162", 1700000001000)
	h.bootstrap()

	// Upstream cmd=301 returns BOTH:
	// 1. Recalled target message (f6=7, awe=703, ext[s:recalled]=true)
	// 2. Recall control message (awe=-1, RawContent="", ext[s:is_recalled]=true + s:recall_message_id)
	targetRecalled := douyin.RawMessage{
		ConvID:       testDMConv,
		ConvType:     1,
		ShortID:      100,
		ServerID:     "7600000162",
		CreatedAtUS:  1700000001000000,
		TimestampMS:  1700000001000,
		VersionMS:    1700000005000,
		TypeCode:     7,
		SenderUID:    "1001",
		SenderSecUID: "sec_self",
		RawContent:   `{"aweType":703,"text":"original message"}`,
		Ext:          map[string]string{"s:recalled": "true", "s:recall_uid": "1001"},
		Visible:      true,
	}
	controlRecall := douyin.RawMessage{
		ConvID:       testDMConv,
		ConvType:     1,
		ShortID:      100,
		ServerID:     "7600000163",
		CreatedAtUS:  1700000005000000,
		TimestampMS:  1700000005000,
		VersionMS:    1700000005000,
		TypeCode:     7,
		SenderUID:    "1001",
		SenderSecUID: "sec_self",
		RawContent:   "",
		Ext:          map[string]string{"s:is_recalled": "true", "s:recall_uid": "1001", "s:recall_message_id": "7600000162"},
		Visible:      true,
	}
	h.fc.convMessages[testDMConv] = []douyin.RawMessage{controlRecall, targetRecalled}
	h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
		Signals:    []douyin.RawMessage{controlRecall},
		NextCursor: 20,
	}

	h.Advance(time.Minute)
	if _, err := h.eng.PollOnce(h.ctx); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	page, err := h.st.ListMessages(h.ctx, store.MessageListQuery{
		SessionID: testDMConv,
		Limit:     50,
	})
	if err != nil {
		t.Fatalf("ListMessages: %v", err)
	}
	msgs := page.Items
	if len(msgs) != 1 {
		t.Fatalf("expected exactly 1 visible message row, got %d: %+v", len(msgs), msgs)
	}
	if msgs[0].ServerID != "7600000162" || msgs[0].MsgType != model.MessageTypeRecall || !msgs[0].IsRecalled || msgs[0].AweType != 703 {
		t.Fatalf("unexpected sole visible recall row: %+v", msgs[0])
	}
}

func TestBugC_GroupAvatarHTTPUpgradedToHTTPSOnPersist(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeClient()
	grpID := "group:http_avatar"
	fc.convInfos[grpID] = douyin.ConversationInfo{
		ConvID:   grpID,
		ShortID:  777,
		ConvType: 2,
		CoreInfo: douyin.ConversationCoreInfo{
			Name:     "HTTP Icon Group",
			Icon:     "http://p3-aweme-im-img.byteimg.com/tos-cn-i-av/group-icon.jpeg",
			OwnerUID: "1001",
		},
	}

	eng := NewEngine(Config{Store: st, Client: fc, Auth: setupAuthManager(t)})
	if err := eng.fetchAndStoreMetaAndUsers(ctx, []douyin.ConversationInfoReq{{ConvID: grpID, ShortID: 777, ConvType: 2}}, nil); err != nil {
		t.Fatalf("fetchAndStoreMetaAndUsers: %v", err)
	}
	conv, err := st.GetConversation(ctx, grpID)
	if err != nil {
		t.Fatalf("GetConversation: %v", err)
	}
	if conv.AvatarFileID == "" {
		t.Fatalf("expected non-empty group AvatarFileID")
	}
	asset, err := st.GetMediaAsset(ctx, conv.AvatarFileID)
	if err != nil {
		t.Fatalf("GetMediaAsset: %v", err)
	}
	wantURL := "https://p3-aweme-im-img.byteimg.com/tos-cn-i-av/group-icon.jpeg"
	if asset.OriginURL != wantURL {
		t.Fatalf("group avatar OriginURL=%q want %q", asset.OriginURL, wantURL)
	}
}

func TestBugC_HandlePathError_SanitizedDegradedLog(t *testing.T) {
	var logBuf bytes.Buffer
	oldDefault := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(oldDefault) })

	h := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
	secretCookie := "sessionid=SUPER_SECRET_COOKIE_12345"
	secretURL := "https://imapi.douyin.com/v1/message/get_by_conversation?x-signature=TOPSECRET999"
	err := fmt.Errorf("%w: imapi/cmd=301 HTTP 503 (%s %s)", douyin.ErrDegraded, secretCookie, secretURL)

	h.eng.handlePathError(h.ctx, "sweep", err)

	snap := h.eng.Status(h.ctx)
	if snap.LastError != "Upstream temporarily degraded; retrying with backoff." {
		t.Fatalf("user-facing lastError changed: got %q", snap.LastError)
	}
	logged := logBuf.String()
	if logged == "" {
		t.Fatalf("expected sanitized diagnostic warning log on ErrDegraded, got empty log")
	}
	if !strings.Contains(logged, "sweep") || !strings.Contains(logged, "imapi/cmd=301") {
		t.Fatalf("diagnostic log missing path or error summary: %q", logged)
	}
	for _, forbidden := range []string{"SUPER_SECRET_COOKIE_12345", "TOPSECRET999", "https://imapi.douyin.com", "sessionid="} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("diagnostic log leaked sensitive material %q: %q", forbidden, logged)
		}
	}
}

func TestT12_ReactionFingerprintInvalidationAndStoreUpdate(t *testing.T) {
	ctx := context.Background()
	st, convID := newDiskStoreWithDM(t, "reactions.db")

	baseMsg := douyin.RawMessage{
		ConvID: convID, ConvType: 1, ShortID: 100, ServerID: "msg-react-1",
		CreatedAtUS: 1700000001000000, TimestampMS: 1700000001000, VersionMS: 1700000001000,
		TypeCode: 7, SenderUID: "2000", SenderSecUID: "sec_2000",
		RawContent: `{"aweType":700,"text":"react to me"}`, Visible: true,
	}

	// Deterministic across property item order.
	mOrderA := baseMsg
	mOrderA.Properties = map[string][]douyin.PropertyItem{
		"se:[微笑]": {
			{UID: 1000, CreateTime: 100, IdempotentID: "a", Value: "1"},
			{UID: 2000, CreateTime: 101, IdempotentID: "b", Value: "1"},
		},
	}
	mOrderB := baseMsg
	mOrderB.Properties = map[string][]douyin.PropertyItem{
		"se:[微笑]": {
			{UID: 2000, CreateTime: 101, IdempotentID: "b", Value: "1"},
			{UID: 1000, CreateTime: 100, IdempotentID: "a", Value: "1"},
		},
	}
	if rawMessageFingerprint(mOrderA, "1000") != rawMessageFingerprint(mOrderB, "1000") {
		t.Fatalf("reaction fingerprint should be independent of PropertyItem slice order")
	}
	if rawMessageFingerprint(baseMsg, "1000") == rawMessageFingerprint(mOrderA, "1000") {
		t.Fatalf("adding reactions must change rawMessageFingerprint")
	}

	// End-to-end sync engine: initial message -> add reaction -> remove reaction updates SQLite row!
	fc := &benchFakeClient{pages: map[string][]douyin.RawMessage{convID: {baseMsg}}}
	nowMS := int64(1700000010000)
	eng := NewEngine(Config{Client: fc, Store: st, Now: func() time.Time { return time.UnixMilli(nowMS).UTC() }})
	conv, _ := st.GetConversation(ctx, convID)

	if _, err := eng.catchUpConversationHead(ctx, *conv, false, true, false, nil); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	m1, err := st.GetMessage(ctx, convID, "msg-react-1")
	if err != nil {
		t.Fatal(err)
	}
	if p := content.DecodePayload(jsontext.Value(m1.PayloadJSON)); p != nil && len(p.Reactions) != 0 {
		t.Fatalf("expected 0 reactions initially, got %+v", p.Reactions)
	}

	// Pass 2: reaction added with SAME VersionMS -> fingerprint invalidates and DB row updates!
	fc.pages[convID] = []douyin.RawMessage{mOrderA}
	nowMS += 5000
	if _, err := eng.catchUpConversationHead(ctx, *conv, false, true, false, nil); err != nil {
		t.Fatalf("pass 2 (add reaction): %v", err)
	}
	m2, err := st.GetMessage(ctx, convID, "msg-react-1")
	if err != nil {
		t.Fatal(err)
	}
	p2 := content.DecodePayload(jsontext.Value(m2.PayloadJSON))
	if p2 == nil || len(p2.Reactions) != 1 || p2.Reactions[0].Name != "[微笑]" || p2.Reactions[0].Count != 2 || !p2.Reactions[0].Chosen {
		t.Fatalf("expected updated reaction in DB after add, got payload=%q", m2.PayloadJSON)
	}

	// Pass 3: reaction removed -> fingerprint invalidates and DB row clears reactions!
	fc.pages[convID] = []douyin.RawMessage{baseMsg}
	nowMS += 5000
	if _, err := eng.catchUpConversationHead(ctx, *conv, false, true, false, nil); err != nil {
		t.Fatalf("pass 3 (remove reaction): %v", err)
	}
	m3, err := st.GetMessage(ctx, convID, "msg-react-1")
	if err != nil {
		t.Fatal(err)
	}
	if p3 := content.DecodePayload(jsontext.Value(m3.PayloadJSON)); p3 != nil && len(p3.Reactions) != 0 {
		t.Fatalf("expected reactions cleared after removal, got %+v", p3.Reactions)
	}
}
