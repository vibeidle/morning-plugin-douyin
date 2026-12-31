package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

type fakeClient struct {
	mu sync.Mutex

	profile      *douyin.UserProfile
	profileErr   error
	profileCalls int
	profileHook  func()

	// inbox -> cursor -> response
	inboxPages map[uint64]map[uint64]*douyin.GetByUserResponse
	inboxErr   error

	convInfos map[string]douyin.ConversationInfo
	// convID -> ordered newest-first messages
	convMessages map[string][]douyin.RawMessage
	convErr      error
	conv301Calls []conv301Call

	users   map[string]douyin.UserProfile // secUID -> profile
	userErr error

	spotlightUsers []douyin.SpotlightUser
	spotlightErr   error
	sendErr        error
	sendSeq        uint64
	sendReqs       []douyin.SendMessageReq
	route2Err      error
}

type conv301Call struct {
	ConvID  string
	ShortID uint64
	Cursor  uint64
	Limit   int
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		profile: &douyin.UserProfile{
			UID:      "1001",
			SecUID:   "sec_self",
			Nickname: "SelfUser",
			UniqueID: "self_uid",
		},
		inboxPages:   make(map[uint64]map[uint64]*douyin.GetByUserResponse),
		convInfos:    make(map[string]douyin.ConversationInfo),
		convMessages: make(map[string][]douyin.RawMessage),
		users:        make(map[string]douyin.UserProfile),
	}
}

func (f *fakeClient) ProfileSelf(_ context.Context) (*douyin.UserProfile, error) {
	f.mu.Lock()
	hook := f.profileHook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.profileCalls++
	if f.profileErr != nil {
		return nil, f.profileErr
	}
	cp := *f.profile
	return &cp, nil
}

func (f *fakeClient) GetByUser(_ context.Context, inbox uint64, cursor uint64, _ int) (*douyin.GetByUserResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inboxErr != nil {
		return nil, f.inboxErr
	}
	pages := f.inboxPages[inbox]
	if pages == nil {
		return &douyin.GetByUserResponse{NextCursor: cursor, HasMore: false}, nil
	}
	if resp, ok := pages[cursor]; ok {
		return resp, nil
	}
	return &douyin.GetByUserResponse{NextCursor: cursor, HasMore: false}, nil
}

func (f *fakeClient) GetConversationInfoList(_ context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]douyin.ConversationInfo, 0, len(reqs))
	for _, r := range reqs {
		if info, ok := f.convInfos[r.ConvID]; ok {
			out = append(out, info)
		}
	}
	return out, nil
}

func (f *fakeClient) GetByConversation(_ context.Context, convID string, shortID uint64, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conv301Calls = append(f.conv301Calls, conv301Call{
		ConvID: convID, ShortID: shortID, Cursor: cursor, Limit: limit,
	})
	if f.convErr != nil {
		return nil, f.convErr
	}
	all := f.convMessages[convID]
	if limit <= 0 {
		limit = 50
	}
	if cursor == 0 {
		cursor = douyin.LatestCursorAnchor
	}
	var filtered []douyin.RawMessage
	for _, m := range all {
		if m.CreatedAtUS <= cursor {
			filtered = append(filtered, m)
		}
	}
	hasMore := len(filtered) > limit
	if hasMore {
		filtered = filtered[:limit]
	}
	var nextCursor uint64
	if len(filtered) > 0 {
		last := filtered[len(filtered)-1]
		if last.CreatedAtUS > 0 {
			nextCursor = last.CreatedAtUS - 1
		}
	}
	return &douyin.GetByConversationResponse{
		Messages:   filtered,
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}, nil
}

func (f *fakeClient) BatchUserInfo(_ context.Context, secUIDs []string) ([]douyin.UserProfile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.userErr != nil {
		return nil, f.userErr
	}
	out := make([]douyin.UserProfile, 0, len(secUIDs))
	for _, sec := range secUIDs {
		if u, ok := f.users[sec]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

func (f *fakeClient) SendMessage(_ context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sendReqs = append(f.sendReqs, req)
	if f.sendErr != nil {
		return nil, f.sendErr
	}
	f.sendSeq++
	id := fmt.Sprintf("sent_%06d", f.sendSeq)
	return &douyin.SendMessageResp{
		ServerMessageID: id,
		ClientMessageID: req.ClientMessageID,
		ServerTimeMS:    1700000000000 + int64(f.sendSeq)*1000,
	}, nil
}

func (f *fakeClient) SpotlightRelations(_ context.Context, _ int) ([]douyin.SpotlightUser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.spotlightErr != nil {
		return nil, f.spotlightErr
	}
	out := make([]douyin.SpotlightUser, len(f.spotlightUsers))
	copy(out, f.spotlightUsers)
	return out, nil
}

func (f *fakeClient) NoticeList(_ context.Context, _ douyin.NoticeListParams) (*douyin.NoticeListResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.route2Err != nil {
		return nil, f.route2Err
	}
	return &douyin.NoticeListResponse{
		Items: []douyin.NoticeItem{{NoticeID: "n1", Category: "like", Summary: "liked"}},
	}, nil
}

func (f *fakeClient) NoticeCount(_ context.Context) (*douyin.NoticeCountResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.route2Err != nil {
		return nil, f.route2Err
	}
	return &douyin.NoticeCountResponse{
		TotalUnread: 3,
		Groups:      []douyin.NoticeGroupCount{{Group: 700, Count: 3}},
	}, nil
}

func (f *fakeClient) WatchHistory(_ context.Context, _ int64, _ int) (*douyin.VideoListResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.route2Err != nil {
		return nil, f.route2Err
	}
	return &douyin.VideoListResponse{Items: []douyin.VideoItem{{AwemeID: "h1", URL: "https://www.douyin.com/video/h1"}}}, nil
}

func (f *fakeClient) WatchLaterList(_ context.Context, _ int64, _ int) (*douyin.VideoListResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.route2Err != nil {
		return nil, f.route2Err
	}
	return &douyin.VideoListResponse{Items: []douyin.VideoItem{{AwemeID: "wl1", URL: "https://www.douyin.com/video/wl1"}}, Total: 1}, nil
}

func (f *fakeClient) CreatorWorks(_ context.Context, _ int64, _ int, _ int) (*douyin.CreatorWorksResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.route2Err != nil {
		return nil, f.route2Err
	}
	return &douyin.CreatorWorksResponse{Items: []douyin.VideoItem{{AwemeID: "cw1", URL: "https://www.douyin.com/video/cw1"}}}, nil
}

func (f *fakeClient) CreatorOverview(_ context.Context) (*douyin.CreatorOverviewResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.route2Err != nil {
		return nil, f.route2Err
	}
	return &douyin.CreatorOverviewResponse{
		Metrics: map[string]douyin.CreatorMetric{"play": {CurrentCount: 100}},
	}, nil
}

func (f *fakeClient) EmojiList(_ context.Context) ([]douyin.EmojiItem, error) {
	return nil, nil
}

func (f *fakeClient) ResolveFileMeta(_ context.Context, _ int64, _, _ string) ([]string, error) {
	return nil, nil
}

func (f *fakeClient) BatchBuildImage(_ context.Context, _ []string) (map[string][]string, error) {
	return nil, nil
}

func (f *fakeClient) SendMessageRich(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
	return f.SendMessage(ctx, douyin.SendMessageReq{
		ConvID:          in.ConvID,
		ConvType:        in.ConvType,
		ShortID:         in.ShortID,
		Text:            in.ContentJSON,
		ClientMessageID: in.ClientMessageID,
		Reference:       in.Reference,
	})
}

func (f *fakeClient) UploadImage(_ context.Context, data []byte) (*douyin.UploadedAsset, error) {
	f.mu.Lock()
	err := f.sendErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.UploadedAsset{
		URI:      "tos-cn-o-00061/img",
		SKey:     "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		MD5:      "d41d8cd98f00b204e9800998ecf8427e",
		DataSize: int64(len(data)),
		Width:    320,
		Height:   240,
	}, nil
}

func (f *fakeClient) UploadFile(_ context.Context, data []byte) (*douyin.UploadedAsset, error) {
	f.mu.Lock()
	err := f.sendErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.UploadedAsset{
		URI:      "tos-cn-o-18249/file",
		SKey:     "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		MD5:      "d41d8cd98f00b204e9800998ecf8427e",
		DataSize: int64(len(data)),
	}, nil
}

func (f *fakeClient) ListStickers(_ context.Context) (*douyin.StickerListResponse, error) {
	f.mu.Lock()
	err := f.route2Err
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.StickerListResponse{
		Items: []douyin.StickerItem{{
			ID: 1, IDStr: "1", DisplayName: "开心", URL: "https://p3-sign.douyinpic.com/s1.webp", URI: "tos-cn/s1", Width: 200, Height: 200,
		}},
	}, nil
}

func (f *fakeClient) SearchStickers(_ context.Context, keyword string) (*douyin.StickerListResponse, error) {
	f.mu.Lock()
	err := f.route2Err
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.StickerListResponse{
		Items: []douyin.StickerItem{{
			ID: 2, IDStr: "2", DisplayName: keyword, URL: "https://p3-sign.douyinpic.com/s2.webp", URI: "tos-cn/s2", Width: 200, Height: 200,
		}},
	}, nil
}

func (f *fakeClient) RecallMessage(_ context.Context, _ string, _ douyin.RecallMessageRequest) error {
	f.mu.Lock()
	err := f.sendErr
	f.mu.Unlock()
	return err
}

func (f *fakeClient) ModifyMessageProperty(_ context.Context, _ string, _ douyin.ModifyPropertyRequest) error {
	f.mu.Lock()
	err := f.sendErr
	f.mu.Unlock()
	return err
}

type recordedEvent struct {
	Kind    string
	SelfID  string
	MsgIDs  []string
	Seq     int64
	Payload string
}

type fakeEmitter struct {
	mu     sync.Mutex
	events []recordedEvent
}

func (e *fakeEmitter) EmitChannelUpdated(_ context.Context, info model.ChannelInfo) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var selfID string
	if info.SelfID != nil {
		selfID = *info.SelfID
	}
	e.events = append(e.events, recordedEvent{
		Kind:    "channel.updated",
		SelfID:  selfID,
		Payload: string(info.Payload),
	})
	return nil
}

func (e *fakeEmitter) EmitMessagesCreated(_ context.Context, msgs []store.Message) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	ids := make([]string, 0, len(msgs))
	for _, m := range msgs {
		ids = append(ids, m.ServerID)
	}
	e.events = append(e.events, recordedEvent{Kind: "message.created", MsgIDs: ids})
	return nil
}

func (e *fakeEmitter) EmitMessagesUpdated(_ context.Context, msgs []store.Message) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	ids := make([]string, 0, len(msgs))
	for _, m := range msgs {
		ids = append(ids, m.ServerID)
	}
	e.events = append(e.events, recordedEvent{Kind: "message.updated", MsgIDs: ids})
	return nil
}

func (e *fakeEmitter) EmitDirectoryChanged(_ context.Context, seq int64, _ []store.User, _ []store.Conversation) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, recordedEvent{Kind: "sync.delta", Seq: seq})
	return nil
}

func (e *fakeEmitter) snapshot() []recordedEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]recordedEvent, len(e.events))
	copy(out, e.events)
	return out
}

func (e *fakeEmitter) reset() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = nil
}

func makeRawTextMsg(convID string, convType, shortID uint64, serverID, senderUID, senderSec string, tsMS int64, text string) douyin.RawMessage {
	content, _ := json.Marshal(map[string]any{"aweType": 700, "text": text})
	return douyin.RawMessage{
		ConvID:       convID,
		ConvType:     convType,
		ShortID:      shortID,
		ServerID:     serverID,
		CreatedAtUS:  uint64(tsMS) * 1000,
		TimestampMS:  tsMS,
		VersionMS:    tsMS,
		TypeCode:     7,
		SenderUID:    senderUID,
		SenderSecUID: senderSec,
		RawContent:   string(content),
		Visible:      true,
	}
}

func setupAuthManager(t *testing.T) *auth.Manager {
	t.Helper()
	dir := t.TempDir()
	mgr := auth.NewManager(dir)
	_, err := mgr.SavePrepared(context.Background(), map[string]string{"sessionid": "synthetic_sess_123", "sid_guard": "tok%7C1800000000%7C5184000%7CMon"}, "", nil)
	if err != nil {
		t.Fatalf("save credentials: %v", err)
	}
	return mgr
}

func TestBootstrap_M10Isolation_SelfIDFirst_AndNoDirectCmd200Messages(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeClient()
	// cmd=200 returns 1 signal for group conv, while cmd=301 has 55 messages (more than page 1 limit=50).
	convID := "group:1"
	fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {
			Signals: []douyin.RawMessage{
				makeRawTextMsg(convID, 2, 9001, "sig_only_in_200", "2002", "sec_2002", 1700000055000, "cmd200 only"),
			},
			NextCursor: 100,
			HasMore:    false,
		},
	}
	fc.convInfos[convID] = douyin.ConversationInfo{
		ConvID:      convID,
		ShortID:     9001,
		ConvType:    2,
		MemberCount: 2,
		Participants: []douyin.Participant{
			{UID: "1001", SecUID: "sec_self"},
			{UID: "2002", SecUID: "sec_2002"},
		},
		CoreInfo: douyin.ConversationCoreInfo{Name: "Hotpot Squad", OwnerUID: "1001"},
	}
	fc.users["sec_2002"] = douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}

	// Build 55 messages newest-first in cmd=301.
	msgs := make([]douyin.RawMessage, 0, 55)
	for i := 55; i >= 1; i-- {
		msgs = append(msgs, makeRawTextMsg(convID, 2, 9001, fmt.Sprintf("m%03d", i), "2002", "sec_2002", 1700000000000+int64(i)*1000, fmt.Sprintf("msg %d", i)))
	}
	fc.convMessages[convID] = msgs

	em := &fakeEmitter{}
	var taskStates []string
	now := time.UnixMilli(1700000100000)
	eng := NewEngine(Config{
		Store:   st,
		Client:  fc,
		Auth:    setupAuthManager(t),
		Emitter: em,
		Now:     func() time.Time { return now },
		OnTaskProgress: func(_, _, state string, _, _ float64, _, _ string) {
			taskStates = append(taskStates, state)
		},
	})

	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("PollOnce bootstrap failed: %v", err)
	}

	// Verify cmd=200 message was NEVER written to messages table.
	if _, err := st.GetMessageAny(ctx, "sig_only_in_200"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected cmd=200 signal NOT in messages table, got err=%v", err)
	}

	// Verify bootstrap only pulled page 1 (50 msgs) and cleared head_dirty=0.
	conv, err := st.GetConversation(ctx, convID)
	if err != nil {
		t.Fatal(err)
	}
	if conv.HeadDirty {
		t.Fatalf("expected head_dirty=false after bootstrap")
	}
	if conv.HistoryExhausted {
		t.Fatalf("expected history_exhausted=false since 55 > 50")
	}
	if conv.HeadCoveredServerID != "m055" {
		t.Fatalf("expected head_covered_server_id=m055, got %q", conv.HeadCoveredServerID)
	}

	// Verify M10: NO message.created emitted during bootstrap; FIRST event is channel.updated with selfID="1001".
	evs := em.snapshot()
	if len(evs) == 0 {
		t.Fatalf("expected at least channel.updated event")
	}
	if evs[0].Kind != "channel.updated" || evs[0].SelfID != "1001" {
		t.Fatalf("first event must be channel.updated with selfID=1001, got %+v", evs[0])
	}
	for _, ev := range evs {
		if ev.Kind == "message.created" {
			t.Fatalf("bootstrap must NEVER emit message.created, got %+v", ev)
		}
	}
	if len(taskStates) == 0 || taskStates[len(taskStates)-1] != "succeeded" {
		t.Fatalf("expected task progress reporting ending in succeeded, got %v", taskStates)
	}
}

func TestC1Recall_InPageAndPage2Plus_AndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeClient()
	convID := "0:1:1001:2002"
	fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {
			Signals: []douyin.RawMessage{
				makeRawTextMsg(convID, 1, 7001, "s1", "2002", "sec_2002", 1700000060000, "init"),
			},
			NextCursor: 10,
			HasMore:    false,
		},
	}
	// 60 messages: m060..m001 (m060 is in page 1, m005 is in page 2!)
	msgs := make([]douyin.RawMessage, 0, 60)
	for i := 60; i >= 1; i-- {
		msgs = append(msgs, makeRawTextMsg(convID, 1, 7001, fmt.Sprintf("m%03d", i), "2002", "sec_2002", 1700000000000+int64(i)*1000, fmt.Sprintf("text %d", i)))
	}
	fc.convMessages[convID] = msgs

	now := time.UnixMilli(1700000100000)
	em := &fakeEmitter{}
	authMgr := setupAuthManager(t)
	eng := NewEngine(Config{
		Store: st, Client: fc, Auth: authMgr, Emitter: em,
		Now: func() time.Time { return now },
	})
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("bootstrap failed: %v", err)
	}
	// Backfill page 2 so m005 is locally stored too.
	if _, err := eng.BackfillConversation(ctx, convID, 2); err != nil {
		t.Fatalf("backfill failed: %v", err)
	}
	em.reset()

	// Now advance clock by 1 minute (<= 10 min outage threshold).
	// Trigger PURE RECALL (no new message): recall m058 (in page 1) and m005 (in page 2!).
	now = now.Add(time.Minute)
	for i := range fc.convMessages[convID] {
		if fc.convMessages[convID][i].ServerID == "m058" || fc.convMessages[convID][i].ServerID == "m005" {
			fc.convMessages[convID][i].IsRecalled = true
			fc.convMessages[convID][i].VersionMS += 5000
			fc.convMessages[convID][i].Ext = map[string]string{"s:is_recalled": "true", "s:recall_uid": "2002"}
		}
	}
	fc.inboxPages[2][10] = &douyin.GetByUserResponse{
		Signals: []douyin.RawMessage{
			{
				ConvID: convID, ConvType: 1, ShortID: 7001, ServerID: "rc1", TypeCode: 50002,
				TargetServerID: "m058", Ext: map[string]string{"s:target_server_message_id": "m058", "s:invisible": "1"},
			},
			{
				ConvID: convID, ConvType: 1, ShortID: 7001, ServerID: "rc2", TypeCode: 50002,
				TargetServerID: "m005", Ext: map[string]string{"s:target_server_message_id": "m005", "s:invisible": "1"},
			},
		},
		NextCursor: 20,
		HasMore:    false,
	}

	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("poll recall failed: %v", err)
	}

	// Both m058 and m005 must be marked recalled in DB and emitted as message.updated!
	for _, id := range []string{"m058", "m005"} {
		m, err := st.GetMessage(ctx, convID, id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if !m.IsRecalled {
			t.Fatalf("expected %s to be recalled", id)
		}
	}
	var updatedIDs []string
	for _, ev := range em.snapshot() {
		if ev.Kind == "message.created" {
			t.Fatalf("pure recall must not emit message.created: %+v", ev)
		}
		if ev.Kind == "message.updated" {
			updatedIDs = append(updatedIDs, ev.MsgIDs...)
		}
	}
	if len(updatedIDs) != 2 {
		t.Fatalf("expected 2 message.updated events (m058 and m005), got %v", updatedIDs)
	}

	// Simulate crash after sync_cursors committed & head_dirty=1 (before cmd=301 ran).
	em.reset()
	now = now.Add(time.Minute)
	newMsg := makeRawTextMsg(convID, 1, 7001, "m061", "2002", "sec_2002", 1700000061000, "after crash")
	fc.convMessages[convID] = append([]douyin.RawMessage{newMsg}, fc.convMessages[convID]...)
	if err := st.ApplyInboxBatch(ctx, 2, 30, nil, []string{convID}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Restart brand-new Engine against the same Store!
	eng2 := NewEngine(Config{
		Store: st, Client: fc, Auth: authMgr, Emitter: em,
		Now: func() time.Time { return now },
	})
	if _, err := eng2.PollOnce(ctx); err != nil {
		t.Fatalf("post-crash PollOnce failed: %v", err)
	}
	if _, err := st.GetMessage(ctx, convID, "m061"); err != nil {
		t.Fatalf("expected m061 recovered after crash via head_dirty=1: %v", err)
	}
}

func TestOutageThresholdM10_AndN4Sweep_AndR3ErrorClassification(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeClient()
	convID := "0:1:1001:3003"
	fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {
			Signals: []douyin.RawMessage{
				makeRawTextMsg(convID, 1, 8001, "s1", "3003", "sec_3003", 1700000001000, "hello"),
			},
			NextCursor: 10,
			HasMore:    false,
		},
	}
	fc.convMessages[convID] = []douyin.RawMessage{
		makeRawTextMsg(convID, 1, 8001, "m001", "3003", "sec_3003", 1700000001000, "hello"),
	}

	now := time.UnixMilli(1700000010000)
	em := &fakeEmitter{}
	eng := NewEngine(Config{
		Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em,
		ActiveSweepInterval: 1 * time.Minute,
		IdleSweepInterval:   24 * time.Hour,
		OutageThreshold:     10 * time.Minute,
		Now:                 func() time.Time { return now },
	})
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	em.reset()

	// N4 Sweep: new message ONLY in cmd=301 (no cmd=200 signal). Advance 2 min (<= 10m outage, >= 1m sweep).
	now = now.Add(2 * time.Minute)
	fc.convMessages[convID] = append([]douyin.RawMessage{
		makeRawTextMsg(convID, 1, 8001, "m002_sweep", "3003", "sec_3003", 1700000020000, "only in 301"),
	}, fc.convMessages[convID]...)
	if _, err := eng.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce failed: %v", err)
	}
	if _, err := st.GetMessage(ctx, convID, "m002_sweep"); err != nil {
		t.Fatalf("expected m002_sweep persisted via N4 sweep: %v", err)
	}
	var gotCreated bool
	for _, ev := range em.snapshot() {
		if ev.Kind == "message.created" && len(ev.MsgIDs) == 1 && ev.MsgIDs[0] == "m002_sweep" {
			gotCreated = true
		}
	}
	if !gotCreated {
		t.Fatalf("expected message.created for N4 swept message, events=%+v", em.snapshot())
	}

	// M10 >10min outage: advance 15 minutes, add m003 via cmd=200 -> MUST persist, MUST NOT emit message.created!
	em.reset()
	now = now.Add(15 * time.Minute)
	fc.convMessages[convID] = append([]douyin.RawMessage{
		makeRawTextMsg(convID, 1, 8001, "m003_outage", "3003", "sec_3003", 1700000900000, "during long outage"),
	}, fc.convMessages[convID]...)
	fc.inboxPages[2][10] = &douyin.GetByUserResponse{
		Signals:    []douyin.RawMessage{makeRawTextMsg(convID, 1, 8001, "s2", "3003", "sec_3003", 1700000900000, "sig")},
		NextCursor: 20, HasMore: false,
	}
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("PollOnce after long outage failed: %v", err)
	}
	if _, err := st.GetMessage(ctx, convID, "m003_outage"); err != nil {
		t.Fatalf("expected m003_outage persisted: %v", err)
	}
	for _, ev := range em.snapshot() {
		if ev.Kind == "message.created" {
			t.Fatalf("long outage (>10m) must NOT emit message.created, got %+v", ev)
		}
	}

	// R3: ErrDegraded -> state=degraded (NOT auth_expired).
	fc.inboxErr = douyin.ErrDegraded
	_, _ = eng.PollOnce(ctx)
	if stSnap := eng.Status(ctx); stSnap.AuthState != StateDegraded {
		t.Fatalf("expected degraded state on ErrDegraded, got %s", stSnap.AuthState)
	}

	// R3: ErrAuthExpired -> state=auth_expired + channel.updated emitted.
	em.reset()
	fc.inboxErr = douyin.ErrAuthExpired
	_, _ = eng.PollOnce(ctx)
	if stSnap := eng.Status(ctx); stSnap.AuthState != StateAuthExpired {
		t.Fatalf("expected auth_expired state on ErrAuthExpired, got %s", stSnap.AuthState)
	}
	var gotAuthUpdated bool
	for _, ev := range em.snapshot() {
		if ev.Kind == "channel.updated" {
			gotAuthUpdated = true
		}
	}
	if !gotAuthUpdated {
		t.Fatalf("expected channel.updated on ErrAuthExpired transition")
	}
}
