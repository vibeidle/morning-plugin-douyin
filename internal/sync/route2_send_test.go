package sync

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func TestSpotlightRelations_BootstrapAnd24hRefreshAndNonBlockingFailure(t *testing.T) {
	ctx := context.Background()

	t.Run("bootstrap populates spotlight contacts and 24h sweep refreshes new contacts", func(t *testing.T) {
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		fc := newFakeClient()
		t0 := time.UnixMilli(1700000000000)
		fc.spotlightUsers = []douyin.SpotlightUser{
			{UID: "8001", SecUID: "sec_8001", UniqueID: "spot_one", Nickname: "SpotOne", AvatarURL: "https://p3.douyinpic.com/spot1.jpg", FollowStatus: 2, FollowerStatus: 1},
		}
		fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {NextCursor: 10},
		}

		now := t0
		em := &fakeEmitter{}
		eng := NewEngine(Config{
			Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em,
			Now: func() time.Time { return now },
		})

		if _, err := eng.PollOnce(ctx); err != nil {
			t.Fatalf("bootstrap PollOnce: %v", err)
		}
		u1, err := st.GetUser(ctx, "8001")
		if err != nil || u1.Nickname != "SpotOne" || u1.AvatarFileID == "" {
			t.Fatalf("expected spotlight user 8001 persisted with avatar, got u=%+v err=%v", u1, err)
		}
		var gotDelta bool
		for _, ev := range em.snapshot() {
			if ev.Kind == "sync.delta" {
				gotDelta = true
			}
		}
		if !gotDelta {
			t.Fatalf("expected sync.delta after spotlight contact enrichment, events=%+v", em.snapshot())
		}

		// 24h+1m later: new spotlight user appears and is synced by sweep.
		em.reset()
		fc.mu.Lock()
		fc.spotlightUsers = append(fc.spotlightUsers, douyin.SpotlightUser{
			UID: "8002", SecUID: "sec_8002", Nickname: "SpotTwo",
		})
		fc.mu.Unlock()
		now = t0.Add(24*time.Hour + time.Minute)
		if _, err := eng.SweepOnce(ctx); err != nil {
			t.Fatalf("24h SweepOnce: %v", err)
		}
		if u2, err := st.GetUser(ctx, "8002"); err != nil || u2.Nickname != "SpotTwo" {
			t.Fatalf("expected spotlight user 8002 refreshed after 24h, got u=%+v err=%v", u2, err)
		}
	})

	t.Run("spotlight failure does not block bootstrap or message sync and sets metadata backoff", func(t *testing.T) {
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		fc := newFakeClient()
		t0 := time.UnixMilli(1700000000000)
		convID := "0:1:1001:2002"
		fc.spotlightErr = douyin.ErrDegraded
		fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{makeRawTextMsg(convID, 1, 100, "s1", "2002", "sec_2002", t0.UnixMilli()-1000, "hi")}, NextCursor: 10},
		}
		fc.convMessages[convID] = []douyin.RawMessage{
			makeRawTextMsg(convID, 1, 100, "m1", "2002", "sec_2002", t0.UnixMilli()-1000, "hi"),
		}
		fc.convInfos[convID] = douyin.ConversationInfo{ConvID: convID, ShortID: 100, ConvType: 1}

		now := t0
		eng := NewEngine(Config{
			Store: st, Client: fc, Auth: setupAuthManager(t),
			Now: func() time.Time { return now },
		})
		if _, err := eng.PollOnce(ctx); err != nil {
			t.Fatalf("bootstrap MUST succeed even when SpotlightRelations fails: %v", err)
		}
		if _, err := st.GetMessage(ctx, convID, "m1"); err != nil {
			t.Fatalf("expected message m1 synced despite spotlight failure: %v", err)
		}
		if eng.MetaBackoff() != DefaultDegradedInitialBackoff {
			t.Fatalf("expected MetaBackoff=%v after spotlight failure, got %v", DefaultDegradedInitialBackoff, eng.MetaBackoff())
		}
	})
}

type failAll610CountingClient struct {
	*fakeClient
	mu    sync.Mutex
	calls int
	fail  bool
}

func (c *failAll610CountingClient) GetConversationInfoList(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
	c.mu.Lock()
	c.calls++
	shouldFail := c.fail
	c.mu.Unlock()
	if shouldFail {
		return nil, douyin.ErrDegraded
	}
	return c.fakeClient.GetConversationInfoList(ctx, reqs)
}

func (c *failAll610CountingClient) getCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func TestOpusA1_MetadataBackoffExponentialAndReset(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeClient()
	t0 := time.UnixMilli(1700000000000)
	convA := "0:1:1001:2002"
	grpFail := "0:2:999888"
	fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {Signals: []douyin.RawMessage{makeRawTextMsg(convA, 1, 100, "s1", "2002", "sec_2002", t0.UnixMilli()-1000, "hi")}, NextCursor: 10},
	}
	fc.convInfos[convA] = douyin.ConversationInfo{ConvID: convA, ShortID: 100, ConvType: 1}
	fc.convMessages[convA] = []douyin.RawMessage{makeRawTextMsg(convA, 1, 100, "m1", "2002", "sec_2002", t0.UnixMilli()-1000, "hi")}

	cc := &failAll610CountingClient{fakeClient: fc, fail: false}
	now := t0
	eng := NewEngine(Config{
		Store: st, Client: cc, Auth: setupAuthManager(t),
		DegradedInitialBackoff: 10 * time.Second,
		DegradedMaxBackoff:     5 * time.Minute,
		Now:                    func() time.Time { return now },
	})

	// Bootstrap succeeds.
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	callsAfterBoot := cc.getCalls()

	// Discover grpFail while cmd=610 is failing persistently.
	cc.mu.Lock()
	cc.fail = true
	cc.mu.Unlock()
	fc.inboxPages[2][10] = &douyin.GetByUserResponse{
		Signals:    []douyin.RawMessage{makeRawTextMsg(grpFail, 2, 999888, "s_fail", "3003", "sec_3003", t0.Add(15*time.Second).UnixMilli(), "hi")},
		NextCursor: 20,
	}
	fc.convMessages[grpFail] = []douyin.RawMessage{makeRawTextMsg(grpFail, 2, 999888, "m_fail", "3003", "sec_3003", t0.Add(15*time.Second).UnixMilli(), "hi")}

	now = t0.Add(15 * time.Second)
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("PollOnce should not fail on background 610 error: %v", err)
	}
	if eng.MetaBackoff() != 10*time.Second {
		t.Fatalf("want initial metaBackoff=10s, got %v", eng.MetaBackoff())
	}
	callsAfter1stFail := cc.getCalls()
	if callsAfter1stFail <= callsAfterBoot {
		t.Fatalf("expected cmd=610 attempt for grpFail")
	}

	// 5 seconds later (within 10s backoff window): PollOnce + SweepOnce MUST skip cmd=610!
	now = now.Add(5 * time.Second)
	_, _ = eng.PollOnce(ctx)
	_, _ = eng.SweepOnce(ctx)
	if cc.getCalls() != callsAfter1stFail {
		t.Fatalf("cmd=610 must be skipped during 10s backoff window: got %d calls, want %d", cc.getCalls(), callsAfter1stFail)
	}

	// After 10s expires: next attempt doubles backoff to 20s!
	now = now.Add(6 * time.Second)
	_, _ = eng.PollOnce(ctx)
	if eng.MetaBackoff() != 20*time.Second {
		t.Fatalf("want doubled metaBackoff=20s, got %v", eng.MetaBackoff())
	}
	callsAfter2ndFail := cc.getCalls()

	// 15 seconds later (within 20s backoff window): still skipped!
	now = now.Add(15 * time.Second)
	_, _ = eng.PollOnce(ctx)
	if cc.getCalls() != callsAfter2ndFail {
		t.Fatalf("cmd=610 must be skipped during 20s backoff window")
	}

	// NotifyCredentialsChanged resets meta backoff immediately.
	eng.NotifyCredentialsChanged()
	if eng.MetaBackoff() != 0 {
		t.Fatalf("expected NotifyCredentialsChanged to reset metaBackoff, got %v", eng.MetaBackoff())
	}

	// Recover upstream -> succeeds and keeps metaBackoff=0.
	cc.mu.Lock()
	cc.fail = false
	cc.mu.Unlock()
	fc.convInfos[grpFail] = douyin.ConversationInfo{
		ConvID: grpFail, ShortID: 999888, ConvType: 2,
		CoreInfo: douyin.ConversationCoreInfo{Name: "Healed Group"},
	}
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("recovery PollOnce: %v", err)
	}
	if eng.MetaBackoff() != 0 {
		t.Fatalf("expected metaBackoff=0 after success, got %v", eng.MetaBackoff())
	}
	if g, err := st.GetConversation(ctx, grpFail); err != nil || g.Name != "Healed Group" {
		t.Fatalf("expected grpFail metadata healed, got %+v err=%v", g, err)
	}
}

func TestSendMessage_PersistDedupAndValidation(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeClient()
	convID := "0:1:1001:2002"
	t0 := time.UnixMilli(1700000000000)
	fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {Signals: []douyin.RawMessage{makeRawTextMsg(convID, 1, 505, "s1", "2002", "sec_2002", t0.UnixMilli()-5000, "hello")}, NextCursor: 10},
	}
	fc.convInfos[convID] = douyin.ConversationInfo{ConvID: convID, ShortID: 505, ConvType: 1}
	fc.convMessages[convID] = []douyin.RawMessage{makeRawTextMsg(convID, 1, 505, "m_init", "2002", "sec_2002", t0.UnixMilli()-5000, "hello")}

	now := t0
	em := &fakeEmitter{}
	eng := NewEngine(Config{
		Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em,
		ActiveSweepInterval: time.Minute,
		Now:                 func() time.Time { return now },
	})
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	em.reset()

	// Send 2 text blocks in order.
	sent, err := eng.SendMessage(ctx, model.SendRequest{
		SessionID: convID,
		Contents: []model.SendContent{
			{Type: "text", Content: "first reply"},
			{Type: "", Content: "second reply"},
		},
	})
	if err != nil {
		t.Fatalf("SendMessage error: %v", err)
	}
	if len(sent) != 2 {
		t.Fatalf("expected 2 sent messages, got %d", len(sent))
	}
	if sent[0].Content != "first reply" || sent[1].Content != "second reply" {
		t.Fatalf("order mismatch: %+v", sent)
	}
	if sent[0].SenderUID != "1001" || sent[0].MsgType != model.MessageTypeText || sent[0].AweType != 700 || !sent[0].Visible {
		t.Fatalf("unexpected persisted sent message: %+v", sent[0])
	}

	// Verify immediately readable from SQLite, VersionMS==0 (M2), and head_covered NOT advanced by SendMessage (M1).
	got0, err := st.GetMessage(ctx, convID, sent[0].ServerID)
	if err != nil || got0.Content != "first reply" || got0.VersionMS != 0 {
		t.Fatalf("expected provisional sent[0] persisted with version_ms=0, got %+v err=%v", got0, err)
	}
	conv, err := st.GetConversation(ctx, convID)
	if err != nil || conv.HeadCoveredServerID != "m_init" {
		t.Fatalf("M1: SendMessage MUST NOT advance head_covered (want m_init), got %+v err=%v", conv, err)
	}

	// Simulate cmd=301 subsequently returning both sent messages -> MUST deduplicate with ZERO duplicate message.created!
	fc.mu.Lock()
	fc.convMessages[convID] = append([]douyin.RawMessage{
		makeRawTextMsg(convID, 1, 505, sent[1].ServerID, "1001", "sec_self", sent[1].TimestampMS, "second reply"),
		makeRawTextMsg(convID, 1, 505, sent[0].ServerID, "1001", "sec_self", sent[0].TimestampMS, "first reply"),
	}, fc.convMessages[convID]...)
	fc.mu.Unlock()
	now = now.Add(2 * time.Minute)
	if _, err := eng.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	for _, ev := range em.snapshot() {
		if ev.Kind == "message.created" {
			t.Fatalf("cmd=301 sweep MUST deduplicate already-persisted sent messages without emitting message.created: %+v", ev)
		}
	}

	// Validation cases (must return store.ErrInvalidArgument, never silently drop).
	tooMany := make([]model.SendContent, 101)
	for i := range tooMany {
		tooMany[i] = model.SendContent{Type: "text", Content: "x"}
	}
	invalidCases := []struct {
		name string
		req  model.SendRequest
	}{
		{"empty sessionID", model.SendRequest{Contents: []model.SendContent{{Type: "text", Content: "hi"}}}},
		{"subsessionID set", model.SendRequest{SessionID: convID, SubsessionID: "sub1", Contents: []model.SendContent{{Type: "text", Content: "hi"}}}},
		{"anchorMessageID set", model.SendRequest{SessionID: convID, AnchorMessageID: "m1", Contents: []model.SendContent{{Type: "text", Content: "hi"}}}},
		{"empty contents", model.SendRequest{SessionID: convID}},
		{"over 100 contents", model.SendRequest{SessionID: convID, Contents: tooMany}},
		{"unsupported image type", model.SendRequest{SessionID: convID, Contents: []model.SendContent{{Type: "image", Content: "hi"}}}},
		{"empty content", model.SendRequest{SessionID: convID, Contents: []model.SendContent{{Type: "text", Content: ""}}}},
		{"empty media url on text block", model.SendRequest{SessionID: convID, Contents: []model.SendContent{{Type: "text", Content: "hi", Media: []model.SendMedia{{URL: ""}}}}}},
		{"mentions unsupported", model.SendRequest{SessionID: convID, Contents: []model.SendContent{{Type: "text", Content: "hi", Mentions: []model.Mention{{ContactID: "2002"}}}}}},
		{"replyToMessageID unsupported", model.SendRequest{SessionID: convID, Contents: []model.SendContent{{Type: "text", Content: "hi", ReplyToMessageID: "m_init"}}}},
		{"non-empty options unsupported", model.SendRequest{SessionID: convID, Options: []byte(`{"silent":true}`), Contents: []model.SendContent{{Type: "text", Content: "hi"}}}},
	}
	for _, tc := range invalidCases {
		_, err := eng.SendMessage(ctx, tc.req)
		if !errors.Is(err, store.ErrInvalidArgument) {
			t.Fatalf("%s: expected store.ErrInvalidArgument, got %v", tc.name, err)
		}
	}

	// Empty options ("{}" and "null") remain valid.
	for _, opt := range [][]byte{[]byte(`{}`), []byte(`null`), []byte(`  { }  `)} {
		if _, err := eng.SendMessage(ctx, model.SendRequest{
			SessionID: convID,
			Options:   opt,
			Contents:  []model.SendContent{{Type: "text", Content: "with empty options"}},
		}); err != nil {
			t.Fatalf("expected empty options %q allowed, got %v", string(opt), err)
		}
	}

	// Unknown session -> store.ErrNotFound
	if _, err := eng.SendMessage(ctx, model.SendRequest{
		SessionID: "0:1:1001:99999",
		Contents:  []model.SendContent{{Type: "text", Content: "hi"}},
	}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected store.ErrNotFound for unknown session, got %v", err)
	}

	// Rejected by upstream -> *douyin.SendRejectedError
	fc.sendErr = &douyin.SendRejectedError{Status: 2, CheckCode: 99, Detail: "blocked"}
	if _, err := eng.SendMessage(ctx, model.SendRequest{
		SessionID: convID,
		Contents:  []model.SendContent{{Type: "text", Content: "blocked"}},
	}); !errors.Is(err, douyin.ErrSendRejected) {
		t.Fatalf("expected ErrSendRejected, got %v", err)
	}
	fc.sendErr = nil
}

func TestRoute2Facades_AuthReadinessAndExpiredTransition(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeClient()
	em := &fakeEmitter{}

	// Unconfigured manager -> returns auth.ErrNotConfigured
	emptyMgr := auth.NewManager(t.TempDir())
	defer emptyMgr.Close()
	engUnconf := NewEngine(Config{Store: st, Client: fc, Auth: emptyMgr, Emitter: em})
	if _, err := engUnconf.NoticeList(ctx, douyin.NoticeListParams{}, true); !errors.Is(err, auth.ErrNotConfigured) {
		t.Fatalf("expected auth.ErrNotConfigured, got %v", err)
	}

	// Configured engine delegates and attaches counts when includeCounts=true.
	eng := NewEngine(Config{Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em})
	nl, err := eng.NoticeList(ctx, douyin.NoticeListParams{Count: 10}, true)
	if err != nil || nl.Counts == nil || nl.Counts.TotalUnread != 3 {
		t.Fatalf("expected NoticeList with counts=3, got %+v err=%v", nl, err)
	}
	if _, err := eng.WatchHistory(ctx, 0, 10); err != nil {
		t.Fatalf("WatchHistory: %v", err)
	}
	if _, err := eng.WatchLaterList(ctx, 0, 10); err != nil {
		t.Fatalf("WatchLaterList: %v", err)
	}
	if _, err := eng.CreatorWorks(ctx, 0, 10, 0); err != nil {
		t.Fatalf("CreatorWorks: %v", err)
	}
	if _, err := eng.CreatorOverview(ctx); err != nil {
		t.Fatalf("CreatorOverview: %v", err)
	}

	// Upstream ErrAuthExpired confirmed by ProfileSelf also failing -> transitions engine to auth_expired and emits channel.updated.
	fc.route2Err = douyin.ErrAuthExpired
	fc.profileErr = douyin.ErrAuthExpired
	if _, err := eng.CreatorOverview(ctx); !errors.Is(err, douyin.ErrAuthExpired) {
		t.Fatalf("expected ErrAuthExpired, got %v", err)
	}
	if stSnap := eng.Status(ctx); stSnap.AuthState != StateAuthExpired {
		t.Fatalf("expected engine transitioned to auth_expired, got %q", stSnap.AuthState)
	}
	var sawAuthExpiredEvent bool
	for _, ev := range em.snapshot() {
		if ev.Kind == "channel.updated" && strings.Contains(ev.Payload, StateAuthExpired) {
			sawAuthExpiredEvent = true
		}
	}
	if !sawAuthExpiredEvent {
		t.Fatalf("expected channel.updated(auth_expired) event, got %+v", em.snapshot())
	}
}

func TestOpusR3_G1_NonCore403DoesNotHaltCoreSync(t *testing.T) {
	ctx := context.Background()

	t.Run("spotlight persistent 403 while profile/self healthy keeps bootstrap, live events, and backoff working", func(t *testing.T) {
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		fc := newFakeClient()
		convID := "0:1:1001:2002"
		t0 := time.UnixMilli(1700000000000)
		fc.spotlightErr = douyin.ErrAuthExpired // Spotlight returns 403, ProfileSelf stays healthy!
		fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{makeRawTextMsg(convID, 1, 100, "s_init", "2002", "sec_2002", t0.UnixMilli()-1000, "init")}, NextCursor: 10},
		}
		fc.convInfos[convID] = douyin.ConversationInfo{ConvID: convID, ShortID: 100, ConvType: 1}
		fc.convMessages[convID] = []douyin.RawMessage{makeRawTextMsg(convID, 1, 100, "m_init", "2002", "sec_2002", t0.UnixMilli()-1000, "init")}

		now := t0
		em := &fakeEmitter{}
		eng := NewEngine(Config{
			Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em,
			PollInterval:           15 * time.Second,
			DegradedInitialBackoff: 10 * time.Second,
			DegradedMaxBackoff:     5 * time.Minute,
			Now:                    func() time.Time { return now },
		})

		// Bootstrap MUST succeed even though Spotlight returns 403!
		if _, err := eng.PollOnce(ctx); err != nil {
			t.Fatalf("G1: bootstrap must succeed when spotlight returns 403 while profile/self is healthy: %v", err)
		}
		if stSnap := eng.Status(ctx); stSnap.AuthState != StateReady {
			t.Fatalf("G1: authState must stay ready, got %q", stSnap.AuthState)
		}
		if eng.MetaBackoff() != 10*time.Second {
			t.Fatalf("G1: expected initial spotlight backoff 10s, got %v", eng.MetaBackoff())
		}
		em.reset()

		// Subsequent live message MUST still sync and emit message.created, and spotlight backoff escalates 10s -> 20s -> 40s!
		now = t0.Add(15 * time.Second)
		fc.mu.Lock()
		fc.convMessages[convID] = append([]douyin.RawMessage{
			makeRawTextMsg(convID, 1, 100, "m_live_after_403", "2002", "sec_2002", now.UnixMilli(), "still alive"),
		}, fc.convMessages[convID]...)
		fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals:    []douyin.RawMessage{makeRawTextMsg(convID, 1, 100, "s_live", "2002", "sec_2002", now.UnixMilli(), "still alive")},
			NextCursor: 20,
		}
		fc.mu.Unlock()

		var backoffs []time.Duration
		for i := 0; i < 4; i++ {
			_ = eng.stepLoop(ctx)
			backoffs = append(backoffs, eng.MetaBackoff())
			now = now.Add(15 * time.Second)
		}
		if stSnap := eng.Status(ctx); stSnap.AuthState != StateReady {
			t.Fatalf("G1: authState must remain ready after stepLoops, got %q", stSnap.AuthState)
		}
		if backoffs[0] != 20*time.Second || backoffs[2] < 40*time.Second {
			t.Fatalf("G1: expected spotlight backoff escalating 20s -> 40s, got %v", backoffs)
		}
		var gotLive bool
		for _, ev := range em.snapshot() {
			if ev.Kind == "message.created" && len(ev.MsgIDs) == 1 && ev.MsgIDs[0] == "m_live_after_403" {
				gotLive = true
			}
		}
		if !gotLive {
			t.Fatalf("G1: expected live message.created despite spotlight 403, events=%+v", em.snapshot())
		}
	})

	t.Run("read-only tool 403 while profile/self healthy stays ready and returns ErrDegraded", func(t *testing.T) {
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		fc := newFakeClient()
		fc.route2Err = douyin.ErrAuthExpired // Non-core 403, ProfileSelf stays healthy!
		em := &fakeEmitter{}
		eng := NewEngine(Config{Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em})

		if _, err := eng.CreatorOverview(ctx); !errors.Is(err, douyin.ErrDegraded) {
			t.Fatalf("G1: expected ErrDegraded when CreatorOverview 403s but profile/self is healthy, got %v", err)
		}
		if _, err := eng.NoticeList(ctx, douyin.NoticeListParams{}, false); !errors.Is(err, douyin.ErrDegraded) {
			t.Fatalf("G1: expected ErrDegraded when NoticeList 403s but profile/self is healthy, got %v", err)
		}
		if stSnap := eng.Status(ctx); stSnap.AuthState != StateReady {
			t.Fatalf("G1: channel authState must stay ready, got %q", stSnap.AuthState)
		}
		for _, ev := range em.snapshot() {
			if ev.Kind == "channel.updated" && strings.Contains(ev.Payload, StateAuthExpired) {
				t.Fatalf("G1: must NOT emit auth_expired when profile/self is healthy: %+v", ev)
			}
		}
	})

	t.Run("business endpoint and profile/self both fail auth -> enters auth_expired and emits channel.updated", func(t *testing.T) {
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		fc := newFakeClient()
		fc.route2Err = douyin.ErrAuthExpired
		fc.profileErr = douyin.ErrAuthExpired
		em := &fakeEmitter{}
		eng := NewEngine(Config{Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em})

		if _, err := eng.NoticeList(ctx, douyin.NoticeListParams{}, false); !errors.Is(err, douyin.ErrAuthExpired) {
			t.Fatalf("G1: expected confirmed ErrAuthExpired, got %v", err)
		}
		if stSnap := eng.Status(ctx); stSnap.AuthState != StateAuthExpired {
			t.Fatalf("G1: expected auth_expired, got %q", stSnap.AuthState)
		}
		var emitted bool
		for _, ev := range em.snapshot() {
			if ev.Kind == "channel.updated" && strings.Contains(ev.Payload, StateAuthExpired) {
				emitted = true
			}
		}
		if !emitted {
			t.Fatalf("G1: expected channel.updated(auth_expired), events=%+v", em.snapshot())
		}
	})
}

func TestM1_SendDoesNotSkipInboundMessages(t *testing.T) {
	ctx := context.Background()
	for _, inboundCount := range []int{1, 60} {
		t.Run("inbound="+string(rune('0'+inboundCount/10))+string(rune('0'+inboundCount%10)), func(t *testing.T) {
			st, err := store.OpenMemory()
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			fc := newFakeClient()
			convID := "0:1:1001:2002"
			t0 := time.UnixMilli(1700000000000)
			fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
				1: {Signals: []douyin.RawMessage{makeRawTextMsg(convID, 1, 505, "s_init", "2002", "sec_2002", t0.UnixMilli()-10000, "init")}, NextCursor: 10},
			}
			fc.convInfos[convID] = douyin.ConversationInfo{ConvID: convID, ShortID: 505, ConvType: 1}
			fc.convMessages[convID] = []douyin.RawMessage{
				makeRawTextMsg(convID, 1, 505, "m_init", "2002", "sec_2002", t0.UnixMilli()-10000, "init"),
			}

			now := t0
			em := &fakeEmitter{}
			eng := NewEngine(Config{
				Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: em,
				ActiveSweepInterval: time.Minute,
				Now:                 func() time.Time { return now },
			})
			if _, err := eng.PollOnce(ctx); err != nil {
				t.Fatalf("bootstrap: %v", err)
			}
			em.reset()

			// Send an outgoing message BEFORE polling inbound messages.
			now = t0.Add(15 * time.Second)
			sent, err := eng.SendMessage(ctx, model.SendRequest{
				SessionID: convID,
				Contents:  []model.SendContent{{Type: "text", Content: "my outbound"}},
			})
			if err != nil || len(sent) != 1 {
				t.Fatalf("SendMessage: sent=%d err=%v", len(sent), err)
			}

			// Prepend inboundCount inbound messages + our own sent echo into cmd=301 (newest first).
			newMsgs := make([]douyin.RawMessage, 0, inboundCount+1)
			newMsgs = append(newMsgs, makeRawTextMsg(convID, 1, 505, sent[0].ServerID, "1001", "sec_self", sent[0].TimestampMS, "my outbound"))
			for i := inboundCount; i >= 1; i-- {
				ts := t0.UnixMilli() + int64(i)*10
				id := "in_" + time.UnixMilli(ts).UTC().Format("150405.000") + "_" + string(rune('a'+i%26))
				newMsgs = append(newMsgs, makeRawTextMsg(convID, 1, 505, id, "2002", "sec_2002", ts, "inbound"))
			}
			fc.mu.Lock()
			fc.convMessages[convID] = append(newMsgs, fc.convMessages[convID]...)
			fc.inboxPages[2][10] = &douyin.GetByUserResponse{
				Signals:    []douyin.RawMessage{makeRawTextMsg(convID, 1, 505, "s_wake", "2002", "sec_2002", t0.Add(15*time.Second).UnixMilli(), "wake")},
				NextCursor: 20,
			}
			fc.mu.Unlock()

			if _, err := eng.PollOnce(ctx); err != nil {
				t.Fatalf("PollOnce: %v", err)
			}

			stats, err := st.Stats(ctx)
			if err != nil {
				t.Fatal(err)
			}
			wantTotal := int64(1 + 1 + inboundCount)
			if stats.Messages != wantTotal {
				t.Fatalf("M1: expected %d total visible messages, got %d", wantTotal, stats.Messages)
			}
			var createdCount int
			for _, ev := range em.snapshot() {
				if ev.Kind == "message.created" {
					for _, mid := range ev.MsgIDs {
						if mid == sent[0].ServerID {
							t.Fatalf("M1: self-sent echo %s MUST NOT emit message.created", mid)
						}
						createdCount++
					}
				}
			}
			if createdCount != inboundCount {
				t.Fatalf("M1: expected %d inbound message.created events, got %d", inboundCount, createdCount)
			}
		})
	}
}

func TestM2_ProvisionalEchoVsAuthoritativeCmd301BothOrders(t *testing.T) {
	ctx := context.Background()
	for _, cmd301First := range []bool{true, false} {
		name := "cmd100First"
		if cmd301First {
			name = "cmd301First"
		}
		t.Run(name, func(t *testing.T) {
			st, err := store.OpenMemory()
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			convID := "0:1:1001:2002"
			_, _, err = st.UpsertConversationMeta(ctx, []store.Conversation{{ConvID: convID, ShortID: 505, ConvType: 1, MetaSyncedAt: 1}})
			if err != nil {
				t.Fatal(err)
			}

			// Authoritative cmd=301 messages: self msg 101 at T+980ms (version=0 or 980, payload set), inbound 102 at T+990ms.
			msg101Auth := store.Message{
				ServerID:    "101",
				ConvID:      convID,
				SenderUID:   "1001",
				CreatedAtUS: 1700000000980110,
				TimestampMS: 1700000000980,
				VersionMS:   0, // even with version_ms=0, authoritative 301 must take over provisional echo!
				MsgType:     model.MessageTypeText,
				AweType:     700,
				Visible:     true,
				Content:     "101",
				PayloadJSON: `{"douyin":{"source":"cmd301"}}`,
			}
			msg102Auth := store.Message{
				ServerID:    "102",
				ConvID:      convID,
				SenderUID:   "2002",
				CreatedAtUS: 1700000000990110,
				TimestampMS: 1700000000990,
				VersionMS:   1700000000990,
				MsgType:     model.MessageTypeText,
				AweType:     700,
				Visible:     true,
				Content:     "102",
			}
			// Provisional cmd=100 echo for 101 has later outer response timestamp T+1000ms.
			msg101Prov := store.Message{
				ServerID:    "101",
				ConvID:      convID,
				SenderUID:   "1001",
				CreatedAtUS: 1700000001000000,
				TimestampMS: 1700000001000,
				VersionMS:   0,
				MsgType:     model.MessageTypeText,
				AweType:     700,
				Visible:     true,
				Content:     "101",
			}

			if cmd301First {
				if _, err := st.UpsertConversationMessages(ctx, convID, []store.Message{msg102Auth, msg101Auth}, store.CoverageUpdate{
					UpdateHead: true, HeadCoveredServerID: "102", HeadCoveredTimeMS: 1700000000990,
				}); err != nil {
					t.Fatal(err)
				}
				if err := st.InsertProvisionalSentMessage(ctx, msg101Prov); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := st.InsertProvisionalSentMessage(ctx, msg101Prov); err != nil {
					t.Fatal(err)
				}
				upRes, err := st.UpsertConversationMessages(ctx, convID, []store.Message{msg102Auth, msg101Auth}, store.CoverageUpdate{
					UpdateHead: true, HeadCoveredServerID: "102", HeadCoveredTimeMS: 1700000000990,
				})
				if err != nil {
					t.Fatal(err)
				}
				// 101 already existed provisionally -> MUST NOT appear in InsertedVisible (only 102 should).
				if len(upRes.InsertedVisible) != 1 || upRes.InsertedVisible[0].ServerID != "102" {
					t.Fatalf("M2: expected only 102 in InsertedVisible, got %+v", upRes.InsertedVisible)
				}
			}

			got101, err := st.GetMessage(ctx, convID, "101")
			if err != nil {
				t.Fatal(err)
			}
			if got101.TimestampMS != 1700000000980 || got101.CreatedAtUS != 1700000000980110 || got101.PayloadJSON != `{"douyin":{"source":"cmd301"}}` {
				t.Fatalf("M2 (%s): expected authoritative 301 fields on 101, got ts=%d us=%d payload=%q",
					name, got101.TimestampMS, got101.CreatedAtUS, got101.PayloadJSON)
			}
			conv, err := st.GetConversation(ctx, convID)
			if err != nil {
				t.Fatal(err)
			}
			if conv.LastMessageID != "102" || conv.LastMessagePreview != "102" {
				t.Fatalf("M2 (%s): expected final preview=102, got id=%q preview=%q", name, conv.LastMessageID, conv.LastMessagePreview)
			}
		})
	}
}

func TestM4_StepLoopBackoffNotClearedByEmptyPolls(t *testing.T) {
	ctx := context.Background()

	t.Run("spotlight persistent failure escalates across 6 stepLoop ticks", func(t *testing.T) {
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		fc := newFakeClient()
		t0 := time.UnixMilli(1700000000000)
		fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{1: {NextCursor: 10}}
		now := t0
		eng := NewEngine(Config{
			Store: st, Client: fc, Auth: setupAuthManager(t),
			PollInterval:           15 * time.Second,
			DegradedInitialBackoff: 10 * time.Second,
			DegradedMaxBackoff:     5 * time.Minute,
			Now:                    func() time.Time { return now },
		})
		if _, err := eng.PollOnce(ctx); err != nil {
			t.Fatal(err)
		}

		// Force spotlight due after 24h and fail persistently across 6 consecutive 15s stepLoop ticks.
		fc.mu.Lock()
		fc.spotlightErr = douyin.ErrDegraded
		fc.mu.Unlock()
		now = t0.Add(24*time.Hour + time.Minute)

		var seen []time.Duration
		for i := 0; i < 6; i++ {
			_ = eng.stepLoop(ctx)
			seen = append(seen, eng.MetaBackoff())
			now = now.Add(15 * time.Second)
		}
		if seen[0] != 10*time.Second || seen[1] != 20*time.Second || seen[5] < 40*time.Second {
			t.Fatalf("M4 spotlight backoff failed to escalate across empty polls: %v", seen)
		}
		eng.NotifyCredentialsChanged()
		if eng.MetaBackoff() != 0 {
			t.Fatalf("expected NotifyCredentialsChanged to clear spotlight backoff, got %v", eng.MetaBackoff())
		}
	})

	t.Run("24h stale group cmd=610 persistent failure escalates across 6 stepLoop ticks", func(t *testing.T) {
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		fc := newFakeClient()
		grpID := "0:2:666777"
		t0 := time.UnixMilli(1700000000000)
		fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{makeRawTextMsg(grpID, 2, 666777, "s1", "2002", "sec_2002", t0.UnixMilli()-1000, "hi")}, NextCursor: 10},
		}
		fc.convInfos[grpID] = douyin.ConversationInfo{ConvID: grpID, ShortID: 666777, ConvType: 2, CoreInfo: douyin.ConversationCoreInfo{Name: "Grp"}}
		fc.convMessages[grpID] = []douyin.RawMessage{makeRawTextMsg(grpID, 2, 666777, "m1", "2002", "sec_2002", t0.UnixMilli()-1000, "hi")}

		cc := &failAll610CountingClient{fakeClient: fc, fail: false}
		now := t0
		eng := NewEngine(Config{
			Store: st, Client: cc, Auth: setupAuthManager(t),
			PollInterval:           15 * time.Second,
			DegradedInitialBackoff: 10 * time.Second,
			DegradedMaxBackoff:     5 * time.Minute,
			Now:                    func() time.Time { return now },
		})
		if _, err := eng.PollOnce(ctx); err != nil {
			t.Fatal(err)
		}

		cc.mu.Lock()
		cc.fail = true
		beforeCalls := cc.calls
		cc.mu.Unlock()

		now = t0.Add(24*time.Hour + time.Minute)
		var seen []time.Duration
		for i := 0; i < 6; i++ {
			_ = eng.stepLoop(ctx)
			seen = append(seen, eng.MetaBackoff())
			now = now.Add(15 * time.Second)
		}
		if seen[0] != 10*time.Second || seen[1] != 20*time.Second || seen[5] < 40*time.Second {
			t.Fatalf("M4 24h group 610 backoff failed to escalate: %v", seen)
		}
		if gotCalls := cc.getCalls() - beforeCalls; gotCalls != 3 {
			t.Fatalf("M4 expected exactly 3 backed-off 610 attempts over 6 ticks (10s/20s/40s), got %d", gotCalls)
		}
	})
}
