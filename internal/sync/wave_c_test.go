package sync

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	stdsync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/content"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

type fakeFrontierSyncClient struct {
	*fakeClient
	mu           stdsync.Mutex
	onPush       func(string)
	onState      func(bool)
	startedCh    chan struct{}
	startOnce    stdsync.Once
	recallReqs   []douyin.RecallMessageRequest
	propReqs     []douyin.ModifyPropertyRequest
	failPropOnce bool
	propFailDone bool
	propCalls    atomic.Int32
}

func newFakeFrontierSyncClient() *fakeFrontierSyncClient {
	return &fakeFrontierSyncClient{
		fakeClient: newFakeClient(),
		startedCh:  make(chan struct{}),
	}
}

func (f *fakeFrontierSyncClient) FrontierEnabled() bool { return true }

func (f *fakeFrontierSyncClient) RunFrontier(ctx context.Context, _ string, onPush func(string), onState func(bool)) {
	f.mu.Lock()
	f.onPush = onPush
	f.onState = onState
	f.mu.Unlock()
	if onState != nil {
		onState(true)
	}
	f.startOnce.Do(func() { close(f.startedCh) })
	<-ctx.Done()
	if onState != nil {
		onState(false)
	}
}

func (f *fakeFrontierSyncClient) ResetFrontier() {}

func (f *fakeFrontierSyncClient) push(convID string) {
	f.mu.Lock()
	cb := f.onPush
	f.mu.Unlock()
	if cb != nil {
		cb(convID)
	}
}

func (f *fakeFrontierSyncClient) setConnected(connected bool) {
	f.mu.Lock()
	cb := f.onState
	f.mu.Unlock()
	if cb != nil {
		cb(connected)
	}
}

func (f *fakeFrontierSyncClient) RecallMessage(_ context.Context, _ string, req douyin.RecallMessageRequest) error {
	f.mu.Lock()
	f.recallReqs = append(f.recallReqs, req)
	err := f.sendErr
	f.mu.Unlock()
	return err
}

func (f *fakeFrontierSyncClient) ModifyMessageProperty(_ context.Context, _ string, req douyin.ModifyPropertyRequest) error {
	f.propCalls.Add(1)
	f.mu.Lock()
	f.propReqs = append(f.propReqs, req)
	if f.failPropOnce && !f.propFailDone {
		f.propFailDone = true
		f.mu.Unlock()
		return douyin.ErrDegraded
	}
	err := f.sendErr
	f.mu.Unlock()
	return err
}

func TestWaveC_FrontierPushWakeupAndDisconnectFallback(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeFrontierSyncClient()
	t0 := time.UnixMilli(1700000010000)
	fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {Signals: []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "s1", "2002", "sec_2002", t0.UnixMilli()-2000, "init")}, NextCursor: 10},
	}
	fc.convInfos[testDMConv] = douyin.ConversationInfo{ConvID: testDMConv, ShortID: 100, ConvType: 1, Ticket: "tkt_init"}
	fc.convMessages[testDMConv] = []douyin.RawMessage{
		makeRawTextMsg(testDMConv, 1, 100, "7600000001", "2002", "sec_2002", t0.UnixMilli()-2000, "init"),
	}

	em := &fakeEmitter{}
	eng := NewEngine(Config{
		Store:                  st,
		Client:                 fc,
		Auth:                   setupAuthManager(t),
		Emitter:                em,
		PollInterval:           30 * time.Millisecond,
		WSFallbackPollInterval: 10 * time.Minute, // Huge fallback so ONLY push wakeup can deliver promptly while WS connected!
		Now:                    func() time.Time { return time.Now().UTC() },
	})

	runCtx, cancelRun := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- eng.Run(runCtx)
	}()

	// Wait for Frontier WS loop to start and mark connected.
	select {
	case <-fc.startedCh:
	case <-time.After(5 * time.Second):
		cancelRun()
		t.Fatal("timed out waiting for Frontier WS loop to start")
	}

	// Append a new message on upstream WITHOUT adding a cmd=200 signal -> fire Frontier push for testDMConv!
	pushedMsg := makeRawTextMsg(testDMConv, 1, 100, "7600000002", "2002", "sec_2002", time.Now().UnixMilli(), "instant ws push")
	fc.fakeClient.mu.Lock()
	fc.convMessages[testDMConv] = append([]douyin.RawMessage{pushedMsg}, fc.convMessages[testDMConv]...)
	fc.fakeClient.mu.Unlock()

	fc.push(testDMConv)

	// Verify message arrives promptly via targeted cmd=301 catch-up without waiting for 10m fallback poll.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if m, err := st.GetMessage(ctx, testDMConv, "7600000002"); err == nil && m.Content == "instant ws push" {
			break
		}
		if time.Now().After(deadline) {
			cancelRun()
			t.Fatal("Frontier push did not wake Engine.Run and sync pushed message promptly")
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Simulate Frontier WS disconnect -> Engine must revert to fast 30ms HTTP polling without marking auth_expired!
	httpMsg := makeRawTextMsg(testDMConv, 1, 100, "7600000003", "2002", "sec_2002", time.Now().UnixMilli()+1000, "http fallback msg")
	fc.fakeClient.mu.Lock()
	fc.convMessages[testDMConv] = append([]douyin.RawMessage{httpMsg}, fc.convMessages[testDMConv]...)
	fc.inboxPages[2][10] = &douyin.GetByUserResponse{
		Signals:    []douyin.RawMessage{httpMsg},
		NextCursor: 20,
	}
	fc.fakeClient.mu.Unlock()

	fc.setConnected(false)

	deadline = time.Now().Add(5 * time.Second)
	for {
		if m, err := st.GetMessage(ctx, testDMConv, "7600000003"); err == nil && m.Content == "http fallback msg" {
			break
		}
		if time.Now().After(deadline) {
			cancelRun()
			t.Fatal("WS disconnect did not revert to fast HTTP fallback polling")
		}
		time.Sleep(15 * time.Millisecond)
	}
	if snap := eng.Status(ctx); snap.AuthState == StateAuthExpired {
		cancelRun()
		t.Fatalf("WS disconnect must NEVER flip auth_expired, got %+v", snap)
	}

	cancelRun()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Engine.Run did not shut down cleanly")
	}
}

func TestWaveC_RecallMessageAndReactMessage(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	fc := newFakeFrontierSyncClient()
	t0 := time.UnixMilli(1700000010000)
	fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {Signals: []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "s1", "2002", "sec_2002", t0.UnixMilli()-2000, "hi")}, NextCursor: 10},
	}
	fc.convInfos[testDMConv] = douyin.ConversationInfo{ConvID: testDMConv, ShortID: 100, ConvType: 1, Ticket: "ticket_v1"}
	origMsg := makeRawTextMsg(testDMConv, 1, 100, "7600000100", "1001", "sec_self", t0.UnixMilli()-1000, "to react and recall")
	fc.convMessages[testDMConv] = []douyin.RawMessage{origMsg}

	reg := NewEmojiRegistry(st)
	_, _ = reg.Register(ctx, []douyin.EmojiItem{
		{DisplayName: "[微笑]", URI: "emoji/smile.png", URL: "https://p3-sign.douyinpic.com/emoji/smile.png"},
	})

	eng := NewEngine(Config{
		Store:         st,
		Client:        fc,
		Auth:          setupAuthManager(t),
		EmojiRegistry: reg,
		Now:           func() time.Time { return t0 },
	})
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}

	// 1. NormalizeReactionKey checks.
	if got := NormalizeReactionKey("微笑", reg); got != "se:[微笑]" {
		t.Fatalf("NormalizeReactionKey(微笑)=%q want se:[微笑]", got)
	}
	if got := NormalizeReactionKey("[微笑]", reg); got != "se:[微笑]" {
		t.Fatalf("NormalizeReactionKey([微笑])=%q want se:[微笑]", got)
	}
	if got := NormalizeReactionKey("se:[色]", reg); got != "se:[色]" {
		t.Fatalf("NormalizeReactionKey(se:[色])=%q want se:[色]", got)
	}
	if got := NormalizeReactionKey("👍", reg); got != "se:👍" {
		t.Fatalf("NormalizeReactionKey(👍)=%q want se:👍", got)
	}
	if got := NormalizeReactionKey("   ", reg); got != "" {
		t.Fatalf("NormalizeReactionKey(blank)=%q want empty", got)
	}

	// 2. ReactMessage (add) with stale cached ticket retry -> refreshes ticket via cmd=610 & refreshes SQLite reactions!
	fc.mu.Lock()
	fc.failPropOnce = true
	fc.mu.Unlock()
	fc.fakeClient.mu.Lock()
	fc.convInfos[testDMConv] = douyin.ConversationInfo{ConvID: testDMConv, ShortID: 100, ConvType: 1, Ticket: "ticket_v2"}
	reactedMsg := origMsg
	reactedMsg.VersionMS += 1000
	reactedMsg.Properties = map[string][]douyin.PropertyItem{
		"se:[微笑]": {{UID: 1001, CreateTime: 1700000011, IdempotentID: "1001", Value: ""}},
	}
	fc.convMessages[testDMConv] = []douyin.RawMessage{reactedMsg}
	fc.fakeClient.mu.Unlock()

	key, err := eng.ReactMessage(ctx, testDMConv, "7600000100", "微笑", false)
	if err != nil {
		t.Fatalf("ReactMessage(add) error: %v", err)
	}
	if key != "se:[微笑]" {
		t.Fatalf("ReactMessage key=%q want se:[微笑]", key)
	}
	if fc.propCalls.Load() != 2 {
		t.Fatalf("expected 2 ModifyMessageProperty calls (stale ticket_v1 + refreshed ticket_v2), got %d", fc.propCalls.Load())
	}
	fc.mu.Lock()
	if fc.propReqs[0].Ticket != "ticket_v1" || fc.propReqs[1].Ticket != "ticket_v2" || fc.propReqs[1].Operation != douyin.ModifyPropertyOpAdd || fc.propReqs[1].IdempotentID != "1001" {
		t.Fatalf("unexpected propReqs: %+v", fc.propReqs)
	}
	fc.mu.Unlock()

	// Verify SQLite immediately updated with reaction via head catch-up!
	mReact, err := st.GetMessage(ctx, testDMConv, "7600000100")
	if err != nil {
		t.Fatal(err)
	}
	pReact := content.DecodePayload(jsontext.Value(mReact.PayloadJSON))
	if pReact == nil || len(pReact.Reactions) != 1 || pReact.Reactions[0].Name != "[微笑]" || !pReact.Reactions[0].Chosen {
		t.Fatalf("expected SQLite payload.reactions updated immediately, got %q", mReact.PayloadJSON)
	}

	// 3. ReactMessage (remove) -> Operation=1.
	if _, err := eng.ReactMessage(ctx, testDMConv, "7600000100", "[微笑]", true); err != nil {
		t.Fatalf("ReactMessage(remove) error: %v", err)
	}
	fc.mu.Lock()
	lastProp := fc.propReqs[len(fc.propReqs)-1]
	fc.mu.Unlock()
	if lastProp.Operation != douyin.ModifyPropertyOpRemove {
		t.Fatalf("expected remove op=1, got %d", lastProp.Operation)
	}

	// 4. RecallMessage -> cmd=702 + immediate head catch-up updates SQLite to is_recalled=1!
	fc.fakeClient.mu.Lock()
	recalledMsg := origMsg
	recalledMsg.VersionMS += 2000
	recalledMsg.Ext = map[string]string{"s:is_recalled": "true", "s:recall_uid": "1001"}
	fc.convMessages[testDMConv] = []douyin.RawMessage{recalledMsg}
	fc.fakeClient.mu.Unlock()

	if err := eng.RecallMessage(ctx, testDMConv, "7600000100"); err != nil {
		t.Fatalf("RecallMessage error: %v", err)
	}
	fc.mu.Lock()
	if len(fc.recallReqs) != 1 || fc.recallReqs[0].ServerMessageID != 7600000100 || fc.recallReqs[0].ConvShortID != 100 {
		t.Fatalf("unexpected recallReqs: %+v", fc.recallReqs)
	}
	fc.mu.Unlock()
	if mRec, err := st.GetMessage(ctx, testDMConv, "7600000100"); err != nil || !mRec.IsRecalled {
		t.Fatalf("expected SQLite message immediately marked recalled, got %+v err=%v", mRec, err)
	}

	// 5. Validation errors.
	if err := eng.RecallMessage(ctx, testDMConv, "not_numeric"); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for non-numeric recall ID, got %v", err)
	}
	if _, err := eng.ReactMessage(ctx, testDMConv, "7600000100", "   ", false); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for blank emoji, got %v", err)
	}
}
