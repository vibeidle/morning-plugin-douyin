package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	stdsync "sync"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

const testDMConv = "0:1:1001:2002"

type syncHarness struct {
	t     *testing.T
	ctx   context.Context
	st    *store.Store
	fc    *fakeClient
	em    *fakeEmitter
	auth  *auth.Manager
	eng   *Engine
	nowMu stdsync.Mutex
	now   time.Time
}

func newSyncHarness(t *testing.T, now time.Time, cfgMod func(*Config)) *syncHarness {
	t.Helper()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	h := &syncHarness{
		t:    t,
		ctx:  context.Background(),
		st:   st,
		fc:   newFakeClient(),
		em:   &fakeEmitter{},
		auth: setupAuthManager(t),
		now:  now,
	}
	cfg := Config{
		Store:   h.st,
		Client:  h.fc,
		Auth:    h.auth,
		Emitter: h.em,
		Now:     h.Now,
	}
	if cfgMod != nil {
		cfgMod(&cfg)
	}
	h.eng = NewEngine(cfg)
	t.Cleanup(func() { h.eng.emojiWg.Wait() })
	return h
}

func (h *syncHarness) Now() time.Time {
	h.nowMu.Lock()
	defer h.nowMu.Unlock()
	return h.now
}

func (h *syncHarness) Advance(d time.Duration) {
	h.nowMu.Lock()
	h.now = h.now.Add(d)
	h.nowMu.Unlock()
}

func (h *syncHarness) seedSingleDM(convID string, shortID uint64, msgID string, ts int64) {
	h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {Signals: []douyin.RawMessage{makeRawTextMsg(convID, 1, shortID, "s_init", "2002", "sec_2002", ts, "m1")}, NextCursor: 10},
	}
	h.fc.convMessages[convID] = []douyin.RawMessage{
		makeRawTextMsg(convID, 1, shortID, msgID, "2002", "sec_2002", ts, "m1"),
	}
}

func (h *syncHarness) bootstrap() {
	h.t.Helper()
	if _, err := h.eng.PollOnce(h.ctx); err != nil {
		h.t.Fatalf("bootstrap PollOnce: %v", err)
	}
	h.em.reset()
}

func makeRawBurst(convID string, shortID uint64, count int, baseMS int64) []douyin.RawMessage {
	all := make([]douyin.RawMessage, 0, count)
	for i := count; i >= 1; i-- {
		all = append(all, makeRawTextMsg(convID, 1, shortID, fmt.Sprintf("m%05d", i), "2002", "sec_2002", baseMS+int64(i)*1000, fmt.Sprintf("msg %d", i)))
	}
	return all
}

func makeRecallSignal(convID string, shortID uint64, sigID, targetID string) douyin.RawMessage {
	return douyin.RawMessage{
		ConvID: convID, ConvType: 1, ShortID: shortID, ServerID: sigID, TypeCode: 50002, TargetServerID: targetID,
		Ext: map[string]string{"s:target_server_message_id": targetID, "s:invisible": "1"},
	}
}

func makeEncryptedImgRaw(convID, serverID, imgURL string, ver int64) douyin.RawMessage {
	return douyin.RawMessage{
		ConvID: convID, ConvType: 1, ShortID: 100, ServerID: serverID,
		CreatedAtUS: 1700000001000000, TimestampMS: 1700000001000, VersionMS: ver,
		TypeCode: 7, SenderUID: "2000", SenderSecUID: "sec_2000", Visible: true,
		RawContent: fmt.Sprintf(`{"aweType":2702,"resource_url":{"origin_url_list":["%s"],"skey":"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"},"cover_width":640,"cover_height":480}`, imgURL),
	}
}

func newDiskStoreWithDM(t *testing.T, name string) (*store.Store, string) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.BindAccount(ctx, "1000", store.AccountProfile{Nickname: "Self"}); err != nil {
		t.Fatal(err)
	}
	for _, inb := range []int{0, 2} {
		if err := st.MarkInboxInitialized(ctx, inb); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := st.UpsertUsers(ctx, []store.User{{UID: "2000", SecUID: "sec_2000", Nickname: "Peer"}}); err != nil {
		t.Fatal(err)
	}
	convID := "0:1:1000:2000"
	if err := st.ApplyInboxBatch(ctx, 0, 10, []store.DiscoveredConversation{{
		ConvID: convID, ShortID: 100, ConvType: 1, PeerUID: "2000",
	}}, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	return st, convID
}

func extractFirstMediaFileID(t *testing.T, mediaJSON string) (fileID, rawURL string) {
	t.Helper()
	var items []model.Media
	if err := json.Unmarshal([]byte(mediaJSON), &items); err != nil || len(items) == 0 {
		t.Fatalf("expected persisted media items, got %q err=%v", mediaJSON, err)
	}
	rawURL = items[0].URL
	fileID = strings.TrimPrefix(rawURL, "media://")
	if dot := strings.IndexByte(fileID, '.'); dot >= 0 {
		fileID = fileID[:dot]
	}
	return fileID, rawURL
}

func emittedMsgIDs(em *fakeEmitter, kind string) []string {
	var out []string
	for _, ev := range em.snapshot() {
		if ev.Kind == kind {
			out = append(out, ev.MsgIDs...)
		}
	}
	return out
}
