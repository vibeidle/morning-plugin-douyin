package channel

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	morningchannel "github.com/vibeidle/morning/pkg/channel"
	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

type blockingDeltaReporter struct {
	mu       sync.Mutex
	calls    []model.SyncDelta
	blockSeq int64
	blockHit chan struct{}
	unblock  chan struct{}
	respFor  func(d model.SyncDelta, idx int) model.SyncStatus
	onCall   chan model.SyncDelta
}

func (r *blockingDeltaReporter) ReportSyncDelta(ctx context.Context, d model.SyncDelta) (model.SyncStatus, error) {
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	r.mu.Lock()
	r.calls = append(r.calls, d)
	idx := len(r.calls) - 1
	shouldBlock := r.blockSeq > 0 && d.Seq == r.blockSeq && (r.blockHit != nil)
	r.mu.Unlock()

	if shouldBlock {
		select {
		case r.blockHit <- struct{}{}:
		default:
		}
		select {
		case <-r.unblock:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}

	status := model.SyncAccepted
	if r.respFor != nil {
		status = r.respFor(d, idx)
	}
	if r.onCall != nil {
		select {
		case r.onCall <- d:
		default:
		}
	}
	return status, nil
}

func (r *blockingDeltaReporter) snapshot() []model.SyncDelta {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := make([]model.SyncDelta, len(r.calls))
	copy(cp, r.calls)
	return cp
}

func seedLocalWindowStore(t *testing.T, convID string, base time.Time, count int) *store.Store {
	t.Helper()
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{ConvID: convID, ShortID: 101, ConvType: 1, PeerUID: "2002", Name: "Alice"},
	})
	msgs := make([]store.Message, count)
	for i := 0; i < count; i++ {
		ts := base.Add(time.Duration(i) * time.Minute).UnixMilli()
		msgs[i] = store.Message{
			ServerID: fmt.Sprintf("m_%02d", i), ConvID: convID, SenderUID: "2002",
			CreatedAtUS: ts * 1000, TimestampMS: ts, MsgType: "text", Visible: true, Content: fmt.Sprintf("msg %d", i),
		}
	}
	f := false
	if _, err := st.UpsertConversationMessages(ctx, convID, msgs, store.CoverageUpdate{
		UpdateHead: true, HeadCoveredServerID: msgs[count-1].ServerID, HeadCoveredTimeMS: msgs[count-1].TimestampMS,
		UpdateOldest: true, OldestCoveredCursor: msgs[0].CreatedAtUS - 1, OldestCoveredTimeMS: msgs[0].TimestampMS,
		HistoryExhausted: &f, ClearHeadDirty: true,
	}); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestDeltaManager_OrderingAsyncAndRequestCancelIsolation(t *testing.T) {
	// Acking seq=5 (accepted or duplicate) while seq=6 arrived in flight must still deliver seq=6.
	for _, ackStatus := range []model.SyncStatus{model.SyncAccepted, model.SyncDuplicate} {
		t.Run("ack_"+string(ackStatus), func(t *testing.T) {
			rep := &blockingDeltaReporter{
				blockSeq: 5,
				blockHit: make(chan struct{}, 1),
				unblock:  make(chan struct{}),
				onCall:   make(chan model.SyncDelta, 16),
				respFor: func(d model.SyncDelta, _ int) model.SyncStatus {
					if d.Seq == 5 {
						return ackStatus
					}
					return model.SyncAccepted
				},
			}
			dm := NewDeltaManager(rep, []time.Duration{15 * time.Millisecond})
			defer dm.Close()

			dm.OnConnected(context.Background(), 5)
			select {
			case <-rep.blockHit:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for seq=5 in flight")
			}

			dm.NotifyChange(context.Background(), model.SyncDelta{Seq: 6})
			close(rep.unblock)

			deadline := time.After(time.Second)
			for {
				calls := rep.snapshot()
				if len(calls) >= 2 && calls[len(calls)-1].Seq == 6 {
					break
				}
				select {
				case <-rep.onCall:
				case <-deadline:
					t.Fatalf("seq=6 swallowed after seq=5 %s; calls=%+v", ackStatus, rep.snapshot())
				}
			}
		})
	}

	// Short per-request ctx canceled right after NotifyChange conflict must not cancel retries.
	t.Run("request_cancel_does_not_kill_retries", func(t *testing.T) {
		rep := &blockingDeltaReporter{
			onCall: make(chan model.SyncDelta, 16),
			respFor: func(_ model.SyncDelta, idx int) model.SyncStatus {
				if idx < 2 {
					return model.SyncConflict
				}
				return model.SyncAccepted
			},
		}
		dm := NewDeltaManager(rep, []time.Duration{20 * time.Millisecond})
		defer dm.Close()

		reqCtx, cancelReq := context.WithCancel(context.Background())
		dm.NotifyChange(reqCtx, model.SyncDelta{Seq: 2})
		cancelReq()

		deadline := time.After(time.Second)
		for {
			calls := rep.snapshot()
			if len(calls) >= 3 && calls[2].FullSyncRequired {
				break
			}
			select {
			case <-rep.onCall:
			case <-deadline:
				t.Fatalf("short request ctx cancel killed delta backoff retries: calls=%+v", rep.snapshot())
			}
		}
	})

	// NotifyChange must return asynchronously while ReportSyncDelta is blocked.
	t.Run("notify_change_is_async", func(t *testing.T) {
		rep := &blockingDeltaReporter{
			blockSeq: 2,
			blockHit: make(chan struct{}, 1),
			unblock:  make(chan struct{}),
		}
		dm := NewDeltaManager(rep, []time.Duration{15 * time.Millisecond})
		defer func() {
			close(rep.unblock)
			dm.Close()
		}()

		returned := make(chan struct{})
		go func() {
			dm.NotifyChange(context.Background(), model.SyncDelta{Seq: 2})
			close(returned)
		}()
		select {
		case <-returned:
		case <-time.After(2 * time.Second):
			t.Fatal("NotifyChange blocked waiting for slow ReportSyncDelta")
		}
		select {
		case <-rep.blockHit:
		case <-time.After(2 * time.Second):
			t.Fatal("expected async NotifyChange to dispatch ReportSyncDelta in background")
		}
	})
}

func TestMessageList_AuthExpiredLocalPagesAndBackfillBudget(t *testing.T) {
	ctx := context.Background()
	convID := "0:1:1001:2002"
	now := time.Now().UTC().Truncate(time.Second)
	st := seedLocalWindowStore(t, convID, now.Add(-72*time.Hour), 20)

	authMgr := auth.NewManager(t.TempDir())
	_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "expired_sess"}, "", nil)
	engAuth := synceng.NewEngine(synceng.Config{Store: st, Client: &stubSyncClient{err: douyin.ErrAuthExpired}, Auth: authMgr})
	_, _ = engAuth.PollOnce(ctx)

	appAuth, err := New(Config{MorningURL: "http://127.0.0.1:19999", Store: st, Sync: engAuth})
	if err != nil {
		t.Fatal(err)
	}

	// Both unanchored and earlier-start queries under auth_expired serve local pages (12, then 8),
	// then fail with 503 channel.action_required once local coverage is exhausted.
	for _, tc := range []struct {
		name  string
		start string
	}{
		{"unanchored", ""},
		{"earlier_start", now.Add(-96 * time.Hour).Format(time.RFC3339)},
	} {
		t.Run("auth_expired_"+tc.name, func(t *testing.T) {
			mkReq := func(before string) map[string]any {
				m := map[string]any{"sessionID": convID, "before": before, "limit": 12}
				if tc.start != "" {
					m["start"] = tc.start
				}
				return m
			}
			code, r1 := callToolJSON(t, appAuth.Service(), "message.list", mkReq("END"))
			if code != http.StatusOK || len(r1["data"].(map[string]any)["items"].([]any)) != 12 {
				t.Fatalf("page 1 expected 200 with 12 items, got %d %+v", code, r1)
			}
			c1 := r1["data"].(map[string]any)["pagination"].(map[string]any)["before_cursor"].(string)

			code, r2 := callToolJSON(t, appAuth.Service(), "message.list", mkReq(c1))
			if code != http.StatusOK || len(r2["data"].(map[string]any)["items"].([]any)) != 8 {
				t.Fatalf("page 2 expected 200 with 8 tail items, got %d %+v", code, r2)
			}
			c2 := r2["data"].(map[string]any)["pagination"].(map[string]any)["before_cursor"].(string)

			code, r3 := callToolJSON(t, appAuth.Service(), "message.list", mkReq(c2))
			if code != http.StatusServiceUnavailable || r3["code"] != "channel.action_required" {
				t.Fatalf("page 3 expected 503 channel.action_required, got %d %+v", code, r3)
			}
		})
	}

	// Concurrent filtered message.list waiting on conv lock must respect BackfillBudget.
	t.Run("filtered_list_respects_backfill_budget", func(t *testing.T) {
		holderStarted := make(chan struct{}, 1)
		holderCtx, cancelHolder := context.WithCancel(context.Background())
		defer cancelHolder()

		scSlow := &stubSyncClient{
			delay:   5 * time.Second,
			onFetch: holderStarted,
			pages: map[string][][]douyin.RawMessage{
				convID: {{{ConvID: convID, ServerID: "old1", SenderUID: "2002", CreatedAtUS: uint64(now.Add(-96 * time.Hour).UnixMicro()), TimestampMS: now.Add(-96 * time.Hour).UnixMilli(), TypeCode: 7, RawContent: `{"aweType":700,"text":"old"}`, Visible: true}}},
			},
		}
		engSlow := synceng.NewEngine(synceng.Config{Store: st, Client: scSlow, Auth: authMgr})
		appSlow, err := New(Config{MorningURL: "http://127.0.0.1:19999", Store: st, Sync: engSlow, BackfillBudget: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}

		holderDone := make(chan struct{})
		go func() {
			defer close(holderDone)
			_, _ = engSlow.BackfillConversation(holderCtx, convID, 1)
		}()
		select {
		case <-holderStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for holder to acquire conv lock")
		}

		code, rSlow := callToolJSON(t, appSlow.Service(), "message.list", map[string]any{
			"sessionID": convID, "senderID": "9999", "before": "END", "limit": 10,
		})
		select {
		case <-holderDone:
			t.Fatalf("expected filtered request to time out on budget before 5s holder finished")
		default:
		}
		if code != http.StatusServiceUnavailable || rSlow["code"] != "common.unavailable" {
			t.Fatalf("expected 503 common.unavailable on budget timeout, got %d %+v", code, rSlow)
		}
		cancelHolder()
		<-holderDone
	})
}

type countingDeltaReporter struct {
	fullSyncCalls atomic.Int64
}

func (r *countingDeltaReporter) ReportSyncDelta(_ context.Context, delta model.SyncDelta) (model.SyncStatus, error) {
	if delta.FullSyncRequired {
		r.fullSyncCalls.Add(1)
	}
	return model.SyncAccepted, nil
}

func TestWatchConnection_AdaptiveIntervalsAndChangedAt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	app, err := New(Config{
		MorningURL: "http://127.0.0.1:1", AccountID: "dy_test", Store: st, StateDir: t.TempDir(), DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}

	reporter := &countingDeltaReporter{}
	app.delta.Close()
	app.delta = NewDeltaManager(reporter, nil)
	defer app.delta.Close()

	app.watchOfflineInterval = 5 * time.Millisecond
	app.watchOnlineInterval = 60 * time.Millisecond

	var (
		mu        sync.Mutex
		curState  = morningchannel.ConnectionState{Phase: morningchannel.PhaseOffline, ChangedAt: time.Unix(1700000000, 0)}
		pollCount atomic.Int64
	)
	app.stateProvider = func() morningchannel.ConnectionState {
		pollCount.Add(1)
		mu.Lock()
		defer mu.Unlock()
		return curState
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		app.watchConnection(ctx)
	}()

	t1 := time.Unix(1700000010, 0)
	mu.Lock()
	curState = morningchannel.ConnectionState{Phase: morningchannel.PhaseOnline, ChangedAt: t1}
	mu.Unlock()

	waitCtx, waitCancel := context.WithTimeout(ctx, 2*time.Second)
	defer waitCancel()
	if err := app.WaitOnline(waitCtx); err != nil {
		t.Fatalf("WaitOnline failed: %v", err)
	}

	waitFullSync := func(want int64) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if reporter.fullSyncCalls.Load() >= want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("expected fullSyncCalls >= %d, got %d", want, reporter.fullSyncCalls.Load())
	}
	waitFullSync(1)

	beforeSteady := pollCount.Load()
	time.Sleep(150 * time.Millisecond)
	if steadyPolls := pollCount.Load() - beforeSteady; steadyPolls > 8 {
		t.Fatalf("expected adaptive online polling to slow down, got %d polls in 150ms", steadyPolls)
	}
	if reporter.fullSyncCalls.Load() != 1 {
		t.Fatalf("steady online should not re-trigger OnConnected, got %d", reporter.fullSyncCalls.Load())
	}

	// Brief disconnect+reconnect updates ChangedAt while Phase stays Online.
	t2 := t1.Add(5 * time.Second)
	mu.Lock()
	curState = morningchannel.ConnectionState{Phase: morningchannel.PhaseOnline, ChangedAt: t2}
	mu.Unlock()
	waitFullSync(2)

	// Transition back to offline resumes fast watchOfflineInterval.
	mu.Lock()
	curState = morningchannel.ConnectionState{Phase: morningchannel.PhaseOffline, ChangedAt: t2.Add(time.Second)}
	mu.Unlock()
	time.Sleep(90 * time.Millisecond)
	beforeOffline := pollCount.Load()
	time.Sleep(60 * time.Millisecond)
	if offlinePolls := pollCount.Load() - beforeOffline; offlinePolls < 4 {
		t.Fatalf("expected watcher to switch back to fast offline interval, got %d polls in 60ms", offlinePolls)
	}

	cancel()
	<-done
}

func TestStoreMediaContract_CachedBytesByKinds(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	var as media.AssetStore = st
	cs, ok := as.(media.CachedSizeStore)
	if !ok {
		t.Fatalf("*store.Store must implement media.CachedSizeStore")
	}
	a1, err := st.EnsureMediaAsset(ctx, store.MediaAsset{SourceKey: "av:1", Kind: "avatar"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.MarkAssetCached(ctx, a1.FileID, "/tmp/a1.jpg", "image/jpeg", "jpg", "deadbeef", 1234); err != nil {
		t.Fatal(err)
	}
	if got, err := cs.CachedBytesByKinds(ctx, []string{"avatar", "cover"}); err != nil || got != 1234 {
		t.Fatalf("expected 1234 cached avatar bytes, got %d err=%v", got, err)
	}
}
