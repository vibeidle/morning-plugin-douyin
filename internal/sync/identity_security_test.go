package sync

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func setupIdentityTest(t *testing.T, cookies map[string]string, opts ...auth.Option) (*syncHarness, string) {
	t.Helper()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	authMgr := auth.NewManager(t.TempDir(), opts...)
	t.Cleanup(func() { authMgr.Close() })
	if _, err := authMgr.SavePrepared(context.Background(), cookies, "", nil); err != nil {
		t.Fatal(err)
	}
	convA := "0:1:1001:1002"
	h := newSyncHarness(t, t0, func(c *Config) { c.Auth = authMgr })
	h.auth = authMgr
	h.fc.convInfos[convA] = douyin.ConversationInfo{ConvID: convA, ShortID: 101, ConvType: 1}
	h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
		1: {Signals: []douyin.RawMessage{makeRawTextMsg(convA, 1, 101, "a1", "1002", "", t0.UnixMilli(), "hello A")}, NextCursor: 11},
	}
	h.fc.convMessages[convA] = []douyin.RawMessage{makeRawTextMsg(convA, 1, 101, "a1", "1002", "", t0.UnixMilli(), "hello A")}
	return h, convA
}

func TestIdentity_CredentialReloadSessionSwapAndPassiveSetCookie(t *testing.T) {
	t.Run("credential_reload_and_jar_session_rotation_fail_closed", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			viaJar   bool
			useSweep bool
		}{
			{"reload_notify_credentials_changed", false, true},
			{"jar_sessionid_before_debounce", true, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var bound []string
				h, _ := setupIdentityTest(t, map[string]string{"sessionid": "sess_A_1001", "ttwid": "ttwid_v1"}, auth.WithDebounce(time.Hour))
				h.eng.cfg.OnIdentityBound = func(p douyin.UserProfile) { bound = append(bound, p.UID) }
				h.bootstrap()
				if len(bound) != 1 || bound[0] != "1001" {
					t.Fatalf("expected OnIdentityBound(1001), got %v", bound)
				}

				convB := "0:1:2002:2003"
				if tc.viaJar {
					for _, raw := range []struct{ u, d string }{
						{"https://imapi.snssdk.com/v1/message/get_by_user", ".snssdk.com"},
						{"https://www.douyin.com/aweme/v1/web/im/", ".douyin.com"},
					} {
						parsed, _ := url.Parse(raw.u)
						h.auth.Jar().SetCookies(parsed, []*http.Cookie{{Name: "sessionid", Value: "sess_B_2002", Domain: raw.d}})
					}
				} else {
					_, _ = h.auth.SavePrepared(h.ctx, map[string]string{"sessionid": "sess_B_2002"}, "", nil)
					h.eng.NotifyCredentialsChanged()
				}
				h.fc.mu.Lock()
				h.fc.profile = &douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "UserB", UniqueID: "dy_2002"}
				h.fc.inboxPages[2][11] = &douyin.GetByUserResponse{
					Signals:    []douyin.RawMessage{makeRawTextMsg(convB, 1, 202, "b1", "2003", "", h.Now().Add(time.Minute).UnixMilli(), "hello B")},
					NextCursor: 22,
				}
				h.fc.convInfos[convB] = douyin.ConversationInfo{ConvID: convB, ShortID: 202, ConvType: 1}
				h.fc.convMessages[convB] = []douyin.RawMessage{makeRawTextMsg(convB, 1, 202, "b1", "2003", "", h.Now().Add(time.Minute).UnixMilli(), "hello B")}
				h.fc.mu.Unlock()

				h.Advance(5 * time.Second)
				if tc.viaJar {
					if _, err := h.eng.SyncNow(h.ctx); !errors.Is(err, auth.ErrAccountMismatch) {
						t.Fatalf("expected ErrAccountMismatch, got %v", err)
					}
				} else {
					if _, err := h.eng.PollOnce(h.ctx); !errors.Is(err, auth.ErrAccountMismatch) {
						t.Fatalf("PollOnce expected ErrAccountMismatch, got %v", err)
					}
					if _, err := h.eng.SweepOnce(h.ctx); !errors.Is(err, auth.ErrAccountMismatch) {
						t.Fatalf("SweepOnce expected ErrAccountMismatch, got %v", err)
					}
				}
				if stats, _ := h.st.Stats(h.ctx); stats.Messages != 1 || stats.Conversations != 1 {
					t.Fatalf("A DB polluted: %+v", stats)
				}
				if sc, _ := h.st.GetSyncCursor(h.ctx, 2); sc.Cursor != 11 {
					t.Fatalf("A cursor mutated: %+v", sc)
				}
			})
		}
	})

	t.Run("passive_ttwid_vs_reload_and_stale_inflight_profile", func(t *testing.T) {
		h, _ := setupIdentityTest(t, map[string]string{"sessionid": "sess_A_1001", "ttwid": "ttwid_v1"}, auth.WithDebounce(time.Hour))
		h.eng.SetLabel("工作号")

		// Pause first ProfileSelf to verify concurrent NotifyCredentialsChanged is not wiped.
		firstHit, firstGate := make(chan struct{}, 1), make(chan struct{})
		var paused atomic.Bool
		h.fc.profileHook = func() {
			if paused.CompareAndSwap(false, true) {
				firstHit <- struct{}{}
				<-firstGate
			}
		}
		errCh := make(chan error, 1)
		go func() { _, err := h.eng.PollOnce(h.ctx); errCh <- err }()
		select {
		case <-firstHit:
		case <-time.After(3 * time.Second):
			close(firstGate)
			t.Fatal("timed out waiting for ProfileSelf pause")
		}
		_, _ = h.auth.SavePrepared(h.ctx, map[string]string{"sessionid": "sess_A_1001", "ttwid": "ttwid_v2"}, "1001", nil)
		h.eng.NotifyCredentialsChanged()
		close(firstGate)
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}

		// Plain displayName without prefix.
		if info := h.eng.buildChannelInfo(h.ctx, "1001", h.fc.profile); info.DisplayName == nil || *info.DisplayName != "工作号" {
			t.Fatalf("unexpected DisplayName with label: %v", info.DisplayName)
		}
		h.eng.SetLabel("")
		if info := h.eng.buildChannelInfo(h.ctx, "1001", h.fc.profile); info.DisplayName == nil || *info.DisplayName != "SelfUser" {
			t.Fatalf("unexpected DisplayName with nick: %v", info.DisplayName)
		}

		// Next SyncNow MUST re-verify because NotifyCredentialsChanged arrived while ProfileSelf #1 was in flight.
		h.Advance(5 * time.Second)
		if _, err := h.eng.SyncNow(h.ctx); err != nil {
			t.Fatal(err)
		}
		h.fc.mu.Lock()
		callsAfterReload := h.fc.profileCalls
		h.fc.mu.Unlock()
		if callsAfterReload < 2 {
			t.Fatalf("stale ProfileSelf wiped NotifyCredentialsChanged: calls=%d", callsAfterReload)
		}

		// Passive Set-Cookie ttwid write-back must NOT re-trigger ProfileSelf.
		u, _ := url.Parse("https://www.douyin.com/aweme/v1/web/im/")
		h.auth.Jar().SetCookies(u, []*http.Cookie{{Name: "ttwid", Value: "ttwid_v3", Domain: ".douyin.com"}})
		_, _ = h.auth.FlushPending(h.ctx)
		h.Advance(5 * time.Second)
		_, _ = h.eng.PollOnce(h.ctx)
		_, _ = h.eng.SweepOnce(h.ctx)
		h.fc.mu.Lock()
		callsAfterPassive := h.fc.profileCalls
		h.fc.mu.Unlock()
		if callsAfterPassive != callsAfterReload {
			t.Fatalf("passive ttwid triggered ProfileSelf: %d -> %d", callsAfterReload, callsAfterPassive)
		}

		// SessionID change without NotifyCredentialsChanged triggers ProfileSelf and fails closed on mismatch.
		_, _ = h.auth.SavePrepared(h.ctx, map[string]string{"sessionid": "sess_B_2002", "ttwid": "ttwid_v3"}, "", nil)
		h.fc.mu.Lock()
		h.fc.profile = &douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "UserB"}
		h.fc.mu.Unlock()
		h.Advance(5 * time.Second)
		if _, err := h.eng.PollOnce(h.ctx); !errors.Is(err, auth.ErrAccountMismatch) {
			t.Fatalf("sessionid change expected ErrAccountMismatch, got %v", err)
		}
	})

	t.Run("five_consecutive_sessionid_swaps_fail_closed", func(t *testing.T) {
		h := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
		douyinURL, _ := url.Parse("https://www.douyin.com/")
		rc := &rotatingSessionClient{
			fakeClient: h.fc,
			onProfile: func(call int) {
				h.auth.Jar().SetCookies(douyinURL, []*http.Cookie{{Name: "sessionid", Value: "rotated_" + string(rune('A'+call))}})
			},
		}
		eng := NewEngine(Config{Store: h.st, Client: rc, Auth: h.auth, Emitter: h.em})
		if _, err := eng.PollOnce(h.ctx); !errors.Is(err, douyin.ErrDegraded) {
			t.Fatalf("expected ErrDegraded, got %v", err)
		}
		if rc.calls.Load() != 5 || rc.cmd200.Load() != 0 {
			t.Fatalf("expected 5 ProfileSelf and 0 cmd=200 calls, got %d / %d", rc.calls.Load(), rc.cmd200.Load())
		}
	})
}

type rotatingSessionClient struct {
	*fakeClient
	onProfile func(call int)
	calls     atomic.Int32
	cmd200    atomic.Int32
}

func (c *rotatingSessionClient) ProfileSelf(ctx context.Context) (*douyin.UserProfile, error) {
	n := int(c.calls.Add(1))
	if c.onProfile != nil {
		c.onProfile(n)
	}
	return c.fakeClient.ProfileSelf(ctx)
}

func (c *rotatingSessionClient) GetByUser(ctx context.Context, inbox, cursor uint64, limit int) (*douyin.GetByUserResponse, error) {
	c.cmd200.Add(1)
	return c.fakeClient.GetByUser(ctx, inbox, cursor, limit)
}

type emojiStubClient struct {
	*fakeClient
	emojiCalls atomic.Int32
	emojiItems []douyin.EmojiItem
	emojiErr   error
}

func (c *emojiStubClient) EmojiList(_ context.Context) ([]douyin.EmojiItem, error) {
	c.emojiCalls.Add(1)
	if c.emojiErr != nil {
		return nil, c.emojiErr
	}
	return c.emojiItems, nil
}

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestEmojiRegistry_LazyColdHydratePeriodicAndCookieIsolation(t *testing.T) {
	t.Run("lazy_register_cold_hydrate_and_24h_refresh", func(t *testing.T) {
		ctx := context.Background()
		st, _ := store.OpenMemory()
		defer st.Close()

		// Failure does not degrade engine.
		engFail := NewEngine(Config{Store: st, Client: &emojiStubClient{fakeClient: newFakeClient(), emojiErr: errors.New("503")}, Auth: setupAuthManager(t), Emitter: &fakeEmitter{}})
		if _, err := engFail.RefreshEmojis(ctx); err == nil {
			t.Fatal("expected RefreshEmojis error")
		}
		if snap := engFail.Status(ctx); snap.AuthState == StateDegraded || snap.AuthState == StateAuthExpired {
			t.Fatalf("EmojiList failure degraded engine: %+v", snap)
		}

		// Deterministic pending registration + rotated CDN URL reuse + cold hydration.
		fcOK := &emojiStubClient{
			fakeClient: newFakeClient(),
			emojiItems: []douyin.EmojiItem{
				{DisplayName: "[捂脸]", URI: "emoji/wulian.png", URL: "https://p3-pc-sign.douyinpic.com/emoji/wulian.png"},
				{DisplayName: "[赞]", URI: "emoji/zan.png", URL: "https://p3-pc-sign.douyinpic.com/emoji/zan.png"},
			},
		}
		eng := NewEngine(Config{Store: st, Client: fcOK, Auth: setupAuthManager(t), Emitter: &fakeEmitter{}})
		if count, err := eng.RefreshEmojis(ctx); err != nil || count != 2 {
			t.Fatalf("RefreshEmojis: %d %v", count, err)
		}
		ref1, ok := eng.EmojiRegistry().Lookup("[捂脸]")
		if !ok || !strings.HasPrefix(ref1, "media://file_") || !strings.HasSuffix(ref1, ".png") {
			t.Fatalf("unexpected ref: %q ok=%v", ref1, ok)
		}
		assets, err := st.ListMediaAssetsByKind(ctx, "emoji")
		if err != nil {
			t.Fatalf("ListMediaAssetsByKind: %v", err)
		}
		var wulian *store.MediaAsset
		for i := range assets {
			if assets[i].SourceKey == "emoji:emoji/wulian.png" {
				wulian = &assets[i]
				break
			}
		}
		if len(assets) != 2 || wulian == nil || wulian.Kind != "emoji" || wulian.Ext != "png" || wulian.Status != "pending" {
			t.Fatalf("expected exact emoji:emoji/wulian.png pending png asset, got len=%d wulian=%+v all=%+v", len(assets), wulian, assets)
		}
		fcOK.emojiItems[0].URL = "https://p9-pc-sign.douyinpic.com/emoji/wulian.png?x-expires=999"
		_, _ = eng.RefreshEmojis(ctx)
		if ref2, _ := eng.EmojiRegistry().Lookup("[捂脸]"); ref2 != ref1 {
			t.Fatalf("file_id changed across refreshes: %q vs %q", ref2, ref1)
		}
		if coldRef, ok := NewEmojiRegistry(st).Lookup("[捂脸]"); !ok || coldRef != ref1 {
			t.Fatalf("cold hydrate failed: %q ok=%v", coldRef, ok)
		}

		// Periodic 24h refresh gating.
		now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
		fcP := &emojiStubClient{fakeClient: newFakeClient(), emojiItems: []douyin.EmojiItem{{DisplayName: "[笑哭]", URI: "emoji/xk.png", URL: "https://p3-pc-sign.douyinpic.com/emoji/xk.png"}}}
		engP := NewEngine(Config{Store: st, Client: fcP, Auth: setupAuthManager(t), Emitter: &fakeEmitter{}, EmojiRefreshInterval: 24 * time.Hour, Now: func() time.Time { return now }})
		engP.maybeTriggerEmojiRefresh(ctx, now)
		engP.emojiWg.Wait()
		engP.maybeTriggerEmojiRefresh(ctx, now.Add(12*time.Hour))
		engP.emojiWg.Wait()
		if fcP.emojiCalls.Load() != 1 {
			t.Fatalf("expected 1 call before 24h, got %d", fcP.emojiCalls.Load())
		}
		engP.maybeTriggerEmojiRefresh(ctx, now.Add(24*time.Hour+time.Minute))
		engP.emojiWg.Wait()
		if fcP.emojiCalls.Load() != 2 {
			t.Fatalf("expected 2nd call after 24h, got %d", fcP.emojiCalls.Load())
		}
	})

	t.Run("emoji_refresh_cannot_mutate_account_cookie_jar", func(t *testing.T) {
		ctx := context.Background()
		st, err := store.Open(filepath.Join(t.TempDir(), "emoji_m1.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		authMgr := auth.NewManager(t.TempDir())
		defer authMgr.Close()
		_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "session_A", "sid_guard": "tok%7C1900000000%7C5184000%7CMon"}, "", nil)

		var pollsB, imPollsAfterE atomic.Int32
		var emojiDone, emojiSawCook atomic.Bool
		encodeIM := func(cmd, seq uint64, payload []byte) []byte {
			parts := [][]byte{douyin.EncodeVarintField(1, cmd), douyin.EncodeVarintField(2, seq), douyin.EncodeVarintField(3, 0)}
			if len(payload) > 0 {
				parts = append(parts, douyin.EncodeBytesField(6, douyin.EncodeBytesField(cmd, payload)))
			}
			return douyin.ConcatBytes(parts...)
		}
		rt := rtFunc(func(r *http.Request) (*http.Response, error) {
			cookie := r.Header.Get("Cookie")
			switch r.URL.Path {
			case "/aweme/v1/web/emoji/list":
				if cookie != "" {
					emojiSawCook.Store(true)
				}
				time.Sleep(60 * time.Millisecond)
				hdr := http.Header{"Content-Type": []string{"application/json"}}
				hdr.Add("Set-Cookie", "sessionid=session_B; Path=/; Domain=.douyin.com")
				emojiDone.Store(true)
				return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(bytes.NewBufferString(`{"status_code":0,"emoji_list":[{"display_name":"[捂脸]","emoji_url":{"uri":"emoji/wl.png","url_list":["https://p3-pc-sign.douyinpic.com/emoji/wl.png"]}}]}`)), Request: r}, nil
			case "/aweme/v1/web/user/profile/self/":
				uid := "1001"
				if strings.Contains(cookie, "session_B") {
					uid = "2002"
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(bytes.NewBufferString(`{"status_code":0,"user":{"uid":"` + uid + `","sec_uid":"sec_` + uid + `","nickname":"User` + uid + `"}}`)), Request: r}, nil
			case "/v1/message/get_by_user":
				if strings.Contains(cookie, "session_B") {
					pollsB.Add(1)
					msgB := douyin.ConcatBytes(douyin.EncodeStringField(1, "0:1:2002:2003"), douyin.EncodeVarintField(2, 1), douyin.EncodeVarintField(3, 99990001), douyin.EncodeVarintField(4, uint64(time.Now().UnixMicro())), douyin.EncodeVarintField(5, 2003), douyin.EncodeVarintField(6, 7), douyin.EncodeVarintField(7, 2003), douyin.EncodeStringField(8, `{"aweType":700,"text":"from B"}`))
					payload := douyin.ConcatBytes(douyin.EncodeBytesField(1, msgB), douyin.EncodeVarintField(2, 22), douyin.EncodeVarintField(3, 0))
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/x-protobuf"}}, Body: io.NopCloser(bytes.NewReader(encodeIM(200, 1, payload))), Request: r}, nil
				}
				if emojiDone.Load() {
					imPollsAfterE.Add(1)
				}
				payload := douyin.ConcatBytes(douyin.EncodeVarintField(2, 11), douyin.EncodeVarintField(3, 0))
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/x-protobuf"}}, Body: io.NopCloser(bytes.NewReader(encodeIM(200, 1, payload))), Request: r}, nil
			default:
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(bytes.NewBufferString(`{"status_code":0,"data":[]}`)), Request: r}, nil
			}
		})
		client := douyin.NewClient(douyin.Config{BaseURL: "https://www.douyin.com", IMAPIBaseURL: "https://imapi.douyin.com", Throttle: 80 * time.Millisecond, HTTPClient: &http.Client{Transport: rt, Jar: authMgr.Jar(), Timeout: 5 * time.Second}})
		eng := NewEngine(Config{Store: st, Client: client, Auth: authMgr, Emitter: &fakeEmitter{}, PollInterval: 30 * time.Millisecond, Now: func() time.Time { return time.Now().UTC() }})
		if _, err := eng.PollOnce(ctx); err != nil {
			t.Fatal(err)
		}

		runCtx, cancel := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() { runDone <- eng.Run(runCtx) }()
		for deadline := time.Now().Add(5 * time.Second); !(emojiDone.Load() && imPollsAfterE.Load() >= 2) && time.Now().Before(deadline); {
			time.Sleep(15 * time.Millisecond)
		}
		cancel()
		<-runDone

		if emojiSawCook.Load() || authMgr.EffectiveSessionID() != "session_A" || pollsB.Load() != 0 {
			t.Fatalf("M1 emoji cookie isolation violated: sawCook=%v sess=%q pollsB=%d", emojiSawCook.Load(), authMgr.EffectiveSessionID(), pollsB.Load())
		}
		for _, cur := range func() []store.SyncCursor { c, _ := st.ListSyncCursors(ctx); return c }() {
			if cur.Cursor != 11 {
				t.Fatalf("inbox %d cursor polluted to %d", cur.Inbox, cur.Cursor)
			}
		}
		if _, err := st.GetConversation(ctx, "0:1:2002:2003"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("B conv leaked into A DB: err=%v", err)
		}
	})
}
