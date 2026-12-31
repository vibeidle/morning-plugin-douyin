package sync

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func setupReviewR1Auth(t *testing.T, initialSessionID string) *auth.Manager {
	t.Helper()
	dir := t.TempDir()
	mgr := auth.NewManager(dir)
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.SavePrepared(context.Background(), map[string]string{
		"sessionid": initialSessionID,
		"uid_tt":    "1001",
	}, "", nil); err != nil {
		t.Fatal(err)
	}
	return mgr
}

func rotateJarSession(mgr *auth.Manager, newSessionID string) {
	u, _ := url.Parse("https://www.douyin.com/")
	mgr.Jar().SetCookies(u, []*http.Cookie{{Name: "sessionid", Value: newSessionID, Domain: ".douyin.com", Path: "/"}})
}

func countEmitterEvents(em *fakeEmitter, kind string) int {
	n := 0
	for _, ev := range em.snapshot() {
		if ev.Kind == kind {
			n++
		}
	}
	return n
}

type r1MockClient struct {
	*fakeClient
	onProfileSelf   func(ctx context.Context) (*douyin.UserProfile, error)
	onUploadFile    func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error)
	onUploadImage   func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error)
	onSendRich      func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error)
	onSendText      func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error)
	onGetConvInfo   func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error)
	onModifyProp    func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error
	onRecall        func(ctx context.Context, selfUID string, req douyin.RecallMessageRequest) error
	onBatchBuildImg func(ctx context.Context, uris []string) (map[string][]string, error)
	onResolveFile   func(ctx context.Context, convShortID int64, msgServerID, uri string) ([]string, error)
	onGetByUser     func(ctx context.Context, inbox uint64, cursor uint64, limit int) (*douyin.GetByUserResponse, error)
	onGetByConv     func(ctx context.Context, convID string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error)
}

func (m *r1MockClient) ProfileSelf(ctx context.Context) (*douyin.UserProfile, error) {
	if m.onProfileSelf != nil {
		return m.onProfileSelf(ctx)
	}
	return m.fakeClient.ProfileSelf(ctx)
}

func (m *r1MockClient) UploadFile(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
	if m.onUploadFile != nil {
		return m.onUploadFile(ctx, data)
	}
	return m.fakeClient.UploadFile(ctx, data)
}

func (m *r1MockClient) UploadImage(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
	if m.onUploadImage != nil {
		return m.onUploadImage(ctx, data)
	}
	return m.fakeClient.UploadImage(ctx, data)
}

func (m *r1MockClient) SendMessageRich(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
	if m.onSendRich != nil {
		return m.onSendRich(ctx, in)
	}
	return m.fakeClient.SendMessageRich(ctx, in)
}

func (m *r1MockClient) SendMessage(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
	if m.onSendText != nil {
		return m.onSendText(ctx, req)
	}
	return m.fakeClient.SendMessage(ctx, req)
}

func (m *r1MockClient) GetConversationInfoList(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
	if m.onGetConvInfo != nil {
		return m.onGetConvInfo(ctx, reqs)
	}
	return m.fakeClient.GetConversationInfoList(ctx, reqs)
}

func (m *r1MockClient) ModifyMessageProperty(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
	if m.onModifyProp != nil {
		return m.onModifyProp(ctx, selfUID, req)
	}
	return m.fakeClient.ModifyMessageProperty(ctx, selfUID, req)
}

func (m *r1MockClient) RecallMessage(ctx context.Context, selfUID string, req douyin.RecallMessageRequest) error {
	if m.onRecall != nil {
		return m.onRecall(ctx, selfUID, req)
	}
	return m.fakeClient.RecallMessage(ctx, selfUID, req)
}

func (m *r1MockClient) BatchBuildImage(ctx context.Context, uris []string) (map[string][]string, error) {
	if m.onBatchBuildImg != nil {
		return m.onBatchBuildImg(ctx, uris)
	}
	return m.fakeClient.BatchBuildImage(ctx, uris)
}

func (m *r1MockClient) ResolveFileMeta(ctx context.Context, convShortID int64, msgServerID, uri string) ([]string, error) {
	if m.onResolveFile != nil {
		return m.onResolveFile(ctx, convShortID, msgServerID, uri)
	}
	return m.fakeClient.ResolveFileMeta(ctx, convShortID, msgServerID, uri)
}

func (m *r1MockClient) GetByUser(ctx context.Context, inbox uint64, cursor uint64, limit int) (*douyin.GetByUserResponse, error) {
	if m.onGetByUser != nil {
		return m.onGetByUser(ctx, inbox, cursor, limit)
	}
	return m.fakeClient.GetByUser(ctx, inbox, cursor, limit)
}

func (m *r1MockClient) GetByConversation(ctx context.Context, convID string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
	if m.onGetByConv != nil {
		return m.onGetByConv(ctx, convID, shortID, cursor, limit)
	}
	return m.fakeClient.GetByConversation(ctx, convID, shortID, cursor, limit)
}

// M1: Re-verify identity right before every outbound write after pre-write network hops
// (UploadFile / fetchConvTicket / stale-ticket retry).
func TestReviewR1_M1_IdentityReverifiedBeforeWriteAfterRotation(t *testing.T) {
	t.Run("cross_account_rotation_during_file_upload_blocks_cmd100", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_A")

		ctx := context.Background()
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

		var sendRichCalls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onProfileSelf: func(ctx context.Context) (*douyin.UserProfile, error) {
				if mgr.EffectiveSessionID() == "sess_B" {
					return &douyin.UserProfile{UID: "2002", SecUID: "sec_B", Nickname: "AccountB"}, nil
				}
				return &douyin.UserProfile{UID: "1001", SecUID: "sec_A", Nickname: "AccountA"}, nil
			},
			onUploadFile: func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
				rotateJarSession(mgr, "sess_B")
				return &douyin.UploadedAsset{URI: "tos-cn-o/f1", SKey: strings.Repeat("aa", 32), MD5: "deadbeef", DataSize: int64(len(data))}, nil
			},
			onSendRich: func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
				sendRichCalls.Add(1)
				return &douyin.SendMessageResp{ServerMessageID: "900", ServerTimeMS: 1700000000000}, nil
			},
		}

		eng := NewEngine(Config{Store: st, Client: mc, Auth: mgr})
		if _, err := eng.ensureIdentity(ctx, true); err != nil {
			t.Fatal(err)
		}

		_, err = eng.SendMessageWithOptions(ctx, model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents: []model.SendContent{{
				Type:  model.MessageTypeFile,
				Media: []model.SendMedia{{URL: "media://file_1.txt", Name: "a.txt"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				return []byte("hello"), "text/plain", nil
			},
		})
		if !errors.Is(err, auth.ErrAccountMismatch) {
			t.Fatalf("expected auth.ErrAccountMismatch when session rotates to Account B during upload, got %v", err)
		}
		if got := sendRichCalls.Load(); got != 0 {
			t.Fatalf("cmd=100 SendMessageRich must have 0 calls after cross-account rotation, got %d", got)
		}
	})

	t.Run("cross_account_rotation_during_cmd610_blocks_cmd705", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_A")

		ctx := context.Background()
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

		var propCalls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onProfileSelf: func(ctx context.Context) (*douyin.UserProfile, error) {
				if mgr.EffectiveSessionID() == "sess_B" {
					return &douyin.UserProfile{UID: "2002", SecUID: "sec_B", Nickname: "AccountB"}, nil
				}
				return &douyin.UserProfile{UID: "1001", SecUID: "sec_A", Nickname: "AccountA"}, nil
			},
			onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
				rotateJarSession(mgr, "sess_B")
				return []douyin.ConversationInfo{{ConvID: "0:1:1001:2002", Ticket: "tkt_new"}}, nil
			},
			onModifyProp: func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
				propCalls.Add(1)
				return nil
			},
		}

		eng := NewEngine(Config{Store: st, Client: mc, Auth: mgr})
		if _, err := eng.ensureIdentity(ctx, true); err != nil {
			t.Fatal(err)
		}

		_, err = eng.ReactMessage(ctx, "0:1:1001:2002", "100", "[微笑]", false)
		if !errors.Is(err, auth.ErrAccountMismatch) {
			t.Fatalf("expected auth.ErrAccountMismatch when session rotates during cmd=610, got %v", err)
		}
		if got := propCalls.Load(); got != 0 {
			t.Fatalf("cmd=705 ModifyMessageProperty must have 0 calls after cross-account rotation, got %d", got)
		}
	})

	t.Run("cross_account_rotation_during_stale_ticket_retry_blocks_second_cmd705", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_A")

		ctx := context.Background()
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

		var propCalls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onProfileSelf: func(ctx context.Context) (*douyin.UserProfile, error) {
				if mgr.EffectiveSessionID() == "sess_B" {
					return &douyin.UserProfile{UID: "2002", SecUID: "sec_B", Nickname: "AccountB"}, nil
				}
				return &douyin.UserProfile{UID: "1001", SecUID: "sec_A", Nickname: "AccountA"}, nil
			},
			onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
				rotateJarSession(mgr, "sess_B")
				return []douyin.ConversationInfo{{ConvID: "0:1:1001:2002", Ticket: "tkt_v2"}}, nil
			},
			onModifyProp: func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
				if propCalls.Add(1) == 1 {
					return douyin.ErrDegraded
				}
				return nil
			},
		}

		eng := NewEngine(Config{Store: st, Client: mc, Auth: mgr})
		if _, err := eng.ensureIdentity(ctx, true); err != nil {
			t.Fatal(err)
		}
		eng.setConvTicket("0:1:1001:2002", "tkt_v1", eng.currentIdentityEpoch())

		_, err = eng.ReactMessage(ctx, "0:1:1001:2002", "100", "[微笑]", false)
		if !errors.Is(err, auth.ErrAccountMismatch) {
			t.Fatalf("expected auth.ErrAccountMismatch when session rotates during stale-ticket cmd=610 refresh, got %v", err)
		}
		if got := propCalls.Load(); got != 1 {
			t.Fatalf("retry cmd=705 must NOT execute after cross-account rotation (want 1 initial call, got %d)", got)
		}
	})

	t.Run("same_account_rotation_during_upload_reverify_succeeds", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_A1")

		ctx := context.Background()
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

		var profileCalls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onProfileSelf: func(ctx context.Context) (*douyin.UserProfile, error) {
				profileCalls.Add(1)
				return &douyin.UserProfile{UID: "1001", SecUID: "sec_A", Nickname: "AccountA"}, nil
			},
			onUploadFile: func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
				rotateJarSession(mgr, "sess_A2")
				return &douyin.UploadedAsset{URI: "tos-cn-o/f2", SKey: strings.Repeat("bb", 32), MD5: "deadbeef", DataSize: int64(len(data))}, nil
			},
			onSendRich: func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
				return &douyin.SendMessageResp{ServerMessageID: "901", ServerTimeMS: 1700000000000}, nil
			},
		}

		eng := NewEngine(Config{Store: st, Client: mc, Auth: mgr})
		if _, err := eng.ensureIdentity(ctx, true); err != nil {
			t.Fatal(err)
		}

		msgs, err := eng.SendMessageWithOptions(ctx, model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents: []model.SendContent{{
				Type:  model.MessageTypeFile,
				Media: []model.SendMedia{{URL: "media://file_1.txt", Name: "a.txt"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				return []byte("hello"), "text/plain", nil
			},
		})
		if err != nil {
			t.Fatalf("same-account rotation should re-verify and succeed, got %v", err)
		}
		if len(msgs) != 1 || msgs[0].ServerID != "901" {
			t.Fatalf("unexpected sent messages: %+v", msgs)
		}
		if profileCalls.Load() < 2 {
			t.Fatalf("expected ProfileSelf re-verification on same-account rotation, calls=%d", profileCalls.Load())
		}
	})
}

// M4: Never leak recalled message original text in outbound f11 reply reference.
func TestReviewR1_M4_RejectReplyToRecalledMessage(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)
	_, err = st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{{
		ServerID:    "500",
		ConvID:      "0:1:1001:2002",
		SenderUID:   "2002",
		TimestampMS: 1700000001000,
		VersionMS:   1700000002000,
		MsgType:     model.MessageTypeRecall,
		AweType:     700,
		Visible:     true,
		Content:     "撤回了一条消息",
		IsRecalled:  true,
		RawJSON:     `{"aweType":700,"text":"TOP_SECRET_RECALLED_TEXT"}`,
	}}, store.CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}

	var sendCalls atomic.Int32
	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onSendText: func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			sendCalls.Add(1)
			return &douyin.SendMessageResp{ServerMessageID: "501", ServerTimeMS: 1700000003000}, nil
		},
	}
	eng := NewEngine(Config{Store: st, Client: mc})

	_, err = eng.SendMessage(ctx, model.SendRequest{
		SessionID: "0:1:1001:2002",
		Contents: []model.SendContent{{
			Type:             model.MessageTypeText,
			Content:          "replying to recalled",
			ReplyToMessageID: "500",
		}},
	})
	if !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("expected store.ErrInvalidArgument replying to recalled message, got %v", err)
	}
	if sendCalls.Load() != 0 {
		t.Fatalf("SendMessage must NOT be called when replying to recalled message, got %d calls", sendCalls.Load())
	}
}

// M9: Non-core media 403 (ResignImageURL / ResolveFileURL) must go through confirmNonCoreAuthExpired.
func TestReviewR1_M9_NonCoreMedia403DoesNotPauseSyncWhenProfileHealthy(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := setupReviewR1Auth(t, "sess_ok")

	ctx := context.Background()
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

	var profileAlive atomic.Bool
	profileAlive.Store(true)
	var profileCalls atomic.Int32

	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onProfileSelf: func(ctx context.Context) (*douyin.UserProfile, error) {
			profileCalls.Add(1)
			if !profileAlive.Load() {
				return nil, douyin.ErrAuthExpired
			}
			return &douyin.UserProfile{UID: "1001", SecUID: "sec_1", Nickname: "Alice"}, nil
		},
		onBatchBuildImg: func(ctx context.Context, uris []string) (map[string][]string, error) {
			return nil, douyin.ErrAuthExpired
		},
		onResolveFile: func(ctx context.Context, convShortID int64, msgServerID, uri string) ([]string, error) {
			return nil, douyin.ErrAuthExpired
		},
	}

	eng := NewEngine(Config{Store: st, Client: mc, Auth: mgr})
	if _, err := eng.ensureIdentity(ctx, true); err != nil {
		t.Fatal(err)
	}
	beforeCalls := profileCalls.Load()

	// 1. ProfileSelf healthy -> ResignImageURL 403 returns ErrDegraded and does NOT flip StateAuthExpired!
	if _, err := eng.ResignImageURL(ctx, "tos-cn-o/img1"); !errors.Is(err, douyin.ErrDegraded) {
		t.Fatalf("ResignImageURL with healthy ProfileSelf expected ErrDegraded, got %v", err)
	}
	if eng.Status(ctx).AuthState == StateAuthExpired {
		t.Fatalf("ResignImageURL 403 must NOT flip StateAuthExpired when ProfileSelf is healthy")
	}
	if profileCalls.Load() <= beforeCalls {
		t.Fatalf("expected ProfileSelf cross-check on ResignImageURL 403")
	}

	// 2. ProfileSelf healthy -> ResolveFileURL 403 returns ErrDegraded and does NOT flip StateAuthExpired!
	if _, err := eng.ResolveFileURL(ctx, "0:1:1001:2002", "100", "tos-cn-o/file1"); !errors.Is(err, douyin.ErrDegraded) {
		t.Fatalf("ResolveFileURL with healthy ProfileSelf expected ErrDegraded, got %v", err)
	}
	if eng.Status(ctx).AuthState == StateAuthExpired {
		t.Fatalf("ResolveFileURL 403 must NOT flip StateAuthExpired when ProfileSelf is healthy")
	}

	// 3. When ProfileSelf ALSO fails with ErrAuthExpired -> transitions to StateAuthExpired!
	profileAlive.Store(false)
	if _, err := eng.ResolveFileURL(ctx, "0:1:1001:2002", "100", "tos-cn-o/file1"); !errors.Is(err, douyin.ErrAuthExpired) {
		t.Fatalf("ResolveFileURL with expired ProfileSelf expected ErrAuthExpired, got %v", err)
	}
	if eng.Status(ctx).AuthState != StateAuthExpired {
		t.Fatalf("expected StateAuthExpired when ProfileSelf confirms expiry, got %s", eng.Status(ctx).AuthState)
	}
}

// M13: Frontier pushes must NOT be dropped during pollBO backoff, and slow GetByUser must NOT block cmd=301 push catchup.
func TestReviewR1_M13_PushPreservedAcrossBackoffAndNotBlockedBySlowGetByUser(t *testing.T) {
	t.Run("known_conv_push_not_blocked_by_slow_GetByUser", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		ctx := context.Background()
		const convID = "0:1:1001:2002"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
		_ = st.MarkInboxInitialized(ctx, 0)
		_ = st.MarkInboxInitialized(ctx, 2)

		inGetByUser := make(chan struct{}, 1)
		releaseGetByUser := make(chan struct{})
		got301 := make(chan struct{}, 1)

		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onGetByUser: func(ctx context.Context, inbox uint64, cursor uint64, limit int) (*douyin.GetByUserResponse, error) {
				select {
				case inGetByUser <- struct{}{}:
				default:
				}
				select {
				case <-releaseGetByUser:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return &douyin.GetByUserResponse{NextCursor: cursor}, nil
			},
			onGetByConv: func(ctx context.Context, cid string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
				select {
				case got301 <- struct{}{}:
				default:
				}
				return &douyin.GetByConversationResponse{
					Messages: []douyin.RawMessage{{
						ServerID: "701", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 7,
						SenderUID: "2002", TimestampMS: 1700000001000, VersionMS: 1700000001000,
						RawContent: `{"aweType":700,"text":"pushed while cmd=200 blocked"}`, Visible: true,
					}},
					HasMore: false,
				}, nil
			},
		}

		eng := NewEngine(Config{
			Store:        st,
			Client:       mc,
			PollInterval: 10 * time.Millisecond,
			Now:          time.Now,
		})

		runCtx, cancelRun := context.WithCancel(ctx)
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			_ = eng.Run(runCtx)
		}()

		<-inGetByUser
		eng.enqueuePushConv(convID)

		// R2-S1: Deterministic barrier ordering (cmd=301 MUST enter BEFORE releaseGetByUser is ever closed),
		// using a generous 5s hang guard instead of tight <=1s wall-clock assertions.
		select {
		case <-got301:
		case <-time.After(5 * time.Second):
			close(releaseGetByUser)
			cancelRun()
			<-runDone
			t.Fatalf("cmd=301 push catch-up was blocked waiting for slow GetByUser!")
		}

		close(releaseGetByUser)
		cancelRun()
		<-runDone
	})

	t.Run("push_preserved_when_cmd200_degraded_in_pollBO", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		ctx := context.Background()
		const convID = "0:1:1001:2002"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
		_ = st.MarkInboxInitialized(ctx, 0)
		_ = st.MarkInboxInitialized(ctx, 2)

		var cmd301Calls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onGetByUser: func(ctx context.Context, inbox uint64, cursor uint64, limit int) (*douyin.GetByUserResponse, error) {
				return nil, douyin.ErrDegraded
			},
			onGetByConv: func(ctx context.Context, cid string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
				cmd301Calls.Add(1)
				return &douyin.GetByConversationResponse{
					Messages: []douyin.RawMessage{{
						ServerID: "702", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 7,
						SenderUID: "2002", TimestampMS: 1700000002000, VersionMS: 1700000002000,
						RawContent: `{"aweType":700,"text":"pushed during cmd=200 degraded"}`, Visible: true,
					}},
					HasMore: false,
				}, nil
			},
		}

		eng := NewEngine(Config{
			Store:                  st,
			Client:                 mc,
			PollInterval:           20 * time.Millisecond,
			DegradedInitialBackoff: 10 * time.Second,
			Now:                    time.Now,
		})

		runCtx, cancelRun := context.WithCancel(ctx)
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			_ = eng.Run(runCtx)
		}()

		deadline := time.Now().Add(5 * time.Second)
		for eng.PollBackoff() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if eng.PollBackoff() == 0 {
			cancelRun()
			<-runDone
			t.Fatalf("expected pollBO to become active")
		}

		eng.enqueuePushConv(convID)
		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if m, err := st.GetMessage(ctx, convID, "702"); err == nil && m != nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		cancelRun()
		<-runDone

		if m, err := st.GetMessage(ctx, convID, "702"); err != nil || m == nil {
			t.Fatalf("message 702 from push during pollBO was lost (cmd301Calls=%d, err=%v)", cmd301Calls.Load(), err)
		}
	})

	t.Run("push_preserved_across_sweepBO_backoff_without_second_push", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		ctx := context.Background()
		const convID = "0:1:1001:2002"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
		_ = st.MarkInboxInitialized(ctx, 0)
		_ = st.MarkInboxInitialized(ctx, 2)

		var cmd301Calls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onGetByConv: func(ctx context.Context, cid string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
				if cmd301Calls.Add(1) == 1 {
					return nil, douyin.ErrDegraded
				}
				return &douyin.GetByConversationResponse{
					Messages: []douyin.RawMessage{{
						ServerID: "703", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 7,
						SenderUID: "2002", TimestampMS: 1700000003000, VersionMS: 1700000003000,
						RawContent: `{"aweType":700,"text":"retried after sweepBO automatically"}`, Visible: true,
					}},
					HasMore: false,
				}, nil
			},
		}

		eng := NewEngine(Config{
			Store:                  st,
			Client:                 mc,
			PollInterval:           1 * time.Hour,
			ActiveSweepInterval:    1 * time.Hour,
			DegradedInitialBackoff: 60 * time.Millisecond,
			Now:                    time.Now,
		})

		runCtx, cancelRun := context.WithCancel(ctx)
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			_ = eng.Run(runCtx)
		}()

		// Single push -> 1st cmd=301 fails with ErrDegraded (60ms sweepBO), must auto-retry without a 2nd push!
		eng.enqueuePushConv(convID)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if m, err := st.GetMessage(ctx, convID, "703"); err == nil && m != nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		cancelRun()
		<-runDone

		if m, err := st.GetMessage(ctx, convID, "703"); err != nil || m == nil {
			t.Fatalf("message 703 was not retried automatically after sweepBO (cmd301Calls=%d, err=%v)", cmd301Calls.Load(), err)
		}
	})
}

// M14: ReactMessage / catchUpConversationHead must emit EmitMessagesUpdated when reactions change (and 0 on repeat).
func TestReviewR1_M14_ReactionChangesEmitMessageUpdated(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	const convID = "0:1:1001:2002"
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
	_ = st.MarkInboxInitialized(ctx, 0)
	_ = st.MarkInboxInitialized(ctx, 2)

	var (
		mu       sync.Mutex
		hasReact bool
		verMS    int64 = 1700000001000
	)
	em := &fakeEmitter{}
	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
			return []douyin.ConversationInfo{{ConvID: convID, Ticket: "tkt_1"}}, nil
		},
		onModifyProp: func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
			mu.Lock()
			hasReact = req.Operation == douyin.ModifyPropertyOpAdd
			verMS += 1000
			mu.Unlock()
			return nil
		},
		onGetByConv: func(ctx context.Context, cid string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
			mu.Lock()
			reacted := hasReact
			v := verMS
			mu.Unlock()
			var props map[string][]douyin.PropertyItem
			if reacted {
				props = map[string][]douyin.PropertyItem{
					"se:[微笑]": {{UID: 1001, CreateTime: 1700000002, IdempotentID: "1001"}},
				}
			}
			return &douyin.GetByConversationResponse{
				Messages: []douyin.RawMessage{{
					ServerID: "100", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 7,
					SenderUID: "2002", TimestampMS: 1700000001000, VersionMS: v,
					RawContent: `{"aweType":700,"text":"react to me"}`, Properties: props, Visible: true,
				}},
			}, nil
		},
	}

	eng := NewEngine(Config{Store: st, Client: mc, Emitter: em})
	conv, _ := st.GetConversation(ctx, convID)
	if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
		t.Fatal(err)
	}

	// 1. Add reaction -> MUST emit 1 message.updated for 100.
	if _, err := eng.ReactMessage(ctx, convID, "100", "[微笑]", false); err != nil {
		t.Fatal(err)
	}
	if got := countEmitterEvents(em, "message.updated"); got != 1 {
		t.Fatalf("after adding reaction, expected 1 message.updated event, got %d", got)
	}

	// 2. Identical repeat catch-up -> MUST emit 0 new updated events.
	if _, err := eng.catchUpConversationHead(ctx, *conv, true, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if got := countEmitterEvents(em, "message.updated"); got != 1 {
		t.Fatalf("identical repeat page must emit 0 new updated events, got total %d", got)
	}

	// 3. Remove reaction -> MUST emit 1 more message.updated (total 2).
	if _, err := eng.ReactMessage(ctx, convID, "100", "[微笑]", true); err != nil {
		t.Fatal(err)
	}
	if got := countEmitterEvents(em, "message.updated"); got != 2 {
		t.Fatalf("after removing reaction, expected 2 total message.updated events, got %d", got)
	}
}

// M15: RecallMessage and ReactMessage head catch-up must suppress message.created during a >10m long outage.
func TestReviewR1_M15_ActionsSuppressCreatedDuringLongOutage(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	const convID = "0:1:1001:2002"
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
	_ = st.MarkInboxInitialized(ctx, 0)
	_ = st.MarkInboxInitialized(ctx, 2)

	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	em := &fakeEmitter{}
	var includeBacklog atomic.Bool
	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
			return []douyin.ConversationInfo{{ConvID: convID, Ticket: "tkt_1"}}, nil
		},
		onGetByConv: func(ctx context.Context, cid string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
			msgs := []douyin.RawMessage{{
				ServerID: "100", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 7,
				SenderUID: "2002", TimestampMS: now.Add(-25 * time.Minute).UnixMilli(), VersionMS: now.Add(-25 * time.Minute).UnixMilli(),
				RawContent: `{"aweType":700,"text":"old"}`, Visible: true,
			}}
			if includeBacklog.Load() {
				msgs = append([]douyin.RawMessage{{
					ServerID: "102", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 7,
					SenderUID: "2002", TimestampMS: now.Add(-15 * time.Minute).UnixMilli(), VersionMS: now.Add(-15 * time.Minute).UnixMilli(),
					RawContent: `{"aweType":700,"text":"backlogged 15m ago"}`, Visible: true,
				}}, msgs...)
			}
			return &douyin.GetByConversationResponse{Messages: msgs}, nil
		},
	}

	eng := NewEngine(Config{Store: st, Client: mc, Emitter: em, Now: clock})
	eng.markPathSucceeded("poll")
	conv, _ := st.GetConversation(ctx, convID)
	if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
		t.Fatal(err)
	}

	// Advance clock by 21 minutes (>10m outage threshold!) and introduce historical message 102.
	nowMu.Lock()
	now = now.Add(21 * time.Minute)
	nowMu.Unlock()
	includeBacklog.Store(true)

	if _, err := eng.ReactMessage(ctx, convID, "100", "[微笑]", false); err != nil {
		t.Fatal(err)
	}
	if err := eng.RecallMessage(ctx, convID, "100"); err != nil {
		t.Fatal(err)
	}

	if got := countEmitterEvents(em, "message.created"); got != 0 {
		t.Fatalf("expected 0 message.created during >10m long outage action catch-up, got %d", got)
	}
	if m, err := st.GetMessage(ctx, convID, "102"); err != nil || m == nil {
		t.Fatalf("expected backlogged message 102 to be persisted in SQLite, err=%v", err)
	}
}

// M17 (sync side): Surface local cache seeding failure via OnCacheWarning while preserving confirmed messageID.
func TestReviewR1_M17_CacheSeedFailureSurfacedWithoutLosingMessageID(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onUploadFile: func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
			return &douyin.UploadedAsset{URI: "tos-cn-o/f1", SKey: strings.Repeat("aa", 32), MD5: "deadbeef", DataSize: int64(len(data))}, nil
		},
		onSendRich: func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
			return &douyin.SendMessageResp{ServerMessageID: "950", ServerTimeMS: 1700000000000}, nil
		},
	}
	eng := NewEngine(Config{Store: st, Client: mc})

	var warnedFileID string
	var warnedErr error
	msgs, err := eng.SendMessageWithOptions(ctx, model.SendRequest{
		SessionID: "0:1:1001:2002",
		Contents: []model.SendContent{{
			Type:  model.MessageTypeFile,
			Media: []model.SendMedia{{URL: "media://file_1.txt", Name: "doc.txt"}},
		}},
	}, SendOptions{
		OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
			return []byte("hello"), "text/plain", nil
		},
		CacheMedia: func(ctx context.Context, fileID, ext, mimeType string, data []byte) error {
			return errors.New("no space left on device")
		},
		OnCacheWarning: func(fileID string, err error) {
			warnedFileID = fileID
			warnedErr = err
		},
	})
	if err != nil {
		t.Fatalf("cache seed failure must NOT fail confirmed send, got %v", err)
	}
	if len(msgs) != 1 || msgs[0].ServerID != "950" {
		t.Fatalf("must preserve confirmed messageID 950, got %+v", msgs)
	}
	if warnedFileID == "" || warnedErr == nil {
		t.Fatalf("expected OnCacheWarning to surface cache seed failure, got fileID=%q err=%v", warnedFileID, warnedErr)
	}
}

// M18: aweType=15001 .mp4 file must NEVER be promoted to MediaTypeVideo on subsequent sync after caching.
func TestReviewR1_M18_FileMP4NeverPromotedToVideoOnResync(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	const convID = "0:1:1001:2002"
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
	eng := NewEngine(Config{Store: st, Client: newFakeClient()})

	rawFile := douyin.RawMessage{
		ServerID: "800", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 150,
		SenderUID: "2002", TimestampMS: 1700000001000, VersionMS: 1700000001000,
		RawContent: `{"aweType":15001,"name":"clip.mp4","format":"mp4","data_size":1234,"uri":"tos-cn-o/clip","skey":"` + strings.Repeat("11", 32) + `"}`,
		Visible:    true,
	}

	msg1, assets1, _ := eng.normalizeToStoreMessage(ctx, rawFile)
	if len(assets1) != 1 {
		t.Fatalf("expected 1 file asset, got %d", len(assets1))
	}
	if err := st.MarkAssetCached(ctx, assets1[0].FileID, "/tmp/fake.mp4", "video/mp4", "mp4", "deadbeef", 1234); err != nil {
		t.Fatal(err)
	}

	rawFile.VersionMS = 1700000002000
	msg2, _, _ := eng.normalizeToStoreMessage(ctx, rawFile)
	if msg1.MsgType != model.MessageTypeFile || msg2.MsgType != model.MessageTypeFile {
		t.Fatalf("expected file MsgType across resync, got %q -> %q", msg1.MsgType, msg2.MsgType)
	}
	var media2 []model.Media
	if err := json.Unmarshal([]byte(msg2.MediaJSON), &media2); err != nil || len(media2) != 1 {
		t.Fatalf("invalid MediaJSON: %s", msg2.MediaJSON)
	}
	if media2[0].Type != model.MediaTypeFile {
		t.Fatalf("aweType=15001 .mp4 file was wrongly promoted to %q on resync (want %q)", media2[0].Type, model.MediaTypeFile)
	}
}

// M20 (sync side): cmd=705 must reuse s:client_message_id persisted from f9 ext in authoritative sync.
func TestReviewR1_M20_ReactReusesAuthoritativeClientMessageID(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	const (
		convID   = "0:1:1001:2002"
		wantUUID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	)
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)

	var capturedClientMsgID string
	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
			return []douyin.ConversationInfo{{ConvID: convID, Ticket: "tkt_1"}}, nil
		},
		onModifyProp: func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
			capturedClientMsgID = req.ClientMessageID
			return nil
		},
	}
	eng := NewEngine(Config{Store: st, Client: mc})

	msg, _, _ := eng.normalizeToStoreMessage(ctx, douyin.RawMessage{
		ServerID: "100", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 7,
		SenderUID: "2002", TimestampMS: 1700000001000, VersionMS: 1700000001000,
		RawContent: `{"aweType":700,"text":"hello"}`,
		Ext:        map[string]string{"s:client_message_id": wantUUID},
		Visible:    true,
	})
	if _, err := st.UpsertConversationMessages(ctx, convID, []store.Message{msg}, store.CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	if _, err := eng.ReactMessage(ctx, convID, "100", "[微笑]", false); err != nil {
		t.Fatal(err)
	}
	if capturedClientMsgID != wantUUID {
		t.Fatalf("cmd=705 ClientMessageID=%q, want %q", capturedClientMsgID, wantUUID)
	}
}

// Polish 1 & 2: Ticket cache invalidated on NotifyCredentialsChanged; sanitizeDiagnosticError redacts wss://, multi-cookie, quoted secrets.
func TestReviewR1_Polish_TicketEpochAndLogScrubber(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	eng := NewEngine(Config{Store: st, Client: newFakeClient()})

	eng.setConvTicket("0:1:1001:2002", "old-ticket", eng.currentIdentityEpoch())
	if got := eng.getConvTicket("0:1:1001:2002"); got != "old-ticket" {
		t.Fatalf("expected old-ticket, got %q", got)
	}
	eng.NotifyCredentialsChanged()
	if got := eng.getConvTicket("0:1:1001:2002"); got != "" {
		t.Fatalf("NotifyCredentialsChanged must invalidate cached ticket, still got %q", got)
	}

	rawErr := errors.New(`dial wss://frontier-im.douyin.com/ws/v2?access_key=SECRET_AK&device_id=999 failed; Cookie: sessionid=CK1; sid_tt=CK2_SECRET; other=CK3_SECRET; token="QUOTED_TOK_SECRET"`)
	clean := sanitizeDiagnosticError(rawErr)
	for _, secret := range []string{"SECRET_AK", "wss://", "CK1", "CK2_SECRET", "CK3_SECRET", "QUOTED_TOK_SECRET"} {
		if strings.Contains(clean, secret) {
			t.Fatalf("sanitizeDiagnosticError leaked %q in %q", secret, clean)
		}
	}
}

// R3 / R2-P1: Ticket fetch must handle 2+ consecutive NotifyCredentialsChanged rotations
// without issuing a ticketless cmd=705, and fail closed with ErrDegraded (0 cmd=705 writes)
// if rotations never stabilize within the bounded retry budget.
func TestReviewR3_R2P1_TicketFetchConsecutiveAndContinuousRotations(t *testing.T) {
	t.Run("two_consecutive_rotations_stabilize_on_third_fetch_with_T2", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_v0")

		ctx := context.Background()
		const convID = "0:1:1001:2002"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)

		entered1 := make(chan struct{})
		release1 := make(chan struct{})
		entered2 := make(chan struct{})
		release2 := make(chan struct{})

		var (
			mu                sync.Mutex
			calls610          int
			calls610Before705 int
			tickets705        []string
		)
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
				mu.Lock()
				calls610++
				n := calls610
				mu.Unlock()
				switch n {
				case 1:
					close(entered1)
					<-release1
					return []douyin.ConversationInfo{{ConvID: convID, Ticket: "T0"}}, nil
				case 2:
					close(entered2)
					<-release2
					return []douyin.ConversationInfo{{ConvID: convID, Ticket: "T1"}}, nil
				default:
					return []douyin.ConversationInfo{{ConvID: convID, Ticket: "T2"}}, nil
				}
			},
			onModifyProp: func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
				mu.Lock()
				if len(tickets705) == 0 {
					calls610Before705 = calls610
				}
				tickets705 = append(tickets705, req.Ticket)
				mu.Unlock()
				return nil
			},
		}

		eng := NewEngine(Config{Store: st, Client: mc, Auth: mgr})
		if _, err := eng.ensureIdentity(ctx, true); err != nil {
			t.Fatal(err)
		}

		errCh := make(chan error, 1)
		go func() {
			_, rerr := eng.ReactMessage(ctx, convID, "100", "[微笑]", false)
			errCh <- rerr
		}()

		<-entered1
		if _, err := mgr.SavePrepared(ctx, map[string]string{"sessionid": "sess_v1", "uid_tt": "1001"}, "", nil); err != nil {
			t.Fatal(err)
		}
		eng.NotifyCredentialsChanged()
		close(release1)

		<-entered2
		if _, err := mgr.SavePrepared(ctx, map[string]string{"sessionid": "sess_v2", "uid_tt": "1001"}, "", nil); err != nil {
			t.Fatal(err)
		}
		eng.NotifyCredentialsChanged()
		close(release2)

		if err := <-errCh; err != nil {
			t.Fatalf("ReactMessage should stabilize on 3rd fetch and succeed, got %v", err)
		}

		mu.Lock()
		got610Before705 := calls610Before705
		gotTickets := append([]string(nil), tickets705...)
		mu.Unlock()

		if got610Before705 != 3 {
			t.Fatalf("expected 3 cmd=610 calls before first cmd=705, got %d", got610Before705)
		}
		if len(gotTickets) != 1 || gotTickets[0] != "T2" {
			t.Fatalf("expected single cmd=705 with T2, got %v", gotTickets)
		}
	})

	t.Run("continuous_rotations_exhaust_budget_with_ErrDegraded_and_zero_705", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_init")

		ctx := context.Background()
		const convID = "0:1:1001:2002"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)

		var (
			calls610 atomic.Int32
			calls705 atomic.Int32
			eng      *Engine
		)
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
				calls610.Add(1)
				// Rotate epoch on EVERY cmd=610 response so credentials never stabilize!
				eng.NotifyCredentialsChanged()
				return []douyin.ConversationInfo{{ConvID: convID, Ticket: "T_STALE"}}, nil
			},
			onModifyProp: func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
				calls705.Add(1)
				return nil
			},
		}

		eng = NewEngine(Config{Store: st, Client: mc, Auth: mgr})
		if _, err := eng.ensureIdentity(ctx, true); err != nil {
			t.Fatal(err)
		}

		_, err = eng.ReactMessage(ctx, convID, "100", "[微笑]", false)
		if !errors.Is(err, douyin.ErrDegraded) {
			t.Fatalf("expected douyin.ErrDegraded when rotations exhaust ticket fetch budget, got %v", err)
		}
		if got := calls705.Load(); got != 0 {
			t.Fatalf("expected 0 cmd=705 writes when ticket fetch never settles, got %d", got)
		}
		if got := calls610.Load(); got < 3 {
			t.Fatalf("expected bounded retry attempts >=3 before failing closed, got %d", got)
		}
	})
}
