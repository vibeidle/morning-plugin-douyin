package sync

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

// R2-M1: Session rotation during OpenAttachment (before UploadFile / UploadImage) must block
// upload with ZERO UploadFile / UploadImage / SendMessageRich calls on cross-account switch,
// and re-verify + succeed once on same-account rotation.
func TestReviewR2_M1_IdentityCheckedAfterOpenAttachmentBeforeUpload(t *testing.T) {
	t.Run("cross_account_rotation_during_OpenAttachment_blocks_upload_and_send", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_A")

		ctx := context.Background()
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

		var uploadFileCalls, uploadImgCalls, sendRichCalls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onProfileSelf: func(ctx context.Context) (*douyin.UserProfile, error) {
				if mgr.EffectiveSessionID() == "sess_B" {
					return &douyin.UserProfile{UID: "2002", SecUID: "sec_B", Nickname: "AccountB"}, nil
				}
				return &douyin.UserProfile{UID: "1001", SecUID: "sec_A", Nickname: "AccountA"}, nil
			},
			onUploadFile: func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
				uploadFileCalls.Add(1)
				return &douyin.UploadedAsset{URI: "tos-cn-o/f1", SKey: strings.Repeat("aa", 32), MD5: "abc", DataSize: int64(len(data))}, nil
			},
			onUploadImage: func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
				uploadImgCalls.Add(1)
				return &douyin.UploadedAsset{URI: "tos-cn-o/i1", SKey: strings.Repeat("aa", 32), MD5: "abc", DataSize: int64(len(data))}, nil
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

		// File send: session rotates to Account B during OpenAttachment.
		_, err = eng.SendMessageWithOptions(ctx, model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents: []model.SendContent{{
				Type:  model.MessageTypeFile,
				Media: []model.SendMedia{{URL: "media://file_1.txt", Name: "secret.txt"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				rotateJarSession(mgr, "sess_B")
				return []byte("secret-bytes"), "text/plain", nil
			},
		})
		if !errors.Is(err, auth.ErrAccountMismatch) {
			t.Fatalf("file send: expected auth.ErrAccountMismatch, got %v", err)
		}
		if uploadFileCalls.Load() != 0 || sendRichCalls.Load() != 0 {
			t.Fatalf("file send: expected 0 upload & 0 send calls, got upload=%d send=%d", uploadFileCalls.Load(), sendRichCalls.Load())
		}

		// Reset to Account A and verify Image path too!
		rotateJarSession(mgr, "sess_A")
		eng.NotifyCredentialsChanged()
		if _, err := eng.ensureIdentity(ctx, true); err != nil {
			t.Fatal(err)
		}
		_, err = eng.SendMessageWithOptions(ctx, model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents: []model.SendContent{{
				Type:  model.MessageTypeImage,
				Media: []model.SendMedia{{URL: "media://file_2.jpg"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				rotateJarSession(mgr, "sess_B")
				return []byte("img-bytes"), "image/jpeg", nil
			},
		})
		if !errors.Is(err, auth.ErrAccountMismatch) {
			t.Fatalf("image send: expected auth.ErrAccountMismatch, got %v", err)
		}
		if uploadImgCalls.Load() != 0 || sendRichCalls.Load() != 0 {
			t.Fatalf("image send: expected 0 upload & 0 send calls, got upload=%d send=%d", uploadImgCalls.Load(), sendRichCalls.Load())
		}
	})

	t.Run("same_account_rotation_during_OpenAttachment_reverify_and_succeeds", func(t *testing.T) {
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		mgr := setupReviewR1Auth(t, "sess_A1")

		ctx := context.Background()
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: "0:1:1001:2002", ShortID: 11, ConvType: 1}}, nil, nil, nil)

		var profileCalls, uploadCalls, sendCalls atomic.Int32
		mc := &r1MockClient{
			fakeClient: newFakeClient(),
			onProfileSelf: func(ctx context.Context) (*douyin.UserProfile, error) {
				profileCalls.Add(1)
				return &douyin.UserProfile{UID: "1001", SecUID: "sec_A", Nickname: "AccountA"}, nil
			},
			onUploadFile: func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
				uploadCalls.Add(1)
				if profileCalls.Load() < 2 {
					t.Errorf("UploadFile called before re-verifying rotated session!")
				}
				return &douyin.UploadedAsset{URI: "tos-cn-o/f1", SKey: strings.Repeat("aa", 32), MD5: "abc", DataSize: int64(len(data))}, nil
			},
			onSendRich: func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
				sendCalls.Add(1)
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
				Media: []model.SendMedia{{URL: "media://file_1.txt", Name: "ok.txt"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				rotateJarSession(mgr, "sess_A2")
				return []byte("ok-bytes"), "text/plain", nil
			},
		})
		if err != nil {
			t.Fatalf("same-account rotation should succeed, got %v", err)
		}
		if len(msgs) != 1 || uploadCalls.Load() != 1 || sendCalls.Load() != 1 {
			t.Fatalf("expected 1 upload + 1 send, got msgs=%d upload=%d send=%d", len(msgs), uploadCalls.Load(), sendCalls.Load())
		}
	})
}

// R2-M4: If reply target is recalled during OpenAttachment/upload, the block MUST be rejected
// with store.ErrInvalidArgument (zero cmd=100 write for that block, preserving earlier confirmed blocks).
func TestReviewR2_M4_TargetRecalledDuringOpenAttachmentRejectsBlock(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	const convID = "0:1:1001:2002"
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
	_, err = st.UpsertConversationMessages(ctx, convID, []store.Message{{
		ServerID:    "100",
		ConvID:      convID,
		SenderUID:   "2002",
		TimestampMS: 1700000001000,
		VersionMS:   1700000001000,
		MsgType:     model.MessageTypeText,
		AweType:     700,
		Visible:     true,
		Content:     "SECRET_ORIGINAL_BEFORE_RECALL",
		RawJSON:     `{"aweType":700,"text":"SECRET_ORIGINAL_BEFORE_RECALL"}`,
	}}, store.CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}

	var sendTextCalls, sendRichCalls atomic.Int32
	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onSendText: func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			sendTextCalls.Add(1)
			return &douyin.SendMessageResp{ServerMessageID: "501", ServerTimeMS: 1700000002000}, nil
		},
		onUploadFile: func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
			return &douyin.UploadedAsset{URI: "tos-cn-o/f1", SKey: strings.Repeat("aa", 32), MD5: "abc", DataSize: int64(len(data))}, nil
		},
		onSendRich: func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
			sendRichCalls.Add(1)
			return &douyin.SendMessageResp{ServerMessageID: "502", ServerTimeMS: 1700000003000}, nil
		},
	}

	eng := NewEngine(Config{Store: st, Client: mc})

	// Block 1 (text) succeeds; during Block 2 (file replying to 100) OpenAttachment, target 100 becomes recalled!
	sent, err := eng.SendMessageWithOptions(ctx, model.SendRequest{
		SessionID: convID,
		Contents: []model.SendContent{
			{Type: model.MessageTypeText, Content: "block 1 ok"},
			{
				Type:             model.MessageTypeFile,
				ReplyToMessageID: "100",
				Media:            []model.SendMedia{{URL: "media://file_1.txt", Name: "f.txt"}},
			},
		},
	}, SendOptions{
		OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
			// Target 100 is recalled and synced via cmd=301 while attachment is being read!
			_, _ = st.UpsertConversationMessages(ctx, convID, []store.Message{{
				ServerID:    "100",
				ConvID:      convID,
				SenderUID:   "2002",
				TimestampMS: 1700000001000,
				VersionMS:   1700000002500,
				MsgType:     model.MessageTypeRecall,
				AweType:     700,
				Visible:     true,
				Content:     "撤回了一条消息",
				IsRecalled:  true,
				RawJSON:     `{"aweType":700,"text":"SECRET_ORIGINAL_BEFORE_RECALL"}`,
			}}, store.CoverageUpdate{})
			return []byte("attachment"), "text/plain", nil
		},
	})
	if !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("expected store.ErrInvalidArgument when target recalled during OpenAttachment, got %v", err)
	}
	if sendRichCalls.Load() != 0 {
		t.Fatalf("cmd=100 SendMessageRich must have 0 calls when target recalled mid-flight, got %d", sendRichCalls.Load())
	}
	if len(sent) != 1 || sent[0].ServerID != "501" {
		t.Fatalf("must preserve earlier confirmed block 1 (id=501), got %+v", sent)
	}
}

// R2-M8 (real RefreshMessageMedia side-effect check): RefreshMessageMedia must NOT overwrite
// media_assets.origin_url in SQLite before media.Service confirms download succeeds, so a 503
// refreshed URL + transient resign ErrDegraded recovers cleanly on the next GET /files!
func TestReviewR2_M8_RefreshMessageMediaDoesNotMutateOriginURLBeforeDownload(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	const convID = "0:1:1001:2002"
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)

	webpPlain := []byte("RIFF\x10\x00\x00\x00WEBPVP8 \x04\x00\x00\x00\x00\x00\x00\x00")
	cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/old-403.jpg":
			w.WriteHeader(http.StatusForbidden)
		case "/refreshed-503.jpg":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/resigned-ok.jpg":
			_, _ = w.Write(webpPlain)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdn.Close()
	cdnAddr := strings.TrimPrefix(cdn.URL, "https://")

	var resignCalls atomic.Int32
	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onGetByConv: func(ctx context.Context, cid string, shortID, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
			return &douyin.GetByConversationResponse{
				Messages: []douyin.RawMessage{{
					ServerID: "300", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 27,
					CreatedAtUS: 1700000001000000, TimestampMS: 1700000001000, VersionMS: 1700000002000,
					RawContent: `{"aweType":2702,"resource_url":{"oid":"tos-cn-o/r2m8-real","url_list":["https://p3-sign.douyinpic.com/refreshed-503.jpg"]}}`,
					Visible:    true,
				}},
			}, nil
		},
		onBatchBuildImg: func(ctx context.Context, uris []string) (map[string][]string, error) {
			if resignCalls.Add(1) == 1 {
				return nil, douyin.ErrDegraded
			}
			return map[string][]string{"tos-cn-o/r2m8-real": {"https://p3-sign.douyinpic.com/resigned-ok.jpg"}}, nil
		},
	}

	eng := NewEngine(Config{Store: st, Client: mc})

	// Seed initial message & asset pointing at old-403.jpg.
	initMsg, initAssets, _ := eng.normalizeToStoreMessage(ctx, douyin.RawMessage{
		ServerID: "300", ConvID: convID, ConvType: 1, ShortID: 11, TypeCode: 27,
		CreatedAtUS: 1700000001000000, TimestampMS: 1700000001000, VersionMS: 1700000001000,
		RawContent: `{"aweType":2702,"resource_url":{"oid":"tos-cn-o/r2m8-real","url_list":["https://p3-sign.douyinpic.com/old-403.jpg"]}}`,
		Visible:    true,
	})
	if len(initAssets) != 1 {
		t.Fatalf("expected 1 image asset, got %d", len(initAssets))
	}
	if _, err := st.UpsertConversationMessages(ctx, convID, []store.Message{initMsg}, store.CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	mediaSvc := media.NewService(ctx, media.Config{
		MediaDir: dir,
		Store:    st,
		Refresher: func(rCtx context.Context, asset *media.AssetRecord) (string, string, error) {
			return eng.RefreshMessageMedia(rCtx, asset.ConvID, asset.MsgServerID, asset.SourceKey)
		},
		ImageResigner: func(rCtx context.Context, tosKey string) (string, error) {
			return eng.ResignImageURL(rCtx, tosKey)
		},
		TestResolveIP: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
		},
		TestDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", cdnAddr)
		},
		TestTLSConfig: &tls.Config{InsecureSkipVerify: true},
	})

	// 1st GET: old-403 -> RefreshMessageMedia returns refreshed-503 -> 503 -> ResignImageURL #1 ErrDegraded -> 502!
	rec1 := httptest.NewRecorder()
	mediaSvc.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/files/"+initAssets[0].FileID+".jpg", nil))
	if rec1.Code != http.StatusBadGateway {
		t.Fatalf("1st GET expected 502, got %d", rec1.Code)
	}
	// DB must NOT have been prematurely overwritten with refreshed-503.jpg!
	after1, _ := st.GetMediaAsset(ctx, initAssets[0].FileID)
	if strings.Contains(after1.OriginURL, "refreshed-503.jpg") {
		t.Fatalf("RefreshMessageMedia prematurely mutated media_assets.origin_url to failing %q", after1.OriginURL)
	}

	// 2nd GET: retries recovery -> ResignImageURL #2 succeeds -> 200!
	rec2 := httptest.NewRecorder()
	mediaSvc.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/files/"+initAssets[0].FileID+".jpg", nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("2nd GET expected 200 after resign recovers, got %d (%s)", rec2.Code, rec2.Body.String())
	}
	if resignCalls.Load() < 2 {
		t.Fatalf("expected 2nd GET to invoke ResignImageURL again, got %d calls", resignCalls.Load())
	}
}

// R2-P1: In-flight cmd=610 returning old ticket across NotifyCredentialsChanged must NOT
// populate the new epoch's ticket cache or be sent in cmd=705!
func TestReviewR2_P1_InFlight610TicketDiscardedAcrossNotifyCredentialsChanged(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := setupReviewR1Auth(t, "sess_v1")

	ctx := context.Background()
	const convID = "0:1:1001:2002"
	_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)

	first610Entered := make(chan struct{})
	releaseFirst610 := make(chan struct{})
	var (
		mu          sync.Mutex
		calls610    int
		usedTickets []string
	)
	mc := &r1MockClient{
		fakeClient: newFakeClient(),
		onGetConvInfo: func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
			mu.Lock()
			calls610++
			n := calls610
			mu.Unlock()
			if n == 1 {
				close(first610Entered)
				<-releaseFirst610
				return []douyin.ConversationInfo{{ConvID: convID, Ticket: "ticket_OLD"}}, nil
			}
			return []douyin.ConversationInfo{{ConvID: convID, Ticket: "ticket_NEW"}}, nil
		},
		onModifyProp: func(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error {
			mu.Lock()
			usedTickets = append(usedTickets, req.Ticket)
			mu.Unlock()
			return nil
		},
	}

	eng := NewEngine(Config{Store: st, Client: mc, Auth: mgr})
	if _, err := eng.ensureIdentity(ctx, true); err != nil {
		t.Fatal(err)
	}

	reactErrCh := make(chan error, 1)
	go func() {
		_, err := eng.ReactMessage(ctx, convID, "100", "[微笑]", false)
		reactErrCh <- err
	}()

	<-first610Entered
	// Rotate same-account credentials and NotifyCredentialsChanged while 1st cmd=610 is in flight!
	if _, err := mgr.SavePrepared(ctx, map[string]string{"sessionid": "sess_v2", "uid_tt": "1001"}, "", nil); err != nil {
		t.Fatal(err)
	}
	eng.NotifyCredentialsChanged()
	close(releaseFirst610)

	if err := <-reactErrCh; err != nil {
		t.Fatalf("ReactMessage failed: %v", err)
	}
	// Follow-up remove reaction must also use ticket_NEW (never ticket_OLD).
	if _, err := eng.ReactMessage(ctx, convID, "100", "[微笑]", true); err != nil {
		t.Fatalf("second ReactMessage failed: %v", err)
	}

	mu.Lock()
	gotCalls := calls610
	gotTickets := append([]string(nil), usedTickets...)
	mu.Unlock()
	if gotCalls < 2 {
		t.Fatalf("expected stale in-flight cmd=610 to be discarded and re-fetched, calls610=%d", gotCalls)
	}
	for i, tk := range gotTickets {
		if tk != "ticket_NEW" {
			t.Fatalf("cmd=705 call %d used stale ticket %q, want ticket_NEW (all=%v)", i, tk, gotTickets)
		}
	}

	// Also verify batch fetchAndStoreMetaAndUsers discards stale cmd=610 tickets across NotifyCredentialsChanged.
	batchEntered := make(chan struct{})
	releaseBatch := make(chan struct{})
	mc.onGetConvInfo = func(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
		close(batchEntered)
		<-releaseBatch
		return []douyin.ConversationInfo{{ConvID: convID, ShortID: 11, ConvType: 1, Ticket: "ticket_BATCH_OLD"}}, nil
	}
	batchDone := make(chan error, 1)
	go func() {
		batchDone <- eng.fetchAndStoreMetaAndUsers(ctx, []douyin.ConversationInfoReq{{ConvID: convID, ShortID: 11, ConvType: 1}}, map[string]struct{}{})
	}()
	<-batchEntered
	eng.NotifyCredentialsChanged()
	close(releaseBatch)
	if err := <-batchDone; err != nil {
		t.Fatalf("fetchAndStoreMetaAndUsers failed: %v", err)
	}
	if got := eng.getConvTicket(convID); got != "" {
		t.Fatalf("stale batch cmd=610 must NOT repopulate ticket cache after NotifyCredentialsChanged, got %q", got)
	}
}
