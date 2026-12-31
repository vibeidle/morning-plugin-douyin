package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

type stubSyncClient struct {
	mu      sync.Mutex
	pages   map[string][][]douyin.RawMessage
	err     error
	sendErr error
	sendSeq uint64
	delay   time.Duration
	onFetch chan struct{}
	calls   int
}

func (s *stubSyncClient) ProfileSelf(_ context.Context) (*douyin.UserProfile, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.UserProfile{UID: "1001", SecUID: "sec_1001", Nickname: "Self"}, nil
}
func (s *stubSyncClient) GetByUser(_ context.Context, _ uint64, cursor uint64, _ int) (*douyin.GetByUserResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return &douyin.GetByUserResponse{NextCursor: cursor}, err
}
func (s *stubSyncClient) GetConversationInfoList(_ context.Context, _ []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return nil, err
}
func (s *stubSyncClient) GetByConversation(ctx context.Context, convID string, _ uint64, _ uint64, _ int) (*douyin.GetByConversationResponse, error) {
	s.mu.Lock()
	s.calls++
	idx := s.calls - 1
	err := s.err
	delay := s.delay
	onFetch := s.onFetch
	pages := s.pages[convID]
	s.mu.Unlock()

	if onFetch != nil {
		select {
		case onFetch <- struct{}{}:
		default:
		}
	}

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err != nil {
		return nil, err
	}
	if len(pages) == 0 || idx >= len(pages) {
		return &douyin.GetByConversationResponse{HasMore: false}, nil
	}
	msgs := pages[idx]
	hasMore := idx+1 < len(pages)
	var next uint64
	if len(msgs) > 0 && msgs[len(msgs)-1].CreatedAtUS > 0 {
		next = msgs[len(msgs)-1].CreatedAtUS - 1
	}
	return &douyin.GetByConversationResponse{Messages: msgs, NextCursor: next, HasMore: hasMore}, nil
}
func (s *stubSyncClient) BatchUserInfo(_ context.Context, secUIDs []string) ([]douyin.UserProfile, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var out []douyin.UserProfile
	for _, sec := range secUIDs {
		out = append(out, douyin.UserProfile{UID: "2099", SecUID: sec, Nickname: "FetchedUser"})
	}
	return out, nil
}
func (s *stubSyncClient) SendMessage(_ context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sendErr != nil {
		return nil, s.sendErr
	}
	if s.err != nil {
		return nil, s.err
	}
	s.sendSeq++
	return &douyin.SendMessageResp{
		ServerMessageID: fmt.Sprintf("stub_sent_%d", s.sendSeq),
		ClientMessageID: req.ClientMessageID,
		ServerTimeMS:    time.Now().UnixMilli(),
	}, nil
}
func (s *stubSyncClient) SpotlightRelations(_ context.Context, _ int) ([]douyin.SpotlightUser, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return nil, err
}
func (s *stubSyncClient) NoticeList(_ context.Context, _ douyin.NoticeListParams) (*douyin.NoticeListResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.NoticeListResponse{
		Items: []douyin.NoticeItem{{NoticeID: "n_stub_1", Category: "comment", Summary: "nice video"}},
	}, nil
}
func (s *stubSyncClient) NoticeCount(_ context.Context) (*douyin.NoticeCountResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.NoticeCountResponse{
		TotalUnread: 4,
		Groups:      []douyin.NoticeGroupCount{{Group: 700, Count: 4}},
	}, nil
}
func (s *stubSyncClient) WatchHistory(_ context.Context, _ int64, _ int) (*douyin.VideoListResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.VideoListResponse{
		Items: []douyin.VideoItem{{AwemeID: "hist_1", Desc: "watched", URL: "https://www.douyin.com/video/hist_1", WatchedAt: 1735000000}},
	}, nil
}
func (s *stubSyncClient) WatchLaterList(_ context.Context, _ int64, _ int) (*douyin.VideoListResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.VideoListResponse{
		Items: []douyin.VideoItem{{AwemeID: "wl_1", Desc: "later", URL: "https://www.douyin.com/video/wl_1"}},
		Total: 1,
	}, nil
}
func (s *stubSyncClient) CreatorWorks(_ context.Context, _ int64, _ int, _ int) (*douyin.CreatorWorksResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.CreatorWorksResponse{
		Items: []douyin.VideoItem{{AwemeID: "work_1", Desc: "my work", URL: "https://www.douyin.com/video/work_1"}},
	}, nil
}
func (s *stubSyncClient) CreatorOverview(_ context.Context) (*douyin.CreatorOverviewResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.CreatorOverviewResponse{
		Metrics: map[string]douyin.CreatorMetric{
			"play": {CurrentCount: 500, LastPeriodIncr: 50},
		},
	}, nil
}
func (s *stubSyncClient) EmojiList(_ context.Context) ([]douyin.EmojiItem, error) {
	return nil, nil
}
func (s *stubSyncClient) ResolveFileMeta(_ context.Context, _ int64, _, _ string) ([]string, error) {
	return nil, nil
}
func (s *stubSyncClient) BatchBuildImage(_ context.Context, _ []string) (map[string][]string, error) {
	return nil, nil
}
func (s *stubSyncClient) SendMessageRich(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
	return s.SendMessage(ctx, douyin.SendMessageReq{
		ConvID:          in.ConvID,
		ConvType:        in.ConvType,
		ShortID:         in.ShortID,
		Text:            in.ContentJSON,
		ClientMessageID: in.ClientMessageID,
		Reference:       in.Reference,
	})
}
func (s *stubSyncClient) UploadImage(_ context.Context, data []byte) (*douyin.UploadedAsset, error) {
	s.mu.Lock()
	err := s.sendErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.UploadedAsset{
		URI:      "tos-cn-o-00061/uploaded-img",
		SKey:     "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		MD5:      "d41d8cd98f00b204e9800998ecf8427e",
		DataSize: int64(len(data)),
		Width:    640,
		Height:   480,
	}, nil
}
func (s *stubSyncClient) UploadFile(_ context.Context, data []byte) (*douyin.UploadedAsset, error) {
	s.mu.Lock()
	err := s.sendErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.UploadedAsset{
		URI:      "tos-cn-o-18249/uploaded-file",
		SKey:     "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		MD5:      "d41d8cd98f00b204e9800998ecf8427e",
		DataSize: int64(len(data)),
	}, nil
}
func (s *stubSyncClient) ListStickers(_ context.Context) (*douyin.StickerListResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.StickerListResponse{
		Items: []douyin.StickerItem{{
			ID:          101,
			IDStr:       "101",
			DisplayName: "开心",
			ImageID:     101,
			PackageID:   10,
			ImageType:   "webp",
			URL:         "https://p3-sign.douyinpic.com/stickers/happy.webp",
			URI:         "tos-cn-o-sticker/happy",
			Width:       240,
			Height:      240,
			Source:      "trending",
		}},
	}, nil
}
func (s *stubSyncClient) SearchStickers(_ context.Context, keyword string) (*douyin.StickerListResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &douyin.StickerListResponse{
		Items: []douyin.StickerItem{{
			ID:          202,
			IDStr:       "202",
			DisplayName: keyword,
			ImageID:     202,
			PackageID:   20,
			ImageType:   "webp",
			URL:         "https://p3-sign.douyinpic.com/stickers/search.webp",
			URI:         "tos-cn-o-sticker/search",
			Width:       240,
			Height:      240,
			Source:      "search",
		}},
	}, nil
}
func (s *stubSyncClient) RecallMessage(_ context.Context, _ string, _ douyin.RecallMessageRequest) error {
	s.mu.Lock()
	err := s.sendErr
	s.mu.Unlock()
	return err
}
func (s *stubSyncClient) ModifyMessageProperty(_ context.Context, _ string, _ douyin.ModifyPropertyRequest) error {
	s.mu.Lock()
	err := s.sendErr
	s.mu.Unlock()
	return err
}

type stubDeltaReporter struct {
	mu       sync.Mutex
	statuses []model.SyncStatus
	calls    []model.SyncDelta
	ch       chan model.SyncDelta
}

func (r *stubDeltaReporter) ReportSyncDelta(_ context.Context, d model.SyncDelta) (model.SyncStatus, error) {
	r.mu.Lock()
	r.calls = append(r.calls, d)
	idx := len(r.calls) - 1
	var status model.SyncStatus = model.SyncConflict
	if idx < len(r.statuses) {
		status = r.statuses[idx]
	}
	r.mu.Unlock()
	if r.ch != nil {
		select {
		case r.ch <- d:
		default:
		}
	}
	return status, nil
}

func (r *stubDeltaReporter) snapshotCalls() []model.SyncDelta {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := make([]model.SyncDelta, len(r.calls))
	copy(cp, r.calls)
	return cp
}

func callToolJSON(t *testing.T, handler http.Handler, name string, args any) (int, map[string]any) {
	t.Helper()
	rawArgs, _ := json.Marshal(args)
	body, _ := json.Marshal(map[string]any{
		"callID":    id.NewTypeID("call"),
		"name":      name,
		"arguments": json.RawMessage(rawArgs),
		"stream":    false,
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rec, req)

	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestDeltaManager_N2SingleFlightBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rep := &stubDeltaReporter{
		statuses: []model.SyncStatus{
			model.SyncConflict,
			model.SyncConflict,
			model.SyncConflict,
			model.SyncAccepted,
		},
		ch: make(chan model.SyncDelta, 16),
	}
	dm := NewDeltaManager(rep, []time.Duration{15 * time.Millisecond, 25 * time.Millisecond, 40 * time.Millisecond})
	defer dm.Close()

	dm.NotifyChange(ctx, model.SyncDelta{Seq: 2})
	dm.NotifyChange(ctx, model.SyncDelta{Seq: 3})

	deadline := time.After(2 * time.Second)
	for len(rep.snapshotCalls()) < 4 {
		select {
		case <-rep.ch:
		case <-deadline:
			t.Fatalf("timed out waiting for backoff recovery, got %+v", rep.snapshotCalls())
		}
	}
	calls := rep.snapshotCalls()
	if !calls[1].FullSyncRequired || !calls[2].FullSyncRequired || !calls[3].FullSyncRequired {
		t.Fatalf("expected fullSyncRequired on retries, got %+v", calls)
	}
	if calls[3].Seq < 3 {
		t.Fatalf("expected coalesced seq >= 3 on recovery, got %d", calls[3].Seq)
	}
}

func TestChannelTools_MessageListN1_SyncPull_Resources_AndMP4Promotion(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self"})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{
			ConvID:          "group:big",
			ShortID:         500,
			ConvType:        2,
			Name:            "Big Group",
			OwnerUID:        "1001",
			ParticipantUIDs: []string{"1001", "2002"},
			MemberCount:     100,
			MembersPartial:  true,
		},
		{
			ConvID:   "0:1:1001:2002",
			ShortID:  501,
			ConvType: 1,
			PeerUID:  "2002",
			Name:     "Alice",
		},
	})
	_, _, _ = st.UpsertUsers(ctx, []store.User{{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}})

	// Seed 20 messages spanning 3 days ago .. 2 days ago (so "yesterday" has 0 messages but is inside local coverage!).
	now := time.Now().UTC().Truncate(time.Second)
	threeDaysAgo := now.Add(-72 * time.Hour)
	yesterday := now.Add(-24 * time.Hour)

	var seedMsgs []store.Message
	for i := 0; i < 20; i++ {
		ts := threeDaysAgo.Add(time.Duration(i) * time.Minute).UnixMilli()
		seedMsgs = append(seedMsgs, store.Message{
			ServerID:    fmt.Sprintf("local_%02d", i),
			ConvID:      "0:1:1001:2002",
			SenderUID:   "2002",
			CreatedAtUS: ts * 1000,
			TimestampMS: ts,
			MsgType:     "text",
			Visible:     true,
			Content:     fmt.Sprintf("local msg %d", i),
		})
	}
	f := false
	_, err = st.UpsertConversationMessages(ctx, "0:1:1001:2002", seedMsgs, store.CoverageUpdate{
		UpdateHead:          true,
		HeadCoveredServerID: "local_19",
		HeadCoveredTimeMS:   seedMsgs[19].TimestampMS,
		UpdateOldest:        true,
		OldestCoveredCursor: seedMsgs[0].CreatedAtUS - 1,
		OldestCoveredTimeMS: seedMsgs[0].TimestampMS,
		HistoryExhausted:    &f,
		ClearHeadDirty:      true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Upstream has 3 older pages; page 3 finally contains a message from sender "9999".
	sc := &stubSyncClient{pages: map[string][][]douyin.RawMessage{
		"0:1:1001:2002": {
			{{ConvID: "0:1:1001:2002", ServerID: "old_p1", SenderUID: "2002", CreatedAtUS: uint64(threeDaysAgo.Add(-1 * time.Hour).UnixMicro()), TimestampMS: threeDaysAgo.Add(-1 * time.Hour).UnixMilli(), TypeCode: 7, RawContent: `{"aweType":700,"text":"old 1"}`, Visible: true}},
			{{ConvID: "0:1:1001:2002", ServerID: "old_p2", SenderUID: "2002", CreatedAtUS: uint64(threeDaysAgo.Add(-2 * time.Hour).UnixMicro()), TimestampMS: threeDaysAgo.Add(-2 * time.Hour).UnixMilli(), TypeCode: 7, RawContent: `{"aweType":700,"text":"old 2"}`, Visible: true}},
			{{ConvID: "0:1:1001:2002", ServerID: "old_p3_target", SenderUID: "9999", CreatedAtUS: uint64(threeDaysAgo.Add(-3 * time.Hour).UnixMicro()), TimestampMS: threeDaysAgo.Add(-3 * time.Hour).UnixMilli(), TypeCode: 7, RawContent: `{"aweType":700,"text":"target from 9999"}`, Visible: true}},
		},
	}}

	authMgr := auth.NewManager(t.TempDir())
	_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "test_sess", "sid_guard": "tok%7C1800000000%7C5184000%7CMon"}, "", nil)
	eng := synceng.NewEngine(synceng.Config{Store: st, Client: sc, Auth: authMgr})
	mediaSvc := media.NewService(ctx, media.Config{MediaDir: t.TempDir(), Store: st})

	app, err := New(Config{
		MorningURL:     "http://127.0.0.1:19999",
		ChannelType:    "douyin",
		AccountID:      "default",
		DataDir:        t.TempDir(),
		Store:          st,
		Sync:           eng,
		Media:          mediaSvc,
		BackfillBudget: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := app.Service()

	// 1. N1 empty window: start=yesterday, before="END" -> legal empty page items:[], has_more_before:false, 0 upstream calls!
	code, resp := callToolJSON(t, h, "message.list", map[string]any{
		"sessionID": "0:1:1001:2002",
		"start":     yesterday.Format(time.RFC3339),
		"before":    "END",
		"limit":     20,
	})
	if code != http.StatusOK {
		t.Fatalf("empty window expected 200, got %d: %+v", code, resp)
	}
	data := resp["data"].(map[string]any)
	pag := data["pagination"].(map[string]any)
	if len(data["items"].([]any)) != 0 || pag["has_more_before"].(bool) != false {
		t.Fatalf("expected legal empty page with has_more_before=false, got %+v", data)
	}
	if sc.calls != 0 {
		t.Fatalf("empty window inside local coverage must NOT trigger cmd=301, got %d calls", sc.calls)
	}

	// 2. Filtered cross-page backfill: senderID="9999" spans 3 remote pages and returns old_p3_target!
	code, resp = callToolJSON(t, h, "message.list", map[string]any{
		"sessionID": "0:1:1001:2002",
		"senderID":  "9999",
		"before":    "END",
		"limit":     10,
	})
	if code != http.StatusOK {
		t.Fatalf("filtered backfill expected 200, got %d: %+v", code, resp)
	}
	items := resp["data"].(map[string]any)["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["id"] != "old_p3_target" {
		t.Fatalf("expected old_p3_target after 3-page backfill, got %+v", items)
	}

	// 3. sync.pull SSE stream includes membersPartial=true in payload.douyin!
	syncBody, _ := json.Marshal(map[string]any{
		"callID":    id.NewTypeID("call"),
		"name":      "sync.pull",
		"arguments": map[string]any{"refresh": false},
		"stream":    true,
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(syncBody))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("sync.pull status=%d body=%s", rec.Code, rec.Body.String())
	}
	sseText := rec.Body.String()
	for _, want := range []string{"event: sync.header", "event: sync.contact", "event: sync.group", `"membersPartial":true`, "event: sync.trailer", "event: done"} {
		if !strings.Contains(sseText, want) {
			t.Fatalf("sync.pull SSE missing %q in:\n%s", want, sseText)
		}
	}

	// 4. Resources: ui://manifest and skill://douyin/SKILL.md
	recRes := httptest.NewRecorder()
	h.ServeHTTP(recRes, httptest.NewRequest(http.MethodGet, "/resources", nil))
	if !strings.Contains(recRes.Body.String(), "ui://manifest") || !strings.Contains(recRes.Body.String(), "skill://douyin/SKILL.md") {
		t.Fatalf("resources missing ui://manifest or skill://douyin/SKILL.md: %s", recRes.Body.String())
	}

	// 5. MP4 promotion on StoreMediaAdapter.MarkAssetCached
	asset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey:   "img_actually_mp4",
		MsgServerID: "local_00",
		ConvID:      "0:1:1001:2002",
		Kind:        "image",
		Ext:         "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Update local_00 to image referencing asset.FileID
	_, err = st.UpsertConversationMessages(ctx, "0:1:1001:2002", []store.Message{{
		ServerID:  "local_00",
		ConvID:    "0:1:1001:2002",
		SenderUID: "2002",
		VersionMS: 9999999999999,
		MsgType:   "image",
		Visible:   true,
		MediaJSON: fmt.Sprintf(`[{"type":"image","url":"media://%s.jpg"}]`, asset.FileID),
	}}, store.CoverageUpdate{})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.MarkAssetCached(ctx, asset.FileID, "/tmp/fake.mp4", "video/mp4", "mp4", "deadbeef", 1234); err != nil {
		t.Fatal(err)
	}
	promotedAsset, _ := st.GetMediaAsset(ctx, asset.FileID)
	promotedMsg, _ := st.GetMessage(ctx, "0:1:1001:2002", "local_00")
	if promotedAsset.Kind != "video" || promotedMsg.MsgType != "video" || !strings.Contains(promotedMsg.MediaJSON, ".mp4") {
		t.Fatalf("expected MP4 promotion on asset & message, got asset.Kind=%q msg.Type=%q media=%s", promotedAsset.Kind, promotedMsg.MsgType, promotedMsg.MediaJSON)
	}
}

func TestToModelSession_IndexingState(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	app, err := New(Config{
		MorningURL: "http://127.0.0.1:5031",
		StateDir:   t.TempDir(),
		Store:      st,
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		conv store.Conversation
		want string
	}{
		{
			name: "unsynced new conversation is indexing",
			conv: store.Conversation{
				ConvID:    "75750001",
				ConvType:  2,
				Name:      "新群",
				HeadDirty: true,
			},
			want: "indexing",
		},
		{
			name: "group with initial head synced and lazy older history remaining is indexed",
			conv: store.Conversation{
				ConvID:            "75750002",
				ConvType:          2,
				Name:              "活跃讨论组",
				HeadDirty:         false,
				HeadCoveredTimeMS: 1780744315844,
				HistoryExhausted:  false,
				LastSweptAt:       1798328106742,
			},
			want: "indexed",
		},
		{
			name: "already indexed group with transient head_dirty does not flicker back to indexing",
			conv: store.Conversation{
				ConvID:            "75750003",
				ConvType:          2,
				Name:              "已同步群",
				HeadDirty:         true,
				HeadCoveredTimeMS: 1780744315844,
				HistoryExhausted:  false,
				LastSweptAt:       1798328106742,
			},
			want: "indexed",
		},
		{
			name: "empty exhausted conversation is indexed",
			conv: store.Conversation{
				ConvID:           "75750004",
				ConvType:         1,
				HeadDirty:        false,
				HistoryExhausted: true,
				LastSweptAt:      1798328106742,
			},
			want: "indexed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sess := app.toModelSession(ctx, tc.conv)
			if sess.IndexingState != tc.want {
				t.Fatalf("IndexingState = %q, want %q", sess.IndexingState, tc.want)
			}
		})
	}
}

func TestFormatDisplayName_NoPrefix(t *testing.T) {
	if got := FormatDisplayName("工作号", "张三"); got != "工作号" {
		t.Fatalf("FormatDisplayName(label, nick) = %q, want %q", got, "工作号")
	}
	if got := FormatDisplayName("  主号  ", "张三"); got != "主号" {
		t.Fatalf("FormatDisplayName(trimmed label, nick) = %q, want %q", got, "主号")
	}
	if got := FormatDisplayName("", "张三"); got != "张三" {
		t.Fatalf("FormatDisplayName(\"\", nick) = %q, want %q", got, "张三")
	}
	if got := FormatDisplayName("", ""); got != "抖音" {
		t.Fatalf("FormatDisplayName(\"\", \"\") = %q, want %q", got, "抖音")
	}
}
