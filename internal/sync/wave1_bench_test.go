package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

const (
	benchConvCount      = 200
	benchMsgsPerConv    = 250 // 200 * 250 = 50,000 messages
	benchRescanConvs    = 10
	benchRescanPageSize = 50
)

type benchFixture struct {
	st      *store.Store
	dbPath  string
	convs   []store.Conversation
	pages   map[string][]douyin.RawMessage // latest 50 raw msgs per conv (conv 0..9)
	rotated map[string][]douyin.RawMessage // same 50 msgs with 30% CDN signature rotated
}

func makeSyntheticRawMessage(convIdx, msgIdx int, sigVersion int) douyin.RawMessage {
	convID := fmt.Sprintf("0:1:1000:%d", 2000+convIdx)
	shortID := uint64(100000 + convIdx)
	serverID := fmt.Sprintf("%06d%06d", convIdx+1, msgIdx+1)
	tsMS := int64(1700000000000) + int64(convIdx)*1000000 + int64(msgIdx)*1000
	createdUS := uint64(tsMS) * 1000
	senderUID := fmt.Sprintf("%d", 2000+convIdx)
	senderSecUID := fmt.Sprintf("MS4wLjABAAAA_sec_%04d", convIdx)

	mod := msgIdx % 20
	var rawContent string
	switch {
	case mod < 14: // 70% text
		suffix := "普通聊天内容"
		if msgIdx%50 == 0 {
			suffix = "重要通知测试"
		}
		rawContent = fmt.Sprintf(`{"text":"第%d会话第%d条消息 %s hello world"}`, convIdx, msgIdx, suffix)
	case mod < 17: // 15% image with CDN URL + inline_pic
		rawContent = fmt.Sprintf(`{"aweType":2702,"resource_url":{"origin_url_list":["https://p3-sign.douyinpic.com/img_%d_%d.jpg?x-expires=1700009999&x-signature=sig_v%d_%d"],"skey":"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"},"cover_width":1080,"cover_height":1920,"inline_pic":"UklGRh4AAABXRUJQVlA4TBEAAAAvAAAAAAfQ//73v/+BiOh/AAA="}`, convIdx, msgIdx, sigVersion, msgIdx)
	default: // 15% share card with CDN cover signature
		rawContent = fmt.Sprintf(`{"aweType":800,"itemId":"73000%04d%04d","content_title":"分享视频标题 %d-%d","cover_url":{"url_list":["https://p3-sign.douyinpic.com/cover_%d_%d.jpeg?x-expires=1700009999&x-signature=csig_v%d_%d"]}}`, convIdx, msgIdx, convIdx, msgIdx, convIdx, msgIdx, sigVersion, msgIdx)
	}

	return douyin.RawMessage{
		ConvID:       convID,
		ConvType:     1,
		ShortID:      shortID,
		ServerID:     serverID,
		CreatedAtUS:  createdUS,
		TimestampMS:  tsMS,
		VersionMS:    tsMS,
		Status:       0,
		OrderInConv:  uint64(msgIdx + 1),
		TypeCode:     7,
		SenderUID:    senderUID,
		SenderSecUID: senderSecUID,
		RawContent:   rawContent,
		Ext: map[string]string{
			"s:client_message_id": fmt.Sprintf("cid-%d-%d", convIdx, msgIdx),
		},
		Visible: true,
	}
}

func build50kFixture(tb testing.TB) *benchFixture {
	tb.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(tb.TempDir(), "bench50k.db")
	st, err := store.Open(dbPath)
	if err != nil {
		tb.Fatalf("open bench store: %v", err)
	}
	tb.Cleanup(func() { _ = st.Close() })

	if _, err := st.BindAccount(ctx, "1000", store.AccountProfile{
		SecUID:   "MS4wLjABAAAA_self",
		Nickname: "SelfUser",
	}); err != nil {
		tb.Fatalf("bind account: %v", err)
	}

	// Mark inboxes initialized so Engine runs normal PollOnce/catchUpConversationHead.
	for _, inb := range []int{0, 2} {
		if err := st.MarkInboxInitialized(ctx, inb); err != nil {
			tb.Fatalf("mark inbox %d: %v", inb, err)
		}
	}

	// Pre-populate users so enrichMissingUsersOnly doesn't call upstream.
	users := make([]store.User, 0, benchConvCount)
	for c := 0; c < benchConvCount; c++ {
		users = append(users, store.User{
			UID:      fmt.Sprintf("%d", 2000+c),
			SecUID:   fmt.Sprintf("MS4wLjABAAAA_sec_%04d", c),
			Nickname: fmt.Sprintf("Peer %d", c),
		})
	}
	if _, _, err := st.UpsertUsers(ctx, users); err != nil {
		tb.Fatalf("upsert users: %v", err)
	}

	f := &benchFixture{
		st:      st,
		dbPath:  dbPath,
		convs:   make([]store.Conversation, 0, benchConvCount),
		pages:   make(map[string][]douyin.RawMessage, benchRescanConvs),
		rotated: make(map[string][]douyin.RawMessage, benchRescanConvs),
	}

	// Insert 200 conversations and 50,000 messages directly via Store APIs (fast bulk build).
	eng := NewEngine(Config{
		Store: st,
		Now:   func() time.Time { return time.UnixMilli(1700500000000).UTC() },
	})

	disc := make([]store.DiscoveredConversation, 0, benchConvCount)
	for c := 0; c < benchConvCount; c++ {
		disc = append(disc, store.DiscoveredConversation{
			ConvID:   fmt.Sprintf("0:1:1000:%d", 2000+c),
			ShortID:  int64(100000 + c),
			ConvType: 1,
			PeerUID:  fmt.Sprintf("%d", 2000+c),
		})
	}
	if err := st.ApplyInboxBatch(ctx, 0, 100, disc, nil, nil, nil); err != nil {
		tb.Fatalf("apply inbox batch: %v", err)
	}

	for c := 0; c < benchConvCount; c++ {
		convID := fmt.Sprintf("0:1:1000:%d", 2000+c)
		msgs := make([]store.Message, 0, benchMsgsPerConv)
		var maxTS int64
		var maxID string
		var minTS int64
		var minCreated int64
		for m := 0; m < benchMsgsPerConv; m++ {
			raw := makeSyntheticRawMessage(c, m, 1)
			sm, _, _ := eng.normalizeToStoreMessage(ctx, raw)
			msgs = append(msgs, sm)
			if sm.TimestampMS > maxTS || (sm.TimestampMS == maxTS && sm.ServerID > maxID) {
				maxTS = sm.TimestampMS
				maxID = sm.ServerID
			}
			if minTS == 0 || sm.TimestampMS < minTS {
				minTS = sm.TimestampMS
			}
			if minCreated == 0 || sm.CreatedAtUS < minCreated {
				minCreated = sm.CreatedAtUS
			}
		}
		exhausted := true
		cov := store.CoverageUpdate{
			HeadCoveredServerID: maxID,
			HeadCoveredTimeMS:   maxTS,
			UpdateHead:          true,
			OldestCoveredCursor: minCreated - 1,
			OldestCoveredTimeMS: minTS,
			UpdateOldest:        true,
			HistoryExhausted:    &exhausted,
			ClearHeadDirty:      true,
			LastSweptAt:         1700500000000,
		}
		if _, err := st.UpsertConversationMessages(ctx, convID, msgs, cov); err != nil {
			tb.Fatalf("seed conv %d: %v", c, err)
		}
		convObj, err := st.GetConversation(ctx, convID)
		if err != nil {
			tb.Fatalf("get conv %d: %v", c, err)
		}
		f.convs = append(f.convs, *convObj)

		if c < benchRescanConvs {
			page := make([]douyin.RawMessage, 0, benchRescanPageSize)
			rot := make([]douyin.RawMessage, 0, benchRescanPageSize)
			for m := benchMsgsPerConv - 1; m >= benchMsgsPerConv-benchRescanPageSize; m-- {
				page = append(page, makeSyntheticRawMessage(c, m, 1))
				rot = append(rot, makeSyntheticRawMessage(c, m, 2))
			}
			f.pages[convID] = page
			f.rotated[convID] = rot
		}
	}

	return f
}

type benchFakeClient struct {
	pages map[string][]douyin.RawMessage
}

func (c *benchFakeClient) ProfileSelf(context.Context) (*douyin.UserProfile, error) {
	return &douyin.UserProfile{UID: "1000", SecUID: "MS4wLjABAAAA_self", Nickname: "SelfUser"}, nil
}
func (c *benchFakeClient) GetByUser(context.Context, uint64, uint64, int) (*douyin.GetByUserResponse, error) {
	return &douyin.GetByUserResponse{NextCursor: 100}, nil
}
func (c *benchFakeClient) GetByConversation(_ context.Context, convID string, _ uint64, _ uint64, _ int) (*douyin.GetByConversationResponse, error) {
	return &douyin.GetByConversationResponse{
		Messages:   c.pages[convID],
		NextCursor: 1,
		HasMore:    true,
	}, nil
}
func (c *benchFakeClient) GetConversationInfoList(context.Context, []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
	return nil, nil
}
func (c *benchFakeClient) BatchUserInfo(context.Context, []string) ([]douyin.UserProfile, error) {
	return nil, nil
}
func (c *benchFakeClient) SpotlightRelations(context.Context, int) ([]douyin.SpotlightUser, error) {
	return nil, nil
}
func (c *benchFakeClient) EmojiList(context.Context) ([]douyin.EmojiItem, error) {
	return nil, nil
}
func (c *benchFakeClient) ResolveFileMeta(context.Context, int64, string, string) ([]string, error) {
	return nil, nil
}
func (c *benchFakeClient) BatchBuildImage(context.Context, []string) (map[string][]string, error) {
	return nil, nil
}
func (c *benchFakeClient) SendMessageRich(context.Context, douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
	return nil, nil
}
func (c *benchFakeClient) UploadImage(context.Context, []byte) (*douyin.UploadedAsset, error) {
	return nil, nil
}
func (c *benchFakeClient) UploadFile(context.Context, []byte) (*douyin.UploadedAsset, error) {
	return nil, nil
}
func (c *benchFakeClient) ListStickers(context.Context) (*douyin.StickerListResponse, error) {
	return nil, nil
}
func (c *benchFakeClient) SearchStickers(context.Context, string) (*douyin.StickerListResponse, error) {
	return nil, nil
}
func (c *benchFakeClient) RecallMessage(context.Context, string, douyin.RecallMessageRequest) error {
	return nil
}
func (c *benchFakeClient) ModifyMessageProperty(context.Context, string, douyin.ModifyPropertyRequest) error {
	return nil
}
func (c *benchFakeClient) SendMessage(context.Context, douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
	return nil, nil
}
func (c *benchFakeClient) NoticeList(context.Context, douyin.NoticeListParams) (*douyin.NoticeListResponse, error) {
	return nil, nil
}
func (c *benchFakeClient) NoticeCount(context.Context) (*douyin.NoticeCountResponse, error) {
	return nil, nil
}
func (c *benchFakeClient) WatchHistory(context.Context, int64, int) (*douyin.VideoListResponse, error) {
	return nil, nil
}
func (c *benchFakeClient) WatchLaterList(context.Context, int64, int) (*douyin.VideoListResponse, error) {
	return nil, nil
}
func (c *benchFakeClient) CreatorWorks(context.Context, int64, int, int) (*douyin.CreatorWorksResponse, error) {
	return nil, nil
}
func (c *benchFakeClient) CreatorOverview(context.Context) (*douyin.CreatorOverviewResponse, error) {
	return nil, nil
}

// BenchmarkWave1_50kSuite runs the full Wave 1 50k performance suite and reports exact timings.
func BenchmarkWave1_50kSuite(b *testing.B) {
	ctx := context.Background()
	f := build50kFixture(b)

	// Warm up one unchanged engine pass so in-process fingerprint cache is populated for rescan tests.
	fc := &benchFakeClient{pages: f.pages}
	eng := NewEngine(Config{
		Client: fc,
		Store:  f.st,
		Now:    func() time.Time { return time.UnixMilli(1700500000000).UTC() },
	})
	// Prime identity + fingerprint cache via one initial rescan of the 10 convs.
	for i := 0; i < benchRescanConvs; i++ {
		if _, err := eng.catchUpConversationHead(ctx, f.convs[i], false, false, false, nil); err != nil {
			b.Fatalf("prime conv %d: %v", i, err)
		}
	}

	b.Run("1.1_SingleRawJSONUpdate", func(b *testing.B) {
		convID := f.convs[0].ConvID
		msg, err := f.st.GetMessage(ctx, convID, fmt.Sprintf("%06d%06d", 1, benchMsgsPerConv))
		if err != nil {
			b.Fatalf("get msg: %v", err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			m := *msg
			m.RawJSON = fmt.Sprintf(`{"text":"%s","sig":%d}`, m.Content, i)
			if _, err := f.st.UpsertConversationMessages(ctx, convID, []store.Message{m}, store.CoverageUpdate{}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("1.2_UnchangedRescan_10x50", func(b *testing.B) {
		fc.pages = f.pages
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for c := 0; c < benchRescanConvs; c++ {
				if _, err := eng.catchUpConversationHead(ctx, f.convs[c], false, false, false, nil); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("1.1_1.2_SignatureRotatedRescan_10x50", func(b *testing.B) {
		// Alternate between two pre-built rotated signature versions so CDN signatures genuinely rotate every iteration.
		rotA := make(map[string][]douyin.RawMessage, benchRescanConvs)
		rotB := make(map[string][]douyin.RawMessage, benchRescanConvs)
		for c := 0; c < benchRescanConvs; c++ {
			convID := f.convs[c].ConvID
			a := make([]douyin.RawMessage, 0, benchRescanPageSize)
			bv := make([]douyin.RawMessage, 0, benchRescanPageSize)
			for m := benchMsgsPerConv - 1; m >= benchMsgsPerConv-benchRescanPageSize; m-- {
				a = append(a, makeSyntheticRawMessage(c, m, 100))
				bv = append(bv, makeSyntheticRawMessage(c, m, 200))
			}
			rotA[convID] = a
			rotB[convID] = bv
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i%2 == 0 {
				fc.pages = rotA
			} else {
				fc.pages = rotB
			}
			for c := 0; c < benchRescanConvs; c++ {
				if _, err := eng.catchUpConversationHead(ctx, f.convs[c], false, false, false, nil); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("1.1_1.2_ForegroundMessageListMaxWaitDuringRescan", func(b *testing.B) {
		rotA := make(map[string][]douyin.RawMessage, benchRescanConvs)
		rotB := make(map[string][]douyin.RawMessage, benchRescanConvs)
		for c := 0; c < benchRescanConvs; c++ {
			convID := f.convs[c].ConvID
			a := make([]douyin.RawMessage, 0, benchRescanPageSize)
			bv := make([]douyin.RawMessage, 0, benchRescanPageSize)
			for m := benchMsgsPerConv - 1; m >= benchMsgsPerConv-benchRescanPageSize; m-- {
				a = append(a, makeSyntheticRawMessage(c, m, 300))
				bv = append(bv, makeSyntheticRawMessage(c, m, 400))
			}
			rotA[convID] = a
			rotB[convID] = bv
		}
		convRead := f.convs[50].ConvID
		var maxWaitNS atomic.Int64
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i%2 == 0 {
				fc.pages = rotA
			} else {
				fc.pages = rotB
			}
			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					select {
					case <-stop:
						return
					default:
						t0 := time.Now()
						if _, err := f.st.ListMessages(ctx, store.MessageListQuery{
							SessionID: convRead,
							Before:    "END",
							Limit:     50,
						}); err == nil {
							d := time.Since(t0).Nanoseconds()
							for {
								cur := maxWaitNS.Load()
								if d <= cur || maxWaitNS.CompareAndSwap(cur, d) {
									break
								}
							}
						}
					}
				}
			}()
			for c := 0; c < benchRescanConvs; c++ {
				if _, err := eng.catchUpConversationHead(ctx, f.convs[c], false, false, false, nil); err != nil {
					close(stop)
					<-done
					b.Fatal(err)
				}
			}
			close(stop)
			<-done
		}
		b.ReportMetric(float64(maxWaitNS.Load())/1e6, "max_wait_ms")
	})

	b.Run("1.3_StoreStats_50k", func(b *testing.B) {
		// Prime once so steady-state hit is measured.
		if _, err := f.st.Stats(ctx); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := f.st.Stats(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("1.5_TwoCharSearchHit_50k", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			page, err := f.st.SearchMessages(ctx, store.MessageSearchQuery{
				Keyword: "重要",
				Before:  "END",
				Limit:   20,
			})
			if err != nil || len(page.Items) == 0 {
				b.Fatalf("search failed: len=%d err=%v", len(page.Items), err)
			}
		}
	})

	b.Run("1.6_FindSecUIDByUID_Miss_50k", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = f.st.FindSecUIDByUID(ctx, "999999999")
		}
	})

	b.Run("1.6_FindSecUIDByUID_Hit_50k", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sec, err := f.st.FindSecUIDByUID(ctx, "2050")
			if err != nil || sec == "" {
				b.Fatalf("find sec_uid hit failed: %q err=%v", sec, err)
			}
		}
	})

	b.Run("FreshInsert_50Msgs_50k", func(b *testing.B) {
		convID := f.convs[199].ConvID
		baseSeq := 900000
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			batch := make([]store.Message, 50)
			for j := 0; j < 50; j++ {
				idNum := baseSeq + i*50 + j
				rawJSON, _ := json.Marshal(map[string]string{"text": fmt.Sprintf("fresh msg %d", idNum)})
				batch[j] = store.Message{
					ServerID:     fmt.Sprintf("fresh_%09d", idNum),
					ConvID:       convID,
					SenderUID:    "2199",
					SenderSecUID: "MS4wLjABAAAA_sec_0199",
					CreatedAtUS:  uint64ToInt64(uint64(1800000000000+idNum) * 1000),
					TimestampMS:  int64(1800000000000 + idNum),
					VersionMS:    int64(1800000000000 + idNum),
					MsgType:      "text",
					Visible:      true,
					Content:      fmt.Sprintf("fresh msg %d", idNum),
					MediaJSON:    "[]",
					RawJSON:      string(rawJSON),
				}
			}
			if _, err := f.st.UpsertConversationMessages(ctx, convID, batch, store.CoverageUpdate{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func uint64ToInt64(v uint64) int64 { return int64(v) }
