package douyin

import (
	"context"
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
)

func decodeStdPayload(t *testing.T, raw jsontext.Value) *content.Payload {
	t.Helper()
	p := content.DecodePayload(raw)
	if p == nil {
		t.Fatalf("DecodePayload returned nil for %s", string(raw))
	}
	return p
}

func TestV3Normalize_RichLinks_VideoLiveProductMusicPost(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	t.Run("video_share_rich_fields", func(t *testing.T) {
		raw := RawMessage{
			ServerID:  "76010001",
			ConvID:    "0:1:1001:2002",
			TypeCode:  7,
			SenderUID: "2002",
			RawContent: `{
				"aweType": 11060,
				"itemId": "7355555555",
				"content_title": "海边日落延时摄影",
				"desc": "4K实拍",
				"duration": 15200,
				"width": 720,
				"height": 1280,
				"author": {
					"nickname": "摄影师小陈",
					"unique_id": "chen_photo",
					"avatar_thumb": {"url_list": ["https://p3-pc.douyinpic.com/author_av.jpg"]}
				},
				"cover_url": {"url_list": ["https://p3-pc.douyinpic.com/cover.jpg"]},
				"statistics": {
					"play_count": 120000,
					"digg_count": 8500,
					"comment_count": 320,
					"share_count": 190
				}
			}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeLink {
			t.Fatalf("type=%s want link", nm.Type)
		}
		p := decodeStdPayload(t, nm.Payload)
		if p.Link == nil {
			t.Fatalf("expected payload.link")
		}
		if p.Link.Kind != "video" {
			t.Fatalf("kind=%q want video", p.Link.Kind)
		}
		if p.Link.URL != "https://www.douyin.com/video/7355555555" {
			t.Fatalf("url=%q", p.Link.URL)
		}
		if p.Link.Author == nil || p.Link.Author.Name != "摄影师小陈" || p.Link.Author.Handle != "chen_photo" || !strings.HasPrefix(p.Link.Author.Avatar, "media://file_") {
			t.Fatalf("unexpected link author: %+v", p.Link.Author)
		}
		if p.Link.DurationMs != 15200 {
			t.Fatalf("durationMs=%d want 15200", p.Link.DurationMs)
		}
		if p.Link.AspectRatio != 0.5625 {
			t.Fatalf("aspectRatio=%v want 0.5625 (portrait)", p.Link.AspectRatio)
		}
		if p.Link.Metrics == nil || p.Link.Metrics.Views == nil || *p.Link.Metrics.Views != 120000 ||
			p.Link.Metrics.Likes == nil || *p.Link.Metrics.Likes != 8500 ||
			p.Link.Metrics.Comments == nil || *p.Link.Metrics.Comments != 320 ||
			p.Link.Metrics.Shares == nil || *p.Link.Metrics.Shares != 190 {
			t.Fatalf("unexpected link metrics: %+v", p.Link.Metrics)
		}
	})

	t.Run("live_share_status_and_viewers", func(t *testing.T) {
		raw := RawMessage{
			ServerID: "76010002",
			ConvID:   "0:1:1001:2002",
			TypeCode: 7,
			RawContent: `{
				"aweType": 2104,
				"room_id": "99887766",
				"title": "晚间直播聊技术",
				"live_status": 1,
				"room_owner": {"nickname": "主播A", "unique_id": "anchor_a"},
				"user_count": 4321
			}`,
		}
		nm := NormalizeMessage(raw, alloc)
		p := decodeStdPayload(t, nm.Payload)
		if p.Link == nil || p.Link.Kind != "live" || p.Link.Status != "live" || p.Link.URL != "https://live.douyin.com/99887766" {
			t.Fatalf("unexpected live link: %+v", p.Link)
		}
		if p.Link.Metrics == nil || p.Link.Metrics.Viewers == nil || *p.Link.Metrics.Viewers != 4321 {
			t.Fatalf("unexpected live viewers: %+v", p.Link.Metrics)
		}

		// Ended live room
		rawEnded := raw
		rawEnded.RawContent = `{"aweType":2104,"room_id":"99887766","title":"已结束直播","room_status":4}`
		pEnded := decodeStdPayload(t, NormalizeMessage(rawEnded, alloc).Payload)
		if pEnded.Link == nil || pEnded.Link.Status != "ended" {
			t.Fatalf("expected status=ended, got %+v", pEnded.Link)
		}

		// Codex R1 M2: JSON object or array in live_status / room_status / status MUST NOT panic!
		for _, tc := range []struct {
			name string
			raw  string
		}{
			{"live_status_object", `{"aweType":2104,"room_id":"99887766","title":"demo","live_status":{}}`},
			{"live_status_array", `{"aweType":2104,"room_id":"99887766","title":"demo","live_status":[]}`},
			{"room_status_obj_status_arr", `{"aweType":2104,"room_id":"99887766","title":"demo","room_status":{"state":1},"status":[1,2]}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := raw
				r.RawContent = tc.raw
				nmM2 := NormalizeMessage(r, alloc)
				if nmM2.Type != model.MessageTypeLink {
					t.Fatalf("type=%s want link", nmM2.Type)
				}
				pM2 := decodeStdPayload(t, nmM2.Payload)
				if pM2.Link == nil || pM2.Link.Kind != "live" || pM2.Link.URL != "https://live.douyin.com/99887766" || pM2.Link.Title != "demo" || pM2.Link.Status != "" {
					t.Fatalf("unexpected live link for %s: %+v", tc.name, pM2.Link)
				}
			})
		}
	})

	t.Run("product_share_price_and_sold", func(t *testing.T) {
		raw := RawMessage{
			ServerID: "76010003",
			ConvID:   "0:1:1001:2002",
			TypeCode: 7,
			RawContent: `{
				"aweType": 10401,
				"product_id": "3456789",
				"title": "人体工学椅",
				"price_fen": 129900,
				"shop_name": "官方旗舰店",
				"sold_count": 560
			}`,
		}
		nm := NormalizeMessage(raw, alloc)
		p := decodeStdPayload(t, nm.Payload)
		if p.Link == nil || p.Link.Kind != "product" || p.Link.Price != "¥1299.00" || p.Link.URL != "https://www.douyin.com/product/3456789" {
			t.Fatalf("unexpected product link: %+v", p.Link)
		}
		if p.Link.Metrics == nil || p.Link.Metrics.Sold == nil || *p.Link.Metrics.Sold != 560 {
			t.Fatalf("unexpected sold metrics: %+v", p.Link.Metrics)
		}
	})

	t.Run("music_share_duration", func(t *testing.T) {
		raw := RawMessage{
			ServerID: "76010004",
			ConvID:   "0:1:1001:2002",
			TypeCode: 7,
			RawContent: `{
				"aweType": 801,
				"music_id": "555111",
				"music_info": {"title": "晴天", "author": "周杰伦", "duration": 269}
			}`,
		}
		nm := NormalizeMessage(raw, alloc)
		p := decodeStdPayload(t, nm.Payload)
		if p.Link == nil || p.Link.Kind != "music" || p.Link.DurationMs != 269000 || p.Link.URL != "https://www.douyin.com/music/555111" {
			t.Fatalf("unexpected music link: %+v", p.Link)
		}
		if p.Link.Author == nil || p.Link.Author.Name != "周杰伦" {
			t.Fatalf("unexpected music author: %+v", p.Link.Author)
		}
	})
}

func TestV3Normalize_RedPacketPayment_Contact_Forward_Recall_AndSystemEvents(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	t.Run("red_packet_payment_card", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "76020001",
			ConvID:     "0:2:999",
			TypeCode:   7,
			RawContent: `{"aweType":0,"redpacket_type":1,"redpacket_no":"RP123","title":"恭喜发财","amount_fen":810}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if !strings.Contains(nm.Content, "[红包]") || !strings.Contains(nm.Content, "¥8.10") {
			t.Fatalf("unexpected redpacket fallback content: %q", nm.Content)
		}
		p := decodeStdPayload(t, nm.Payload)
		if p.Payment == nil || p.Payment.Kind != "red_packet" || p.Payment.Amount != "8.10" || p.Payment.Currency != "CNY" || p.Payment.Note != "恭喜发财" {
			t.Fatalf("unexpected payment payload: %+v", p.Payment)
		}
	})

	t.Run("contact_card_handle_desc_kind", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "76020002",
			ConvID:     "0:1:1001:2002",
			TypeCode:   7,
			RawContent: `{"uid":"3003","sec_uid":"MS4wLjAB_3003","name":"设计师小王","unique_id":"wang_design","signature":"专注交互设计"}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeContact {
			t.Fatalf("type=%s want contact", nm.Type)
		}
		p := decodeStdPayload(t, nm.Payload)
		if p.Contact == nil || p.Contact.Handle != "wang_design" || p.Contact.Description != "专注交互设计" || p.Contact.Kind != "user" {
			t.Fatalf("unexpected contact payload: %+v", p.Contact)
		}
	})

	t.Run("forward_count_and_submessages", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "76020003",
			ConvID:     "0:1:1001:2002",
			TypeCode:   7,
			RawContent: `{"aweType":13600,"title":"项目讨论记录","msg_ids":["1","2","3"],"list_content":["Alice: 第一条","Bob: 第二条"]}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeForward || len(nm.Submessages) != 2 {
			t.Fatalf("unexpected forward msg: type=%s subs=%d", nm.Type, len(nm.Submessages))
		}
		p := decodeStdPayload(t, nm.Payload)
		if p.Forward == nil || p.Forward.Title != "项目讨论记录" || p.Forward.Count == nil || *p.Forward.Count != 3 {
			t.Fatalf("unexpected forward payload: %+v", p.Forward)
		}
	})

	t.Run("recall_meta_recalled", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "76020004",
			ConvID:     "0:1:1001:2002",
			TypeCode:   7,
			IsRecalled: true,
			Ext:        map[string]string{"s:recall_uid": "2002"},
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeRecall {
			t.Fatalf("type=%s want recall", nm.Type)
		}
		p := decodeStdPayload(t, nm.Payload)
		if p.Meta == nil || !p.Meta.Recalled {
			t.Fatalf("expected payload.meta.recalled=true, got %+v", p.Meta)
		}
	})

	t.Run("structured_system_events", func(t *testing.T) {
		// 1. Member invited
		nmJoin := NormalizeMessage(RawMessage{
			ServerID:   "sys1",
			ConvID:     "0:2:999",
			TypeCode:   1001,
			RawContent: `{"tips":"{{0}}邀请{{1}}加入了群聊","template":[{"key":"0","name":"Alice","uid":"101"},{"key":"1","name":"Bob","uid":"102"}]}`,
		}, alloc)
		pJoin := decodeStdPayload(t, nmJoin.Payload)
		if pJoin.Event == nil || pJoin.Event.Kind != "member_joined" || pJoin.Event.Actor == nil || pJoin.Event.Actor.Name != "Alice" || len(pJoin.Event.Targets) != 1 || pJoin.Event.Targets[0].Name != "Bob" {
			t.Fatalf("unexpected member_joined event: %+v content=%q", pJoin.Event, nmJoin.Content)
		}

		// 2. Member left
		nmLeft := NormalizeMessage(RawMessage{
			ServerID:   "sys2",
			ConvID:     "0:2:999",
			TypeCode:   1001,
			RawContent: `{"tips":"Charlie退出了群聊"}`,
		}, alloc)
		pLeft := decodeStdPayload(t, nmLeft.Payload)
		if pLeft.Event == nil || pLeft.Event.Kind != "member_left" || pLeft.Event.Actor == nil || pLeft.Event.Actor.Name != "Charlie" {
			t.Fatalf("unexpected member_left event: %+v", pLeft.Event)
		}

		// 3. Member removed
		nmRem := NormalizeMessage(RawMessage{
			ServerID:   "sys3",
			ConvID:     "0:2:999",
			TypeCode:   1001,
			RawContent: `{"tips":"Alice将Bob移出了群聊"}`,
		}, alloc)
		pRem := decodeStdPayload(t, nmRem.Payload)
		if pRem.Event == nil || pRem.Event.Kind != "member_removed" || pRem.Event.Actor == nil || pRem.Event.Actor.Name != "Alice" || len(pRem.Event.Targets) != 1 || pRem.Event.Targets[0].Name != "Bob" {
			t.Fatalf("unexpected member_removed event: %+v", pRem.Event)
		}

		// 4. Title changed
		nmTitle := NormalizeMessage(RawMessage{
			ServerID:   "sys4",
			ConvID:     "0:2:999",
			TypeCode:   1001,
			RawContent: `{"tips":"Alice将群名称修改为“前端交流群”"}`,
		}, alloc)
		pTitle := decodeStdPayload(t, nmTitle.Payload)
		if pTitle.Event == nil || pTitle.Event.Kind != "title_changed" || pTitle.Event.Actor == nil || pTitle.Event.Actor.Name != "Alice" || pTitle.Event.Title != "前端交流群" {
			t.Fatalf("unexpected title_changed event: %+v", pTitle.Event)
		}

		// 5. Unrecognized system notice keeps Content fallback and omits Event
		nmOther := NormalizeMessage(RawMessage{
			ServerID:   "sys5",
			ConvID:     "0:1:1001:2002",
			TypeCode:   1001,
			RawContent: `{"tips":"你们已成为好友，现在可以开始聊天了"}`,
		}, alloc)
		if nmOther.Content != "你们已成为好友，现在可以开始聊天了" {
			t.Fatalf("unexpected fallback content: %q", nmOther.Content)
		}
		if pOther := content.DecodePayload(nmOther.Payload); pOther != nil && pOther.Event != nil {
			t.Fatalf("expected nil Event for generic notice, got %+v", pOther.Event)
		}
	})
}

func TestClient_EmojiList_Synthetic(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/aweme/v1/web/emoji/list" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"status_code": 0,
			"emoji_list": [
				{
					"display_name": "[捂脸]",
					"emoji_url": {
						"uri": "emoji/wulian.png",
						"url_list": ["https://p3-pc-sign.douyinpic.com/emoji/wulian.png"]
					}
				},
				{
					"display_name": "[赞]",
					"emoji_url": {
						"uri": "",
						"url_list": ["https://p3-pc-sign.douyinpic.com/emoji/zan.png?sig=abc"]
					}
				},
				{
					"display_name": "[捂脸]",
					"emoji_url": {
						"uri": "emoji/wulian_dup.png",
						"url_list": ["https://p3-pc-sign.douyinpic.com/emoji/wulian_dup.png"]
					}
				}
			]
		}`))
	}))
	defer srv.Close()

	c := NewClient(Config{BaseURL: srv.URL, DisableThrottle: true})
	items, err := c.EmojiList(context.Background())
	if err != nil {
		t.Fatalf("EmojiList: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 deduplicated emoji items, got %d: %+v", len(items), items)
	}
	if items[0].DisplayName != "[捂脸]" || items[0].URI != "emoji/wulian.png" || items[0].URL != "https://p3-pc-sign.douyinpic.com/emoji/wulian.png" {
		t.Fatalf("unexpected items[0]: %+v", items[0])
	}
	if items[1].DisplayName != "[赞]" || items[1].URI == "" || items[1].URL != "https://p3-pc-sign.douyinpic.com/emoji/zan.png?sig=abc" {
		t.Fatalf("unexpected items[1]: %+v", items[1])
	}
}

// TestCodexR1_M1_EmojiList_NoCookieSentAndNoJarMutation verifies that public EmojiList
// never attaches account cookies and never mutates the shared CookieJar via Set-Cookie.
func TestCodexR1_M1_EmojiList_NoCookieSentAndNoJarMutation(t *testing.T) {
	var seenCookie string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenCookie = r.Header.Get("Cookie")
		http.SetCookie(w, &http.Cookie{Name: "sessionid", Value: "session_B", Path: "/"})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status_code":0,"emoji_list":[{"display_name":"[捂脸]","emoji_url":{"uri":"emoji/wl.png","url_list":["https://p3-pc-sign.douyinpic.com/emoji/wl.png"]}}]}`))
	}))
	defer srv.Close()

	// Attach a spy jar to httpClient AND set CookieHeader/CookieProvider -> EmojiList MUST NOT read or write either!
	jarMutated := false
	spyJar := &testCookieJar{
		onSet: func() { jarMutated = true },
		cookies: []*http.Cookie{
			{Name: "sessionid", Value: "session_A"},
		},
	}
	c := NewClient(Config{
		BaseURL:        srv.URL,
		CookieHeader:   "sessionid=session_A",
		CookieProvider: func() string { return "sessionid=session_A" },
		HTTPClient:     &http.Client{Jar: spyJar},
	})
	items, err := c.EmojiList(context.Background())
	if err != nil {
		t.Fatalf("EmojiList: %v", err)
	}
	if len(items) != 1 || items[0].DisplayName != "[捂脸]" {
		t.Fatalf("unexpected items: %+v", items)
	}
	if seenCookie != "" {
		t.Fatalf("M1: EmojiList MUST NOT send Cookie header, got %q", seenCookie)
	}
	if jarMutated {
		t.Fatalf("M1: EmojiList MUST NOT write Set-Cookie into account CookieJar")
	}
}

type testCookieJar struct {
	onSet   func()
	cookies []*http.Cookie
}

func (j *testCookieJar) SetCookies(_ *url.URL, cookies []*http.Cookie) {
	if len(cookies) > 0 && j.onSet != nil {
		j.onSet()
	}
}

func (j *testCookieJar) Cookies(_ *url.URL) []*http.Cookie {
	return j.cookies
}

// TestOpusV3_M1_SystemEventStrictMatching_AndRender verifies all 5 Opus final-gate M1 cases
// via content.RenderWithLanguage so misleading structured events never overwrite correct content.
func TestOpusV3_M1_SystemEventStrictMatching_AndRender(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }
	selfUID := "10000000001"

	renderMsg := func(nm NormalizedMessage) string {
		m := model.Message{
			ID:      nm.ServerID,
			Type:    nm.Type,
			Content: nm.Content,
			Payload: nm.Payload,
		}
		return content.RenderWithLanguage(m, content.DecodePayload(nm.Payload), content.English)
	}

	t.Run("100140_qr_join_others_never_says_sharer_joined", func(t *testing.T) {
		raw := RawMessage{
			ServerID: "sys_100140_1",
			RawContent: `{
				"aweType": 100140,
				"active_users": [{"uid": 101, "nickname": "张三"}],
				"passive_users": [{"uid": 102, "nickname": "李四"}, {"uid": 103, "nickname": "王五"}],
				"locale_resources": [{"lang": "zh-Hans", "text": "{1}通过{0}分享的二维码加入群聊"}]
			}`,
			Ext: map[string]string{"s:visible": selfUID},
		}
		nm := NormalizeMessageWithSelf(raw, selfUID, alloc)
		if p := content.DecodePayload(nm.Payload); p != nil && p.Event != nil {
			t.Fatalf("expected Event == nil for QR join, got %+v", p.Event)
		}
		got := renderMsg(nm)
		if got != "李四、王五通过张三分享的二维码加入群聊" {
			t.Fatalf("rendered=%q want exact content fallback", got)
		}
	})

	t.Run("100140_qr_join_self_never_says_self_joined", func(t *testing.T) {
		raw := RawMessage{
			ServerID: "sys_100140_2",
			RawContent: `{
				"aweType": 100140,
				"active_users": [{"uid": 10000000001, "nickname": "自己"}],
				"passive_users": [{"uid": 102, "nickname": "李四"}],
				"locale_resources": [{"lang": "zh-Hans", "text": "{1}通过你分享的二维码加入群聊"}]
			}`,
			Ext: map[string]string{"s:visible": selfUID},
		}
		nm := NormalizeMessageWithSelf(raw, selfUID, alloc)
		if p := content.DecodePayload(nm.Payload); p != nil && p.Event != nil {
			t.Fatalf("expected Event == nil for self QR join, got %+v", p.Event)
		}
		got := renderMsg(nm)
		if got != "李四通过你分享的二维码加入群聊" {
			t.Fatalf("rendered=%q want exact content fallback", got)
		}
	})

	t.Run("self_invites_bob_never_bob_invited_bob", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "sys_invite_self",
			TypeCode:   1001,
			RawContent: `{"tips":"你邀请{{a}}加入群聊","template":[{"key":"a","name":"Bob","uid":"202"}]}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if p := content.DecodePayload(nm.Payload); p != nil && p.Event != nil {
			if p.Event.Kind != "member_joined" || p.Event.Actor == nil || p.Event.Actor.Name != "你" || len(p.Event.Targets) != 1 || p.Event.Targets[0].Name != "Bob" || p.Event.Targets[0].ID != "202" {
				t.Fatalf("wrong event roles for self-invite: %+v", p.Event)
			}
		}
		got := renderMsg(nm)
		if strings.Contains(got, "Bob invited Bob") {
			t.Fatalf("rendered misassigned actor: %q", got)
		}
	})

	t.Run("passive_removed_never_swaps_actor_and_target", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "sys_passive_rm",
			TypeCode:   1001,
			RawContent: `{"tips":"{{a}}被{{b}}移出群聊","template":[{"key":"a","name":"Bob","uid":"202"},{"key":"b","name":"Alice","uid":"101"}]}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if p := content.DecodePayload(nm.Payload); p != nil && p.Event != nil {
			t.Fatalf("expected Event == nil for passive removal sentence, got %+v", p.Event)
		}
		got := renderMsg(nm)
		if got != "Bob被Alice移出群聊" {
			t.Fatalf("rendered=%q want Bob被Alice移出群聊", got)
		}
	})

	t.Run("join_request_pending_approval_never_emits_joined", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "sys_join_req",
			TypeCode:   1001,
			RawContent: `{"tips":"小明申请加入群聊，等待群主审核"}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if p := content.DecodePayload(nm.Payload); p != nil && p.Event != nil {
			t.Fatalf("expected Event == nil for join request, got %+v", p.Event)
		}
		got := renderMsg(nm)
		if got != "小明申请加入群聊，等待群主审核" {
			t.Fatalf("rendered=%q want exact content fallback", got)
		}
	})
}

// TestOpusV3_QuickWins_ShareLinkGuard_RedPacketUnits_LiveStatusRoot covers Opus Suggestions #1, #2, #3.
func TestOpusV3_QuickWins_ShareLinkGuard_RedPacketUnits_LiveStatusRoot(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	// #1: tips / text with room_id or product_id must NOT be swallowed as a share link!
	t.Run("system_tips_with_room_id_stays_system", func(t *testing.T) {
		nm := NormalizeMessage(RawMessage{
			ServerID:   "qw1_sys",
			TypeCode:   1001,
			RawContent: `{"tips":"主播开播了，快来围观","room_id":"123"}`,
		}, alloc)
		if nm.Type != model.MessageTypeSystem || nm.Content != "主播开播了，快来围观" {
			t.Fatalf("got type=%s content=%q, want system/'主播开播了，快来围观'", nm.Type, nm.Content)
		}
	})
	t.Run("plain_text_with_product_id_stays_text", func(t *testing.T) {
		nm := NormalizeMessage(RawMessage{
			ServerID:   "qw1_txt",
			TypeCode:   7,
			RawContent: `{"aweType":0,"text":"刚买了这个商品","product_id":"999"}`,
		}, alloc)
		if nm.Type != model.MessageTypeText || nm.Content != "刚买了这个商品" {
			t.Fatalf("got type=%s content=%q, want text/'刚买了这个商品'", nm.Type, nm.Content)
		}
	})

	// #2: raw numeric total_amount: 100 MUST NOT turn into ¥100.00!
	t.Run("redpacket_raw_numeric_total_amount_not_assumed_yuan", func(t *testing.T) {
		nm := NormalizeMessage(RawMessage{
			ServerID:   "qw2_rp_raw",
			TypeCode:   7,
			RawContent: `{"aweType":0,"redpacket_type":1,"title":"恭喜发财","total_amount":100}`,
		}, alloc)
		p := decodeStdPayload(t, nm.Payload)
		if p.Payment == nil || p.Payment.Kind != "red_packet" {
			t.Fatalf("expected red_packet payment, got %+v", p.Payment)
		}
		if p.Payment.Amount != "" || strings.Contains(nm.Content, "100") {
			t.Fatalf("raw numeric total_amount:100 MUST NOT turn into ¥100.00: amount=%q content=%q", p.Payment.Amount, nm.Content)
		}

		// Explicit amount_str and title with ¥ still work.
		nmStr := NormalizeMessage(RawMessage{
			ServerID:   "qw2_rp_str",
			TypeCode:   7,
			RawContent: `{"aweType":0,"redpacket_type":1,"title":"新年快乐","amount_str":"8.10"}`,
		}, alloc)
		pStr := decodeStdPayload(t, nmStr.Payload)
		if pStr.Payment == nil || pStr.Payment.Amount != "8.10" {
			t.Fatalf("expected explicit amount_str 8.10, got %+v", pStr.Payment)
		}
	})

	// #3: generic root status: 0 on a live card MUST NOT be misread as "ended"!
	t.Run("live_card_root_status_zero_not_misread_as_ended", func(t *testing.T) {
		nm := NormalizeMessage(RawMessage{
			ServerID:   "qw3_live_root_status",
			TypeCode:   7,
			RawContent: `{"aweType":2104,"room_id":"99887766","title":"直播间","status":0}`,
		}, alloc)
		p := decodeStdPayload(t, nm.Payload)
		if p.Link == nil || p.Link.Kind != "live" {
			t.Fatalf("expected live link, got %+v", p.Link)
		}
		if p.Link.Status != "" {
			t.Fatalf("root status:0 MUST NOT be misread as %q, want empty", p.Link.Status)
		}
	})
}
