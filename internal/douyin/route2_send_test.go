package douyin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

var uuidV4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func buildSendRespEnvelope(statusCode uint64, errDesc string, serverTimeField uint64, serverTimeVal uint64, bodyInner []byte) []byte {
	parts := [][]byte{
		EncodeVarintField(1, 100),
		EncodeVarintField(2, 10001),
		EncodeVarintField(3, statusCode),
	}
	if errDesc != "" {
		parts = append(parts, EncodeStringField(4, errDesc))
	}
	if len(bodyInner) > 0 {
		parts = append(parts, EncodeBytesField(6, EncodeBytesField(100, bodyInner)))
	}
	if serverTimeField > 0 && serverTimeVal > 0 {
		parts = append(parts, EncodeVarintField(serverTimeField, serverTimeVal))
	}
	return ConcatBytes(parts...)
}

func TestSendMessage_ProtobufWireFormatAndResponses(t *testing.T) {
	ctx := context.Background()

	t.Run("success encodes exact cmd=100 envelope and decodes server_message_id", func(t *testing.T) {
		var capturedPath string
		var capturedBody []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capturedPath = r.URL.Path
			capturedBody, _ = io.ReadAll(r.Body)

			respInner := ConcatBytes(
				EncodeVarintField(1, 7456789012345678901),
				EncodeVarintField(3, 0),
				EncodeStringField(4, "echo-client-id"),
				EncodeVarintField(5, 0),
			)
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(buildSendRespEnvelope(0, "", 11, 1735000123456, respInner))
		}))
		defer srv.Close()

		c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, DisableThrottle: true})
		resp, err := c.SendMessage(ctx, SendMessageReq{
			ConvID:   "0:1:1001:2002",
			ConvType: 1,
			ShortID:  735123456789,
			Text:     "hello douyin",
		})
		if err != nil {
			t.Fatalf("SendMessage error: %v", err)
		}
		if capturedPath != "/v1/message/send" {
			t.Fatalf("path=%q want /v1/message/send", capturedPath)
		}
		if resp.ServerMessageID != "7456789012345678901" {
			t.Fatalf("ServerMessageID=%q", resp.ServerMessageID)
		}
		if resp.ServerTimeMS != 1735000123456 {
			t.Fatalf("ServerTimeMS=%d want 1735000123456", resp.ServerTimeMS)
		}
		if !uuidV4Re.MatchString(resp.ClientMessageID) && resp.ClientMessageID != "echo-client-id" {
			t.Fatalf("unexpected ClientMessageID=%q", resp.ClientMessageID)
		}

		// Inspect outer protobuf fields strictly against verified wire spec.
		outer, ok := DecodeProtoFields(capturedBody)
		if !ok {
			t.Fatalf("failed to decode request protobuf")
		}
		outerVar := map[uint64]uint64{}
		outerStr := map[uint64]string{}
		headers := map[string]string{}
		var f8 []byte
		for _, f := range outer {
			switch {
			case f.Wire == 0:
				outerVar[f.Num] = f.Var
			case f.Num == 8 && f.Wire == 2:
				f8 = f.Data
			case f.Num == 15 && f.Wire == 2:
				if k, v, ok := decodeStringMapEntry(f.Data); ok {
					headers[k] = v
				}
			case f.Wire == 2:
				outerStr[f.Num] = string(f.Data)
			}
		}
		if outerVar[1] != 100 || outerVar[5] != 3 || outerVar[6] != 0 || outerVar[18] != 1 {
			t.Fatalf("unexpected outer varints: %+v", outerVar)
		}
		if outerStr[9] != "0" || outerStr[11] != "douyin_pc" || outerStr[14] != "0" || outerStr[21] != "douyin_web" || outerStr[22] != "web_sdk" {
			t.Fatalf("unexpected outer strings: %+v", outerStr)
		}
		for k, want := range map[string]string{
			"aid":             "6383",
			"app_name":        "douyin_pc",
			"flow-tag":        "new",
			"session_aid":     "6383",
			"session_did":     "0",
			"priority_region": "cn",
		} {
			if headers[k] != want {
				t.Fatalf("f15 header %q=%q want %q", k, headers[k], want)
			}
		}

		// Inspect f8 -> f100 SendMessageRequestBody.
		bodyWrap, ok := DecodeProtoFields(f8)
		if !ok || len(bodyWrap) != 1 || bodyWrap[0].Num != 100 || bodyWrap[0].Wire != 2 {
			t.Fatalf("expected f8->f100 wrapper, got %+v", bodyWrap)
		}
		innerFields, ok := DecodeProtoFields(bodyWrap[0].Data)
		if !ok {
			t.Fatalf("failed to decode f100 inner")
		}
		var convID, contentJSON, clientID string
		var convType, shortID, msgType uint64
		extF5 := map[string]string{}
		extF12 := map[string]string{}
		for _, f := range innerFields {
			switch {
			case f.Num == 1 && f.Wire == 2:
				convID = string(f.Data)
			case f.Num == 2 && f.Wire == 0:
				convType = f.Var
			case f.Num == 3 && f.Wire == 0:
				shortID = f.Var
			case f.Num == 4 && f.Wire == 2:
				contentJSON = string(f.Data)
			case f.Num == 5 && f.Wire == 2:
				if k, v, ok := decodeStringMapEntry(f.Data); ok {
					extF5[k] = v
				}
			case f.Num == 6 && f.Wire == 0:
				msgType = f.Var
			case f.Num == 8 && f.Wire == 2:
				clientID = string(f.Data)
			case f.Num == 12 && f.Wire == 2:
				if k, v, ok := decodeStringMapEntry(f.Data); ok {
					extF12[k] = v
				}
			}
		}
		if convID != "0:1:1001:2002" || convType != 1 || shortID != 735123456789 || msgType != 7 {
			t.Fatalf("unexpected inner header: convID=%q convType=%d shortID=%d msgType=%d", convID, convType, shortID, msgType)
		}
		if !uuidV4Re.MatchString(clientID) {
			t.Fatalf("expected auto-generated UUID v4 clientMsgID, got %q", clientID)
		}
		if extF5["s:client_message_id"] != clientID || extF5["im_client_send_msg_time"] == "" {
			t.Fatalf("unexpected f5 ext: %+v", extF5)
		}
		if extF12["s:send_ignore_ticket"] != "true" {
			t.Fatalf("expected f12 s:send_ignore_ticket=true, got %+v", extF12)
		}
		var cj struct {
			AweType       int    `json:"aweType"`
			Type          int    `json:"type"`
			RichTextInfos []any  `json:"richTextInfos"`
			Text          string `json:"text"`
		}
		if err := json.Unmarshal([]byte(contentJSON), &cj); err != nil {
			t.Fatalf("invalid f4 json %q: %v", contentJSON, err)
		}
		if cj.AweType != 700 || cj.Type != 0 || cj.RichTextInfos == nil || len(cj.RichTextInfos) != 0 || cj.Text != "hello douyin" {
			t.Fatalf("unexpected f4 payload: %s", contentJSON)
		}
	})

	t.Run("f10 timestamp fallback and non-zero status/check_code rejection", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			respInner := ConcatBytes(
				EncodeVarintField(1, 0),
				EncodeVarintField(3, 2),
				EncodeStringField(4, "cid-1"),
				EncodeVarintField(5, 10042),
				EncodeStringField(7, "blocked by receiver"),
			)
			_, _ = w.Write(buildSendRespEnvelope(0, "", 10, 1735000222000, respInner))
		}))
		defer srv.Close()

		c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, DisableThrottle: true})
		_, err := c.SendMessage(ctx, SendMessageReq{ConvID: "0:1:1:2", ConvType: 1, ShortID: 99, Text: "hi", ClientMessageID: "cid-1"})
		if !errors.Is(err, ErrSendRejected) {
			t.Fatalf("expected ErrSendRejected, got %v", err)
		}
		var rej *SendRejectedError
		if !errors.As(err, &rej) || rej.Status != 2 || rej.CheckCode != 10042 || rej.Detail != "blocked by receiver" {
			t.Fatalf("unexpected SendRejectedError: %+v", rej)
		}
	})

	t.Run("envelope auth error and empty server_message_id degraded", func(t *testing.T) {
		mode := "auth"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if mode == "auth" {
				_, _ = w.Write(buildSendRespEnvelope(401, "not login", 0, 0, nil))
				return
			}
			// OK envelope & status=0 but missing f1 ServerMessageID
			respInner := ConcatBytes(EncodeVarintField(3, 0), EncodeVarintField(5, 0))
			_, _ = w.Write(buildSendRespEnvelope(0, "", 11, 1735000000000, respInner))
		}))
		defer srv.Close()

		c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, DisableThrottle: true})
		if _, err := c.SendMessage(ctx, SendMessageReq{ConvID: "0:1:1:2", ConvType: 1, ShortID: 99, Text: "hi"}); !errors.Is(err, ErrAuthExpired) {
			t.Fatalf("expected ErrAuthExpired, got %v", err)
		}
		mode = "empty_id"
		if _, err := c.SendMessage(ctx, SendMessageReq{ConvID: "0:1:1:2", ConvType: 1, ShortID: 99, Text: "hi"}); !errors.Is(err, ErrDegraded) {
			t.Fatalf("expected ErrDegraded on empty server_message_id, got %v", err)
		}
	})
}

func TestRoute2ReadOnlyAPIs(t *testing.T) {
	ctx := context.Background()

	var creatorRefers []string
	webSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/aweme/v1/web/im/spotlight/relation/":
			if r.URL.Query().Get("need_remove_share_panel") != "true" {
				t.Errorf("missing need_remove_share_panel=true")
			}
			_, _ = w.Write([]byte(`{
				"status_code": 0,
				"followings": [{
					"uid": "2002",
					"sec_uid": "sec_2002",
					"unique_id": "alice_dy",
					"short_id": "998877",
					"nickname": "Alice",
					"signature": "hello bio",
					"avatar_thumb": {"url_list": ["https://p3.douyinpic.com/alice.jpg"]},
					"follow_status": 2,
					"follower_status": 1
				}]
			}`))
		case "/aweme/v1/web/notice/":
			if r.URL.Query().Get("notice_group") != "700" || r.URL.Query().Get("is_mark_read") != "0" {
				t.Errorf("unexpected notice query: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{
				"status_code": 0,
				"has_more": 1,
				"max_time": 1735000100,
				"min_time": 1735000000,
				"notice_list": [
					{
						"nid_str": "n_comment_1",
						"type": 31,
						"create_time": 1735000200,
						"has_read": false,
						"comment": {
							"aweme": {"aweme_id": "7001", "desc": "火锅探店"},
							"comment": {
								"text": "看着太香了",
								"user": {"uid": "3001", "sec_uid": "sec_3001", "nickname": "Bob", "avatar_thumb": {"url_list": ["https://p3.douyinpic.com/bob.jpg"]}}
							}
						}
					},
					{
						"nid": 90002,
						"type": 41,
						"create_time": 1735000150,
						"has_read": true,
						"digg": {
							"label_text": "赞了你的作品",
							"aweme": {"aweme_id": "7002", "desc": "日常vlog"},
							"from_user": [{"uid": "3002", "sec_uid": "sec_3002", "nickname": "Carol"}]
						}
					},
					{
						"nid_str": "n_follow_3",
						"type": 33,
						"create_time": 1735000140,
						"has_read": false,
						"follow": {
							"from_user": {"uid": "3003", "sec_uid": "sec_3003", "nickname": "Dave"}
						}
					},
					{
						"nid_str": "n_at_4",
						"type": 45,
						"create_time": 1735000130,
						"has_read": false,
						"at": {
							"content": "@你 来看看",
							"aweme": {"aweme_id": "7004", "desc": "好物推荐"},
							"user_info": {"uid": "3004", "sec_uid": "sec_3004", "nickname": "Eve"}
						}
					},
					{
						"nid_str": "n_sys_5",
						"type": 1,
						"create_time": 1735000120,
						"has_read": true,
						"general_notice": {
							"title": "系统通知",
							"content": "你的作品审核已通过"
						}
					}
				]
			}`))
		case "/aweme/v1/web/notice/count/":
			_, _ = w.Write([]byte(`{
				"status_code": 0,
				"notice_count": [
					{"group": 700, "count": 5, "dot_count": 0, "latest_time": 1735000200},
					{"group": 40, "count": 2, "dot_count": 1, "latest_time": 1735000100}
				]
			}`))
		case "/aweme/v1/web/history/read/":
			_, _ = w.Write([]byte(`{
				"status_code": 0,
				"has_more": 1,
				"max_cursor": 1734999000,
				"aweme_date": {"71001": 1735000500},
				"aweme_list": [{
					"aweme_id": "71001",
					"desc": "历史视频A",
					"create_time": 1734000000,
					"duration": 15200,
					"author": {"uid": "5001", "sec_uid": "sec_5001", "nickname": "CreatorA", "unique_id": "ca", "avatar_thumb": {"url_list": ["https://p3.douyinpic.com/ca.jpg"]}},
					"statistics": {"play_count": 1000, "digg_count": 88, "comment_count": 12, "collect_count": 5, "share_count": 3}
				}]
			}`))
		case "/aweme/v1/web/watchlater/list/":
			_, _ = w.Write([]byte(`{
				"status_code": 0,
				"has_more": true,
				"offset": 20,
				"list_num": 42,
				"items": [{
					"aweme_id": "72001",
					"desc": "稍后再看B",
					"create_time": 1734500000,
					"duration": 30000,
					"author": {"uid": "5002", "nickname": "CreatorB"},
					"statistics": {"digg_count": 99}
				}]
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer webSrv.Close()

	creatorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		creatorRefers = append(creatorRefers, r.Header.Get("Referer"))
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/janus/douyin/creator/pc/work_list":
			if r.URL.Query().Get("scene") != "star_atlas" || r.URL.Query().Get("aid") != "1128" {
				t.Errorf("unexpected creator works query: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{
				"status_code": 0,
				"has_more": true,
				"max_cursor": 1734800000,
				"aweme_list": [{
					"aweme_id": "73001",
					"desc": "我的图文作品",
					"create_time": 1734900000,
					"duration": 0,
					"aweme_type": 68,
					"statistics": {"play_count": 5000, "digg_count": 320, "comment_count": 45, "collect_count": 60, "share_count": 18, "forward_count": 7}
				}]
			}`))
		case "/aweme/janus/creator/data/overview/all/":
			if r.URL.Query().Get("aid") != "2906" {
				t.Errorf("unexpected creator overview query: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{
				"status_code": 0,
				"data": {
					"play": {"current_count": 12000, "last_period_incr": 1500, "series": [{"date": "2026-12-26", "count": 4000, "last_day_incr_rate": 0.15}]},
					"fans": {"current_count": 880, "last_period_incr": 20, "list": [{"date": "2026-12-26", "count": 880, "last_day_incr_rate": 0.02}]},
					"new_fans": {"current_count": 25, "last_period_incr": 5},
					"cancel_fans": {"current_count": 5, "last_period_incr": 1},
					"digg": {"current_count": 600, "last_period_incr": 80},
					"comment": {"current_count": 90, "last_period_incr": 10},
					"share": {"current_count": 30, "last_period_incr": 4},
					"profile": {"current_count": 400, "last_period_incr": 50},
					"account_search": {"current_count": 15, "last_period_incr": 3},
					"post_search": {"current_count": 45, "last_period_incr": 9}
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer creatorSrv.Close()

	c := NewClient(Config{
		BaseURL:         webSrv.URL,
		IMAPIBaseURL:    webSrv.URL,
		CreatorBaseURL:  creatorSrv.URL,
		DisableThrottle: true,
	})

	// 1. SpotlightRelations
	users, err := c.SpotlightRelations(ctx, 50)
	if err != nil {
		t.Fatalf("SpotlightRelations error: %v", err)
	}
	if len(users) != 1 || users[0].UID != "2002" || users[0].SecUID != "sec_2002" || users[0].AvatarURL != "https://p3.douyinpic.com/alice.jpg" || users[0].FollowStatus != 2 || users[0].FollowerStatus != 1 {
		t.Fatalf("unexpected spotlight users: %+v", users)
	}

	// 2. NoticeList & NoticeCount
	notices, err := c.NoticeList(ctx, NoticeListParams{Count: 100}) // capped to 50
	if err != nil {
		t.Fatalf("NoticeList error: %v", err)
	}
	if !notices.HasMore || notices.NextMaxTime != 1735000100 || len(notices.Items) != 5 {
		t.Fatalf("unexpected notice list: %+v", notices)
	}
	if notices.Items[0].Category != "comment" || notices.Items[0].Summary != "看着太香了" || notices.Items[0].Actor == nil || notices.Items[0].Actor.UID != "3001" {
		t.Fatalf("unexpected comment notice: %+v", notices.Items[0])
	}
	if notices.Items[1].NoticeID != "90002" || notices.Items[1].Category != "like" || notices.Items[1].AwemeID != "7002" {
		t.Fatalf("unexpected like notice: %+v", notices.Items[1])
	}
	if notices.Items[2].Category != "follow" || notices.Items[2].Actor == nil || notices.Items[2].Actor.Nickname != "Dave" {
		t.Fatalf("unexpected follow notice: %+v", notices.Items[2])
	}
	if notices.Items[3].Category != "at" || !strings.Contains(notices.Items[3].Summary, "@你") {
		t.Fatalf("unexpected at notice: %+v", notices.Items[3])
	}
	if notices.Items[4].Category != "system" || !strings.Contains(notices.Items[4].Summary, "审核已通过") {
		t.Fatalf("unexpected system notice: %+v", notices.Items[4])
	}

	counts, err := c.NoticeCount(ctx)
	if err != nil {
		t.Fatalf("NoticeCount error: %v", err)
	}
	if counts.TotalUnread != 7 || len(counts.Groups) != 2 {
		t.Fatalf("unexpected notice counts: %+v", counts)
	}

	// 3. WatchHistory
	hist, err := c.WatchHistory(ctx, 0, 20)
	if err != nil {
		t.Fatalf("WatchHistory error: %v", err)
	}
	if !hist.HasMore || hist.NextCursor != 1734999000 || len(hist.Items) != 1 {
		t.Fatalf("unexpected watch history: %+v", hist)
	}
	if hist.Items[0].URL != "https://www.douyin.com/video/71001" || hist.Items[0].WatchedAt != 1735000500 || hist.Items[0].DurationMS != 15200 || hist.Items[0].Stats.DiggCount != 88 {
		t.Fatalf("unexpected history item: %+v", hist.Items[0])
	}

	// 4. WatchLaterList
	wl, err := c.WatchLaterList(ctx, 0, 20)
	if err != nil {
		t.Fatalf("WatchLaterList error: %v", err)
	}
	if !wl.HasMore || wl.NextCursor != 20 || wl.Total != 42 || len(wl.Items) != 1 || wl.Items[0].AwemeID != "72001" {
		t.Fatalf("unexpected watch later: %+v", wl)
	}

	// 5. CreatorWorks
	works, err := c.CreatorWorks(ctx, 0, 20, 0)
	if err != nil {
		t.Fatalf("CreatorWorks error: %v", err)
	}
	if !works.HasMore || works.NextCursor != 1734800000 || len(works.Items) != 1 || !works.Items[0].IsPicWord || works.Items[0].Stats.ForwardCount != 7 {
		t.Fatalf("unexpected creator works: %+v", works)
	}

	// 6. CreatorOverview
	ov, err := c.CreatorOverview(ctx)
	if err != nil {
		t.Fatalf("CreatorOverview error: %v", err)
	}
	if len(ov.Metrics) != 10 || ov.Metrics["play"].CurrentCount != 12000 || len(ov.Metrics["play"].Series) != 1 || ov.Metrics["fans"].LastPeriodIncr != 20 {
		t.Fatalf("unexpected creator overview: %+v", ov)
	}
	if len(creatorRefers) != 2 || creatorRefers[0] != "https://creator.douyin.com/creator-micro/content/manage" || creatorRefers[1] != "https://creator.douyin.com/creator-micro/home" {
		t.Fatalf("unexpected creator referers: %v", creatorRefers)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type staticDouyinJar struct {
	cookies []*http.Cookie
}

func (j *staticDouyinJar) SetCookies(_ *url.URL, _ []*http.Cookie) {}
func (j *staticDouyinJar) Cookies(u *url.URL) []*http.Cookie {
	if u != nil && isDouyinHost(u.Hostname()) {
		return j.cookies
	}
	return nil
}

func TestM5_CookieIsolationAndThrottleScope(t *testing.T) {
	ctx := context.Background()
	jar := &staticDouyinJar{cookies: []*http.Cookie{{Name: "sessionid", Value: "synth_sess"}}}

	var observed []struct {
		host      string
		sessCount int
	}
	hc := &http.Client{
		Jar: jar,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var cnt int
			for _, c := range r.Cookies() {
				if c.Name == "sessionid" {
					cnt++
				}
			}
			observed = append(observed, struct {
				host      string
				sessCount int
			}{host: r.URL.Hostname(), sessCount: cnt})
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"status_code":0,"data":{}}`)),
			}, nil
		}),
	}

	// Even if CookieProvider is supplied alongside Jar, official creator.douyin.com gets 1 cookie (from Jar only),
	// non-douyin external host gets 0 cookies, and local loopback gets 1 cookie (from CookieProvider).
	loopSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var cnt int
		for _, c := range r.Cookies() {
			if c.Name == "sessionid" {
				cnt++
			}
		}
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		observed = append(observed, struct {
			host      string
			sessCount int
		}{host: host, sessCount: cnt})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status_code":0,"data":{}}`))
	}))
	defer loopSrv.Close()

	// 1. Official creator.douyin.com (1 cookie, NOT 2)
	cOfficial := NewClient(Config{
		CreatorBaseURL: "https://creator.douyin.com",
		HTTPClient:     hc,
		CookieProvider: func() string { return "sessionid=synth_sess" },
		Throttle:       20 * time.Millisecond,
	})
	if _, err := cOfficial.CreatorOverview(ctx); err != nil {
		t.Fatalf("official creator overview: %v", err)
	}
	// 2. Non-douyin remote host (0 cookies!)
	cExternal := NewClient(Config{
		CreatorBaseURL: "https://creator.douyin.com.example.invalid",
		HTTPClient:     hc,
		CookieProvider: func() string { return "sessionid=synth_sess" },
		Throttle:       20 * time.Millisecond,
	})
	if _, err := cExternal.CreatorOverview(ctx); err != nil {
		t.Fatalf("external creator overview: %v", err)
	}
	// 3. Local loopback httptest (1 cookie from CookieProvider)
	cLoop := NewClient(Config{
		CreatorBaseURL: loopSrv.URL,
		HTTPClient:     &http.Client{Jar: jar},
		CookieProvider: func() string { return "sessionid=synth_sess" },
		Throttle:       50 * time.Millisecond,
	})
	if _, err := cLoop.CreatorOverview(ctx); err != nil {
		t.Fatalf("loopback creator overview: %v", err)
	}

	if len(observed) != 3 {
		t.Fatalf("expected 3 observed requests, got %+v", observed)
	}
	if observed[0].host != "creator.douyin.com" || observed[0].sessCount != 1 {
		t.Fatalf("M5: official creator host must receive exactly 1 sessionid cookie, got %+v", observed[0])
	}
	if observed[1].host != "creator.douyin.com.example.invalid" || observed[1].sessCount != 0 {
		t.Fatalf("M5: non-douyin remote host must receive 0 cookies, got %+v", observed[1])
	}
	if !IsLoopbackHost(observed[2].host) || observed[2].sessCount != 1 {
		t.Fatalf("M5: loopback test seam must receive 1 synthetic cookie, got %+v", observed[2])
	}
}

func TestCreatorOverview_RealStringNumbersAndOptionList(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"status_code": 0,
			"data": {
				"play": {
					"current_count": "123",
					"last_period_incr": "-2",
					"option_list": [
						{"count": "10", "date": "2026-12-21", "last_day_incr_rate": "0.1"},
						{"count": "15", "date": "2026-12-22", "last_day_incr_rate": "0.5"},
						{"count": "20", "date": "2026-12-23", "last_day_incr_rate": ""},
						{"count": "18", "date": "2026-12-24", "last_day_incr_rate": "-9.82%"},
						{"count": "22", "date": "2026-12-25", "last_day_incr_rate": "--"},
						{"count": "19", "date": "2026-12-26", "last_day_incr_rate": "-0.14"},
						{"count": "19", "date": "2026-12-27", "last_day_incr_rate": "0"}
					]
				},
				"fans": {"current_count": "880", "last_period_incr": "12", "option_list": [{"count": "880", "date": "2026-12-27", "last_day_incr_rate": "0.01"}]},
				"new_fans": {"current_count": "15", "last_period_incr": "3", "option_list": [{"count": "2", "date": "2026-12-27", "last_day_incr_rate": ""}]},
				"cancel_fans": {"current_count": "3", "last_period_incr": "-1", "option_list": [{"count": "0", "date": "2026-12-27", "last_day_incr_rate": ""}]},
				"digg": {"current_count": "600", "last_period_incr": "80", "option_list": [{"count": "12", "date": "2026-12-27", "last_day_incr_rate": "0.2"}]},
				"comment": {"current_count": "90", "last_period_incr": "", "option_list": [{"count": "3", "date": "2026-12-27", "last_day_incr_rate": ""}]},
				"share": {"current_count": "30", "last_period_incr": "4", "option_list": [{"count": "1", "date": "2026-12-27", "last_day_incr_rate": ""}]},
				"profile": {"current_count": "400", "last_period_incr": "50", "option_list": [{"count": "55", "date": "2026-12-27", "last_day_incr_rate": "0.05"}]},
				"account_search": {"current_count": "15", "last_period_incr": "0", "option_list": [{"count": "2", "date": "2026-12-27", "last_day_incr_rate": ""}]},
				"post_search": {"current_count": "45", "last_period_incr": "-5", "option_list": [{"count": "6", "date": "2026-12-27", "last_day_incr_rate": "-0.25"}]}
			}
		}`))
	}))
	defer srv.Close()

	c := NewClient(Config{CreatorBaseURL: srv.URL, DisableThrottle: true})
	ov, err := c.CreatorOverview(ctx)
	if err != nil {
		t.Fatalf("CreatorOverview error: %v", err)
	}
	if len(ov.Metrics) != 10 {
		t.Fatalf("expected all 10 metrics parsed from string numbers, got %d: %+v", len(ov.Metrics), ov.Metrics)
	}
	play := ov.Metrics["play"]
	if play.CurrentCount != 123 || play.LastPeriodIncr != -2 || len(play.Series) != 7 {
		t.Fatalf("unexpected play metric: %+v", play)
	}
	if play.Series[0].Date != "2026-12-21" || play.Series[0].Count != 10 || play.Series[0].LastDayIncrRate != 0.1 {
		t.Fatalf("unexpected play series[0]: %+v", play.Series[0])
	}
	if play.Series[2].LastDayIncrRate != 0 || play.Series[3].LastDayIncrRate < -0.09821 || play.Series[3].LastDayIncrRate > -0.09819 || play.Series[4].LastDayIncrRate != 0 {
		t.Fatalf("unexpected empty/percent/dash rate parsing: %+v %+v %+v", play.Series[2], play.Series[3], play.Series[4])
	}
	if ov.Metrics["comment"].CurrentCount != 90 || ov.Metrics["comment"].LastPeriodIncr != 0 {
		t.Fatalf("expected empty last_period_incr -> 0, got %+v", ov.Metrics["comment"])
	}
	if ov.Metrics["post_search"].LastPeriodIncr != -5 || ov.Metrics["post_search"].Series[0].LastDayIncrRate != -0.25 {
		t.Fatalf("unexpected post_search metric: %+v", ov.Metrics["post_search"])
	}
}
