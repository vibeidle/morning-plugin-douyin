package douyin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
	"github.com/vibeidle/morning/pkg/mediaref"
)

func buildTestIMResponse(cmd, seq, status uint64, errDesc string, payload []byte) []byte {
	var bodyWrapper []byte
	if len(payload) > 0 {
		bodyWrapper = EncodeBytesField(cmd, payload)
	}
	parts := [][]byte{
		EncodeVarintField(1, cmd),
		EncodeVarintField(2, seq),
		EncodeVarintField(3, status),
	}
	if errDesc != "" {
		parts = append(parts, EncodeStringField(4, errDesc))
	}
	if len(bodyWrapper) > 0 {
		parts = append(parts, EncodeBytesField(6, bodyWrapper))
	}
	return ConcatBytes(parts...)
}

func encodeTestExtEntry(k, v string) []byte {
	return EncodeBytesField(9, ConcatBytes(
		EncodeStringField(1, k),
		EncodeStringField(2, v),
	))
}

func buildTestMessageProto(convID string, convType, serverID, createdAtUS, shortID, typeCode, senderUID uint64, contentJSON string, ext map[string]string, timeMs, versionMs uint64, secSender string, refServerID uint64, refHintJSON string) []byte {
	parts := [][]byte{
		EncodeStringField(1, convID),
		EncodeVarintField(2, convType),
		EncodeVarintField(3, serverID),
		EncodeVarintField(4, createdAtUS),
		EncodeVarintField(5, shortID),
		EncodeVarintField(6, typeCode),
		EncodeVarintField(7, senderUID),
		EncodeStringField(8, contentJSON),
	}
	for k, v := range ext {
		parts = append(parts, encodeTestExtEntry(k, v))
	}
	if timeMs > 0 {
		parts = append(parts, EncodeVarintField(10, timeMs))
	}
	if versionMs > 0 {
		parts = append(parts, EncodeVarintField(11, versionMs))
	}
	if secSender != "" {
		parts = append(parts, EncodeStringField(14, secSender))
	}
	if refServerID > 0 {
		refInner := ConcatBytes(
			EncodeVarintField(1, refServerID),
			EncodeStringField(2, refHintJSON),
		)
		parts = append(parts, EncodeBytesField(18, refInner))
	}
	return ConcatBytes(parts...)
}

func TestClient_ProfileSelf_SuccessAndErrors(t *testing.T) {
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/aweme/v1/web/user/profile/self/" {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		if r.Header.Get("Cookie") == "" {
			t.Errorf("missing Cookie header")
		}
		switch mode.Load() {
		case 0:
			_, _ = w.Write([]byte(`{"status_code":0,"user":{"uid":"10001","sec_uid":"MS4wLjAB_SELF","nickname":"Alice","unique_id":"alice_dy","avatar_thumb":{"url_list":["https://p3-pc.douyinpic.com/avatar.jpg"]}}}`))
		case 1:
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"user not login"}`))
		case 2:
			w.WriteHeader(http.StatusTooManyRequests)
		case 3:
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer srv.Close()

	secretCookie := "sessionid=SECRET_DOUYIN_TOKEN_XYZ"
	c := NewClient(Config{
		BaseURL:         srv.URL,
		IMAPIBaseURL:    srv.URL,
		CookieHeader:    secretCookie,
		DisableThrottle: true,
	})

	prof, err := c.ProfileSelf(context.Background())
	if err != nil {
		t.Fatalf("ProfileSelf error: %v", err)
	}
	if prof.UID != "10001" || prof.SecUID != "MS4wLjAB_SELF" || prof.Nickname != "Alice" || prof.UniqueID != "alice_dy" || prof.AvatarURL == "" {
		t.Fatalf("unexpected profile: %+v", prof)
	}

	mode.Store(1)
	_, err = c.ProfileSelf(context.Background())
	if !errors.Is(err, ErrAuthExpired) {
		t.Fatalf("status_code=8 err=%v want ErrAuthExpired", err)
	}
	if strings.Contains(err.Error(), "SECRET_DOUYIN_TOKEN_XYZ") {
		t.Fatalf("cookie leaked in error: %v", err)
	}

	mode.Store(2)
	_, err = c.ProfileSelf(context.Background())
	if !errors.Is(err, ErrDegraded) {
		t.Fatalf("HTTP 429 err=%v want ErrDegraded", err)
	}

	mode.Store(3)
	_, err = c.ProfileSelf(context.Background())
	if !errors.Is(err, ErrDegraded) {
		t.Fatalf("HTTP 502 err=%v want ErrDegraded", err)
	}
}

func TestClient_GetByUser_Inbox0And2AndSignals(t *testing.T) {
	var seenInboxes []uint64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/get_by_user" {
			w.WriteHeader(404)
			return
		}
		reqBody, _ := io.ReadAll(r.Body)
		outer, ok := DecodeProtoFields(reqBody)
		if !ok {
			t.Errorf("failed to decode IM request protobuf")
			w.WriteHeader(400)
			return
		}
		var cmd, inbox uint64
		for _, f := range outer {
			if f.Num == 1 && f.Wire == 0 {
				cmd = f.Var
			}
			if f.Num == 6 && f.Wire == 0 {
				inbox = f.Var
			}
		}
		if cmd != 200 {
			t.Errorf("outer cmd=%d want 200", cmd)
		}
		seenInboxes = append(seenInboxes, inbox)

		if inbox == 0 {
			m0 := buildTestMessageProto("0:1:100:300", 1, 7600000099, 1775000000000, 90099, 7, 300,
				`{"aweType":700,"text":"inbox0消息"}`,
				nil, 1775000000000, 1775000000000, "SEC_300", 0, "")
			payload := ConcatBytes(
				EncodeBytesField(1, m0),
				EncodeVarintField(2, 111222),
				EncodeVarintField(3, 0),
			)
			_, _ = w.Write(buildTestIMResponse(200, 1, 0, "", payload))
			return
		}
		// inbox == 2: test independent visibility cases (normal visible, normal + s:invisible=true, normal + s:invisible=1, 50001 no ext, 50002 no ext)
		mVisible := buildTestMessageProto("0:1:100:200", 1, 7600000001, 1775000001000, 90001, 7, 200,
			`{"aweType":700,"text":"你好"}`,
			nil, 1775000001000, 1775000001000, "SEC_200", 0, "")
		mInvTrue := buildTestMessageProto("0:1:100:200", 1, 7600000002, 1775000002000, 90001, 7, 200,
			`{"aweType":700,"text":"隐藏1"}`,
			map[string]string{"s:invisible": "true"}, 1775000002000, 1775000002000, "SEC_200", 0, "")
		mInvOne := buildTestMessageProto("0:1:100:200", 1, 7600000003, 1775000003000, 90001, 7, 200,
			`{"aweType":700,"text":"隐藏2"}`,
			map[string]string{"s:invisible": "1"}, 1775000003000, 1775000003000, "SEC_200", 0, "")
		m50001NoExt := buildTestMessageProto("99887766", 2, 7600000004, 1775000004000, 90002, 50001, 200,
			`{}`, nil, 1775000004000, 1775000004000, "SEC_200", 0, "")
		m50002NoExt := buildTestMessageProto("99887766", 2, 7600000005, 1775000005000, 90002, 50002, 200,
			`{}`, nil, 1775000005000, 1775000005000, "SEC_200", 0, "")
		m50002Target := buildTestMessageProto("99887766", 2, 7600000006, 1775000006000, 90002, 50002, 200,
			`{}`, map[string]string{"s:target_server_message_id": "7599999999"}, 1775000006000, 1775000006000, "SEC_200", 0, "")
		payload := ConcatBytes(
			EncodeBytesField(1, mVisible),
			EncodeBytesField(1, mInvTrue),
			EncodeBytesField(1, mInvOne),
			EncodeBytesField(1, m50001NoExt),
			EncodeBytesField(1, m50002NoExt),
			EncodeBytesField(1, m50002Target),
			EncodeVarintField(2, 555666),
			EncodeVarintField(3, 1),
		)
		_, _ = w.Write(buildTestIMResponse(200, 1, 0, "", payload))
	}))
	defer srv.Close()

	c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, CookieHeader: "sessionid=abc", DisableThrottle: true})

	resp0, err := c.GetByUser(context.Background(), 0, 1, 50)
	if err != nil {
		t.Fatalf("GetByUser(inbox=0) error: %v", err)
	}
	if resp0.NextCursor != 111222 || resp0.HasMore || len(resp0.Signals) != 1 || resp0.Signals[0].ServerID != "7600000099" || !resp0.Signals[0].Visible {
		t.Fatalf("unexpected inbox=0 response: %+v", resp0)
	}

	resp2, err := c.GetByUser(context.Background(), 2, 1, 50)
	if err != nil {
		t.Fatalf("GetByUser(inbox=2) error: %v", err)
	}
	if len(seenInboxes) != 2 || seenInboxes[0] != 0 || seenInboxes[1] != 2 {
		t.Fatalf("expected outer f6 inboxes [0 2], got %v", seenInboxes)
	}
	if resp2.NextCursor != 555666 || !resp2.HasMore || len(resp2.Signals) != 6 {
		t.Fatalf("unexpected inbox=2 response: next=%d hasMore=%v len=%d", resp2.NextCursor, resp2.HasMore, len(resp2.Signals))
	}
	if !resp2.Signals[0].Visible || resp2.Signals[0].ConvID != "0:1:100:200" || resp2.Signals[0].ShortID != 90001 || resp2.Signals[0].SenderSecUID != "SEC_200" {
		t.Fatalf("unexpected signal[0]: %+v", resp2.Signals[0])
	}
	if resp2.Signals[1].Visible || resp2.Signals[1].TypeCode != 7 {
		t.Fatalf("expected signal[1] (type=7 s:invisible=true) Visible=false")
	}
	if resp2.Signals[2].Visible || resp2.Signals[2].TypeCode != 7 {
		t.Fatalf("expected signal[2] (type=7 s:invisible=1) Visible=false")
	}
	if resp2.Signals[3].Visible || resp2.Signals[3].TypeCode != 50001 {
		t.Fatalf("expected signal[3] (type=50001 no ext) Visible=false")
	}
	if resp2.Signals[4].Visible || resp2.Signals[4].TypeCode != 50002 {
		t.Fatalf("expected signal[4] (type=50002 no ext) Visible=false")
	}
	if resp2.Signals[5].Visible || resp2.Signals[5].TargetServerID != "7599999999" {
		t.Fatalf("expected signal[5] (type=50002 target ID) Visible=false & target=7599999999, got %+v", resp2.Signals[5])
	}
}

func TestClient_GetConversationInfoList_MembersPartialRules(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/conversation/get_info_list" {
			w.WriteHeader(404)
			return
		}
		makeParticipant := func(uid uint64, alias, sec string) []byte {
			return EncodeBytesField(1, ConcatBytes(
				EncodeVarintField(1, uid),
				EncodeVarintField(2, 1),
				EncodeVarintField(3, 0),
				EncodeStringField(4, alias),
				EncodeStringField(5, sec),
			))
		}
		core := ConcatBytes(
			EncodeStringField(5, "24人活跃群"),
			EncodeStringField(7, "https://p3-pc.douyinpic.com/group.png"),
			EncodeStringField(9, "群公告"),
			EncodeVarintField(12, 10001),
		)
		setting := ConcatBytes(
			EncodeVarintField(6, 1), // mute
			EncodeVarintField(7, 1), // stick_on_top
		)
		// Group 1: complete (len=2, f7=2, f6.f2=0)
		g1 := ConcatBytes(
			EncodeStringField(1, "grp_complete"),
			EncodeVarintField(2, 111),
			EncodeVarintField(3, 2),
			EncodeBytesField(6, ConcatBytes(makeParticipant(1, "A", "SEC_A"), makeParticipant(2, "B", "SEC_B"), EncodeVarintField(2, 0))),
			EncodeVarintField(7, 2),
			EncodeBytesField(50, core),
			EncodeBytesField(51, setting),
		)
		// Group 2: partial because f6.f2 == 1
		g2 := ConcatBytes(
			EncodeStringField(1, "grp_has_more"),
			EncodeVarintField(2, 222),
			EncodeVarintField(3, 2),
			EncodeBytesField(6, ConcatBytes(makeParticipant(1, "A", "SEC_A"), EncodeVarintField(2, 1))),
			EncodeVarintField(7, 1),
		)
		// Group 3: partial because len(f6.f1) < f7 even though f6.f2 == 0
		g3 := ConcatBytes(
			EncodeStringField(1, "grp_truncated"),
			EncodeVarintField(2, 333),
			EncodeVarintField(3, 2),
			EncodeBytesField(6, ConcatBytes(makeParticipant(1, "A", "SEC_A"), EncodeVarintField(2, 0))),
			EncodeVarintField(7, 50),
		)
		payload := ConcatBytes(EncodeBytesField(1, g1), EncodeBytesField(1, g2), EncodeBytesField(1, g3))
		_, _ = w.Write(buildTestIMResponse(610, 1, 0, "", payload))
	}))
	defer srv.Close()

	c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, CookieHeader: "sessionid=abc", DisableThrottle: true})
	infos, err := c.GetConversationInfoList(context.Background(), []ConversationInfoReq{
		{ConvID: "grp_complete", ShortID: 111, ConvType: 2},
		{ConvID: "grp_has_more", ShortID: 222, ConvType: 2},
		{ConvID: "grp_truncated", ShortID: 333, ConvType: 2},
	})
	if err != nil {
		t.Fatalf("GetConversationInfoList error: %v", err)
	}
	if len(infos) != 3 {
		t.Fatalf("expected 3 infos, got %d", len(infos))
	}
	if infos[0].MembersPartial || infos[0].CoreInfo.Name != "24人活跃群" || infos[0].CoreInfo.OwnerUID != "10001" {
		t.Fatalf("unexpected complete group info: %+v", infos[0])
	}
	if !infos[1].MembersPartial || !infos[1].MembersHasMore {
		t.Fatalf("expected grp_has_more to have MembersPartial=true, got %+v", infos[1])
	}
	if !infos[2].MembersPartial || infos[2].MemberCount != 50 || len(infos[2].Participants) != 1 {
		t.Fatalf("expected grp_truncated to have MembersPartial=true when len(f6.f1)<f7, got %+v", infos[2])
	}
}

func TestClient_GetByConversation_FullMessageBodyAndRecallAndRef(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/message/get_by_conversation" {
			w.WriteHeader(404)
			return
		}
		mNormal := buildTestMessageProto("0:1:100:200", 1, 7600001001, 1775001001000, 90001, 7, 100,
			`{"aweType":700,"text":"今晚吃火锅"}`,
			nil, 1775001001000, 1775001009999, "SEC_100",
			7600001000, `{"content":"去哪吃","nickname":"Bob"}`)
		mRecalled := buildTestMessageProto("0:1:100:200", 1, 7600001002, 1775001002000, 90001, 7, 100,
			`{"aweType":700,"text":"已撤回原文本"}`,
			map[string]string{"s:is_recalled": "true", "s:recall_uid": "100"},
			1775001002000, 1775001005000, "SEC_100", 0, "")
		payload := ConcatBytes(
			EncodeBytesField(1, mNormal),
			EncodeBytesField(1, mRecalled),
			EncodeVarintField(2, 1775001000000),
			EncodeVarintField(3, 0),
		)
		_, _ = w.Write(buildTestIMResponse(301, 1, 0, "", payload))
	}))
	defer srv.Close()

	c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, CookieHeader: "sessionid=abc", DisableThrottle: true})
	resp, err := c.GetByConversation(context.Background(), "0:1:100:200", 90001, 0, 50)
	if err != nil {
		t.Fatalf("GetByConversation error: %v", err)
	}
	if len(resp.Messages) != 2 || resp.HasMore || resp.NextCursor != 1775001000000 {
		t.Fatalf("unexpected resp: %+v", resp)
	}
	m0 := resp.Messages[0]
	if m0.IsRecalled || m0.VersionMS != 1775001009999 || m0.RefMsg == nil || m0.RefMsg.ServerID != "7600001000" || m0.RefMsg.Nickname != "Bob" {
		t.Fatalf("unexpected m0: %+v", m0)
	}
	m1 := resp.Messages[1]
	if !m1.IsRecalled {
		t.Fatalf("expected m1.IsRecalled=true from f9 ext, got false")
	}
}

func TestClient_BatchUserInfo_ChunksBy20(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/aweme/v1/web/im/user/info/" {
			w.WriteHeader(404)
			return
		}
		calls.Add(1)
		_ = r.ParseForm()
		var ids []string
		if err := json.Unmarshal([]byte(r.FormValue("sec_user_ids")), &ids); err != nil {
			t.Errorf("invalid sec_user_ids form: %v", err)
			w.WriteHeader(400)
			return
		}
		if len(ids) > 20 {
			t.Errorf("batch size %d exceeded max 20", len(ids))
		}
		var data []map[string]any
		for _, sid := range ids {
			data = append(data, map[string]any{
				"uid":          "u_" + sid,
				"sec_uid":      sid,
				"nickname":     "Nick " + sid,
				"avatar_thumb": map[string]any{"url_list": []string{"https://p3-pc.douyinpic.com/" + sid + ".jpg"}},
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status_code": 0, "data": data})
	}))
	defer srv.Close()

	secUIDs := make([]string, 45)
	for i := range secUIDs {
		secUIDs[i] = fmt.Sprintf("SEC_%02d", i)
	}
	c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, CookieHeader: "sessionid=abc", DisableThrottle: true})
	users, err := c.BatchUserInfo(context.Background(), secUIDs)
	if err != nil {
		t.Fatalf("BatchUserInfo error: %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected 3 HTTP batch calls (20+20+5), got %d", calls.Load())
	}
	if len(users) != 45 {
		t.Fatalf("expected 45 users, got %d", len(users))
	}
}

func TestClient_Throttle(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status_code":0,"user":{"uid":"1","sec_uid":"S1","nickname":"N"}}`))
	}))
	defer srv.Close()

	c := NewClient(Config{
		BaseURL:      srv.URL,
		IMAPIBaseURL: srv.URL,
		CookieHeader: "sessionid=abc",
		Throttle:     50 * time.Millisecond,
	})
	start := time.Now()
	for range 3 {
		if _, err := c.ProfileSelf(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed < 90*time.Millisecond {
		t.Fatalf("throttle did not space 3 requests by 50ms each: elapsed=%v", elapsed)
	}
}

func TestNormalizeMessage_AllAweTypesAndContracts(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	t.Run("text with quote and UTF-8 TextBytes", func(t *testing.T) {
		raw := RawMessage{
			ServerID:    "101",
			ConvID:      "0:1:1:2",
			TimestampMS: 1775000000000,
			RawContent:  `{"aweType":700,"text":"吃火锅!"}`,
			Visible:     true,
			RefMsg:      &RefMessage{ServerID: "100", Nickname: "Bob", Content: "晚上吃啥"},
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeText || nm.Content != "吃火锅!" || nm.TextBytes != len("吃火锅!") || nm.ReplyToID != "100" {
			t.Fatalf("unexpected normalized text: %+v", nm)
		}
		var pl struct {
			Quote *content.Quote `json:"quote"`
		}
		if err := json.Unmarshal(nm.Payload, &pl); err != nil || pl.Quote == nil || pl.Quote.MessageID != "100" || pl.Quote.SenderName != "Bob" {
			t.Fatalf("expected standard quote payload, got %s (err=%v)", string(nm.Payload), err)
		}
	})

	t.Run("encrypted image 2702 extracts skey and valid media:// TypeID", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "102",
			ConvID:     "0:1:1:2",
			Visible:    true,
			RawContent: `{"aweType":2702,"resource_url":{"origin_url_list":["https://p3-sign.douyinpic.com/img.enc"],"skey":"00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff","width":800,"height":600}}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeImage || len(nm.Media) != 1 || len(nm.MediaAssets) != 1 {
			t.Fatalf("unexpected image: type=%s media=%d assets=%d", nm.Type, len(nm.Media), len(nm.MediaAssets))
		}
		ref, err := mediaref.Parse(nm.Media[0].URL)
		if err != nil || !id.ValidTypeID(ref.FileID, "file") {
			t.Fatalf("invalid media ref %q: %v", nm.Media[0].URL, err)
		}
		if nm.MediaAssets[0].SKey == "" || nm.MediaAssets[0].Kind != "image" {
			t.Fatalf("expected extracted skey & kind=image, got %+v", nm.MediaAssets[0])
		}
	})

	t.Run("voice with durationMs", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "103",
			Visible:    true,
			RawContent: `{"aweType":0,"duration":4321,"resource_url":{"url_list":["https://sf3-cdn.bytedance.com/v.mpeg"]}}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeVoice || len(nm.Media) != 1 || nm.Media[0].DurationMilliseconds != 4321 {
			t.Fatalf("unexpected voice: %+v", nm)
		}
	})

	t.Run("video with poster thumbnail and durationMs", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "104",
			Visible:    true,
			RawContent: `{"aweType":0,"duration":12.5,"video":{"vid":"v0300fg1"},"poster":{"origin_url_list":["https://p3-sign.douyinpic.com/poster.enc"],"skey":"00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"}}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeVideo || len(nm.Media) != 1 || nm.Media[0].DurationMilliseconds != 12500 || nm.Media[0].Thumbnail == "" {
			t.Fatalf("unexpected video: %+v", nm)
		}
	})

	t.Run("sticker 501", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "105",
			Visible:    true,
			RawContent: `{"aweType":501,"display_name":"大笑","url":{"url_list":["https://p3-pc.douyinpic.com/st.webp"]}}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeSticker || nm.Content != "[大笑]" || len(nm.Media) != 1 {
			t.Fatalf("unexpected sticker: %+v", nm)
		}
	})

	t.Run("share video link 11054 populates content.Link and payload.douyin", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "106",
			Visible:    true,
			RawContent: `{"aweType":11054,"itemId":"7621871259345866085","content_title":"超赞视频","content_name":"创作者A","cover_url":{"url_list":["https://p3-pc.douyinpic.com/c.jpg"]}}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeLink {
			t.Fatalf("type=%s want link", nm.Type)
		}
		var pl struct {
			Link   *content.Link  `json:"link"`
			Douyin map[string]any `json:"douyin"`
		}
		if err := json.Unmarshal(nm.Payload, &pl); err != nil || pl.Link == nil || pl.Link.Source != "抖音" || pl.Link.Title != "超赞视频" || pl.Douyin["itemId"] != "7621871259345866085" {
			t.Fatalf("unexpected link payload: %s", string(nm.Payload))
		}
	})

	t.Run("contact card populates content.Contact and payload.douyin", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "107",
			Visible:    true,
			RawContent: `{"aweType":0,"name":"张三","uid":"999","sec_uid":"SEC_999","avatar_thumb":{"url_list":["https://p3-pc.douyinpic.com/a.jpg"]}}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeContact {
			t.Fatalf("type=%s want contact", nm.Type)
		}
		var pl struct {
			Contact *content.Contact `json:"contact"`
			Douyin  map[string]any   `json:"douyin"`
		}
		if err := json.Unmarshal(nm.Payload, &pl); err != nil || pl.Contact == nil || pl.Contact.Name != "张三" || pl.Douyin["secUid"] != "SEC_999" {
			t.Fatalf("unexpected contact payload: %s", string(nm.Payload))
		}
	})

	t.Run("forward 13600 populates content.Forward and inline Submessages", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "108",
			Visible:    true,
			RawContent: `{"aweType":13600,"title":"群聊记录","list_content":["Alice: 你好","Bob: 收到"],"msg_ids":[{"msg_id":1},{"msg_id":2}]}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeForward || len(nm.Submessages) != 2 {
			t.Fatalf("unexpected forward: type=%s subs=%d", nm.Type, len(nm.Submessages))
		}
		var pl struct {
			Forward *content.Forward `json:"forward"`
		}
		if err := json.Unmarshal(nm.Payload, &pl); err != nil || pl.Forward == nil || pl.Forward.Title != "群聊记录" {
			t.Fatalf("unexpected forward payload: %s", string(nm.Payload))
		}
	})

	t.Run("recall via f9 ext variants", func(t *testing.T) {
		for i, ext := range []map[string]string{
			{"s:is_recalled": "true"},
			{"s:is_recalled": "1"},
			{"s:is_recalled": "yes", "s:recall_uid": "12345"},
		} {
			raw := RawMessage{
				ServerID:   fmt.Sprintf("20%d", i),
				Visible:    true,
				RawContent: `{"aweType":700,"text":"secret"}`,
				Ext:        ext,
			}
			nm := NormalizeMessage(raw, alloc)
			if !nm.IsRecalled || nm.Type != model.MessageTypeRecall {
				t.Fatalf("case %d: expected recall, got isRecalled=%v type=%s", i, nm.IsRecalled, nm.Type)
			}
		}
	})

	t.Run("system template rendering", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "109",
			Visible:    true,
			RawContent: `{"aweType":126,"tips":"{{1}}关注了你","template":[{"key":1,"name":"小明"}]}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeSystem || nm.Content != "小明关注了你" {
			t.Fatalf("unexpected system msg: type=%s content=%q", nm.Type, nm.Content)
		}
	})

	t.Run("invisible and control 50001/50002", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "110",
			TypeCode:   50002,
			RawContent: `{}`,
			Ext:        map[string]string{"s:invisible": "true", "s:target_server_message_id": "777"},
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Visible || nm.TargetServerID != "777" {
			t.Fatalf("expected Visible=false & TargetServerID=777, got %+v", nm)
		}
	})

	t.Run("unknown aweType gracefully falls back to other with raw_json", func(t *testing.T) {
		rawJSON := `{"aweType":999999,"mystery_field":"abc"}`
		raw := RawMessage{
			ServerID:   "111",
			Visible:    true,
			RawContent: rawJSON,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeOther || nm.RawJSON != rawJSON || nm.TextBytes != 0 {
			t.Fatalf("expected type=other, TextBytes=0, and preserved raw_json, got type=%s bytes=%d raw=%q", nm.Type, nm.TextBytes, nm.RawJSON)
		}
	})
}

func TestM5_RawTextPreservedAndTextBytesTextOnly(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	// Leading/trailing spaces and newline must be preserved verbatim
	nm := NormalizeMessage(RawMessage{
		ServerID:   "301",
		Visible:    true,
		RawContent: `{"aweType":700,"text":"  吃火锅\n"}`,
	}, alloc)
	if nm.Type != model.MessageTypeText || nm.Content != "  吃火锅\n" || nm.TextBytes != 12 {
		t.Fatalf("text trimmed unexpectedly: type=%s content=%q bytes=%d want 12", nm.Type, nm.Content, nm.TextBytes)
	}

	// Whitespace-only text stays text, not other
	nmSpace := NormalizeMessage(RawMessage{
		ServerID:   "302",
		Visible:    true,
		RawContent: `{"aweType":700,"text":"   "}`,
	}, alloc)
	if nmSpace.Type != model.MessageTypeText || nmSpace.Content != "   " || nmSpace.TextBytes != 3 {
		t.Fatalf("whitespace text misclassified: type=%s content=%q bytes=%d", nmSpace.Type, nmSpace.Content, nmSpace.TextBytes)
	}

	// Non-text placeholders (image, voice, forward, recall) must have TextBytes == 0
	nonTextCases := []struct {
		name string
		raw  RawMessage
	}{
		{"image", RawMessage{ServerID: "303", Visible: true, RawContent: `{"aweType":2702,"resource_url":{"origin_url_list":["https://p3-sign.douyinpic.com/a.enc"],"skey":"00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"}}`}},
		{"voice", RawMessage{ServerID: "304", Visible: true, RawContent: `{"aweType":0,"duration":2000,"resource_url":{"url_list":["https://sf3-cdn.bytedance.com/v.mpeg"]}}`}},
		{"forward", RawMessage{ServerID: "305", Visible: true, RawContent: `{"aweType":13600,"title":"群聊记录","list_content":["A: hi"]}`}},
		{"recall", RawMessage{ServerID: "306", Visible: true, RawContent: `{"aweType":700,"text":"hi"}`, Ext: map[string]string{"s:is_recalled": "true"}}},
	}
	for _, tc := range nonTextCases {
		got := NormalizeMessage(tc.raw, alloc)
		if got.TextBytes != 0 {
			t.Errorf("%s: expected TextBytes=0, got %d (content=%q)", tc.name, got.TextBytes, got.Content)
		}
	}
}

func TestM6_RateLimitClassifiedAsDegradedNotAuthExpired(t *testing.T) {
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			// HTTP 403 with Retry-After + rate limit message -> Degraded
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"message":"rate limit exceeded, try later"}`))
		case 2:
			// Web status_code=429 with "session rate limit exceeded" -> Degraded
			_, _ = w.Write([]byte(`{"status_code":429,"status_msg":"session rate limit exceeded"}`))
		case 3:
			// IM f3=429 with "login rate limit exceeded" -> Degraded
			_, _ = w.Write(buildTestIMResponse(200, 1, 429, "login rate limit exceeded", nil))
		case 4:
			// HTTP 200 status_code=0 but missing user object -> Degraded, not AuthExpired
			_, _ = w.Write([]byte(`{"status_code":0}`))
		case 5:
			// Genuine HTTP 401 -> AuthExpired
			w.WriteHeader(http.StatusUnauthorized)
		case 6:
			// HTTP 403 with explicit Web JSON status_code=429 (no Retry-After, no message) -> Degraded
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"status_code":429}`))
		case 7:
			// HTTP 403 with explicit IM Protobuf f3=429 (empty desc) -> Degraded
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write(buildTestIMResponse(200, 1, 429, "", nil))
		case 8:
			// Plain HTTP 403 without 429 or rate-limit hint -> AuthExpired
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"status_code":8}`))
		}
	}))
	defer srv.Close()

	c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, CookieHeader: "sessionid=abc", DisableThrottle: true})

	mode.Store(1)
	if _, err := c.ProfileSelf(context.Background()); !errors.Is(err, ErrDegraded) || errors.Is(err, ErrAuthExpired) {
		t.Fatalf("403+Retry-After err=%v want ErrDegraded", err)
	}
	mode.Store(2)
	if _, err := c.ProfileSelf(context.Background()); !errors.Is(err, ErrDegraded) || errors.Is(err, ErrAuthExpired) {
		t.Fatalf("web 429 session rate limit err=%v want ErrDegraded", err)
	}
	mode.Store(3)
	if _, err := c.GetByUser(context.Background(), 2, 1, 50); !errors.Is(err, ErrDegraded) || errors.Is(err, ErrAuthExpired) {
		t.Fatalf("IM 429 login rate limit err=%v want ErrDegraded", err)
	}
	mode.Store(4)
	if _, err := c.ProfileSelf(context.Background()); !errors.Is(err, ErrDegraded) || errors.Is(err, ErrAuthExpired) {
		t.Fatalf("empty status_code=0 profile err=%v want ErrDegraded", err)
	}
	mode.Store(5)
	if _, err := c.ProfileSelf(context.Background()); !errors.Is(err, ErrAuthExpired) {
		t.Fatalf("HTTP 401 err=%v want ErrAuthExpired", err)
	}
	mode.Store(6)
	if _, err := c.ProfileSelf(context.Background()); !errors.Is(err, ErrDegraded) || errors.Is(err, ErrAuthExpired) {
		t.Fatalf("HTTP 403 + JSON status_code=429 err=%v want ErrDegraded", err)
	}
	mode.Store(7)
	if _, err := c.GetByUser(context.Background(), 2, 1, 50); !errors.Is(err, ErrDegraded) || errors.Is(err, ErrAuthExpired) {
		t.Fatalf("HTTP 403 + IM f3=429 err=%v want ErrDegraded", err)
	}
	mode.Store(8)
	if _, err := c.ProfileSelf(context.Background()); !errors.Is(err, ErrAuthExpired) {
		t.Fatalf("HTTP 403 + status_code=8 err=%v want ErrAuthExpired", err)
	}
}

func TestM7_StableSourceKeySurvivesSignedURLRotation(t *testing.T) {
	allocated := map[string]string{}
	alloc := func(sourceKey string) string {
		if fid, ok := allocated[sourceKey]; ok {
			return fid
		}
		fid := id.NewTypeID("file")
		allocated[sourceKey] = fid
		return fid
	}

	// Same encrypted image with same oid, rotated query signature -> MUST reuse identical file_id!
	img1 := NormalizeMessage(RawMessage{
		ServerID:   "501",
		Visible:    true,
		RawContent: `{"aweType":2702,"resource_url":{"oid":"tos-oid-stable-1","origin_url_list":["https://p3-sign.douyinpic.com/img.enc?x-expires=100&sig=abc"],"skey":"00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"}}`,
	}, alloc)
	img2 := NormalizeMessage(RawMessage{
		ServerID:   "501",
		Visible:    true,
		RawContent: `{"aweType":2702,"resource_url":{"oid":"tos-oid-stable-1","origin_url_list":["https://p3-sign.douyinpic.com/img.enc?x-expires=999&sig=xyz"],"skey":"00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"}}`,
	}, alloc)
	if img1.MediaAssets[0].FileID != img2.MediaAssets[0].FileID {
		t.Fatalf("signed URL rotation changed file_id: %s vs %s", img1.MediaAssets[0].FileID, img2.MediaAssets[0].FileID)
	}
	if img2.MediaAssets[0].OriginURL != "https://p3-sign.douyinpic.com/img.enc?x-expires=999&sig=xyz" {
		t.Fatalf("expected updated OriginURL, got %s", img2.MediaAssets[0].OriginURL)
	}

	// Image without oid, same path with rotated query signature -> MUST reuse identical file_id!
	noOID1 := NormalizeMessage(RawMessage{
		ServerID:   "502",
		Visible:    true,
		RawContent: `{"aweType":2702,"resource_url":{"origin_url_list":["https://p3-sign.douyinpic.com/path/a.enc?sig=111"]}}`,
	}, alloc)
	noOID2 := NormalizeMessage(RawMessage{
		ServerID:   "502",
		Visible:    true,
		RawContent: `{"aweType":2702,"resource_url":{"origin_url_list":["https://p3-sign.douyinpic.com/path/a.enc?sig=222"]}}`,
	}, alloc)
	if noOID1.MediaAssets[0].FileID != noOID2.MediaAssets[0].FileID {
		t.Fatalf("query signature rotation without oid changed file_id: %s vs %s", noOID1.MediaAssets[0].FileID, noOID2.MediaAssets[0].FileID)
	}

	// Distinct resource (different path/oid) -> MUST get distinct file_id!
	diffImg := NormalizeMessage(RawMessage{
		ServerID:   "503",
		Visible:    true,
		RawContent: `{"aweType":2702,"resource_url":{"oid":"tos-oid-stable-2","origin_url_list":["https://p3-sign.douyinpic.com/other.enc?sig=abc"]}}`,
	}, alloc)
	if diffImg.MediaAssets[0].FileID == img1.MediaAssets[0].FileID {
		t.Fatalf("distinct image unexpectedly reused file_id %s", diffImg.MediaAssets[0].FileID)
	}

	// Stickers differentiated only by query id must NOT collide, while signature rotation on same id MUST reuse file_id!
	st1a := NormalizeMessage(RawMessage{
		ServerID:   "505",
		Visible:    true,
		RawContent: `{"aweType":501,"display_name":"S1","url":{"url_list":["https://p3-pc.douyinpic.com/sticker?id=1&sig=s1&x-expires=100"]}}`,
	}, alloc)
	st1b := NormalizeMessage(RawMessage{
		ServerID:   "506",
		Visible:    true,
		RawContent: `{"aweType":501,"display_name":"S1","url":{"url_list":["https://p3-pc.douyinpic.com/sticker?x-expires=999&sig=s2&id=1"]}}`,
	}, alloc)
	st2 := NormalizeMessage(RawMessage{
		ServerID:   "507",
		Visible:    true,
		RawContent: `{"aweType":501,"display_name":"S2","url":{"url_list":["https://p3-pc.douyinpic.com/sticker?id=2&sig=s1"]}}`,
	}, alloc)
	if st1a.MediaAssets[0].FileID != st1b.MediaAssets[0].FileID {
		t.Fatalf("same sticker id=1 with rotated sig should reuse file_id: %s vs %s", st1a.MediaAssets[0].FileID, st1b.MediaAssets[0].FileID)
	}
	if st1a.MediaAssets[0].FileID == st2.MediaAssets[0].FileID {
		t.Fatalf("distinct stickers id=1 vs id=2 collided on same file_id %s", st1a.MediaAssets[0].FileID)
	}

	// Large numeric itemId precision check (64-bit integer must not lose precision via float64)
	share := NormalizeMessage(RawMessage{
		ServerID:   "504",
		Visible:    true,
		RawContent: `{"aweType":11054,"itemId":7621871259345866085,"content_title":"高精度ID"}`,
	}, alloc)
	var pl struct {
		Link   *content.Link  `json:"link"`
		Douyin map[string]any `json:"douyin"`
	}
	if err := json.Unmarshal(share.Payload, &pl); err != nil || pl.Douyin["itemId"] != "7621871259345866085" || pl.Link.URL != "https://www.douyin.com/video/7621871259345866085" {
		t.Fatalf("numeric itemId lost precision: payload=%s", string(share.Payload))
	}
}

type blockingRoundTripper struct {
	mu           sync.Mutex
	calls        int
	req1Received chan struct{}
	releaseReq1  chan struct{}
	seenCookies  []string
}

func (b *blockingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	b.mu.Lock()
	b.calls++
	callNum := b.calls
	b.seenCookies = append(b.seenCookies, req.Header.Get("Cookie"))
	b.mu.Unlock()

	if callNum == 1 {
		close(b.req1Received)
		<-b.releaseReq1
		h := make(http.Header)
		h.Add("Set-Cookie", "ttwid=LATE_STALE_TTWID; Domain=.douyin.com; Path=/")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     h,
			Body:       io.NopCloser(strings.NewReader(`{"status_code":0,"user":{"uid":"10001","sec_uid":"SEC_1","nickname":"Alice"}}`)),
			Request:    req,
		}, nil
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"status_code":0,"user":{"uid":"10001","sec_uid":"SEC_1","nickname":"Alice"}}`)),
		Request:    req,
	}, nil
}

func TestM2_LateSetCookieFromOldGenerationDroppedBeforeEnteringJar(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	mgr := auth.NewManager(dir)
	defer mgr.Close()
	if _, err := mgr.SavePrepared(ctx, map[string]string{"sessionid": "GEN1_SESSION", "ttwid": "GEN1_TTWID"}, "", nil); err != nil {
		t.Fatal(err)
	}

	rt := &blockingRoundTripper{
		req1Received: make(chan struct{}),
		releaseReq1:  make(chan struct{}),
	}
	hc := &http.Client{Jar: mgr.Jar(), Transport: rt}
	c := NewClient(Config{
		HTTPClient:      hc,
		DisableThrottle: true,
	})

	// 1. Start ProfileSelf under gen 1
	req1Done := make(chan error, 1)
	go func() {
		_, err := c.ProfileSelf(ctx)
		req1Done <- err
	}()
	select {
	case <-rt.req1Received:
	case <-time.After(3 * time.Second):
		t.Fatal("req1 did not reach transport")
	}

	// 2. Hot-import gen 2 while req1 is in flight
	if _, err := mgr.SavePrepared(ctx, map[string]string{"sessionid": "GEN2_SESSION", "ttwid": "GEN2_TTWID"}, "", nil); err != nil {
		t.Fatal(err)
	}

	// 3. Release late gen-1 response containing Set-Cookie: ttwid=LATE_STALE_TTWID
	close(rt.releaseReq1)
	if err := <-req1Done; err != nil {
		t.Fatalf("req1 ProfileSelf error: %v", err)
	}

	// 4. FlushPending must NOT write LATE_STALE_TTWID to disk
	if _, err := mgr.FlushPending(ctx); err != nil {
		t.Fatalf("FlushPending error: %v", err)
	}
	cur := mgr.Current()
	if cur.Generation != 2 || cur.Cookies["sessionid"] != "GEN2_SESSION" || cur.Cookies["ttwid"] != "GEN2_TTWID" {
		t.Fatalf("late Set-Cookie polluted current creds: gen=%d ttwid=%q", cur.Generation, cur.Cookies["ttwid"])
	}

	// 5. Next HTTP request MUST carry GEN2_TTWID, NEVER LATE_STALE_TTWID
	if _, err := c.ProfileSelf(ctx); err != nil {
		t.Fatalf("req2 ProfileSelf error: %v", err)
	}
	rt.mu.Lock()
	req2Cookie := rt.seenCookies[1]
	rt.mu.Unlock()
	if strings.Contains(req2Cookie, "LATE_STALE_TTWID") || !strings.Contains(req2Cookie, "GEN2_TTWID") {
		t.Fatalf("req2 sent stale cookie: %q", req2Cookie)
	}
}

func TestM2_R2_LateSetCookieAfterClearAndReimportGen1Dropped(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	mgr := auth.NewManager(dir)
	defer mgr.Close()
	if _, err := mgr.SavePrepared(ctx, map[string]string{"sessionid": "OLD_GEN1_SESSION", "ttwid": "OLD_GEN1_TTWID"}, "", nil); err != nil {
		t.Fatal(err)
	}

	rt := &blockingRoundTripper{
		req1Received: make(chan struct{}),
		releaseReq1:  make(chan struct{}),
	}
	hc := &http.Client{Jar: mgr.Jar(), Transport: rt}
	c := NewClient(Config{
		HTTPClient:      hc,
		DisableThrottle: true,
	})

	// 1. Start ProfileSelf under gen=1 (epoch=1)
	req1Done := make(chan error, 1)
	go func() {
		_, err := c.ProfileSelf(ctx)
		req1Done <- err
	}()
	select {
	case <-rt.req1Received:
	case <-time.After(3 * time.Second):
		t.Fatal("req1 did not reach transport")
	}

	// 2. Clear and re-import fresh credentials (disk generation resets to 1, but epoch advances!)
	if err := mgr.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	saved, err := mgr.SavePrepared(ctx, map[string]string{"sessionid": "NEW_GEN1_SESSION", "ttwid": "NEW_GEN1_TTWID"}, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Generation != 1 {
		t.Fatalf("expected post-Clear Save generation=1, got %d", saved.Generation)
	}

	// 3. Release late response from pre-Clear gen=1 carrying Set-Cookie: ttwid=LATE_STALE_TTWID
	close(rt.releaseReq1)
	if err := <-req1Done; err != nil {
		t.Fatalf("req1 error: %v", err)
	}

	// 4. FlushPending must NOT write LATE_STALE_TTWID to disk
	if _, err := mgr.FlushPending(ctx); err != nil {
		t.Fatalf("FlushPending error: %v", err)
	}
	mgrCheck := auth.NewManager(dir)
	defer mgrCheck.Close()
	diskCreds, err := mgrCheck.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if diskCreds.Generation != 1 || diskCreds.Cookies["sessionid"] != "NEW_GEN1_SESSION" || diskCreds.Cookies["ttwid"] != "NEW_GEN1_TTWID" {
		t.Fatalf("late pre-Clear Set-Cookie polluted post-Clear disk creds: gen=%d ttwid=%q", diskCreds.Generation, diskCreds.Cookies["ttwid"])
	}

	// 5. Next HTTP request must carry NEW_GEN1_TTWID, NEVER LATE_STALE_TTWID
	if _, err := c.ProfileSelf(ctx); err != nil {
		t.Fatalf("req2 error: %v", err)
	}
	rt.mu.Lock()
	req2Cookie := rt.seenCookies[1]
	rt.mu.Unlock()
	if strings.Contains(req2Cookie, "LATE_STALE_TTWID") || !strings.Contains(req2Cookie, "NEW_GEN1_TTWID") {
		t.Fatalf("req2 sent stale pre-Clear cookie: %q", req2Cookie)
	}
}

func TestNormalizeMessage_VisibilityAndRealMessageTypes(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }
	const selfUID = "10000000001"

	t.Run("DetectVisibleForUser handles UID allowlist and denylist", func(t *testing.T) {
		if DetectVisibleForUser(7, map[string]string{"s:visible": "10000000002"}, selfUID) {
			t.Fatal("expected s:visible without selfUID to be invisible")
		}
		if !DetectVisibleForUser(7, map[string]string{"s:visible": "10000000002," + selfUID}, selfUID) {
			t.Fatal("expected s:visible containing selfUID to be visible")
		}
		if !DetectVisibleForUser(7, map[string]string{"s:visible": "0"}, selfUID) {
			t.Fatal("expected s:visible=0 (broadcast/all) to remain visible")
		}
		if DetectVisibleForUser(7, map[string]string{"s:invisible": "10000000003," + selfUID}, selfUID) {
			t.Fatal("expected s:invisible containing selfUID to be invisible")
		}
		if !DetectVisibleForUser(7, map[string]string{"s:invisible": "10000000003"}, selfUID) {
			t.Fatal("expected s:invisible without selfUID to remain visible")
		}
	})

	t.Run("server-filtered empty notices become invisible", func(t *testing.T) {
		cases := []struct {
			name    string
			selfUID string
			ext     map[string]string
		}{
			{
				name:    "s:visible other uid with selfUID",
				selfUID: selfUID,
				ext: map[string]string{
					"a:biz":                    "aweme_im_script_private_chat_temp_con",
					"a:is_server":              "true",
					"s:do_not_increase_unread": "true",
					"s:visible":                "10000000002",
				},
			},
			{
				name:    "s:invisible includes selfUID",
				selfUID: selfUID,
				ext: map[string]string{
					"a:biz":       "aweme_im_group_chat_notice",
					"a:is_server": "true",
					"s:invisible": "10000000003," + selfUID,
				},
			},
			{
				name:    "empty server notice even without selfUID",
				selfUID: "",
				ext: map[string]string{
					"a:biz":       "aweme_im_group_chat_notice",
					"a:is_server": "true",
					"s:visible":   "10000000002",
				},
			},
		}
		for _, tc := range cases {
			nm := NormalizeMessageWithSelf(RawMessage{
				ServerID:   "inv_1",
				RawContent: "",
				Ext:        tc.ext,
			}, tc.selfUID, alloc)
			if nm.Visible {
				t.Errorf("%s: expected Visible=false, got true (type=%s content=%q)", tc.name, nm.Type, nm.Content)
			}
		}
	})

	t.Run("recalled message with empty content and s:visible=0 stays visible", func(t *testing.T) {
		nm := NormalizeMessageWithSelf(RawMessage{
			ServerID:   "rec_1",
			RawContent: "",
			Ext: map[string]string{
				"s:is_recalled": "true",
				"s:recall_role": "0",
				"s:visible":     "0",
			},
		}, selfUID, alloc)
		if !nm.Visible || nm.Type != model.MessageTypeRecall || nm.Content != "撤回了一条消息" {
			t.Fatalf("expected visible recall, got visible=%v type=%s content=%q", nm.Visible, nm.Type, nm.Content)
		}
	})

	t.Run("aweType 100140 locale_resources group system notice", func(t *testing.T) {
		rawBoth := RawMessage{
			ServerID: "sys_100140_1",
			RawContent: `{
				"aweType": 100140,
				"active_users": [{"uid": 101, "nickname": "张三"}],
				"passive_users": [{"uid": 102, "nickname": "李四"}, {"uid": 103, "nickname": "王五"}],
				"locale_resources": [{"lang": "zh-Hans", "text": "{1}通过{0}分享的二维码加入群聊"}]
			}`,
			Ext: map[string]string{"s:visible": selfUID},
		}
		nm := NormalizeMessageWithSelf(rawBoth, selfUID, alloc)
		if !nm.Visible || nm.Type != model.MessageTypeSystem || nm.Content != "李四、王五通过张三分享的二维码加入群聊" || nm.TextBytes != 0 {
			t.Fatalf("unexpected 100140 normalization: visible=%v type=%s content=%q textBytes=%d", nm.Visible, nm.Type, nm.Content, nm.TextBytes)
		}

		rawSelf := RawMessage{
			ServerID: "sys_100140_2",
			RawContent: `{
				"aweType": 100140,
				"active_users": [{"uid": 10000000001, "nickname": "自己"}],
				"passive_users": [{"uid": 102, "nickname": "李四"}],
				"locale_resources": [{"lang": "zh-Hans", "text": "{1}通过你分享的二维码加入群聊"}]
			}`,
			Ext: map[string]string{"s:visible": selfUID},
		}
		nm2 := NormalizeMessageWithSelf(rawSelf, selfUID, alloc)
		if !nm2.Visible || nm2.Type != model.MessageTypeSystem || nm2.Content != "李四通过你分享的二维码加入群聊" {
			t.Fatalf("unexpected 100140 self normalization: visible=%v type=%s content=%q", nm2.Visible, nm2.Type, nm2.Content)
		}
	})

	t.Run("encrypted image without aweType field", func(t *testing.T) {
		rawImg := RawMessage{
			ServerID: "img_no_awe",
			RawContent: `{
				"cover_height": 1200,
				"cover_width": 900,
				"fileName": "photo.jpg",
				"height": 1200,
				"width": 900,
				"resource_url": {
					"oid": "oid_no_awe_1",
					"origin_url_list": ["https://p3-sign.douyinpic.com/img.enc"],
					"large_url_list": ["https://p3-sign.douyinpic.com/img_large.enc"],
					"skey": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
				}
			}`,
		}
		nm := NormalizeMessageWithSelf(rawImg, selfUID, alloc)
		if !nm.Visible || nm.Type != model.MessageTypeImage || nm.Content != "[图片]" || len(nm.Media) != 1 || len(nm.MediaAssets) != 1 {
			t.Fatalf("expected encrypted image without aweType to normalize as image, got visible=%v type=%s content=%q media=%d assets=%d",
				nm.Visible, nm.Type, nm.Content, len(nm.Media), len(nm.MediaAssets))
		}
		if nm.MediaAssets[0].SKey == "" || nm.Media[0].Width != 900 || nm.Media[0].Height != 1200 {
			t.Fatalf("expected skey and dimensions preserved, got asset=%+v media=%+v", nm.MediaAssets[0], nm.Media[0])
		}
	})

	t.Run("redpacket aweType 0 message", func(t *testing.T) {
		rawRP := RawMessage{
			ServerID: "rp_1",
			RawContent: `{
				"aweType": 0,
				"cover_id": "1",
				"cover_sub_title": "抖音红包",
				"order_no": "ORD123456",
				"redpacket_type": 1,
				"title": "恭喜发财，大吉大利"
			}`,
			Ext: map[string]string{"a:biz": "aweme_im_red_packet_send"},
		}
		nm := NormalizeMessageWithSelf(rawRP, selfUID, alloc)
		if !nm.Visible || nm.Type != model.MessageTypeOther || nm.Content != "[红包] 恭喜发财，大吉大利" || nm.TextBytes != 0 {
			t.Fatalf("unexpected redpacket normalization: visible=%v type=%s content=%q textBytes=%d", nm.Visible, nm.Type, nm.Content, nm.TextBytes)
		}
		if !strings.Contains(string(nm.Payload), `"kind":"redpacket"`) {
			t.Fatalf("expected douyin.kind=redpacket in payload, got %s", string(nm.Payload))
		}
	})
}
