package douyin

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
)

func TestBugB_RecallControlVsRecalledTarget(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	t.Run("recalled_target_awe703_is_visible_recall", func(t *testing.T) {
		for _, extKey := range []string{"s:is_recalled", "s:recalled"} {
			protoBytes := buildTestMessageProto(
				"0:1:1001:2002", 1, 7600000162, 1775000001000000, 90001, 7, 1001,
				`{"aweType":703,"text":"sent text"}`,
				map[string]string{extKey: "true", "s:recall_uid": "1001"},
				1775000001000, 1775000002000, "SEC_1001", 0, "",
			)
			raw, ok := ParseMessageBody(protoBytes)
			if !ok {
				t.Fatalf("ParseMessageBody failed for %s", extKey)
			}
			nm := NormalizeMessageWithSelf(raw, "1001", alloc)
			if !nm.Visible || !nm.IsRecalled || nm.Type != model.MessageTypeRecall || nm.AweType != 703 {
				t.Fatalf("%s: expected visible recall target awe=703, got visible=%v isRecalled=%v type=%s awe=%d",
					extKey, nm.Visible, nm.IsRecalled, nm.Type, nm.AweType)
			}
		}
	})

	t.Run("recall_control_empty_content_awe_minus1_must_be_hidden", func(t *testing.T) {
		cases := []struct {
			name     string
			typeCode uint64
			content  string
			ext      map[string]string
		}{
			{
				name:     "empty_raw_with_is_recalled_true",
				typeCode: 7,
				content:  "",
				ext:      map[string]string{"s:is_recalled": "true", "s:recall_uid": "1001"},
			},
			{
				name:     "empty_json_with_s_recalled_true",
				typeCode: 7,
				content:  "{}",
				ext:      map[string]string{"s:recalled": "true", "s:recall_uid": "1001"},
			},
			{
				name:     "empty_raw_with_s_recall_message_id",
				typeCode: 1001,
				content:  "",
				ext:      map[string]string{"s:is_recalled": "true", "s:recall_message_id": "7600000162"},
			},
			{
				name:     "empty_raw_with_recall_message_id",
				typeCode: 1001,
				content:  "",
				ext:      map[string]string{"recall_message_id": "7600000162"},
			},
			{
				name:     "control_50001_recall",
				typeCode: 50001,
				content:  "",
				ext:      map[string]string{"s:is_recalled": "true", "s:target_server_message_id": "7600000162"},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				protoBytes := buildTestMessageProto(
					"0:1:1001:2002", 1, 7600000163, 1775000002000000, 90001, tc.typeCode, 1001,
					tc.content, tc.ext, 1775000002000, 1775000002000, "SEC_1001", 0, "",
				)
				raw, ok := ParseMessageBody(protoBytes)
				if !ok {
					t.Fatalf("ParseMessageBody failed")
				}
				nm := NormalizeMessageWithSelf(raw, "1001", alloc)
				if nm.Visible {
					t.Fatalf("%s: recall control message MUST have Visible=false, got Visible=true (type=%s awe=%d)",
						tc.name, nm.Type, nm.AweType)
				}
			})
		}
	})
}

func TestBugA_NormalizeFileMessage(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }
	skey := "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

	t.Run("aweType_15001_txt_file", func(t *testing.T) {
		raw := RawMessage{
			ServerID: "7600000199",
			ConvID:   "0:1:1001:2002",
			TypeCode: 7,
			Visible:  true,
			RawContent: `{"aweType":15001,"name":"douyin-audit-test.txt","data_size":32,"md5":"d41d8cd98f00b204e9800998ecf8427e","skey":"` +
				skey + `","uri":"tos-cn-o-18249/file-key-1","format":"txt"}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeFile {
			t.Fatalf("type=%q want %q", nm.Type, model.MessageTypeFile)
		}
		if nm.Content != "[文件] douyin-audit-test.txt" {
			t.Fatalf("content=%q want %q", nm.Content, "[文件] douyin-audit-test.txt")
		}
		if len(nm.Media) != 1 {
			t.Fatalf("len(Media)=%d want 1", len(nm.Media))
		}
		m := nm.Media[0]
		if m.Type != model.MediaTypeFile || m.Name != "douyin-audit-test.txt" || m.Size != 32 || m.MIMEType != "text/plain" {
			t.Fatalf("unexpected Media[0]: %+v", m)
		}
		if len(nm.MediaAssets) != 1 {
			t.Fatalf("len(MediaAssets)=%d want 1", len(nm.MediaAssets))
		}
		a := nm.MediaAssets[0]
		if a.Kind != "file" || a.TOSKey != "tos-cn-o-18249/file-key-1" || a.SKey != skey || a.Ext != "txt" || a.OriginURL != "" {
			t.Fatalf("unexpected MediaAsset[0]: %+v", a)
		}
		if m.URL != "media://"+a.FileID+".txt" {
			t.Fatalf("Media[0].URL=%q want media://%s.txt", m.URL, a.FileID)
		}
	})

	t.Run("unnamed_and_unknown_format_fallback", func(t *testing.T) {
		raw := RawMessage{
			ServerID:   "7600000200",
			ConvID:     "0:1:1001:2002",
			TypeCode:   7,
			Visible:    true,
			RawContent: `{"aweType":15001,"data_size":1024,"skey":"` + skey + `","uri":"tos-cn-o-18249/file-key-2","format":"../bad"}`,
		}
		nm := NormalizeMessage(raw, alloc)
		if nm.Type != model.MessageTypeFile || nm.Content != "[文件]" {
			t.Fatalf("unexpected fallback: type=%q content=%q", nm.Type, nm.Content)
		}
		if len(nm.MediaAssets) != 1 || nm.MediaAssets[0].Ext != "bin" {
			t.Fatalf("expected sanitized ext=bin, got %+v", nm.MediaAssets)
		}
		if len(nm.Media) != 1 || nm.Media[0].MIMEType != "application/octet-stream" {
			t.Fatalf("expected application/octet-stream, got %+v", nm.Media)
		}
	})
}

func TestBugA_ClientResolveFileMeta(t *testing.T) {
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/aweme/v1/web/im/file/meta/" {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		q := r.URL.Query()
		if q.Get("aid") != "6383" || q.Get("device_platform") != "webapp" ||
			q.Get("conv_short_id") != "90001" || q.Get("msg_id") != "7600000199" ||
			q.Get("uri") != "tos-cn-o-18249/file-key-1" {
			t.Errorf("unexpected query params: %s", r.URL.RawQuery)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Header.Get("Referer") != "https://www.douyin.com/chat" {
			t.Errorf("unexpected Referer: %q", r.Header.Get("Referer"))
		}
		switch mode.Load() {
		case 0:
			_, _ = w.Write([]byte(`{"status_code":0,"meta":{"file_status":0,"uri":"tos-cn-o-18249/file-key-1","url_list":["https://lf3-im-files-sign.douyinstatic.com/obj/file-key-1?x-expires=999&x-signature=sig1"]}}`))
		case 1:
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"user not login"}`))
		case 2:
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer srv.Close()

	c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, CookieHeader: "sessionid=test", DisableThrottle: true})
	urls, err := c.ResolveFileMeta(context.Background(), 90001, "7600000199", "tos-cn-o-18249/file-key-1")
	if err != nil {
		t.Fatalf("ResolveFileMeta error: %v", err)
	}
	if len(urls) != 1 || urls[0] != "https://lf3-im-files-sign.douyinstatic.com/obj/file-key-1?x-expires=999&x-signature=sig1" {
		t.Fatalf("unexpected urls: %+v", urls)
	}

	mode.Store(1)
	if _, err := c.ResolveFileMeta(context.Background(), 90001, "7600000199", "tos-cn-o-18249/file-key-1"); !errors.Is(err, ErrAuthExpired) {
		t.Fatalf("expected ErrAuthExpired, got %v", err)
	}

	mode.Store(2)
	if _, err := c.ResolveFileMeta(context.Background(), 90001, "7600000199", "tos-cn-o-18249/file-key-1"); !errors.Is(err, ErrDegraded) {
		t.Fatalf("expected ErrDegraded, got %v", err)
	}
}

func encodePropertyItem(uid, createTime uint64, idempotentID, value string) []byte {
	return ConcatBytes(
		EncodeVarintField(1, uid),
		EncodeVarintField(3, createTime),
		EncodeStringField(4, idempotentID),
		EncodeStringField(5, value),
	)
}

func encodePropertyListEntry(key string, items ...[]byte) []byte {
	var listParts [][]byte
	for _, it := range items {
		listParts = append(listParts, EncodeBytesField(1, it))
	}
	return EncodeBytesField(15, ConcatBytes(
		EncodeStringField(1, key),
		EncodeBytesField(2, ConcatBytes(listParts...)),
	))
}

func TestT12_ProtoAndNormalizeReactions(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	baseMsg := buildTestMessageProto(
		"0:1:1001:2002", 1, 7600000301, 1775000001000000, 90001, 7, 2002,
		`{"aweType":700,"text":"hello reactions"}`,
		nil, 1775000001000, 1775000002000, "SEC_2002", 0, "",
	)
	wireMsg := ConcatBytes(
		baseMsg,
		// Standard bracket emoji reaction with 2 users including selfUID=1001
		encodePropertyListEntry("se:[微笑]",
			encodePropertyItem(2002, 1775000005, "idem_1", "1"),
			encodePropertyItem(1001, 1775000006, "idem_2", "1"),
		),
		// Non-bracket Unicode emoji reaction with 1 user (not self)
		encodePropertyListEntry("se:👍",
			encodePropertyItem(2002, 1775000007, "idem_3", "1"),
		),
		// Empty item list must be skipped
		encodePropertyListEntry("se:[赞]"),
		// Non-reaction property key must be ignored in payload.reactions
		encodePropertyListEntry("other:key",
			encodePropertyItem(2002, 1775000008, "idem_4", "x"),
		),
	)

	raw, ok := ParseMessageBody(wireMsg)
	if !ok {
		t.Fatalf("ParseMessageBody failed")
	}

	nm := NormalizeMessageWithSelf(raw, "1001", alloc)
	p := content.DecodePayload(jsontext.Value(nm.Payload))
	if p == nil || len(p.Reactions) != 2 {
		t.Fatalf("expected 2 reactions in payload, got payload=%s", string(nm.Payload))
	}

	// Deterministic sorted order by label: "[微笑]" < "👍"
	r0, r1 := p.Reactions[0], p.Reactions[1]
	if r0.Name != "[微笑]" || r0.Emoji != "" || r0.Count != 2 || !r0.Chosen {
		t.Fatalf("unexpected reaction[0]: %+v", r0)
	}
	if r1.Name != "👍" || r1.Emoji != "👍" || r1.Count != 1 || r1.Chosen {
		t.Fatalf("unexpected reaction[1]: %+v", r1)
	}

	// Different selfUID -> Chosen=false for both
	nmOther := NormalizeMessageWithSelf(raw, "9999", alloc)
	pOther := content.DecodePayload(jsontext.Value(nmOther.Payload))
	if pOther == nil || len(pOther.Reactions) != 2 || pOther.Reactions[0].Chosen || pOther.Reactions[1].Chosen {
		t.Fatalf("expected Chosen=false for non-reacting selfUID, got %+v", pOther)
	}
}

func TestT11_ClientBatchBuildImage(t *testing.T) {
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/aweme/v1/web/privacy/batch_build_image/" {
			t.Errorf("unexpected method/path: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Query().Get("aid") != "6383" || r.URL.Query().Get("device_platform") != "webapp" {
			t.Errorf("unexpected query: %s", r.URL.RawQuery)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var body struct {
			ConvertParams []struct {
				URI    string `json:"uri"`
				Format string `json:"format"`
				Tpl    string `json:"tpl"`
			} `json:"convert_params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if len(body.ConvertParams) != 1 || body.ConvertParams[0].URI != "tos-cn-o-00061/img1" ||
			body.ConvertParams[0].Format != "tplv-x-get:large.image" ||
			body.ConvertParams[0].Tpl != "%s://%v/%v~%v" {
			t.Errorf("unexpected convert_params: %+v", body.ConvertParams)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch mode.Load() {
		case 0:
			_, _ = w.Write([]byte(`{"status_code":0,"data":{"pack_results":[{"Uri":"tos-cn-o-00061/img1","UrlList":["https://p11-sign.douyinpic.com/tos-cn-o-00061/img1~tplv-x-get:large.image?x-expires=999"]}]}}`))
		case 1:
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"user not login"}`))
		case 2:
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	defer srv.Close()

	c := NewClient(Config{BaseURL: srv.URL, IMAPIBaseURL: srv.URL, WebHJBaseURL: srv.URL, CookieHeader: "sessionid=abc", DisableThrottle: true})
	res, err := c.BatchBuildImage(context.Background(), []string{"tos-cn-o-00061/img1", "tos-cn-o-00061/img1"})
	if err != nil {
		t.Fatalf("BatchBuildImage error: %v", err)
	}
	urls := res["tos-cn-o-00061/img1"]
	if len(urls) != 1 || urls[0] != "https://p11-sign.douyinpic.com/tos-cn-o-00061/img1~tplv-x-get:large.image?x-expires=999" {
		t.Fatalf("unexpected BatchBuildImage result: %+v", res)
	}

	mode.Store(1)
	if _, err := c.BatchBuildImage(context.Background(), []string{"tos-cn-o-00061/img1"}); !errors.Is(err, ErrAuthExpired) {
		t.Fatalf("expected ErrAuthExpired, got %v", err)
	}

	mode.Store(2)
	if _, err := c.BatchBuildImage(context.Background(), []string{"tos-cn-o-00061/img1"}); !errors.Is(err, ErrDegraded) {
		t.Fatalf("expected ErrDegraded, got %v", err)
	}
}
