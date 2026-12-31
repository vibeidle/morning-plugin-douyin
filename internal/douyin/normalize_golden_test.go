package douyin

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"
)

func makeGoldenVP8WebP(w, h int) string {
	b := make([]byte, 30)
	copy(b[0:4], "RIFF")
	binary.LittleEndian.PutUint32(b[4:8], uint32(len(b)-8))
	copy(b[8:12], "WEBP")
	copy(b[12:16], "VP8 ")
	binary.LittleEndian.PutUint32(b[16:20], 10)
	b[20], b[21], b[22] = 0x30, 0x01, 0x00
	b[23], b[24], b[25] = 0x9d, 0x01, 0x2a
	binary.LittleEndian.PutUint16(b[26:28], uint16(w&0x3fff))
	binary.LittleEndian.PutUint16(b[28:30], uint16(h&0x3fff))
	return base64.StdEncoding.EncodeToString(b)
}

var fixedGoldenFileIDs = []string{
	"file_01mb47h0n6fw39344d1sacy61h",
	"file_01mb47h0n7e029zhfm3ey53hc6",
	"file_01mb47h0n7e1k8k56p2ggx06nc",
	"file_01mb47h0n7e1qbwtdgf1g7058n",
}

func deterministicFileAlloc() FileIDAllocator {
	seen := make(map[string]string)
	n := 0
	return func(sourceKey string) string {
		if existing, ok := seen[sourceKey]; ok {
			return existing
		}
		fid := fixedGoldenFileIDs[n]
		n++
		seen[sourceKey] = fid
		return fid
	}
}

type goldenSnapshot struct {
	Type           string                `json:"type"`
	AweType        int                   `json:"aweType"`
	Visible        bool                  `json:"visible"`
	IsRecalled     bool                  `json:"isRecalled"`
	TargetServerID string                `json:"targetServerID,omitempty"`
	Content        string                `json:"content"`
	TextBytes      int                   `json:"textBytes"`
	ReplyToID      string                `json:"replyToID,omitempty"`
	Media          []model.Media         `json:"media,omitempty"`
	Submessages    []model.Submessage    `json:"submessages,omitempty"`
	Payload        json.RawMessage       `json:"payload,omitempty"`
	MediaAssets    []ExtractedMediaAsset `json:"mediaAssets,omitempty"`
}

func snapshotNormalized(nm NormalizedMessage) string {
	snap := goldenSnapshot{
		Type:           nm.Type,
		AweType:        nm.AweType,
		Visible:        nm.Visible,
		IsRecalled:     nm.IsRecalled,
		TargetServerID: nm.TargetServerID,
		Content:        nm.Content,
		TextBytes:      nm.TextBytes,
		ReplyToID:      nm.ReplyToID,
		Media:          nm.Media,
		Submessages:    nm.Submessages,
		Payload:        json.RawMessage(nm.Payload),
		MediaAssets:    nm.MediaAssets,
	}
	b, err := json.Marshal(snap)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// TestNormalizeMessage_Wave4GoldenLocksAllMessageTypes locks exact byte-identical normalized output
// across every Douyin message category before and after Wave 4 table-driven refactoring.
func TestNormalizeMessage_Wave4GoldenLocksAllMessageTypes(t *testing.T) {
	inlineB64 := makeGoldenVP8WebP(160, 240)
	// Corrupted padded base64 (padding in middle) must be rejected by ExtractInlinePic.
	if _, ok := ExtractInlinePic(`{"inline_pic":"UklGRg==UklGRg=="}`); ok {
		t.Fatalf("ExtractInlinePic must reject corrupted padded base64")
	}

	cases := []struct {
		name    string
		selfUID string
		raw     RawMessage
		want    string
	}{
		{
			name: "text_whitespace_and_related_video",
			raw: RawMessage{
				ServerID:   "m_text",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				RawContent: `{"aweType":700,"text":"  hello\nworld  ","related_share_video":{"itemId":"7300112233"}}`,
			},
			want: `{"type":"text","aweType":700,"visible":true,"isRecalled":false,"content":"  hello\nworld  ","textBytes":15,"payload":{"douyin":{"relatedItemId":"7300112233"}}}`,
		},
		{
			name: "plain_non_json_text_and_quote_ref",
			raw: RawMessage{
				ServerID:   "m_plain_quote",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				RawContent: "plain text line",
				RefMsg: &RefMessage{
					ServerID:      "m_orig",
					Nickname:      "Alice",
					RefMsgContent: `{"text":"quoted body"}`,
				},
			},
			want: `{"type":"text","aweType":-1,"visible":true,"isRecalled":false,"content":"plain text line","textBytes":15,"replyToID":"m_orig","payload":{"quote":{"messageID":"m_orig","senderName":"Alice","content":"quoted body"}}}`,
		},
		{
			name: "image_encrypted_cover_dims",
			raw: RawMessage{
				ServerID:   "m_img_enc",
				ConvID:     "0:1:1:2",
				TypeCode:   27,
				RawContent: `{"aweType":2702,"cover_width":640,"cover_height":1632,"resource_url":{"oid":"oid_img_1","skey":"secret_key_hex","origin_url_list":["https://cdn.example.com/pic.bin?sig=abc&keep=1"]}}`,
			},
			want: `{"type":"image","aweType":2702,"visible":true,"isRecalled":false,"content":"[图片]","textBytes":0,"media":[{"url":"media://file_01mb47h0n6fw39344d1sacy61h.jpg","type":"image","name":"","mimeType":"","size":0,"width":640,"height":1632}],"mediaAssets":[{"FileID":"file_01mb47h0n6fw39344d1sacy61h","SourceKey":"image:74187c73f34d9d6faf4c823bcc4972ef","Kind":"image","OriginURL":"https://cdn.example.com/pic.bin?sig=abc\u0026keep=1","TOSKey":"oid_img_1","SKey":"secret_key_hex","Ext":"jpg","Width":640,"Height":1632,"DurationMs":0}]}`,
		},
		{
			name: "image_inline_pic_only",
			raw: RawMessage{
				ServerID:   "m_img_inline",
				ConvID:     "0:1:1:2",
				TypeCode:   27,
				RawContent: fmt.Sprintf(`{"inline_pic":%q}`, inlineB64),
			},
			want: `{"type":"image","aweType":-1,"visible":true,"isRecalled":false,"content":"[图片]","textBytes":0,"media":[{"url":"media://file_01mb47h0n6fw39344d1sacy61h.webp","type":"image","name":"","mimeType":"","size":0,"width":160,"height":240}],"mediaAssets":[{"FileID":"file_01mb47h0n6fw39344d1sacy61h","SourceKey":"image:74a1f079b7caab79cec0cfb33f492333","Kind":"image","OriginURL":"","TOSKey":"","SKey":"","Ext":"webp","Width":160,"Height":240,"DurationMs":0}]}`,
		},
		{
			name: "video_with_poster",
			raw: RawMessage{
				ServerID:   "m_video",
				ConvID:     "0:1:1:2",
				TypeCode:   30,
				RawContent: `{"aweType":3001,"duration":12.5,"video":{"vid":"v_9988","url_list":["https://cdn.example.com/v.mp4?expire=123"]},"poster":{"oid":"p_1","skey":"pskey","origin_url_list":["https://cdn.example.com/p.jpg"]}}`,
			},
			want: `{"type":"video","aweType":3001,"visible":true,"isRecalled":false,"content":"[视频]","textBytes":0,"media":[{"url":"media://file_01mb47h0n6fw39344d1sacy61h.mp4","type":"video","name":"","mimeType":"","size":0,"durationMs":12500,"thumbnail":"media://file_01mb47h0n7e029zhfm3ey53hc6.jpg"}],"payload":{"douyin":{"kind":"video","vid":"v_9988"}},"mediaAssets":[{"FileID":"file_01mb47h0n6fw39344d1sacy61h","SourceKey":"video:72a96665db5ead0ab4bbc46e97a0dc76","Kind":"video","OriginURL":"https://cdn.example.com/v.mp4?expire=123","TOSKey":"v_9988","SKey":"","Ext":"mp4","Width":0,"Height":0,"DurationMs":12500},{"FileID":"file_01mb47h0n7e029zhfm3ey53hc6","SourceKey":"poster:533892723af8a324c7a4a2189412bc56","Kind":"poster","OriginURL":"https://cdn.example.com/p.jpg","TOSKey":"p_1","SKey":"pskey","Ext":"jpg","Width":0,"Height":0,"DurationMs":0}]}`,
		},
		{
			name: "voice_overrides_awe0",
			raw: RawMessage{
				ServerID:   "m_voice",
				ConvID:     "0:1:1:2",
				TypeCode:   17,
				RawContent: `{"aweType":0,"tkey":"tkey_voice_1","duration":4321,"resource_url":{"url_list":["https://cdn.example.com/a.m4a"]}}`,
			},
			want: `{"type":"voice","aweType":0,"visible":true,"isRecalled":false,"content":"[语音]","textBytes":0,"media":[{"url":"media://file_01mb47h0n6fw39344d1sacy61h.m4a","type":"voice","name":"","mimeType":"","size":0,"durationMs":4321}],"mediaAssets":[{"FileID":"file_01mb47h0n6fw39344d1sacy61h","SourceKey":"voice:0a80ea67396a24e855c144474bf88e42","Kind":"voice","OriginURL":"https://cdn.example.com/a.m4a","TOSKey":"tkey_voice_1","SKey":"","Ext":"m4a","Width":0,"Height":0,"DurationMs":4321}]}`,
		},
		{
			name: "sticker_animated",
			raw: RawMessage{
				ServerID:   "m_sticker",
				ConvID:     "0:1:1:2",
				TypeCode:   5,
				RawContent: `{"aweType":502,"sticker_id":"stk_42","display_name":"大笑","stickers":[{"animate_url":{"url_list":["https://cdn.example.com/laugh.webp"]}}]}`,
			},
			want: `{"type":"sticker","aweType":502,"visible":true,"isRecalled":false,"content":"[大笑]","textBytes":0,"media":[{"url":"media://file_01mb47h0n6fw39344d1sacy61h.webp","type":"sticker","name":"大笑","mimeType":"","size":0}],"mediaAssets":[{"FileID":"file_01mb47h0n6fw39344d1sacy61h","SourceKey":"sticker:27fc1bb393b9ce9c80375c19a8650544","Kind":"sticker","OriginURL":"https://cdn.example.com/laugh.webp","TOSKey":"","SKey":"","Ext":"webp","Width":0,"Height":0,"DurationMs":0}]}`,
		},
		{
			name: "contact_card",
			raw: RawMessage{
				ServerID:   "m_contact",
				ConvID:     "0:1:1:2",
				TypeCode:   25,
				RawContent: `{"name":"Bob","uid":"2002","secUID":"MS4wLjAB_bob","unique_id":"bob_dy","signature":"hi there","avatar_thumb":{"url_list":["https://cdn.example.com/bob.jpg?sig=1"]}}`,
			},
			want: `{"type":"contact","aweType":-1,"visible":true,"isRecalled":false,"content":"Bob","textBytes":0,"payload":{"contact":{"contactID":"2002","name":"Bob","avatar":"media://file_01mb47h0n6fw39344d1sacy61h.jpg","handle":"bob_dy","description":"hi there","kind":"user"},"douyin":{"kind":"contact","profileUrl":"https://www.douyin.com/user/MS4wLjAB_bob","secUid":"MS4wLjAB_bob"}},"mediaAssets":[{"FileID":"file_01mb47h0n6fw39344d1sacy61h","SourceKey":"avatar:1f8d78e3923fbe44514befc0c453c592","Kind":"avatar","OriginURL":"https://cdn.example.com/bob.jpg?sig=1","TOSKey":"","SKey":"","Ext":"jpg","Width":0,"Height":0,"DurationMs":0}]}`,
		},
		{
			name: "share_video_card_with_metrics",
			raw: RawMessage{
				ServerID:   "m_share_vid",
				ConvID:     "0:1:1:2",
				TypeCode:   8,
				RawContent: `{"aweType":11056,"itemId":"740001","content_title":"Amazing Clip","desc":"clip desc","duration":18.4,"width":720,"height":1280,"author":{"nickname":"CreatorA","unique_id":"ca","avatar_thumb":{"url_list":["https://cdn.example.com/ca.jpg"]}},"cover_url":{"url_list":["https://cdn.example.com/cov.jpg"]},"statistics":{"play_count":12000,"digg_count":340,"comment_count":12,"share_count":5}}`,
			},
			want: `{"type":"link","aweType":11056,"visible":true,"isRecalled":false,"content":"Amazing Clip","textBytes":0,"payload":{"link":{"url":"https://www.douyin.com/video/740001","title":"Amazing Clip","description":"clip desc","source":"抖音","thumbnail":"media://file_01mb47h0n7e029zhfm3ey53hc6.jpg","kind":"video","author":{"name":"CreatorA","handle":"ca","avatar":"media://file_01mb47h0n6fw39344d1sacy61h.jpg"},"durationMs":18400,"aspectRatio":0.5625,"metrics":{"views":12000,"likes":340,"comments":12,"shares":5}},"douyin":{"author":"CreatorA","aweType":11056,"itemId":"740001","kind":"video_share"}},"mediaAssets":[{"FileID":"file_01mb47h0n6fw39344d1sacy61h","SourceKey":"avatar:a09a2698cbe0c4f59919c38abe327973","Kind":"avatar","OriginURL":"https://cdn.example.com/ca.jpg","TOSKey":"","SKey":"","Ext":"jpg","Width":0,"Height":0,"DurationMs":0},{"FileID":"file_01mb47h0n7e029zhfm3ey53hc6","SourceKey":"cover:2b6ebce960404decf04a4e6b8152a4c1","Kind":"cover","OriginURL":"https://cdn.example.com/cov.jpg","TOSKey":"","SKey":"","Ext":"jpg","Width":0,"Height":0,"DurationMs":0}]}`,
		},
		{
			name: "share_live_room",
			raw: RawMessage{
				ServerID:   "m_live",
				ConvID:     "0:1:1:2",
				TypeCode:   21,
				RawContent: `{"aweType":2104,"room_id":"998877","live_status":1,"live_room":{"title":"Live Show","owner":{"nickname":"Host"},"stats":{"user_count":512}}}`,
			},
			want: `{"type":"link","aweType":2104,"visible":true,"isRecalled":false,"content":"Live Show","textBytes":0,"payload":{"link":{"url":"https://live.douyin.com/998877","title":"Live Show","source":"抖音","kind":"live","author":{"name":"Host"},"status":"live","metrics":{"viewers":512}},"douyin":{"author":"Host","aweType":2104,"kind":"live"}}}`,
		},
		{
			name: "share_goods_dynamic_patch",
			raw: RawMessage{
				ServerID:   "m_goods",
				ConvID:     "0:1:1:2",
				TypeCode:   110,
				RawContent: `{"aweType":10401,"price_fen":19900,"sales":88,"im_dynamic_patch":{"raw_data":"{\"top_bottom_top\":{\"content\":\"Tea Set\"},\"top_bottom_content_right\":{\"content\":\"TeaShop\"},\"whole_card\":{\"action_info\":[{\"params\":{\"schema\":\"snssdk://goods?commodity_id=556677\"}}]}}"}}`,
			},
			want: `{"type":"link","aweType":10401,"visible":true,"isRecalled":false,"content":"Tea Set","textBytes":0,"payload":{"link":{"url":"https://www.douyin.com/product/556677","title":"Tea Set","source":"抖音","kind":"product","author":{"name":"TeaShop"},"price":"¥199.00","metrics":{"sold":88}},"douyin":{"author":"TeaShop","aweType":10401,"kind":"goods"}}}`,
		},
		{
			name: "red_packet_payment",
			raw: RawMessage{
				ServerID:   "m_rp",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				RawContent: `{"aweType":0,"redpacket_type":1,"order_no":"ord_77","title":"恭喜发财","amount_fen":8888,"redpacket_status":"opened"}`,
			},
			want: `{"type":"other","aweType":0,"visible":true,"isRecalled":false,"content":"[红包] ¥88.88 恭喜发财","textBytes":0,"payload":{"payment":{"kind":"red_packet","amount":"88.88","currency":"CNY","note":"恭喜发财","status":"opened"},"douyin":{"kind":"redpacket","orderNo":"ord_77"}}}`,
		},
		{
			name: "merged_forward",
			raw: RawMessage{
				ServerID:   "m_fwd",
				ConvID:     "0:1:1:2",
				TypeCode:   136,
				RawContent: `{"aweType":13600,"title":"群聊记录","tos_key":"tos_fwd_1","msg_ids":["1","2","3"],"list_content":["Alice: 第一句",{"nickname":"Bob","text":"第二句"}]}`,
			},
			want: `{"type":"forward","aweType":13600,"visible":true,"isRecalled":false,"content":"群聊记录","textBytes":0,"submessages":[{"position":0,"senderName":"Alice","type":"text","content":"第一句","media":null,"mentions":null},{"position":0,"senderName":"Bob","type":"text","content":"第二句","media":null,"mentions":null}],"payload":{"forward":{"title":"群聊记录","count":3},"douyin":{"count":3,"kind":"forward","tosKey":"tos_fwd_1"}}}`,
		},
		{
			name: "system_member_joined_locale_resources",
			raw: RawMessage{
				ServerID:   "m_sys_join",
				ConvID:     "grp_1",
				TypeCode:   1,
				RawContent: `{"locale_resources":[{"lang":"en","text":"{0} invited {1}"},{"lang":"zh-Hans","text":"{0}邀请{1}加入群聊"}],"active_users":[{"uid":"101","nickname":"Alice"}],"passive_users":[{"uid":"202","nickname":"Bob"},{"uid":"303","nickname":"Carol"}]}`,
			},
			want: `{"type":"system","aweType":-1,"visible":true,"isRecalled":false,"content":"Alice邀请Bob、Carol加入群聊","textBytes":0,"payload":{"event":{"kind":"member_joined","actor":{"id":"101","name":"Alice"},"targets":[{"id":"202","name":"Bob"},{"id":"303","name":"Carol"}]}}}`,
		},
		{
			name: "system_ambiguous_qr_no_event",
			raw: RawMessage{
				ServerID:   "m_sys_qr",
				ConvID:     "grp_1",
				TypeCode:   1,
				RawContent: `{"tips":"{{0}}通过扫描二维码加入群聊","template":[{"key":"0","uid":"202","name":"Bob"}]}`,
			},
			want: `{"type":"system","aweType":-1,"visible":true,"isRecalled":false,"content":"Bob通过扫描二维码加入群聊","textBytes":0}`,
		},
		{
			name: "system_title_changed",
			raw: RawMessage{
				ServerID:   "m_sys_title",
				ConvID:     "grp_1",
				TypeCode:   1,
				RawContent: `{"tips":"{{0}}将群名称修改为“新群名”","template":[{"key":"0","uid":"101","name":"Alice"}]}`,
			},
			want: `{"type":"system","aweType":-1,"visible":true,"isRecalled":false,"content":"Alice将群名称修改为“新群名”","textBytes":0,"payload":{"event":{"kind":"title_changed","actor":{"id":"101","name":"Alice"},"title":"新群名"}}}`,
		},
		{
			name: "recall_message",
			raw: RawMessage{
				ServerID:   "m_recall",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				IsRecalled: true,
				Ext:        map[string]string{"s:recall_uid": "2002", "s:recall_role": "sender"},
				RawContent: `{"aweType":700,"text":"original"}`,
			},
			want: `{"type":"recall","aweType":700,"visible":true,"isRecalled":true,"content":"撤回了一条消息","textBytes":0,"payload":{"meta":{"recalled":true},"douyin":{"recallRole":"sender","recallUid":"2002"}}}`,
		},
		{
			name:    "server_hidden_empty_envelope",
			selfUID: "1001",
			raw: RawMessage{
				ServerID:   "m_hidden",
				ConvID:     "grp_1",
				TypeCode:   1,
				Ext:        map[string]string{"a:is_server": "true"},
				RawContent: "",
			},
			want: `{"type":"other","aweType":-1,"visible":false,"isRecalled":false,"content":"","textBytes":0}`,
		},
		{
			name: "unknown_awetype_other",
			raw: RawMessage{
				ServerID:   "m_unknown",
				ConvID:     "0:1:1:2",
				TypeCode:   999,
				RawContent: `{"aweType":99999,"push_detail":"未知卡片"}`,
			},
			want: `{"type":"other","aweType":99999,"visible":true,"isRecalled":false,"content":"未知卡片","textBytes":0,"payload":{"douyin":{"aweType":99999}}}`,
		},
		{
			name: "m1_product_card_selects_single_object_no_field_mixing",
			raw: RawMessage{
				ServerID:   "m_prod_nomix",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				RawContent: `{"aweType":10401,"product_info":{"id":"123","title":"茶"},"product":{"id":"456","price_fen":9900}}`,
			},
			want: `{"type":"link","aweType":10401,"visible":true,"isRecalled":false,"content":"茶","textBytes":0,"payload":{"link":{"url":"https://www.douyin.com/product/123","title":"茶","source":"抖音","kind":"product"},"douyin":{"aweType":10401,"kind":"goods"}}}`,
		},
		{
			name: "m2_forward_preserves_raw_whitespace_title",
			raw: RawMessage{
				ServerID:   "m_fwd_ws",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				RawContent: `{"aweType":13600,"title":"  讨论记录  ","count":1}`,
			},
			want: `{"type":"forward","aweType":13600,"visible":true,"isRecalled":false,"content":"  讨论记录  ","textBytes":0,"payload":{"forward":{"title":"  讨论记录  ","count":1},"douyin":{"kind":"forward"}}}`,
		},
		{
			name: "m2_whitespace_tips_classifies_as_system",
			raw: RawMessage{
				ServerID:   "m_tips_ws",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				RawContent: `{"aweType":700,"tips":" ","text":"abc"}`,
			},
			want: `{"type":"system","aweType":700,"visible":true,"isRecalled":false,"content":" ","textBytes":0}`,
		},
		{
			name: "codex_r2_m2_whitespace_tips_with_room_id_classifies_as_system",
			raw: RawMessage{
				ServerID:   "m_tips_room_ws",
				ConvID:     "0:1:1:2",
				TypeCode:   7,
				RawContent: `{"aweType":700,"tips":" ","room_id":"123"}`,
			},
			want: `{"type":"system","aweType":700,"visible":true,"isRecalled":false,"content":" ","textBytes":0}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nm := NormalizeMessageWithSelf(tc.raw, tc.selfUID, deterministicFileAlloc())
			got := snapshotNormalized(nm)
			if got != tc.want {
				t.Fatalf("golden mismatch for %s:\ngot:  %s\nwant: %s", tc.name, got, tc.want)
			}
		})
	}
}
