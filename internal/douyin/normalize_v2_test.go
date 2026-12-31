package douyin

import (
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
)

func TestNormalize_StickerZeroID_NoCacheCollision_AndSignatureRotationReusesFileID(t *testing.T) {
	allocated := make(map[string]string)
	alloc := func(sourceKey string) string {
		if fid, ok := allocated[sourceKey]; ok {
			return fid
		}
		fid := id.NewTypeID("file")
		allocated[sourceKey] = fid
		return fid
	}

	// Real-shaped aweType=500 sticker with numeric id=0.
	raw500 := RawMessage{
		ServerID:   "7500000000000000001",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		SenderUID:  "2002",
		RawContent: `{"aweType":500,"display_name":"[微笑]","id":0,"sticker_id":0,"url":{"url_list":["https://p3-im.douyinpic.com/img/smile/001.webp?x-expires=1700000000&x-signature=sigAAA"]}}`,
	}

	// Real-shaped aweType=507 sticker also with id=0 but a distinct CDN path.
	raw507 := RawMessage{
		ServerID:   "7500000000000000002",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		SenderUID:  "2002",
		RawContent: `{"aweType":507,"display_name":"[比心]","id":0,"static_url":{"url_list":["https://p3-im.douyinpic.com/img/heart/002.webp?x-expires=1700000000&x-signature=sigBBB"]}}`,
	}

	// Same aweType=500 sticker received later with rotated CDN signature/expiry query params.
	raw500Rotated := RawMessage{
		ServerID:   "7500000000000000003",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		SenderUID:  "2002",
		RawContent: `{"aweType":500,"display_name":"[微笑]","id":"0","sticker_id":"0","url":{"url_list":["https://p3-im.douyinpic.com/img/smile/001.webp?x-expires=1700099999&x-signature=sigROTATED&lk3s=xyz"]}}`,
	}

	nm500 := NormalizeMessage(raw500, alloc)
	nm507 := NormalizeMessage(raw507, alloc)
	nm500Rot := NormalizeMessage(raw500Rotated, alloc)

	if nm500.Type != model.MessageTypeSticker || len(nm500.MediaAssets) != 1 {
		t.Fatalf("expected 1 sticker asset for aweType=500, got type=%s assets=%d", nm500.Type, len(nm500.MediaAssets))
	}
	if nm507.Type != model.MessageTypeSticker || len(nm507.MediaAssets) != 1 {
		t.Fatalf("expected 1 sticker asset for aweType=507, got type=%s assets=%d", nm507.Type, len(nm507.MediaAssets))
	}
	if nm500Rot.Type != model.MessageTypeSticker || len(nm500Rot.MediaAssets) != 1 {
		t.Fatalf("expected 1 sticker asset for rotated aweType=500, got type=%s assets=%d", nm500Rot.Type, len(nm500Rot.MediaAssets))
	}

	if nm500.MediaAssets[0].SourceKey == nm507.MediaAssets[0].SourceKey {
		t.Fatalf("sticker id=0 collision! aweType=500 and aweType=507 shared source_key %q", nm500.MediaAssets[0].SourceKey)
	}
	if nm500.MediaAssets[0].FileID == nm507.MediaAssets[0].FileID {
		t.Fatalf("sticker id=0 collision! aweType=500 and aweType=507 shared file_id %q", nm500.MediaAssets[0].FileID)
	}
	if nm500.MediaAssets[0].SourceKey != nm500Rot.MediaAssets[0].SourceKey {
		t.Fatalf("CDN signature rotation changed source_key: %q vs %q", nm500.MediaAssets[0].SourceKey, nm500Rot.MediaAssets[0].SourceKey)
	}
	if nm500.MediaAssets[0].FileID != nm500Rot.MediaAssets[0].FileID {
		t.Fatalf("CDN signature rotation changed file_id: %q vs %q", nm500.MediaAssets[0].FileID, nm500Rot.MediaAssets[0].FileID)
	}
}

func TestNormalize_ZeroStableID_AllMediaCallSites(t *testing.T) {
	// Verify numeric "0" oid/uri/tos_key/tkey never collapses two distinct CDN URLs to the same source key.
	k1 := stableSourceKey("image", "", "0", "https://p3-pc.douyinpic.com/a.jpg?sig=1")
	k2 := stableSourceKey("image", "", "0", "https://p3-pc.douyinpic.com/b.jpg?sig=2")
	if k1 == k2 {
		t.Fatalf("stableSourceKey collapsed distinct URLs when stableID=\"0\": %q", k1)
	}

	// Same URL with rotated signature still matches when stableID="0".
	k1Rot := stableSourceKey("image", "", "0", "https://p3-pc.douyinpic.com/a.jpg?sig=999&x-expires=12345")
	if k1 != k1Rot {
		t.Fatalf("stableSourceKey failed to reuse canonical URL when stableID=\"0\": %q vs %q", k1, k1Rot)
	}

	// Non-zero stable ID still wins over URL changes.
	n1 := stableSourceKey("sticker", "", "42", "https://p3-im.douyinpic.com/v1/42.webp")
	n2 := stableSourceKey("sticker", "", "42", "https://p9-im.douyinpic.com/v2/42.webp")
	if n1 != n2 {
		t.Fatalf("non-zero stable ID should match across URLs: %q vs %q", n1, n2)
	}

	if got := nonZeroStableID("", "0", " 0 ", "real_oid"); got != "real_oid" {
		t.Fatalf("nonZeroStableID returned %q, want real_oid", got)
	}
	if got := nonZeroStableID("", "0", " 0 "); got != "" {
		t.Fatalf("nonZeroStableID returned %q, want empty", got)
	}
}

func TestNormalize_VersionGatedSystemNoticeFilter(t *testing.T) {
	// Real aweType=239 :0 legacy fallback notice (max iOS 33.4.0) -> hidden on virtual modern iOS 99.0.0.
	raw239Legacy := RawMessage{
		ServerID:   "7500000000000000100:0",
		ConvID:     "0:1:1001:2002",
		TypeCode:   1001,
		RawContent: `{"aweType":239,"tips":"你们已成为好友，现在可以开始聊天了","ios_filter_min_version":"","ios_filter_max_version":"33.4.0","android_filter_min_version":"","android_filter_max_version":"330400"}`,
	}
	nmLegacy := NormalizeMessage(raw239Legacy, nil)
	if nmLegacy.Type != model.MessageTypeSystem {
		t.Fatalf("expected system type for aweType=239 :0, got %s", nmLegacy.Type)
	}
	if nmLegacy.Visible {
		t.Fatalf("expected aweType=239 :0 (ios_filter_max_version=33.4.0) to be hidden (Visible=false)")
	}

	// Real aweType=239 :1 modern notice (min iOS 33.5.0, max 99.9.9) -> visible on virtual modern iOS 99.0.0.
	raw239Modern := RawMessage{
		ServerID:   "7500000000000000100:1",
		ConvID:     "0:1:1001:2002",
		TypeCode:   1001,
		RawContent: `{"aweType":239,"tips":"你们已成为好友，现在可以开始聊天了","ios_filter_min_version":"33.5.0","ios_filter_max_version":"99.9.9","android_filter_min_version":"330500","android_filter_max_version":"999999"}`,
	}
	nmModern := NormalizeMessage(raw239Modern, nil)
	if nmModern.Type != model.MessageTypeSystem {
		t.Fatalf("expected system type for aweType=239 :1, got %s", nmModern.Type)
	}
	if !nmModern.Visible {
		t.Fatalf("expected aweType=239 :1 (ios [33.5.0, 99.9.9]) to be visible (Visible=true)")
	}

	// Real aweType=315 notice with all-empty bounds -> remains visible.
	raw315 := RawMessage{
		ServerID:   "7500000000000000200",
		ConvID:     "0:1:1001:2002",
		TypeCode:   1001,
		RawContent: `{"aweType":315,"tips":"对方开启了消息保护","ios_filter_min_version":"","ios_filter_max_version":"","android_filter_min_version":"","android_filter_max_version":""}`,
	}
	nm315 := NormalizeMessage(raw315, nil)
	if !nm315.Visible {
		t.Fatalf("expected aweType=315 with empty bounds to remain visible")
	}

	// Android-only bounds (both iOS bounds empty): max=330400 -> hidden against 999999; [330500, 999999] -> visible; min=1000000 -> hidden.
	rawAndroidOld := RawMessage{
		ServerID:   "7500000000000000301",
		ConvID:     "0:1:1001:2002",
		TypeCode:   1001,
		RawContent: `{"aweType":239,"tips":"旧版安卓提示","ios_filter_min_version":"","ios_filter_max_version":"","android_filter_min_version":"","android_filter_max_version":"330400"}`,
	}
	if NormalizeMessage(rawAndroidOld, nil).Visible {
		t.Fatalf("expected android max=330400 notice to be hidden")
	}

	rawAndroidOK := RawMessage{
		ServerID:   "7500000000000000302",
		ConvID:     "0:1:1001:2002",
		TypeCode:   1001,
		RawContent: `{"aweType":239,"tips":"新版安卓提示","android_filter_min_version":"330500","android_filter_max_version":"999999"}`,
	}
	if !NormalizeMessage(rawAndroidOK, nil).Visible {
		t.Fatalf("expected android [330500, 999999] notice to be visible")
	}

	rawAndroidFuture := RawMessage{
		ServerID:   "7500000000000000303",
		ConvID:     "0:1:1001:2002",
		TypeCode:   1001,
		RawContent: `{"aweType":239,"tips":"未来安卓提示","android_filter_min_version":"1000000"}`,
	}
	if NormalizeMessage(rawAndroidFuture, nil).Visible {
		t.Fatalf("expected android min=1000000 notice to be hidden")
	}

	// iOS min > 99.0.0 -> hidden even if Android bounds would match.
	rawIOSFuture := RawMessage{
		ServerID:   "7500000000000000304",
		ConvID:     "0:1:1001:2002",
		TypeCode:   1001,
		RawContent: `{"aweType":239,"tips":"未来 iOS 提示","ios_filter_min_version":"100.0.0","android_filter_min_version":"1","android_filter_max_version":"999999"}`,
	}
	if NormalizeMessage(rawIOSFuture, nil).Visible {
		t.Fatalf("expected iOS min=100.0.0 notice to be hidden")
	}
}
