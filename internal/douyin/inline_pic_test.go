package douyin

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
)

// syntheticWebP returns a minimal valid RIFF/WEBP payload for unit tests.
func syntheticWebP() []byte {
	// Minimal valid RIFF header + WEBP FourCC + VP8 chunk header (24 bytes total).
	return []byte{
		'R', 'I', 'F', 'F', 0x10, 0x00, 0x00, 0x00,
		'W', 'E', 'B', 'P', 'V', 'P', '8', ' ',
		0x04, 0x00, 0x00, 0x00, 0x30, 0x01, 0x00, 0x9d,
	}
}

func TestExtractInlinePic_CRLFWrappedWebP_AndValidation(t *testing.T) {
	webp := syntheticWebP()
	b64 := base64.StdEncoding.EncodeToString(webp)
	// Insert real-shaped \r\n line breaks and spaces inside the base64 payload.
	wrapped := b64[:12] + "\r\n" + b64[12:24] + "\r\n " + b64[24:] + "\r\n"

	rawJSON, _ := json.Marshal(map[string]any{
		"aweType":    2702,
		"inline_pic": wrapped,
	})
	got, ok := ExtractInlinePic(string(rawJSON))
	if !ok {
		t.Fatalf("expected ExtractInlinePic to succeed on CRLF-wrapped WebP")
	}
	if !bytes.Equal(got, webp) {
		t.Fatalf("decoded bytes mismatch: got %x want %x", got, webp)
	}

	// Unpadded base64 (RawStdEncoding fallback) works for non-multiple-of-3 payloads.
	webp26 := append(append([]byte(nil), webp...), 0x00, 0x01) // 26 bytes -> 1 trailing '=' in StdEncoding
	paddedB64 := base64.StdEncoding.EncodeToString(webp26)
	if !strings.HasSuffix(paddedB64, "=") {
		t.Fatalf("expected padded base64 to end with '=', got %q", paddedB64)
	}
	rawUnpadded, _ := json.Marshal(map[string]any{
		"inline_pic": strings.TrimRight(paddedB64, "="),
	})
	gotUnpadded, ok := ExtractInlinePic(string(rawUnpadded))
	if !ok || !bytes.Equal(gotUnpadded, webp26) {
		t.Fatalf("expected unpadded base64 WebP to succeed, ok=%v len=%d", ok, len(gotUnpadded))
	}

	// Corrupted padded base64 (1 char deleted before trailing '=') MUST be rejected!
	corruptPadded := paddedB64[:len(paddedB64)-2] + "="
	rawCorruptPadded, _ := json.Marshal(map[string]any{
		"inline_pic": corruptPadded,
	})
	if data, ok := ExtractInlinePic(string(rawCorruptPadded)); ok || data != nil {
		t.Fatalf("expected corrupted padded base64 rejected, got ok=%v len=%d", ok, len(data))
	}

	// Non-image / arbitrary bytes MUST be rejected.
	notImg := base64.StdEncoding.EncodeToString([]byte("<html>not an image</html>"))
	rawNotImg, _ := json.Marshal(map[string]any{"inline_pic": notImg})
	if data, ok := ExtractInlinePic(string(rawNotImg)); ok || data != nil {
		t.Fatalf("expected non-image base64 rejected, got ok=%v len=%d", ok, len(data))
	}

	// Corrupt base64 MUST be rejected.
	if data, ok := ExtractInlinePic(`{"inline_pic":"!!!not-base64!!!"}`); ok || data != nil {
		t.Fatalf("expected corrupt base64 rejected, got ok=%v len=%d", ok, len(data))
	}

	// Oversized payload (>256 KiB) MUST be rejected even with valid WebP magic header.
	big := make([]byte, (256<<10)+64)
	copy(big, webp)
	rawBig, _ := json.Marshal(map[string]any{"inline_pic": base64.StdEncoding.EncodeToString(big)})
	if data, ok := ExtractInlinePic(string(rawBig)); ok || data != nil {
		t.Fatalf("expected oversized inline_pic rejected, got ok=%v len=%d", ok, len(data))
	}
}

func TestNormalize_URLLessImageWithInlinePic_RegistersWebPMediaAsset(t *testing.T) {
	webp := syntheticWebP()
	b64 := base64.StdEncoding.EncodeToString(webp)
	alloc := func(string) string { return id.NewTypeID("file") }

	// Case 1: aweType=2702 with empty URL lists but valid inline_pic.
	rawContent, _ := json.Marshal(map[string]any{
		"aweType":    2702,
		"width":      640,
		"height":     480,
		"inline_pic": b64,
		"resource_url": map[string]any{
			"oid":             "oid_urlless_1",
			"skey":            strings.Repeat("ab", 32),
			"origin_url_list": []string{},
		},
	})
	nm := NormalizeMessage(RawMessage{
		ServerID:   "76090001",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		SenderUID:  "2002",
		RawContent: string(rawContent),
	}, alloc)

	if nm.Type != model.MessageTypeImage {
		t.Fatalf("type=%s want image", nm.Type)
	}
	if len(nm.MediaAssets) != 1 || len(nm.Media) != 1 {
		t.Fatalf("expected 1 media asset and 1 media entry, got assets=%d media=%d", len(nm.MediaAssets), len(nm.Media))
	}
	asset := nm.MediaAssets[0]
	if asset.Kind != "image" || asset.OriginURL != "" || asset.Ext != "webp" {
		t.Fatalf("unexpected asset: %+v", asset)
	}
	wantSourceKey := stableSourceKey("image", "76090001", "oid_urlless_1", "")
	if asset.SourceKey != wantSourceKey {
		t.Fatalf("sourceKey=%q want %q", asset.SourceKey, wantSourceKey)
	}
	if !strings.HasSuffix(nm.Media[0].URL, ".webp") {
		t.Fatalf("expected media://...webp URL, got %q", nm.Media[0].URL)
	}

	// Case 2: aweType omitted (0), no resource_url URLs, valid inline_pic -> still normalized as image!
	rawNoAwe, _ := json.Marshal(map[string]any{
		"inline_pic": b64,
		"width":      320,
		"height":     240,
	})
	nm2 := NormalizeMessage(RawMessage{
		ServerID:   "76090002",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		SenderUID:  "2002",
		RawContent: string(rawNoAwe),
	}, alloc)
	if nm2.Type != model.MessageTypeImage || len(nm2.MediaAssets) != 1 || nm2.MediaAssets[0].Ext != "webp" || nm2.MediaAssets[0].OriginURL != "" {
		t.Fatalf("expected URL-less inline_pic image without aweType, got type=%s assets=%+v", nm2.Type, nm2.MediaAssets)
	}
}
