package douyin

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
)

func makeVP8LossyWebP(w, h int, hScale, vScale uint16) []byte {
	b := make([]byte, 30)
	copy(b[0:4], "RIFF")
	binary.LittleEndian.PutUint32(b[4:8], uint32(len(b)-8))
	copy(b[8:12], "WEBP")
	copy(b[12:16], "VP8 ")
	binary.LittleEndian.PutUint32(b[16:20], 10)
	// Key frame tag (bit 0 = 0).
	b[20], b[21], b[22] = 0x30, 0x01, 0x00
	// VP8 start code.
	b[23], b[24], b[25] = 0x9d, 0x01, 0x2a
	binary.LittleEndian.PutUint16(b[26:28], uint16(w&0x3fff)|((hScale&0x3)<<14))
	binary.LittleEndian.PutUint16(b[28:30], uint16(h&0x3fff)|((vScale&0x3)<<14))
	return b
}

func makeVP8LLosslessWebP(w, h int, alpha bool, version uint32) []byte {
	// RFC 9649 §2.3: 5-byte odd VP8L chunk carries 1 zero padding byte in the RIFF container (26 bytes total).
	b := make([]byte, 26)
	copy(b[0:4], "RIFF")
	binary.LittleEndian.PutUint32(b[4:8], uint32(len(b)-8))
	copy(b[8:12], "WEBP")
	copy(b[12:16], "VP8L")
	binary.LittleEndian.PutUint32(b[16:20], 5)
	b[20] = 0x2f
	bits := uint32((w-1)&0x3fff) | (uint32((h-1)&0x3fff) << 14) | ((version & 0x7) << 29)
	if alpha {
		bits |= 1 << 28
	}
	binary.LittleEndian.PutUint32(b[21:25], bits)
	b[25] = 0x00
	return b
}

func makeVP8XExtendedWebP(w, h int) []byte {
	b := make([]byte, 30)
	copy(b[0:4], "RIFF")
	binary.LittleEndian.PutUint32(b[4:8], uint32(len(b)-8))
	copy(b[8:12], "WEBP")
	copy(b[12:16], "VP8X")
	binary.LittleEndian.PutUint32(b[16:20], 10)
	// Flags + reserved (bytes 20..23)
	b[20] = 0x10
	w1 := uint32(w - 1)
	h1 := uint32(h - 1)
	b[24], b[25], b[26] = byte(w1), byte(w1>>8), byte(w1>>16)
	b[27], b[28], b[29] = byte(h1), byte(h1>>8), byte(h1>>16)
	return b
}

func makeSyntheticPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	var buf bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png encode: %v", err)
	}
	return buf.Bytes()
}

func makeSyntheticJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	var buf bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 50}); err != nil {
		t.Fatalf("jpeg encode: %v", err)
	}
	return buf.Bytes()
}

func makeSyntheticGIF(t *testing.T, w, h int) []byte {
	t.Helper()
	var buf bytes.Buffer
	img := image.NewPaletted(image.Rect(0, 0, w, h), color.Palette{color.Black, color.White})
	if err := gif.Encode(&buf, img, nil); err != nil {
		t.Fatalf("gif encode: %v", err)
	}
	return buf.Bytes()
}

func TestExtractImageDimensions_CoverWidthHeightRealDouyinShape(t *testing.T) {
	// Real Douyin IM image shape: aweType=2702, cover_width/cover_height present, no width/height, no dimensions on resource_url.
	rawJSON := `{
		"aweType": 2702,
		"cover_width": 640,
		"cover_height": 1632,
		"inline_pic": "` + base64.StdEncoding.EncodeToString(makeVP8LossyWebP(63, 160, 0, 0)) + `",
		"resource_url": {
			"oid": "oid_cover_1",
			"skey": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
			"origin_url_list": ["https://p3-sign.douyinpic.com/cover_1.enc"]
		}
	}`

	w, h := extractImageDimensions(rawJSON)
	if w != 640 || h != 1632 {
		t.Fatalf("extractImageDimensions() = (%d, %d), want (640, 1632)", w, h)
	}

	alloc := func(string) string { return id.NewTypeID("file") }
	nm := NormalizeMessage(RawMessage{
		ServerID:   "76100001",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		SenderUID:  "2002",
		RawContent: rawJSON,
	}, alloc)
	if nm.Type != model.MessageTypeImage || len(nm.Media) != 1 || len(nm.MediaAssets) != 1 {
		t.Fatalf("unexpected normalized image: type=%s media=%d assets=%d", nm.Type, len(nm.Media), len(nm.MediaAssets))
	}
	if nm.Media[0].Width != 640 || nm.Media[0].Height != 1632 {
		t.Fatalf("nm.Media[0] dims = (%d, %d), want (640, 1632)", nm.Media[0].Width, nm.Media[0].Height)
	}
	if nm.MediaAssets[0].Width != 640 || nm.MediaAssets[0].Height != 1632 {
		t.Fatalf("nm.MediaAssets[0] dims = (%d, %d), want (640, 1632)", nm.MediaAssets[0].Width, nm.MediaAssets[0].Height)
	}

	// Also verify NormalizeMessage with inline_pic-only (no JSON dimensions) extracts WebP header dimensions.
	rawInlineOnly, _ := json.Marshal(map[string]any{
		"aweType":    2702,
		"inline_pic": base64.StdEncoding.EncodeToString(makeVP8LossyWebP(63, 160, 0, 0)),
	})
	nmInline := NormalizeMessage(RawMessage{
		ServerID:   "76100002",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		SenderUID:  "2002",
		RawContent: string(rawInlineOnly),
	}, alloc)
	if nmInline.Type != model.MessageTypeImage || len(nmInline.Media) != 1 || len(nmInline.MediaAssets) != 1 {
		t.Fatalf("unexpected inline-only normalized image: type=%s media=%d assets=%d", nmInline.Type, len(nmInline.Media), len(nmInline.MediaAssets))
	}
	if nmInline.Media[0].Width != 63 || nmInline.Media[0].Height != 160 || nmInline.MediaAssets[0].Width != 63 || nmInline.MediaAssets[0].Height != 160 {
		t.Fatalf("expected inline_pic fallback dims (63, 160), got media=(%d,%d) asset=(%d,%d)",
			nmInline.Media[0].Width, nmInline.Media[0].Height, nmInline.MediaAssets[0].Width, nmInline.MediaAssets[0].Height)
	}
}

func TestNormalize_CoverWidthDoesNotHijackShareCardsOrStickers(t *testing.T) {
	alloc := func(string) string { return id.NewTypeID("file") }

	t.Run("share_card_aweType_11054_with_cover_width_stays_link", func(t *testing.T) {
		rawShare := `{
			"aweType": 11054,
			"itemId": "7412345678901234567",
			"content_title": "周末露营 vlog",
			"cover_width": 321,
			"cover_height": 246,
			"resource_url": {
				"origin_url_list": ["https://p3-sign.douyinpic.com/share_cover.jpg"]
			}
		}`
		nm := NormalizeMessage(RawMessage{
			ServerID:   "76100101",
			ConvID:     "0:1:1001:2002",
			TypeCode:   7,
			SenderUID:  "2002",
			RawContent: rawShare,
		}, alloc)
		if nm.Type != model.MessageTypeLink {
			t.Fatalf("type = %s, want link", nm.Type)
		}
		if nm.Content != "周末露营 vlog" {
			t.Fatalf("content = %q, want %q", nm.Content, "周末露营 vlog")
		}
		var payload struct {
			Link *struct {
				URL   string `json:"url"`
				Title string `json:"title"`
			} `json:"link"`
		}
		if err := json.Unmarshal(nm.Payload, &payload); err != nil || payload.Link == nil {
			t.Fatalf("expected payload.link intact, err=%v payload=%s", err, string(nm.Payload))
		}
		if payload.Link.Title != "周末露营 vlog" || payload.Link.URL != "https://www.douyin.com/video/7412345678901234567" {
			t.Fatalf("unexpected payload.link: %+v", payload.Link)
		}
	})

	t.Run("sticker_aweType_501_with_cover_width_stays_sticker", func(t *testing.T) {
		rawSticker := `{
			"aweType": 501,
			"display_name": "大笑",
			"cover_width": 240,
			"cover_height": 240,
			"resource_url": {
				"origin_url_list": ["https://p3-sign.douyinpic.com/sticker_laugh.webp"]
			},
			"static_url": {
				"url_list": ["https://p3-sign.douyinpic.com/sticker_laugh.webp"]
			}
		}`
		nm := NormalizeMessage(RawMessage{
			ServerID:   "76100102",
			ConvID:     "0:1:1001:2002",
			TypeCode:   7,
			SenderUID:  "2002",
			RawContent: rawSticker,
		}, alloc)
		if nm.Type != model.MessageTypeSticker {
			t.Fatalf("type = %s, want sticker", nm.Type)
		}
		if nm.Content != "[大笑]" {
			t.Fatalf("content = %q, want %q", nm.Content, "[大笑]")
		}
	})
}

func TestExtractImageDimensions_PriorityOrder(t *testing.T) {
	inlineB64 := base64.StdEncoding.EncodeToString(makeVP8LossyWebP(74, 160, 0, 0))

	t.Run("1_resource_url_beats_all", func(t *testing.T) {
		raw, _ := json.Marshal(map[string]any{
			"aweType":      2702,
			"width":        1000,
			"height":       2000,
			"cover_width":  640,
			"cover_height": 1632,
			"inline_pic":   inlineB64,
			"resource_url": map[string]any{
				"width":  1440,
				"height": 3122,
			},
		})
		if w, h := extractImageDimensions(string(raw)); w != 1440 || h != 3122 {
			t.Fatalf("got (%d, %d), want (1440, 3122)", w, h)
		}
	})

	t.Run("2_root_width_height_beats_cover_and_inline", func(t *testing.T) {
		raw, _ := json.Marshal(map[string]any{
			"aweType":      2702,
			"width":        1080,
			"height":       2400,
			"cover_width":  640,
			"cover_height": 1632,
			"inline_pic":   inlineB64,
			"resource_url": map[string]any{
				"oid": "oid_1",
			},
		})
		if w, h := extractImageDimensions(string(raw)); w != 1080 || h != 2400 {
			t.Fatalf("got (%d, %d), want (1080, 2400)", w, h)
		}
	})

	t.Run("3_cover_width_height_beats_inline", func(t *testing.T) {
		raw, _ := json.Marshal(map[string]any{
			"aweType":      2702,
			"cover_width":  4096,
			"cover_height": 3072,
			"inline_pic":   inlineB64,
		})
		if w, h := extractImageDimensions(string(raw)); w != 4096 || h != 3072 {
			t.Fatalf("got (%d, %d), want (4096, 3072)", w, h)
		}
	})

	t.Run("4_inline_pic_fallback_when_all_json_dims_absent", func(t *testing.T) {
		raw, _ := json.Marshal(map[string]any{
			"aweType":    2702,
			"inline_pic": inlineB64,
		})
		if w, h := extractImageDimensions(string(raw)); w != 74 || h != 160 {
			t.Fatalf("got (%d, %d), want (74, 160)", w, h)
		}
	})
}

func TestExtractImageDimensions_PartialAndInvalidFallThrough(t *testing.T) {
	inlineB64 := base64.StdEncoding.EncodeToString(makeVP8LLosslessWebP(63, 160, true, 0))

	cases := []struct {
		name  string
		input map[string]any
		wantW int
		wantH int
	}{
		{
			name: "partial_resource_url_falls_through_to_root",
			input: map[string]any{
				"resource_url": map[string]any{"width": 999, "height": 0},
				"width":        800,
				"height":       600,
				"cover_width":  640,
				"cover_height": 480,
			},
			wantW: 800, wantH: 600,
		},
		{
			name: "negative_root_falls_through_to_cover",
			input: map[string]any{
				"resource_url": map[string]any{"width": -1, "height": 500},
				"width":        1080,
				"height":       -20,
				"cover_width":  640,
				"cover_height": 1632,
			},
			wantW: 640, wantH: 1632,
		},
		{
			name: "partial_cover_falls_through_to_inline_pic",
			input: map[string]any{
				"width":        0,
				"height":       100,
				"cover_width":  640,
				"cover_height": 0,
				"inline_pic":   inlineB64,
			},
			wantW: 63, wantH: 160,
		},
		{
			name: "all_partial_no_inline_returns_zero",
			input: map[string]any{
				"resource_url": map[string]any{"width": 500},
				"height":       700,
				"cover_width":  640,
			},
			wantW: 0, wantH: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, _ := json.Marshal(tc.input)
			w, h := extractImageDimensions(string(raw))
			if w != tc.wantW || h != tc.wantH {
				t.Fatalf("got (%d, %d), want (%d, %d)", w, h, tc.wantW, tc.wantH)
			}
		})
	}
}

func TestExtractImageDimensions_InlinePicHeaderDecoding(t *testing.T) {
	cases := []struct {
		name  string
		bytes []byte
		wantW int
		wantH int
	}{
		{
			name:  "webp_vp8_lossy_with_scale_bits",
			bytes: makeVP8LossyWebP(63, 160, 2, 3),
			wantW: 63, wantH: 160,
		},
		{
			name:  "webp_vp8l_lossless_with_alpha",
			bytes: makeVP8LLosslessWebP(1080, 2400, true, 0),
			wantW: 1080, wantH: 2400,
		},
		{
			name:  "webp_vp8x_extended_large_canvas",
			bytes: makeVP8XExtendedWebP(4096, 3072),
			wantW: 4096, wantH: 3072,
		},
		{
			name:  "png_stdlib",
			bytes: makeSyntheticPNG(t, 123, 456),
			wantW: 123, wantH: 456,
		},
		{
			name:  "jpeg_stdlib",
			bytes: makeSyntheticJPEG(t, 321, 210),
			wantW: 321, wantH: 210,
		},
		{
			name:  "gif_stdlib",
			bytes: makeSyntheticGIF(t, 88, 99),
			wantW: 88, wantH: 99,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, _ := json.Marshal(map[string]any{
				"aweType":    2702,
				"inline_pic": base64.StdEncoding.EncodeToString(tc.bytes),
			})
			w, h := extractImageDimensions(string(raw))
			if w != tc.wantW || h != tc.wantH {
				t.Fatalf("extractImageDimensions() = (%d, %d), want (%d, %d)", w, h, tc.wantW, tc.wantH)
			}
		})
	}
}

func TestExtractImageDimensions_MalformedAndTruncatedBytesNoPanic(t *testing.T) {
	vp8BadStart := makeVP8LossyWebP(100, 200, 0, 0)
	vp8BadStart[23] = 0x00

	vp8Interframe := makeVP8LossyWebP(100, 200, 0, 0)
	vp8Interframe[20] |= 1

	vp8ZeroDims := makeVP8LossyWebP(0, 0, 0, 0)

	vp8lBadSig := makeVP8LLosslessWebP(100, 200, false, 0)
	vp8lBadSig[20] = 0x00

	vp8lBadVersion := makeVP8LLosslessWebP(100, 200, false, 1)

	vp8TamperedRiffSize4 := makeVP8LossyWebP(100, 200, 0, 0)
	binary.LittleEndian.PutUint32(vp8TamperedRiffSize4[4:8], 4)

	vp8TamperedRiffSizeExceedsLen := makeVP8LossyWebP(100, 200, 0, 0)
	binary.LittleEndian.PutUint32(vp8TamperedRiffSizeExceedsLen[4:8], uint32(len(vp8TamperedRiffSizeExceedsLen)))

	vp8TamperedChunkSizeMax := makeVP8LossyWebP(100, 200, 0, 0)
	binary.LittleEndian.PutUint32(vp8TamperedChunkSizeMax[16:20], 0xffffffff)

	vp8TamperedChunkSizeTooSmall := makeVP8LossyWebP(100, 200, 0, 0)
	binary.LittleEndian.PutUint32(vp8TamperedChunkSizeTooSmall[16:20], 9)

	vp8lTamperedChunkSizeTooSmall := makeVP8LLosslessWebP(100, 200, false, 0)
	binary.LittleEndian.PutUint32(vp8lTamperedChunkSizeTooSmall[16:20], 4)

	vp8lMissingOddPadByte := makeVP8LLosslessWebP(100, 200, false, 0)[:25]
	binary.LittleEndian.PutUint32(vp8lMissingOddPadByte[4:8], 17)

	vp8xTamperedChunkSizeNot10 := append(makeVP8XExtendedWebP(100, 200), 0x00, 0x00)
	binary.LittleEndian.PutUint32(vp8xTamperedChunkSizeNot10[4:8], uint32(len(vp8xTamperedChunkSizeNot10)-8))
	binary.LittleEndian.PutUint32(vp8xTamperedChunkSizeNot10[16:20], 12)

	vp8xMaxCanvasOverflow := makeVP8XExtendedWebP(100, 200)
	for i := 24; i < 30; i++ {
		vp8xMaxCanvasOverflow[i] = 0xff
	}

	unknownChunk := []byte("RIFF\x18\x00\x00\x00WEBPVPX9\x0c\x00\x00\x00123456789012")

	malformedPayloads := []struct {
		name string
		data []byte
	}{
		{"truncated_riff_12", []byte("RIFF\x04\x00\x00\x00WEBP")},
		{"truncated_vp8_24", syntheticWebP()},
		{"truncated_vp8_29", makeVP8LossyWebP(100, 200, 0, 0)[:29]},
		{"truncated_vp8l_24", makeVP8LLosslessWebP(100, 200, false, 0)[:24]},
		{"truncated_vp8x_29", makeVP8XExtendedWebP(100, 200)[:29]},
		{"vp8_bad_start_code", vp8BadStart},
		{"vp8_interframe", vp8Interframe},
		{"vp8_zero_dims", vp8ZeroDims},
		{"vp8l_bad_signature", vp8lBadSig},
		{"vp8l_bad_version", vp8lBadVersion},
		{"vp8_tampered_riff_size_4", vp8TamperedRiffSize4},
		{"vp8_tampered_riff_size_exceeds_len", vp8TamperedRiffSizeExceedsLen},
		{"vp8_tampered_chunk_size_0xffffffff", vp8TamperedChunkSizeMax},
		{"vp8_tampered_chunk_size_too_small", vp8TamperedChunkSizeTooSmall},
		{"vp8l_tampered_chunk_size_too_small", vp8lTamperedChunkSizeTooSmall},
		{"vp8l_missing_odd_pad_byte", vp8lMissingOddPadByte},
		{"vp8x_tampered_chunk_size_not_10", vp8xTamperedChunkSizeNot10},
		{"vp8x_canvas_product_overflow_max_uint32", vp8xMaxCanvasOverflow},
		{"webp_unknown_chunk", unknownChunk},
		{"truncated_png_header", []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00}},
		{"truncated_jpeg_header", []byte{0xff, 0xd8, 0xff, 0xe0, 0x00}},
		{"truncated_gif_header", []byte("GIF89a\x01")},
	}

	for _, tc := range malformedPayloads {
		t.Run(tc.name, func(t *testing.T) {
			raw, _ := json.Marshal(map[string]any{
				"aweType":    2702,
				"inline_pic": base64.StdEncoding.EncodeToString(tc.data),
			})
			w, h := extractImageDimensions(string(raw))
			if w != 0 || h != 0 {
				t.Fatalf("expected (0, 0) for malformed %s, got (%d, %d)", tc.name, w, h)
			}
		})
	}

	// Non-JSON / empty / invalid JSON inputs
	for _, raw := range []string{"", "plain text", "{invalid json", "[]"} {
		if w, h := extractImageDimensions(raw); w != 0 || h != 0 {
			t.Fatalf("extractImageDimensions(%q) = (%d, %d), want (0, 0)", raw, w, h)
		}
	}
}
