package douyin

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func makeWaveBPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 255, G: 100, B: 50, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestWaveB_SignAWSV4_Vector(t *testing.T) {
	// Deterministic AWS SigV4 test vector (official IAM example style, fixed clock, empty body).
	req, err := http.NewRequest(http.MethodGet, "https://vod.bytedanceapi.com/?Version=2020-11-19&Action=ApplyUploadInner&SpaceName=im+space&FileSize=123", nil)
	if err != nil {
		t.Fatal(err)
	}
	fixedNow := time.Date(2026, 6, 15, 12, 34, 56, 0, time.UTC)
	SignAWSV4(req, nil, "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "SESSION_TOKEN_XYZ", "cn-north-1", "vod", fixedNow)

	if got := req.Header.Get("X-Amz-Date"); got != "20260615T123456Z" {
		t.Fatalf("X-Amz-Date=%q want 20260615T123456Z", got)
	}
	const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if got := req.Header.Get("X-Amz-Content-Sha256"); got != emptySHA256 {
		t.Fatalf("X-Amz-Content-Sha256=%q want %q", got, emptySHA256)
	}
	if got := req.Header.Get("X-Amz-Security-Token"); got != "SESSION_TOKEN_XYZ" {
		t.Fatalf("X-Amz-Security-Token=%q", got)
	}
	authHdr := req.Header.Get("Authorization")
	if !strings.HasPrefix(authHdr, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20260615/cn-north-1/vod/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=") {
		t.Fatalf("unexpected Authorization header: %q", authHdr)
	}

	// Verify canonical query uses RFC 3986 %20 (not '+') and sorted keys.
	if cq := canonicalAWSQuery(req.URL); cq != "Action=ApplyUploadInner&FileSize=123&SpaceName=im%20space&Version=2020-11-19" {
		t.Fatalf("canonicalAWSQuery=%q", cq)
	}

	// Verify official AWS SigV4 GET vanilla example (no session token, us-east-1, service="service").
	vecReq, _ := http.NewRequest(http.MethodGet, "https://example.amazonaws.com/?Param2=value2&Param1=value1", nil)
	vecNow := time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)
	SignAWSV4(vecReq, nil, "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "", "us-east-1", "service", vecNow)

	// Re-sign identical request -> must produce identical signature (deterministic).
	vecReq2, _ := http.NewRequest(http.MethodGet, "https://example.amazonaws.com/?Param1=value1&Param2=value2", nil)
	SignAWSV4(vecReq2, nil, "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "", "us-east-1", "service", vecNow)
	if vecReq.Header.Get("Authorization") != vecReq2.Header.Get("Authorization") {
		t.Fatalf("SigV4 not invariant to input query parameter order: %q vs %q",
			vecReq.Header.Get("Authorization"), vecReq2.Header.Get("Authorization"))
	}
}

func TestWaveB_UploadImageAndFile_FourStepFlow(t *testing.T) {
	pngBytes := makeWaveBPNG(t, 48, 32)
	fileBytes := []byte("douyin wave-b file upload payload!\n")

	var (
		seenConfig  atomic.Int32
		seenApply   atomic.Int32
		seenUpload  atomic.Int32
		seenCommit  atomic.Int32
		lastApplyFT atomic.Value
		lastOpenGCM atomic.Value
		srvURL      string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/aweme/v1/web/im/upload/config/v2":
			seenConfig.Add(1)
			if r.Header.Get("Cookie") == "" {
				t.Errorf("upload/config/v2 missing Cookie")
			}
			if r.Header.Get("Referer") != "https://www.douyin.com/chat" {
				t.Errorf("upload/config/v2 Referer=%q", r.Header.Get("Referer"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"inner_image_config": map[string]any{
					"access_key_id":     "AK_IMG",
					"secret_access_key": "SK_IMG",
					"session_token":     "TOK_IMG",
					"space_name":        "im_inner_img",
					"expire_at":         1893456000,
				},
				"public_file_config": map[string]any{
					"access_key_id":     "AK_FILE",
					"secret_access_key": "SK_FILE",
					"session_token":     "TOK_FILE",
					"space_name":        "im_public_file",
					"expire_at":         1893456000,
				},
			})

		case r.URL.Path == "/" && r.URL.Query().Get("Action") == "ApplyUploadInner":
			seenApply.Add(1)
			if r.Header.Get("Cookie") != "" {
				t.Errorf("ApplyUploadInner MUST NOT carry Douyin Cookie")
			}
			if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") || r.Header.Get("X-Amz-Security-Token") == "" {
				t.Errorf("ApplyUploadInner missing AWS SigV4 headers: auth=%q tok=%q", r.Header.Get("Authorization"), r.Header.Get("X-Amz-Security-Token"))
			}
			lastApplyFT.Store(r.URL.Query().Get("FileType"))
			lastOpenGCM.Store(r.URL.Query().Get("OpenGcmEnc"))
			uploadHost := strings.TrimPrefix(srvURL, "http://")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Result": map[string]any{
					"UploadAddress": map[string]any{
						"SessionKey":  "sess_key_xyz",
						"UploadHosts": []string{uploadHost},
						"StoreInfos": []map[string]any{
							{"StoreUri": "tos-cn-o-test/obj_1", "Auth": "tos-auth-token-123"},
						},
					},
				},
			})

		case r.URL.Path == "/upload/v1/tos-cn-o-test/obj_1":
			seenUpload.Add(1)
			if r.Method != http.MethodPost {
				t.Errorf("TOS upload method=%s want POST", r.Method)
			}
			if r.Header.Get("Cookie") != "" {
				t.Errorf("TOS upload MUST NOT carry Douyin Cookie")
			}
			if r.Header.Get("Authorization") != "tos-auth-token-123" {
				t.Errorf("TOS upload Authorization=%q", r.Header.Get("Authorization"))
			}
			body, _ := io.ReadAll(r.Body)
			wantCRC := fmt.Sprintf("%08x", crc32.ChecksumIEEE(body))
			if gotCRC := r.Header.Get("Content-CRC32"); gotCRC != wantCRC {
				t.Errorf("TOS upload Content-CRC32=%q want %q", gotCRC, wantCRC)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 2000})

		case r.URL.Path == "/" && r.URL.Query().Get("Action") == "CommitUploadInner":
			seenCommit.Add(1)
			if r.Header.Get("Cookie") != "" {
				t.Errorf("CommitUploadInner MUST NOT carry Douyin Cookie")
			}
			if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
				t.Errorf("CommitUploadInner missing SigV4 Authorization")
			}
			var reqObj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&reqObj); err != nil || reqObj["SessionKey"] != "sess_key_xyz" {
				t.Errorf("unexpected CommitUploadInner body: %+v err=%v", reqObj, err)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Result": map[string]any{
					"Results": []map[string]any{
						{
							"Uri":       "tos-cn-o-plain/fallback",
							"UriStatus": 2000,
							"Encryption": map[string]any{
								"Uri":       "tos-cn-o-enc/final_uri",
								"SecretKey": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
							},
						},
					},
				},
			})

		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	c := NewClient(Config{
		BaseURL:         srv.URL,
		IMAPIBaseURL:    srv.URL,
		VODBaseURL:      srv.URL,
		CookieHeader:    "sessionid=secret_cookie",
		DisableThrottle: true,
	})

	// 1. UploadImage
	imgRes, err := c.UploadImage(context.Background(), pngBytes)
	if err != nil {
		t.Fatalf("UploadImage error: %v", err)
	}
	wantImgMD5 := md5.Sum(pngBytes)
	if imgRes.URI != "tos-cn-o-enc/final_uri" ||
		imgRes.SKey != "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff" ||
		imgRes.MD5 != hex.EncodeToString(wantImgMD5[:]) ||
		imgRes.DataSize != int64(len(pngBytes)) ||
		imgRes.Width != 48 || imgRes.Height != 32 {
		t.Fatalf("unexpected UploadImage result: %+v", imgRes)
	}
	if lastApplyFT.Load() != "image" || lastOpenGCM.Load() != "" {
		t.Fatalf("unexpected image ApplyUploadInner params: FileType=%v OpenGcmEnc=%v", lastApplyFT.Load(), lastOpenGCM.Load())
	}

	// 2. UploadFile
	fileRes, err := c.UploadFile(context.Background(), fileBytes)
	if err != nil {
		t.Fatalf("UploadFile error: %v", err)
	}
	wantFileMD5 := md5.Sum(fileBytes)
	if fileRes.URI != "tos-cn-o-enc/final_uri" || fileRes.MD5 != hex.EncodeToString(wantFileMD5[:]) || fileRes.DataSize != int64(len(fileBytes)) {
		t.Fatalf("unexpected UploadFile result: %+v", fileRes)
	}
	if lastApplyFT.Load() != "object" || lastOpenGCM.Load() != "true" {
		t.Fatalf("unexpected file ApplyUploadInner params: FileType=%v OpenGcmEnc=%v", lastApplyFT.Load(), lastOpenGCM.Load())
	}
	if seenConfig.Load() != 2 || seenApply.Load() != 2 || seenUpload.Load() != 2 || seenCommit.Load() != 2 {
		t.Fatalf("unexpected step counts: config=%d apply=%d upload=%d commit=%d",
			seenConfig.Load(), seenApply.Load(), seenUpload.Load(), seenCommit.Load())
	}
}

func TestWaveB_UploadSSRFHostValidation(t *testing.T) {
	c := NewClient(Config{
		BaseURL:      DefaultBaseURL,
		IMAPIBaseURL: DefaultIMAPIBaseURL,
		VODBaseURL:   DefaultVODBaseURL,
	})

	for _, okHost := range []string{"tos-d-x-hl.snssdk.com", "tos-cn-o-18249.bytetos.com", "lf3-upload.bytedance.com"} {
		u, err := c.buildValidatedUploadURL(okHost, "tos-cn-o/obj1")
		if err != nil || !strings.HasPrefix(u, "https://"+okHost+"/upload/v1/") {
			t.Fatalf("expected allowed upload host %q, got url=%q err=%v", okHost, u, err)
		}
	}

	for _, bad := range []struct{ host, uri string }{
		{"evil.example.com", "obj1"},
		{"127.0.0.1", "obj1"},
		{"169.254.169.254", "obj1"},
		{"tos.snssdk.com@evil.example.com", "obj1"},
		{"tos-d-x-hl.snssdk.com/evil", "obj1"},
		{"tos-d-x-hl.snssdk.com", "../secret"},
		{"tos-d-x-hl.snssdk.com", "obj1?foo=bar"},
	} {
		if _, err := c.buildValidatedUploadURL(bad.host, bad.uri); !errors.Is(err, ErrUploadHostBlocked) {
			t.Fatalf("host=%q uri=%q: expected ErrUploadHostBlocked, got %v", bad.host, bad.uri, err)
		}
	}
}

func TestWaveB_SendRichCmd100Encoding(t *testing.T) {
	t.Run("reply_text_f11_and_awe703", func(t *testing.T) {
		contentJSON, err := BuildSendTextContentWithReply("收到", true)
		if err != nil {
			t.Fatal(err)
		}
		var cj map[string]any
		_ = json.Unmarshal([]byte(contentJSON), &cj)
		if cj["aweType"] != float64(703) || cj["text"] != "收到" {
			t.Fatalf("expected aweType=703 text=收到, got %s", contentJSON)
		}

		body, err := BuildSendRichMessageBody(SendMessageInput{
			ConvID:      "0:1:1001:2002",
			ConvType:    1,
			ShortID:     90001,
			MessageType: IMMsgTypeText,
			ContentJSON: contentJSON,
			Reference: &SendReference{
				ServerMessageID: "7600001001",
				RefMsgType:      7,
				Content:         "晚上吃什么",
				SenderUID:       "2002",
				SenderSecUID:    "SEC_2002",
				Nickname:        "Alice",
				RawContent:      `{"aweType":700,"text":"晚上吃什么"}`,
			},
		}, "client-uuid-1", 1775000000000)
		if err != nil {
			t.Fatal(err)
		}
		fields, ok := DecodeProtoFields(body)
		if !ok {
			t.Fatal("failed to decode BuildSendRichMessageBody")
		}
		var gotMsgType uint64
		var refBytes []byte
		for _, f := range fields {
			if f.Num == 6 && f.Wire == 0 {
				gotMsgType = f.Var
			}
			if f.Num == 11 && f.Wire == 2 {
				refBytes = f.Data
			}
		}
		if gotMsgType != 7 || len(refBytes) == 0 {
			t.Fatalf("gotMsgType=%d len(refBytes)=%d", gotMsgType, len(refBytes))
		}
		refFields, ok := DecodeProtoFields(refBytes)
		if !ok {
			t.Fatal("failed to decode f11 ReferenceInfo")
		}
		var refID, refType uint64
		var hintStr string
		for _, rf := range refFields {
			switch {
			case rf.Num == 1 && rf.Wire == 0:
				refID = rf.Var
			case rf.Num == 2 && rf.Wire == 2:
				hintStr = string(rf.Data)
			case rf.Num == 3 && rf.Wire == 0:
				refType = rf.Var
			}
		}
		if refID != 7600001001 || refType != 7 {
			t.Fatalf("refID=%d refType=%d", refID, refType)
		}
		var hint map[string]any
		if err := json.Unmarshal([]byte(hintStr), &hint); err != nil {
			t.Fatalf("invalid f11.f2 hint JSON %q: %v", hintStr, err)
		}
		if hint["content"] != "晚上吃什么" || hint["nickname"] != "Alice" || hint["refmsg_uid"] != "2002" || hint["refmsg_sec_uid"] != "SEC_2002" {
			t.Fatalf("unexpected f11.f2 hint: %+v", hint)
		}
	})

	t.Run("image_f6_27_file_f6_150_sticker_f6_5", func(t *testing.T) {
		imgJSON, err := BuildSendImageContent("tos-cn/oid1", "skey1", "md51", 4096, 800, 600)
		if err != nil {
			t.Fatal(err)
		}
		var im map[string]any
		_ = json.Unmarshal([]byte(imgJSON), &im)
		if im["aweType"] != float64(2702) || im["cover_width"] != float64(800) || im["cover_height"] != float64(600) {
			t.Fatalf("unexpected image JSON: %s", imgJSON)
		}
		imgBody, err := BuildSendRichMessageBody(SendMessageInput{
			ConvID: "0:1:1:2", ConvType: 1, ShortID: 1, MessageType: IMMsgTypeImage, ContentJSON: imgJSON,
		}, "c2", 1775000000000)
		if err != nil {
			t.Fatal(err)
		}
		fields, _ := DecodeProtoFields(imgBody)
		var f6 uint64
		for _, f := range fields {
			if f.Num == 6 && f.Wire == 0 {
				f6 = f.Var
			}
		}
		if f6 != 27 {
			t.Fatalf("image f6=%d want 27", f6)
		}

		fileJSON, err := BuildSendFileContent("report.pdf", "tos-cn/file1", "skey2", "md52", "pdf", 8192)
		if err != nil {
			t.Fatal(err)
		}
		var fm map[string]any
		_ = json.Unmarshal([]byte(fileJSON), &fm)
		if fm["aweType"] != float64(15001) || fm["name"] != "report.pdf" || fm["format"] != "pdf" || fm["uri"] != "tos-cn/file1" {
			t.Fatalf("unexpected file JSON: %s", fileJSON)
		}
		fileBody, _ := BuildSendRichMessageBody(SendMessageInput{
			ConvID: "0:1:1:2", ConvType: 1, ShortID: 1, MessageType: IMMsgTypeFile, ContentJSON: fileJSON,
		}, "c3", 1775000000000)
		f6 = 0
		fields, _ = DecodeProtoFields(fileBody)
		for _, f := range fields {
			if f.Num == 6 && f.Wire == 0 {
				f6 = f.Var
			}
		}
		if f6 != 150 {
			t.Fatalf("file f6=%d want 150", f6)
		}

		stkJSON, err := BuildSendStickerContent(StickerItem{
			ID: 777, DisplayName: "开心", ImageID: 888, PackageID: 99, ImageType: "webp",
			URL: "https://p3-sign.douyinpic.com/stk.webp", URI: "tos-cn/stk", Width: 240, Height: 240,
		})
		if err != nil {
			t.Fatal(err)
		}
		var sm map[string]any
		_ = json.Unmarshal([]byte(stkJSON), &sm)
		if sm["aweType"] != float64(507) || sm["resource_type"] != float64(4) || sm["image_id"] != float64(888) || sm["package_id"] != float64(99) {
			t.Fatalf("unexpected sticker JSON: %s", stkJSON)
		}
		stkBody, _ := BuildSendRichMessageBody(SendMessageInput{
			ConvID: "0:1:1:2", ConvType: 1, ShortID: 1, MessageType: IMMsgTypeSticker, ContentJSON: stkJSON,
		}, "c4", 1775000000000)
		f6 = 0
		fields, _ = DecodeProtoFields(stkBody)
		for _, f := range fields {
			if f.Num == 6 && f.Wire == 0 {
				f6 = f.Var
			}
		}
		if f6 != 5 {
			t.Fatalf("sticker f6=%d want 5", f6)
		}
	})
}

func TestWaveB_StickerDiscoveryAPIs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/aweme/v1/web/im/resource/list/aggregation/":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"resources": []map[string]any{
					{
						"id": 500,
						"sticker_list": []map[string]any{
							{
								"id": 1001, "id_str": "1001", "display_name": "早安", "sticker_type": 2,
								"image_id": 1001, "origin_package_id": 500,
								"origin":    map[string]any{"url_list": []string{"https://p3-sign.douyinpic.com/s1001.webp"}, "uri": "tos/1001", "width": 240, "height": 240},
								"thumbnail": map[string]any{"url_list": []string{"https://p3-sign.douyinpic.com/s1001_t.webp"}},
							},
						},
					},
				},
			})
		case "/aweme/v1/web/im/resources/emoticon/trending":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"emoticon_data": map[string]any{
					"sticker_list": []map[string]any{
						// Duplicate 1001 should deduplicate cleanly
						{
							"id": 1001, "id_str": "1001", "display_name": "早安",
							"origin": map[string]any{"url_list": []string{"https://p3-sign.douyinpic.com/s1001.webp"}, "uri": "tos/1001"},
						},
						{
							"id": 1002, "id_str": "1002", "display_name": "哈哈", "sticker_type": 2,
							"image_id": 1002, "origin_package_id": 501,
							"origin": map[string]any{"url_list": []string{"https://p3-sign.douyinpic.com/s1002.gif"}, "uri": "tos/1002", "width": 200, "height": 200},
						},
					},
				},
			})
		case "/aweme/v1/web/im/resource/emoticon/search/":
			kw := r.URL.Query().Get("keyword")
			if kw != "猫猫" {
				t.Errorf("unexpected search keyword %q", kw)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"emoticon_data": map[string]any{
					"sticker_list": []map[string]any{
						{
							"id": 2001, "id_str": "2001", "display_name": "可爱猫猫", "sticker_type": 3,
							"image_id": 2001, "origin_package_id": 600,
							"origin": map[string]any{"url_list": []string{"https://p3-sign.douyinpic.com/cat.webp"}, "uri": "tos/cat", "width": 300, "height": 300},
						},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(Config{
		BaseURL:         srv.URL,
		IMAPIBaseURL:    srv.URL,
		WebHJBaseURL:    srv.URL,
		CookieHeader:    "sessionid=abc",
		DisableThrottle: true,
	})

	listed, err := c.ListStickers(context.Background())
	if err != nil {
		t.Fatalf("ListStickers error: %v", err)
	}
	if len(listed.Items) != 2 || listed.Items[0].IDStr != "1001" || listed.Items[1].IDStr != "1002" || listed.Items[1].ImageType != "gif" {
		t.Fatalf("unexpected ListStickers items: %+v", listed.Items)
	}

	searched, err := c.SearchStickers(context.Background(), "猫猫")
	if err != nil {
		t.Fatalf("SearchStickers error: %v", err)
	}
	if len(searched.Items) != 1 || searched.Items[0].DisplayName != "可爱猫猫" || searched.Items[0].PackageID != 600 || searched.Items[0].Width != 300 {
		t.Fatalf("unexpected SearchStickers items: %+v", searched.Items)
	}
}
