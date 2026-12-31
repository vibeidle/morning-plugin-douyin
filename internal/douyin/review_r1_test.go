package douyin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// M2 (+ Polish 2): Block HTTP redirects across ALL 4 VOD/TOS upload steps
// (im/upload/config/v2, ApplyUploadInner, TOS upload, CommitUploadInner).
func TestReviewR1_M2_VODUploadBlocksRedirects(t *testing.T) {
	for _, stage := range []string{"config", "apply", "tos", "commit"} {
		t.Run(stage, func(t *testing.T) {
			var evilHits atomic.Int32
			evilSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				evilHits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer evilSrv.Close()

			var mainURL string
			mainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/aweme/v1/web/im/upload/config/v2":
					if stage == "config" {
						http.Redirect(w, r, evilSrv.URL+"/steal-config", http.StatusTemporaryRedirect)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"status_code": 0,
						"public_file_config": map[string]any{
							"access_key_id":     "AK",
							"secret_access_key": "SK",
							"session_token":     "TOK",
							"space_name":        "im_space",
						},
					})
				case r.URL.Path == "/" && r.URL.Query().Get("Action") == "ApplyUploadInner":
					if stage == "apply" {
						http.Redirect(w, r, evilSrv.URL+"/steal-apply", http.StatusTemporaryRedirect)
						return
					}
					host := strings.TrimPrefix(mainURL, "http://")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Result": map[string]any{
							"UploadAddress": map[string]any{
								"SessionKey":  "sess-key-secret",
								"UploadHosts": []string{host},
								"StoreInfos": []map[string]any{
									{"StoreUri": "tos-cn-o/item", "Auth": "tos-auth"},
								},
							},
						},
					})
				case strings.HasPrefix(r.URL.Path, "/upload/v1/"):
					if stage == "tos" {
						http.Redirect(w, r, evilSrv.URL+"/steal-tos", http.StatusTemporaryRedirect)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 2000})
				case r.URL.Path == "/" && r.URL.Query().Get("Action") == "CommitUploadInner":
					if stage == "commit" {
						http.Redirect(w, r, evilSrv.URL+"/steal-commit", http.StatusTemporaryRedirect)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Result": map[string]any{
							"Results": []map[string]any{{
								"Uri":       "tos-cn-o/plain",
								"UriStatus": 2000,
								"Encryption": map[string]any{
									"Uri":       "tos-cn-o/enc",
									"SecretKey": strings.Repeat("aa", 32),
								},
							}},
						},
					})
				default:
					http.NotFound(w, r)
				}
			}))
			defer mainSrv.Close()
			mainURL = mainSrv.URL

			c := NewClient(Config{
				BaseURL:                   mainSrv.URL,
				VODBaseURL:                mainSrv.URL,
				CookieHeader:              "sessionid=test-cookie",
				DisableThrottleOnLoopback: true,
			})
			_, err := c.UploadFile(context.Background(), []byte("sensitive-attachment"))
			if err == nil {
				t.Fatalf("stage=%s expected redirect error, got nil", stage)
			}
			if !errors.Is(err, ErrUploadHostBlocked) {
				t.Fatalf("stage=%s expected ErrUploadHostBlocked, got %v", stage, err)
			}
			if got := evilHits.Load(); got != 0 {
				t.Fatalf("stage=%s evil redirect target received %d hits, want 0", stage, got)
			}
		})
	}
}

// M3: Block HTTP redirects on Frontier WebSocket handshake so access_key/device_id never leak in Referer.
func TestReviewR1_M3_FrontierHandshakeBlocksRedirects(t *testing.T) {
	var evilHits atomic.Int32
	evilSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		evilHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer evilSrv.Close()

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evilSrv.URL+"/leak", http.StatusFound)
	}))
	defer redirSrv.Close()

	wsURL := "ws" + strings.TrimPrefix(redirSrv.URL, "http")
	c := NewClient(Config{
		FrontierWSURL:             wsURL,
		CookieHeader:              "sessionid=test-cookie",
		DisableThrottleOnLoopback: true,
	})
	defer c.CloseFrontier()

	err := c.RecallMessage(context.Background(), "1001", RecallMessageRequest{
		ConvID:          "0:1:1001:2002",
		ConvShortID:     11,
		ConvType:        1,
		ServerMessageID: 99,
	})
	if err == nil {
		t.Fatalf("expected handshake redirect to fail, got nil")
	}
	if got := evilHits.Load(); got != 0 {
		t.Fatalf("evil redirect target received %d hits, want 0", got)
	}
}

// M6: Require Encryption.Uri and Encryption.SecretKey in CommitUploadInner.
func TestReviewR1_M6_CommitUploadInnerRequiresEncryption(t *testing.T) {
	for _, tc := range []struct {
		name string
		enc  map[string]any
	}{
		{name: "missing_encryption", enc: nil},
		{name: "empty_secret_key", enc: map[string]any{"Uri": "tos-cn-o/enc", "SecretKey": ""}},
		{name: "empty_uri", enc: map[string]any{"Uri": "", "SecretKey": strings.Repeat("11", 32)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var srvURL string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/aweme/v1/web/im/upload/config/v2":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"status_code": 0,
						"inner_image_config": map[string]any{
							"access_key_id":     "AK",
							"secret_access_key": "SK",
							"session_token":     "TOK",
							"space_name":        "im_img",
						},
						"public_file_config": map[string]any{
							"access_key_id":     "AK",
							"secret_access_key": "SK",
							"session_token":     "TOK",
							"space_name":        "im_file",
						},
					})
				case r.URL.Path == "/" && r.URL.Query().Get("Action") == "ApplyUploadInner":
					host := strings.TrimPrefix(srvURL, "http://")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Result": map[string]any{
							"UploadAddress": map[string]any{
								"SessionKey":  "sk",
								"UploadHosts": []string{host},
								"StoreInfos": []map[string]any{
									{"StoreUri": "tos-cn-o/item", "Auth": "auth"},
								},
							},
						},
					})
				case strings.HasPrefix(r.URL.Path, "/upload/v1/"):
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 2000})
				case r.URL.Path == "/" && r.URL.Query().Get("Action") == "CommitUploadInner":
					resObj := map[string]any{"Uri": "tos-cn-o/plain-only", "UriStatus": 2000}
					if tc.enc != nil {
						resObj["Encryption"] = tc.enc
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Result": map[string]any{"Results": []map[string]any{resObj}},
					})
				}
			}))
			defer srv.Close()
			srvURL = srv.URL

			c := NewClient(Config{
				BaseURL:                   srv.URL,
				VODBaseURL:                srv.URL,
				CookieHeader:              "sessionid=ok",
				DisableThrottleOnLoopback: true,
			})
			if _, err := c.UploadFile(context.Background(), []byte("hello")); !errors.Is(err, ErrDegraded) {
				t.Fatalf("UploadFile expected ErrDegraded for %s, got %v", tc.name, err)
			}
			if _, err := c.UploadImage(context.Background(), makeWaveBPNG(t, 4, 4)); !errors.Is(err, ErrDegraded) {
				t.Fatalf("UploadImage expected ErrDegraded for %s, got %v", tc.name, err)
			}
		})
	}
}

// M10: Frontier ACK dispatch must strictly match BOTH inner env.Seq AND env.Cmd.
func TestReviewR1_M10_FrontierStrictCmdAndInnerSeqACK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"www.douyin.com"}})
		if err != nil {
			return
		}
		defer ws.CloseNow()
		ctx := r.Context()
		for {
			typ, data, err := ws.Read(ctx)
			if err != nil {
				return
			}
			if typ != websocket.MessageBinary {
				continue
			}
			frame, ok := DecodeFrontierFrame(data)
			if !ok {
				continue
			}
			// Decode incoming request cmd & seq.
			reqFields, _ := DecodeProtoFields(frame.Payload)
			var reqCmd, reqSeq uint64
			for _, f := range reqFields {
				if f.Num == 1 && f.Wire == 0 {
					reqCmd = f.Var
				} else if f.Num == 2 && f.Wire == 0 {
					reqSeq = f.Var
				}
			}
			// 1. Send mismatched CMD (705 instead of 702) with matching seq and status=0!
			wrongCmdResp := buildMockIMResponse(IMCmdModifyProp, reqSeq, 0, nil)
			_ = ws.Write(ctx, websocket.MessageBinary, EncodeFrontierFrame(FrontierFrame{
				SeqID: frame.SeqID, Service: frontierServiceIM, Method: frontierMethodReq, PayloadType: "pb", Payload: wrongCmdResp,
			}))
			// 2. Send matching outer Frame.SeqID + matching cmd=702, but OFFSET inner seq (reqSeq+99) with status=0!
			wrongInnerSeqResp := buildMockIMResponse(reqCmd, reqSeq+99, 0, nil)
			_ = ws.Write(ctx, websocket.MessageBinary, EncodeFrontierFrame(FrontierFrame{
				SeqID: frame.SeqID, Service: frontierServiceIM, Method: frontierMethodReq, PayloadType: "pb", Payload: wrongInnerSeqResp,
			}))
			// 3. Finally send the TRUE matching ACK with non-zero error status=500!
			trueFailResp := buildMockIMResponse(reqCmd, reqSeq, 500, nil)
			_ = ws.Write(ctx, websocket.MessageBinary, EncodeFrontierFrame(FrontierFrame{
				SeqID: frame.SeqID, Service: frontierServiceIM, Method: frontierMethodReq, PayloadType: "pb", Payload: trueFailResp,
			}))
		}
	}))
	defer srv.Close()

	c := NewClient(Config{
		FrontierWSURL:             "ws" + strings.TrimPrefix(srv.URL, "http"),
		CookieHeader:              "sessionid=ok",
		DisableThrottleOnLoopback: true,
	})
	defer c.CloseFrontier()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := c.RecallMessage(ctx, "1001", RecallMessageRequest{
		ConvID: "0:1:1001:2002", ConvShortID: 11, ConvType: 1, ServerMessageID: 55,
	})
	if err == nil {
		t.Fatalf("RecallMessage must reject mismatched cmd/seq ACKs and fail on true status=500 ACK, got nil")
	}
}

func buildMockIMResponse(cmd, seq, status uint64, body []byte) []byte {
	var b []byte
	b = append(b, EncodeVarintField(1, cmd)...)
	b = append(b, EncodeVarintField(2, seq)...)
	b = append(b, EncodeVarintField(3, status)...)
	if len(body) > 0 {
		b = append(b, EncodeBytesField(6, EncodeBytesField(cmd, body))...)
	}
	return b
}

// M11: Single-flight Frontier dialing shares one connection between RunFrontier and on-demand RPC.
func TestReviewR1_M11_FrontierSingleFlightDial(t *testing.T) {
	var handshakes atomic.Int32
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	rpcGotFrame := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := handshakes.Add(1)
		if n == 1 {
			close(firstEntered)
			<-releaseFirst
		}
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"www.douyin.com"}})
		if err != nil {
			return
		}
		defer ws.CloseNow()
		ctx := r.Context()
		for {
			typ, data, err := ws.Read(ctx)
			if err != nil {
				return
			}
			if typ != websocket.MessageBinary {
				continue
			}
			frame, ok := DecodeFrontierFrame(data)
			if !ok {
				continue
			}
			reqFields, _ := DecodeProtoFields(frame.Payload)
			var reqCmd, reqSeq uint64
			for _, f := range reqFields {
				if f.Num == 1 && f.Wire == 0 {
					reqCmd = f.Var
				} else if f.Num == 2 && f.Wire == 0 {
					reqSeq = f.Var
				}
			}
			select {
			case rpcGotFrame <- struct{}{}:
			default:
			}
			ack := buildMockIMResponse(reqCmd, reqSeq, 0, nil)
			_ = ws.Write(ctx, websocket.MessageBinary, EncodeFrontierFrame(FrontierFrame{
				SeqID: frame.SeqID, Service: frontierServiceIM, Method: frontierMethodReq, PayloadType: "pb", Payload: ack,
			}))
		}
	}))
	defer srv.Close()

	c := NewClient(Config{
		FrontierWSURL:             "ws" + strings.TrimPrefix(srv.URL, "http"),
		CookieHeader:              "sessionid=shared",
		DisableThrottleOnLoopback: true,
	})
	defer c.CloseFrontier()

	runCtx, cancelRun := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.RunFrontier(runCtx, "1001", nil, nil)
	}()

	<-firstEntered

	// While RunFrontier's handshake is paused, start an on-demand RPC for the same identity.
	rpcErrCh := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		rpcErrCh <- c.RecallMessage(ctx, "1001", RecallMessageRequest{
			ConvID: "0:1:1001:2002", ConvShortID: 11, ConvType: 1, ServerMessageID: 88,
		})
	}()

	// Give the on-demand RPC a moment to join the in-flight dial rather than opening a second handshake.
	time.Sleep(80 * time.Millisecond)
	close(releaseFirst)

	if err := <-rpcErrCh; err != nil {
		t.Fatalf("RecallMessage should succeed on shared connection, got err: %v", err)
	}
	if got := handshakes.Load(); got != 1 {
		t.Fatalf("expected exactly 1 shared Frontier handshake, got %d", got)
	}

	cancelRun()
	c.CloseFrontier()
	wg.Wait()
}

// M12: ResetFrontier during an in-flight dial must invalidate the old dial so old cookie NEVER executes RPCs.
func TestReviewR1_M12_ResetFrontierDuringInFlightDial(t *testing.T) {
	var (
		cookieMu    sync.RWMutex
		curCookie   = "sessionid=OLD_COOKIE"
		oldGotRPC   atomic.Bool
		newGotRPC   atomic.Bool
		oldEntered  = make(chan struct{})
		releaseOld  = make(chan struct{})
		oldEnteredO sync.Once
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ck := r.Header.Get("Cookie")
		isOld := strings.Contains(ck, "OLD_COOKIE")
		if isOld {
			oldEnteredO.Do(func() { close(oldEntered) })
			// Deliberately wait on barrier (simulating slow network/handshake not yet aborted).
			<-releaseOld
		}
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"www.douyin.com"}})
		if err != nil {
			return
		}
		defer ws.CloseNow()
		ctx := r.Context()
		for {
			typ, data, err := ws.Read(ctx)
			if err != nil {
				return
			}
			if typ != websocket.MessageBinary {
				continue
			}
			if isOld {
				oldGotRPC.Store(true)
			} else {
				newGotRPC.Store(true)
			}
			frame, ok := DecodeFrontierFrame(data)
			if !ok {
				continue
			}
			reqFields, _ := DecodeProtoFields(frame.Payload)
			var reqCmd, reqSeq uint64
			for _, f := range reqFields {
				if f.Num == 1 && f.Wire == 0 {
					reqCmd = f.Var
				} else if f.Num == 2 && f.Wire == 0 {
					reqSeq = f.Var
				}
			}
			ack := buildMockIMResponse(reqCmd, reqSeq, 0, nil)
			_ = ws.Write(ctx, websocket.MessageBinary, EncodeFrontierFrame(FrontierFrame{
				SeqID: frame.SeqID, Service: frontierServiceIM, Method: frontierMethodReq, PayloadType: "pb", Payload: ack,
			}))
		}
	}))
	defer srv.Close()

	c := NewClient(Config{
		FrontierWSURL: "ws" + strings.TrimPrefix(srv.URL, "http"),
		CookieProvider: func() string {
			cookieMu.RLock()
			defer cookieMu.RUnlock()
			return curCookie
		},
		DisableThrottleOnLoopback: true,
	})
	defer c.CloseFrontier()

	oldErrCh := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		oldErrCh <- c.ModifyMessageProperty(ctx, "1001", ModifyPropertyRequest{
			ConvID: "0:1:1001:2002", ConvShortID: 11, ConvType: 1,
			ServerMessageID: 100, Operation: ModifyPropertyOpAdd, Key: "se:[微笑]", IdempotentID: "1001",
		})
	}()

	<-oldEntered

	// Rotate cookie and call ResetFrontier while old dial is still in progress!
	cookieMu.Lock()
	curCookie = "sessionid=NEW_COOKIE"
	cookieMu.Unlock()
	c.ResetFrontier()

	// Release old handshake after ResetFrontier returned.
	close(releaseOld)

	if err := <-oldErrCh; err == nil {
		t.Fatalf("expected old-cookie RPC across ResetFrontier to fail, got nil")
	}
	if oldGotRPC.Load() {
		t.Fatalf("old-cookie connection MUST NOT execute RPC after ResetFrontier")
	}

	// Subsequent RPC must dial cleanly with NEW_COOKIE.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.ModifyMessageProperty(ctx, "1001", ModifyPropertyRequest{
		ConvID: "0:1:1001:2002", ConvShortID: 11, ConvType: 1,
		ServerMessageID: 100, Operation: ModifyPropertyOpAdd, Key: "se:[微笑]", IdempotentID: "1001",
	}); err != nil {
		t.Fatalf("new-cookie RPC failed: %v", err)
	}
	if !newGotRPC.Load() {
		t.Fatalf("expected new-cookie connection to execute RPC")
	}
}

// M16: Whitespace-only empty JSON objects ("{ }", "{\n}") must be treated as empty in recall control dedup.
func TestReviewR1_M16_WhitespaceEmptyJSONRecallControl(t *testing.T) {
	ext := map[string]string{
		"s:is_recalled": "true",
		"s:recall_uid":  "1001",
		"a:is_server":   "true",
	}
	for _, raw := range []string{"", "{}", "{ }", "{\n\t }", "  {  }  "} {
		if !IsControlMessage(7, "200", raw, ext) {
			t.Fatalf("IsControlMessage(raw=%q) = false, want true", raw)
		}
		nm := NormalizeMessageWithSelf(RawMessage{
			ServerID:   "200",
			ConvID:     "0:1:1001:2002",
			TypeCode:   7,
			RawContent: raw,
			Ext:        ext,
			IsRecalled: true,
		}, "1001", nil)
		if nm.Visible {
			t.Fatalf("NormalizeMessageWithSelf(raw=%q).Visible = true, want false", raw)
		}
	}

	// Non-empty recalled message (e.g. aweType=703) must remain visible.
	nmReal := NormalizeMessageWithSelf(RawMessage{
		ServerID:   "199",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		RawContent: `{"aweType":703,"text":"original text"}`,
		Ext: map[string]string{
			"s:recalled":   "true",
			"s:recall_uid": "1001",
		},
		IsRecalled: true,
	}, "1001", nil)
	if !nmReal.Visible {
		t.Fatalf("recalled target message with aweType=703 must remain visible")
	}
}

// M19: dedupeStickers must treat id_str="0" as missing ID and fall back to canonical URL path.
func TestReviewR1_M19_DedupeStickersZeroIDString(t *testing.T) {
	items := []StickerItem{
		{ID: 0, IDStr: "0", DisplayName: "A", URL: "https://p3-sign.douyinpic.com/path/sticker-a.webp?x-signature=sig1"},
		{ID: 0, IDStr: "0", DisplayName: "B", URL: "https://p3-sign.douyinpic.com/path/sticker-b.webp?x-signature=sig2"},
		// Same sticker as A with rotated signature -> MUST dedupe!
		{ID: 0, IDStr: "0", DisplayName: "A-dup", URL: "https://p3-sign.douyinpic.com/path/sticker-a.webp?x-signature=sig3"},
	}
	got := dedupeStickers(items)
	if len(got) != 2 {
		t.Fatalf("dedupeStickers len=%d, want 2 (got %+v)", len(got), got)
	}
	if got[0].DisplayName != "A" || got[1].DisplayName != "B" {
		t.Fatalf("unexpected dedupeStickers output: %+v", got)
	}
}

// M20 (normalize side): Persist s:client_message_id from f9 ext into payload.douyin.clientMessageId.
func TestReviewR1_M20_NormalizePersistsClientMessageID(t *testing.T) {
	const wantUUID = "11111111-2222-4333-8444-555555555555"
	nm := NormalizeMessageWithSelf(RawMessage{
		ServerID:   "300",
		ConvID:     "0:1:1001:2002",
		TypeCode:   7,
		RawContent: `{"aweType":700,"text":"hello"}`,
		Ext: map[string]string{
			"s:client_message_id": wantUUID,
		},
	}, "1001", nil)
	var payload struct {
		Douyin map[string]any `json:"douyin"`
	}
	if err := json.Unmarshal(nm.Payload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got, _ := payload.Douyin["clientMessageId"].(string); got != wantUUID {
		t.Fatalf("payload.douyin.clientMessageId=%q, want %q (raw=%s)", got, wantUUID, string(nm.Payload))
	}
}
