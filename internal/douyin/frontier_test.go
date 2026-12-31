package douyin

import (
	"context"
	"crypto/md5"
	"encoding/hex"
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

func TestFrontier_ParseConversationInfoV2_Ticket_AndAutoDisable(t *testing.T) {
	const wantTicket = "ticket_121_bytes_synthetic_example_0123456789abcdef"
	raw := ConcatBytes(
		EncodeStringField(1, "0:1:1001:2002"),
		EncodeVarintField(2, 90001),
		EncodeVarintField(3, 1),
		EncodeStringField(4, wantTicket),
	)
	info, ok := ParseConversationInfoV2(raw)
	if !ok {
		t.Fatal("ParseConversationInfoV2 failed")
	}
	if info.ConvID != "0:1:1001:2002" || info.ShortID != 90001 || info.Ticket != wantTicket {
		t.Fatalf("unexpected ConversationInfo: %+v", info)
	}

	// Non-default IMAPIBaseURL with empty FrontierWSURL must auto-disable Frontier WS.
	cMock := NewClient(Config{BaseURL: "http://127.0.0.1:18080", IMAPIBaseURL: "http://127.0.0.1:18080"})
	if cMock.FrontierEnabled() {
		t.Fatal("expected FrontierEnabled()=false when IMAPIBaseURL is a custom test server and FrontierWSURL is empty")
	}

	// Production default config enables Frontier WS.
	cProd := NewClient(Config{})
	if !cProd.FrontierEnabled() {
		t.Fatal("expected FrontierEnabled()=true for default production config")
	}
}

func TestFrontier_AccessKeyHandshakeHeartbeatAndPush(t *testing.T) {
	const selfUID = "100012345"
	wantSum := md5.Sum([]byte("9" + "e1bd35ec9db7b8d846de66ed140b1ad9" + selfUID + "f8a69f1719916z"))
	wantAK := hex.EncodeToString(wantSum[:])
	if got := BuildFrontierAccessKey(selfUID); got != wantAK {
		t.Fatalf("BuildFrontierAccessKey=%q want %q", got, wantAK)
	}

	heartbeatSeen := make(chan struct{}, 4)
	pushCh := make(chan string, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("aid") != "6383" || q.Get("fpid") != "9" || q.Get("device_id") != selfUID ||
			q.Get("access_key") != wantAK || q.Get("device_platform") != "douyin_pc" || q.Get("version_code") != "0" {
			t.Errorf("unexpected handshake query: %s", r.URL.RawQuery)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Header.Get("Cookie") != "sessionid=synth_ws_cookie" || r.Header.Get("Origin") != "https://www.douyin.com" {
			t.Errorf("unexpected handshake headers: Cookie=%q Origin=%q", r.Header.Get("Cookie"), r.Header.Get("Origin"))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"www.douyin.com"}})
		if err != nil {
			return
		}
		defer ws.Close(websocket.StatusNormalClosure, "")

		// Push 1: cmd=500 with direct f500.f2 conv_id.
		push1Payload := buildTestIMResponse(IMCmdNewMsgNotify, 1, 0, "", EncodeStringField(2, "0:1:1001:2002"))
		push1Frame := EncodeFrontierFrame(FrontierFrame{
			SeqID: 1, LogID: 1700000001000, Service: frontierServiceIM, Method: frontierMethodReq,
			PayloadType: "pb", Payload: push1Payload,
		})
		_ = ws.Write(r.Context(), websocket.MessageBinary, push1Frame)

		// Push 2: cmd=500 with fallback f500.f5 (MessageBody) -> f1 conv_id.
		fallbackMsg := EncodeStringField(1, "0:2:998877")
		push2Payload := buildTestIMResponse(IMCmdNewMsgNotify, 2, 0, "", EncodeBytesField(5, fallbackMsg))
		push2Frame := EncodeFrontierFrame(FrontierFrame{
			SeqID: 2, LogID: 1700000002000, Service: frontierServiceIM, Method: frontierMethodReq,
			PayloadType: "pb", Payload: push2Payload,
		})
		_ = ws.Write(r.Context(), websocket.MessageBinary, push2Frame)

		// Wait for client "hi" heartbeat and echo "hi" back.
		for {
			typ, data, err := ws.Read(r.Context())
			if err != nil {
				return
			}
			if typ == websocket.MessageText && string(data) == "hi" {
				select {
				case heartbeatSeen <- struct{}{}:
				default:
				}
				_ = ws.Write(r.Context(), websocket.MessageText, []byte("hi"))
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/v2"
	c := NewClient(Config{
		BaseURL:                   srv.URL,
		IMAPIBaseURL:              srv.URL,
		FrontierWSURL:             wsURL,
		FrontierHeartbeatInterval: 40 * time.Millisecond,
		FrontierReconnectBase:     30 * time.Millisecond,
		CookieHeader:              "sessionid=synth_ws_cookie",
		DisableThrottle:           true,
	})
	defer c.CloseFrontier()

	ctx, cancel := context.WithCancel(context.Background())
	connectedCh := make(chan bool, 4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.RunFrontier(ctx, selfUID, func(convID string) {
			pushCh <- convID
		}, func(connected bool) {
			select {
			case connectedCh <- connected:
			default:
			}
		})
	}()

	// Expect connected + both push conv_ids + heartbeat.
	var gotConvs []string
	deadline := time.After(5 * time.Second)
	for len(gotConvs) < 2 {
		select {
		case cid := <-pushCh:
			gotConvs = append(gotConvs, cid)
		case <-deadline:
			t.Fatalf("timed out waiting for 2 cmd=500 pushes, got %v", gotConvs)
		}
	}
	if gotConvs[0] != "0:1:1001:2002" || gotConvs[1] != "0:2:998877" {
		t.Fatalf("unexpected push convIDs: %v", gotConvs)
	}

	select {
	case <-heartbeatSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for client 'hi' heartbeat")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RunFrontier did not shut down cleanly")
	}
}

func TestFrontier_Recall702_ModifyProperty705_ConcurrentRPC_AndDropFailFast(t *testing.T) {
	type decodedRPC struct {
		seq   uint64
		cmd   uint64
		inner []byte
	}
	var (
		mu             sync.Mutex
		recorded       []decodedRPC
		dropNext       atomic.Bool
		fail705Status  atomic.Uint64
		outOfOrderHold = make(chan struct{})
		rpcCount       atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"www.douyin.com"}})
		if err != nil {
			return
		}
		defer ws.Close(websocket.StatusNormalClosure, "")

		var writeMu sync.Mutex
		sendResp := func(cmd, seq, status uint64, payload []byte) {
			imResp := buildTestIMResponse(cmd, seq, status, "", payload)
			frame := EncodeFrontierFrame(FrontierFrame{
				SeqID: seq, LogID: uint64(time.Now().UnixMilli()),
				Service: frontierServiceIM, Method: frontierMethodReq,
				PayloadType: "pb", Payload: imResp,
			})
			writeMu.Lock()
			_ = ws.Write(r.Context(), websocket.MessageBinary, frame)
			writeMu.Unlock()
		}

		for {
			typ, data, err := ws.Read(r.Context())
			if err != nil {
				return
			}
			if typ != websocket.MessageBinary {
				continue
			}
			if dropNext.Load() {
				// Simulate sudden server disconnect mid-RPC.
				_ = ws.Close(websocket.StatusGoingAway, "drop")
				return
			}
			frame, ok := DecodeFrontierFrame(data)
			if !ok {
				continue
			}
			outer, ok := DecodeProtoFields(frame.Payload)
			if !ok {
				continue
			}
			var cmd, seq uint64
			var f8 []byte
			for _, f := range outer {
				switch {
				case f.Num == 1 && f.Wire == 0:
					cmd = f.Var
				case f.Num == 2 && f.Wire == 0:
					seq = f.Var
				case f.Num == 8 && f.Wire == 2:
					f8 = f.Data
				}
			}
			var inner []byte
			if bFields, ok := DecodeProtoFields(f8); ok {
				for _, bf := range bFields {
					if bf.Num == cmd && bf.Wire == 2 {
						inner = bf.Data
					}
				}
			}
			mu.Lock()
			recorded = append(recorded, decodedRPC{seq: seq, cmd: cmd, inner: inner})
			mu.Unlock()

			n := rpcCount.Add(1)
			if n == 1 {
				// Delay response #1 slightly so response #2 arrives FIRST (testing out-of-order seq correlation!).
				go func(c, s uint64) {
					<-outOfOrderHold
					sendResp(c, s, 0, nil)
				}(cmd, seq)
				continue
			}
			if n == 2 {
				sendResp(cmd, seq, 0, EncodeVarintField(1, 0))
				close(outOfOrderHold)
				continue
			}
			if cmd == IMCmdModifyProp {
				st := fail705Status.Load()
				sendResp(cmd, seq, 0, EncodeVarintField(1, st))
				continue
			}
			sendResp(cmd, seq, 0, nil)
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/v2"
	c := NewClient(Config{
		BaseURL:         srv.URL,
		IMAPIBaseURL:    srv.URL,
		FrontierWSURL:   wsURL,
		CookieHeader:    "sessionid=rpc_cookie",
		DisableThrottle: true,
	})
	defer c.CloseFrontier()

	// 1. Concurrent cmd=702 recall & cmd=705 add reaction (out-of-order server reply correlation!).
	var wg sync.WaitGroup
	var errRecall, errReact error
	wg.Add(2)
	go func() {
		defer wg.Done()
		errRecall = c.RecallMessage(context.Background(), "1001", RecallMessageRequest{
			ConvID: "0:1:1001:2002", ConvShortID: 90001, ConvType: 1, ServerMessageID: 7600001001,
		})
	}()
	go func() {
		defer wg.Done()
		// Brief stagger so recall is #1 (held) and react is #2 (replies first).
		time.Sleep(15 * time.Millisecond)
		errReact = c.ModifyMessageProperty(context.Background(), "1001", ModifyPropertyRequest{
			ConvID: "0:1:1001:2002", ConvType: 1, ConvShortID: 90001, ServerMessageID: 7600001002,
			ClientMessageID: "client-uuid-705", Operation: ModifyPropertyOpAdd,
			Key: "se:[微笑]", Value: "", IdempotentID: "1001", Ticket: "conv_ticket_abc",
		})
	}()
	wg.Wait()
	if errRecall != nil || errReact != nil {
		t.Fatalf("concurrent RPCs failed: recall=%v react=%v", errRecall, errReact)
	}

	// Verify cmd=702 and cmd=705 wire encoding in recorded RPCs.
	mu.Lock()
	recs := append([]decodedRPC(nil), recorded...)
	mu.Unlock()
	if len(recs) != 2 {
		t.Fatalf("expected 2 recorded RPCs, got %d", len(recs))
	}
	var saw702, saw705 bool
	for _, rec := range recs {
		switch rec.cmd {
		case IMCmdRecallMessage:
			saw702 = true
			fs, ok := DecodeProtoFields(rec.inner)
			if !ok {
				t.Fatal("failed decoding cmd=702 body")
			}
			var convID string
			var shortID, convType, msgID uint64
			for _, f := range fs {
				switch {
				case f.Num == 1 && f.Wire == 2:
					convID = string(f.Data)
				case f.Num == 2 && f.Wire == 0:
					shortID = f.Var
				case f.Num == 3 && f.Wire == 0:
					convType = f.Var
				case f.Num == 4 && f.Wire == 0:
					msgID = f.Var
				}
			}
			if convID != "0:1:1001:2002" || shortID != 90001 || convType != 1 || msgID != 7600001001 {
				t.Fatalf("unexpected cmd=702 fields: conv=%q short=%d type=%d msg=%d", convID, shortID, convType, msgID)
			}
		case IMCmdModifyProp:
			saw705 = true
			fs, ok := DecodeProtoFields(rec.inner)
			if !ok {
				t.Fatal("failed decoding cmd=705 outer body")
			}
			var ticket string
			var bodyBytes []byte
			for _, f := range fs {
				if f.Num == 1 && f.Wire == 2 {
					bodyBytes = f.Data
				}
				if f.Num == 2 && f.Wire == 2 {
					ticket = string(f.Data)
				}
			}
			if ticket != "conv_ticket_abc" || len(bodyBytes) == 0 {
				t.Fatalf("unexpected cmd=705 ticket=%q bodyLen=%d", ticket, len(bodyBytes))
			}
			bfs, _ := DecodeProtoFields(bodyBytes)
			var propBytes []byte
			var clientID string
			for _, f := range bfs {
				if f.Num == 5 && f.Wire == 2 {
					clientID = string(f.Data)
				}
				if f.Num == 6 && f.Wire == 2 {
					propBytes = f.Data
				}
			}
			if clientID != "client-uuid-705" || len(propBytes) == 0 {
				t.Fatalf("unexpected cmd=705 clientID=%q propLen=%d", clientID, len(propBytes))
			}
			pfs, _ := DecodeProtoFields(propBytes)
			var op uint64
			var key, idem string
			for _, f := range pfs {
				switch {
				case f.Num == 1 && f.Wire == 0:
					op = f.Var
				case f.Num == 2 && f.Wire == 2:
					key = string(f.Data)
				case f.Num == 4 && f.Wire == 2:
					idem = string(f.Data)
				}
			}
			if op != ModifyPropertyOpAdd || key != "se:[微笑]" || idem != "1001" {
				t.Fatalf("unexpected cmd=705 prop: op=%d key=%q idem=%q", op, key, idem)
			}
		}
	}
	if !saw702 || !saw705 {
		t.Fatalf("missing expected RPCs: saw702=%v saw705=%v", saw702, saw705)
	}

	// 2. Remove reaction (op=1) + non-zero inner status returns error cleanly.
	fail705Status.Store(500)
	err := c.ModifyMessageProperty(context.Background(), "1001", ModifyPropertyRequest{
		ConvID: "0:1:1001:2002", ConvType: 1, ConvShortID: 90001, ServerMessageID: 7600001002,
		Operation: ModifyPropertyOpRemove, Key: "se:[微笑]", IdempotentID: "1001",
	})
	if !errors.Is(err, ErrDegraded) {
		t.Fatalf("expected ErrDegraded on cmd=705 status=500, got %v", err)
	}

	// 3. Server disconnect mid-RPC fails pending waiter immediately (does NOT hang until ctx timeout!).
	dropNext.Store(true)
	dropCtx, cancelDrop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelDrop()
	err = c.RecallMessage(dropCtx, "1001", RecallMessageRequest{
		ConvID: "0:1:1001:2002", ConvShortID: 90001, ConvType: 1, ServerMessageID: 7600001009,
	})
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected immediate failure on WS drop, got %v", err)
	}
}
