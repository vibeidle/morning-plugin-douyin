package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/id"
	"github.com/vibeidle/morning/pkg/tunnel"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/channel"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

// --- Full synthetic ByteDance HTTP + Protobuf upstream server ---

type protoUpstream struct {
	mu sync.Mutex

	authExpired bool
	selfUID     string
	selfSecUID  string
	selfNick    string

	// inbox -> ordered signals
	inboxSignals map[uint64][]douyin.RawMessage
	// convID -> info
	convInfos map[string]douyin.ConversationInfo
	// convID -> newest-first messages
	convMsgs map[string][]douyin.RawMessage
	// secUID -> user profile
	users map[string]douyin.UserProfile

	srv *httptest.Server
}

func newProtoUpstream(t *testing.T) *protoUpstream {
	t.Helper()
	u := &protoUpstream{
		selfUID:      "1001",
		selfSecUID:   "sec_1001",
		selfNick:     "SelfTester",
		inboxSignals: make(map[uint64][]douyin.RawMessage),
		convInfos:    make(map[string]douyin.ConversationInfo),
		convMsgs:     make(map[string][]douyin.RawMessage),
		users:        make(map[string]douyin.UserProfile),
	}
	u.srv = httptest.NewServer(http.HandlerFunc(u.serveHTTP))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *protoUpstream) serveHTTP(w http.ResponseWriter, r *http.Request) {
	u.mu.Lock()
	expired := u.authExpired
	u.mu.Unlock()

	switch r.URL.Path {
	case "/aweme/v1/web/user/profile/self/":
		w.Header().Set("Content-Type", "application/json")
		if expired || !strings.Contains(r.Header.Get("Cookie"), "sessionid=") {
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"not login"}`))
			return
		}
		u.mu.Lock()
		uid, sec, nick := u.selfUID, u.selfSecUID, u.selfNick
		u.mu.Unlock()
		_, _ = fmt.Fprintf(w, `{"status_code":0,"user":{"uid":"%s","sec_uid":"%s","nickname":"%s","unique_id":"dy_%s"}}`, uid, sec, nick, uid)

	case "/aweme/v1/web/im/user/info/":
		w.Header().Set("Content-Type", "application/json")
		if expired {
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"not login"}`))
			return
		}
		_ = r.ParseForm()
		var secIDs []string
		_ = json.Unmarshal([]byte(r.FormValue("sec_user_ids")), &secIDs)
		u.mu.Lock()
		data := make([]map[string]any, 0, len(secIDs))
		for _, s := range secIDs {
			if p, ok := u.users[s]; ok {
				data = append(data, map[string]any{
					"uid":       p.UID,
					"sec_uid":   p.SecUID,
					"nickname":  p.Nickname,
					"unique_id": p.UniqueID,
				})
			}
		}
		u.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"status_code": 0, "data": data})

	case "/v1/message/get_by_user":
		u.handleCmd200(w, r, expired)

	case "/v2/conversation/get_info_list":
		u.handleCmd610(w, r, expired)

	case "/v1/message/get_by_conversation":
		u.handleCmd301(w, r, expired)

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (u *protoUpstream) handleCmd200(w http.ResponseWriter, r *http.Request, expired bool) {
	body, _ := io.ReadAll(r.Body)
	seq, inbox, inner := decodeIMRequest(body)
	if expired {
		_, _ = w.Write(buildIMResp(200, seq, 401, "not login", nil))
		return
	}
	var cursor uint64 = 1
	for _, f := range inner {
		if f.Num == 1 && f.Wire == 0 {
			cursor = f.Var
		}
	}

	u.mu.Lock()
	sigs := append([]douyin.RawMessage(nil), u.inboxSignals[inbox]...)
	u.mu.Unlock()

	var parts [][]byte
	startIdx := 0
	if cursor > 1 {
		startIdx = int(cursor - 1)
	}
	if startIdx > len(sigs) {
		startIdx = len(sigs)
	}
	slice := sigs[startIdx:]
	for _, s := range slice {
		parts = append(parts, douyin.EncodeBytesField(1, encodeRawMsgProto(s)))
	}
	nextCursor := uint64(len(sigs) + 1)
	parts = append(parts, douyin.EncodeVarintField(2, nextCursor))
	parts = append(parts, douyin.EncodeVarintField(3, 0)) // has_more=false
	_, _ = w.Write(buildIMResp(200, seq, 0, "", douyin.ConcatBytes(parts...)))
}

func (u *protoUpstream) handleCmd610(w http.ResponseWriter, r *http.Request, expired bool) {
	body, _ := io.ReadAll(r.Body)
	seq, _, inner := decodeIMRequest(body)
	if expired {
		_, _ = w.Write(buildIMResp(610, seq, 401, "not login", nil))
		return
	}
	var reqIDs []string
	for _, f := range inner {
		if f.Num == 1 && f.Wire == 2 {
			if sub, ok := douyin.DecodeProtoFields(f.Data); ok {
				for _, sf := range sub {
					if sf.Num == 1 && sf.Wire == 2 {
						reqIDs = append(reqIDs, string(sf.Data))
					}
				}
			}
		}
	}
	u.mu.Lock()
	var parts [][]byte
	for _, cid := range reqIDs {
		if info, ok := u.convInfos[cid]; ok {
			parts = append(parts, douyin.EncodeBytesField(1, encodeConvInfoProto(info)))
		}
	}
	u.mu.Unlock()
	_, _ = w.Write(buildIMResp(610, seq, 0, "", douyin.ConcatBytes(parts...)))
}

func (u *protoUpstream) handleCmd301(w http.ResponseWriter, r *http.Request, expired bool) {
	body, _ := io.ReadAll(r.Body)
	seq, _, inner := decodeIMRequest(body)
	if expired {
		_, _ = w.Write(buildIMResp(301, seq, 401, "not login", nil))
		return
	}
	var (
		convID string
		cursor uint64 = douyin.LatestCursorAnchor
		limit  int    = 50
	)
	for _, f := range inner {
		switch f.Num {
		case 1:
			convID = string(f.Data)
		case 5:
			cursor = f.Var
		case 6:
			if f.Var > 0 {
				limit = int(f.Var)
			}
		}
	}

	u.mu.Lock()
	all := append([]douyin.RawMessage(nil), u.convMsgs[convID]...)
	u.mu.Unlock()

	var filtered []douyin.RawMessage
	for _, m := range all {
		if m.CreatedAtUS <= cursor {
			filtered = append(filtered, m)
		}
	}
	hasMore := uint64(0)
	if len(filtered) > limit {
		filtered = filtered[:limit]
		hasMore = 1
	}
	var nextCursor uint64
	if len(filtered) > 0 && filtered[len(filtered)-1].CreatedAtUS > 0 {
		nextCursor = filtered[len(filtered)-1].CreatedAtUS - 1
	}

	var parts [][]byte
	for _, m := range filtered {
		parts = append(parts, douyin.EncodeBytesField(1, encodeRawMsgProto(m)))
	}
	parts = append(parts, douyin.EncodeVarintField(2, nextCursor))
	parts = append(parts, douyin.EncodeVarintField(3, hasMore))
	_, _ = w.Write(buildIMResp(301, seq, 0, "", douyin.ConcatBytes(parts...)))
}

func decodeIMRequest(buf []byte) (seq, inbox uint64, inner []douyin.ProtoField) {
	fields, _ := douyin.DecodeProtoFields(buf)
	var cmd uint64
	var bodyWrap []byte
	for _, f := range fields {
		switch f.Num {
		case 1:
			cmd = f.Var
		case 2:
			seq = f.Var
		case 6:
			inbox = f.Var
		case 8:
			bodyWrap = f.Data
		}
	}
	if len(bodyWrap) > 0 {
		wFields, _ := douyin.DecodeProtoFields(bodyWrap)
		for _, wf := range wFields {
			if wf.Num == cmd && wf.Wire == 2 {
				inner, _ = douyin.DecodeProtoFields(wf.Data)
			}
		}
	}
	return seq, inbox, inner
}

func buildIMResp(cmd, seq, status uint64, errDesc string, payload []byte) []byte {
	parts := [][]byte{
		douyin.EncodeVarintField(1, cmd),
		douyin.EncodeVarintField(2, seq),
		douyin.EncodeVarintField(3, status),
	}
	if errDesc != "" {
		parts = append(parts, douyin.EncodeStringField(4, errDesc))
	}
	if len(payload) > 0 {
		parts = append(parts, douyin.EncodeBytesField(6, douyin.EncodeBytesField(cmd, payload)))
	}
	return douyin.ConcatBytes(parts...)
}

func encodeRawMsgProto(m douyin.RawMessage) []byte {
	serverNum, _ := strconv.ParseUint(m.ServerID, 10, 64)
	senderNum, _ := strconv.ParseUint(m.SenderUID, 10, 64)
	parts := [][]byte{
		douyin.EncodeStringField(1, m.ConvID),
		douyin.EncodeVarintField(2, m.ConvType),
		douyin.EncodeVarintField(3, serverNum),
		douyin.EncodeVarintField(4, m.CreatedAtUS),
		douyin.EncodeVarintField(5, m.ShortID),
		douyin.EncodeVarintField(6, m.TypeCode),
		douyin.EncodeVarintField(7, senderNum),
		douyin.EncodeStringField(8, m.RawContent),
	}
	for k, v := range m.Ext {
		parts = append(parts, douyin.EncodeBytesField(9, douyin.ConcatBytes(
			douyin.EncodeStringField(1, k),
			douyin.EncodeStringField(2, v),
		)))
	}
	if m.TimestampMS > 0 {
		parts = append(parts, douyin.EncodeVarintField(10, uint64(m.TimestampMS)))
	}
	if m.VersionMS > 0 {
		parts = append(parts, douyin.EncodeVarintField(11, uint64(m.VersionMS)))
	}
	if m.SenderSecUID != "" {
		parts = append(parts, douyin.EncodeStringField(14, m.SenderSecUID))
	}
	return douyin.ConcatBytes(parts...)
}

func encodeConvInfoProto(info douyin.ConversationInfo) []byte {
	var pParts [][]byte
	for _, p := range info.Participants {
		uidNum, _ := strconv.ParseUint(p.UID, 10, 64)
		pParts = append(pParts, douyin.EncodeBytesField(1, douyin.ConcatBytes(
			douyin.EncodeVarintField(1, uidNum),
			douyin.EncodeStringField(5, p.SecUID),
		)))
	}
	if info.MembersHasMore {
		pParts = append(pParts, douyin.EncodeVarintField(2, 1))
	}
	var coreParts [][]byte
	if info.CoreInfo.Name != "" {
		coreParts = append(coreParts, douyin.EncodeStringField(4, info.CoreInfo.Name))
	}
	if info.CoreInfo.OwnerUID != "" {
		ownerNum, _ := strconv.ParseUint(info.CoreInfo.OwnerUID, 10, 64)
		coreParts = append(coreParts, douyin.EncodeVarintField(9, ownerNum))
	}
	return douyin.ConcatBytes(
		douyin.EncodeStringField(1, info.ConvID),
		douyin.EncodeVarintField(2, info.ShortID),
		douyin.EncodeVarintField(3, info.ConvType),
		douyin.EncodeBytesField(6, douyin.ConcatBytes(pParts...)),
		douyin.EncodeVarintField(7, uint64(info.MemberCount)),
		douyin.EncodeBytesField(50, douyin.ConcatBytes(coreParts...)),
	)
}

func rawText(convID string, convType, shortID uint64, serverID, senderUID, senderSec string, tsMS int64, text string) douyin.RawMessage {
	content, _ := json.Marshal(map[string]any{"aweType": 700, "text": text})
	return douyin.RawMessage{
		ConvID:       convID,
		ConvType:     convType,
		ShortID:      shortID,
		ServerID:     serverID,
		CreatedAtUS:  uint64(tsMS) * 1000,
		TimestampMS:  tsMS,
		VersionMS:    tsMS,
		TypeCode:     7,
		SenderUID:    senderUID,
		SenderSecUID: senderSec,
		RawContent:   string(content),
		Visible:      true,
	}
}

// --- Acceptance 1 + 3 + 4 + 5 End-to-End Integration Tests ---

func TestAcceptance1_HotImportViaControlSock_AndZeroSecretLeak(t *testing.T) {
	up := newProtoUpstream(t)
	dmConv := "0:1:1001:2002"
	nowMS := time.Now().Add(-5 * time.Minute).UnixMilli()
	up.inboxSignals[2] = []douyin.RawMessage{
		rawText(dmConv, 1, 101, "90001", "2002", "sec_2002", nowMS, "ping"),
	}
	up.convInfos[dmConv] = douyin.ConversationInfo{
		ConvID: dmConv, ShortID: 101, ConvType: 1, MemberCount: 2,
		Participants: []douyin.Participant{{UID: "1001", SecUID: "sec_1001"}, {UID: "2002", SecUID: "sec_2002"}},
	}
	up.users["sec_2002"] = douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}
	up.convMsgs[dmConv] = []douyin.RawMessage{
		rawText(dmConv, 1, 101, "90001", "2002", "sec_2002", nowMS, "欢迎吃火锅"),
	}

	// Minimal morning host stub for serve.
	hostMux := http.NewServeMux()
	hostMux.HandleFunc("/api/channel", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":"ok","data":{"channelID":"` + id.NewTypeID("ch") + `","heartbeatIntervalSeconds":30,"heartbeatTimeoutSeconds":90}}`))
	})
	hostMux.HandleFunc("/api/channel/heartbeat", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":"ok","data":{"alive":true}}`))
	})
	hostMux.HandleFunc("/api/channel/events", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":"ok","data":{"events":[{"notification":"accepted"}]}}`))
	})
	hostMux.HandleFunc("/api/channel/tasks", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":"ok"}`))
	})
	hostMux.HandleFunc("/api/channel/tunnel", func(w http.ResponseWriter, r *http.Request) {
		sess, err := tunnel.Upgrade(w, r)
		if err != nil {
			return
		}
		rev := &http.Server{Handler: hostMux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = sess.Serve(rev) }()
		<-sess.Done()
		_ = rev.Close()
	})
	hostSrv := httptest.NewServer(hostMux)
	defer hostSrv.Close()

	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_POLL_INTERVAL", "50ms")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- runDaemon(ctx, globalOpts{
			DataDir:     dataDir,
			MorningURL:  hostSrv.URL,
			Key:         "test-key",
			ChannelType: "douyin",
		})
	}()

	// Wait for control.sock to come up with 0 accounts.
	ctl := control.NewClient(dataDir)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx); err == nil && st.ServiceRunning {
			if st.TotalAccounts != 0 {
				t.Fatalf("expected 0 accounts before add, got %d", st.TotalAccounts)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for control.sock")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Add account with synthetic Copy-as-cURL via CLI -> goes over control.sock to daemon -> starts live!
	secretTok := "SECRET_CURL_SESSION_TOKEN_987654"
	curlInput := fmt.Sprintf(`curl 'https://www.douyin.com/chat' -H 'cookie: sessionid=%s; sid_guard=tok%%7C1800000000%%7C5184000%%7CMon'`, secretTok)
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"}, strings.NewReader(curlInput), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("hot account add failed: stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	if strings.Contains(stdout.String(), secretTok) || strings.Contains(stderr.String(), secretTok) {
		t.Fatalf("secret leaked in CLI output!")
	}

	// Verify daemon started dy_1001 live and automatically bootstrapped the conversation!
	deadline = time.Now().Add(5 * time.Second)
	for {
		st, err := ctl.Status(ctx)
		if err == nil && len(st.Accounts) == 1 && st.Accounts[0].AuthState == synceng.StateReady && st.TotalMessages >= 1 {
			if st.Accounts[0].UID != "1001" || st.TotalConversations != 1 {
				t.Fatalf("unexpected status after hot sync: %+v", st)
			}
			break
		}
		if time.Now().After(deadline) {
			st, _ := ctl.Status(ctx)
			t.Fatalf("timed out waiting for hot add bootstrap, last status=%+v", st)
		}
		time.Sleep(30 * time.Millisecond)
	}

	cancel()
	<-serveDone
}

func TestAcceptance3_ContinuousConflictHostStub_BoundedRetries_NoMessageBlocking(t *testing.T) {
	// Real yamux tunnel host stub returning continuous "conflict" on every sync.delta
	// while accepting message.created immediately. Verifies N2 backoff [500ms, 5s, 30s, 60s]
	// bounds retries cleanly (at most 3 attempts over 6s) and NEVER blocks message.created!
	var deltaCount atomic.Int32
	var msgCreatedCount atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("/api/channel", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":"ok","data":{"channelID":"` + id.NewTypeID("ch") + `","heartbeatIntervalSeconds":30,"heartbeatTimeoutSeconds":90}}`))
	})
	mux.HandleFunc("/api/channel/heartbeat", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":"ok","data":{"alive":true}}`))
	})
	mux.HandleFunc("/api/channel/events", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []struct {
				Type string `json:"type"`
			} `json:"events"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		results := make([]map[string]string, 0, len(req.Events))
		for _, ev := range req.Events {
			if ev.Type == "sync.delta" {
				deltaCount.Add(1)
				results = append(results, map[string]string{"notification": "conflict"})
			} else {
				if ev.Type == "message.created" {
					msgCreatedCount.Add(1)
				}
				results = append(results, map[string]string{"notification": "accepted"})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"code": "ok", "data": map[string]any{"events": results}})
	})
	mux.HandleFunc("/api/channel/tasks", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":"ok"}`))
	})
	mux.HandleFunc("/api/channel/tunnel", func(w http.ResponseWriter, r *http.Request) {
		sess, err := tunnel.Upgrade(w, r)
		if err != nil {
			return
		}
		rev := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = sess.Serve(rev) }()
		<-sess.Done()
		_ = rev.Close()
	})
	hostSrv := httptest.NewServer(mux)
	defer hostSrv.Close()

	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, _, _ = st.UpsertConversationMeta(context.Background(), []store.Conversation{
		{ConvID: "0:1:1001:2002", ShortID: 1, ConvType: 1, PeerUID: "2002", Name: "Alice"},
	})

	app, err := channel.New(channel.Config{
		MorningURL:  hostSrv.URL,
		Key:         "test-key",
		ChannelType: "douyin",
		AccountID:   "default",
		Store:       st,
		// Real N2 default schedule [500ms, 5s, 30s, 60s]!
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()

	// Wait for initial sync.delta conflict to arrive.
	waitStart := time.Now()
	for deltaCount.Load() == 0 {
		if time.Since(waitStart) > 5*time.Second {
			t.Fatalf("timed out waiting for initial sync.delta")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Emit 5 message.created events + 5 coalesced directory changes while conflict persists.
	for i := 0; i < 5; i++ {
		_ = app.EmitDirectoryChanged(ctx, int64(2+i), nil, nil)
		if err := app.EmitMessagesCreated(ctx, []store.Message{{
			ServerID:    fmt.Sprintf("live_%d", i),
			ConvID:      "0:1:1001:2002",
			SenderUID:   "2002",
			TimestampMS: time.Now().UnixMilli(),
			MsgType:     "text",
			Visible:     true,
			Content:     "unblocked live message",
		}}); err != nil {
			t.Fatalf("message.created blocked during sync.delta conflict: %v", err)
		}
	}
	if got := msgCreatedCount.Load(); got != 5 {
		t.Fatalf("expected 5 message.created accepted unblocked, got %d", got)
	}

	// Wait 1.6s (covers t=0 attempt #1 and t=500ms attempt #2; attempt #3 is at t=5.5s, attempt #4 at t=35.5s).
	time.Sleep(1600 * time.Millisecond)
	gotDeltas := deltaCount.Load()
	if gotDeltas < 2 || gotDeltas > 3 {
		t.Fatalf("expected strictly bounded single-flight backoff retries (2..3 in 1.6s), got %d", gotDeltas)
	}

	cancel()
	<-done
}

func TestAcceptance4_AuthExpired_LocalPageOk_BoundaryActionRequired(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	up := newProtoUpstream(t)
	convID := "0:1:1001:2002"
	now := time.Now().UTC()
	// 25 messages upstream; bootstrap will pull page 1 or seed 20 locally with history_exhausted=0.
	var localMsgs []store.Message
	for i := 0; i < 20; i++ {
		ts := now.Add(-72*time.Hour + time.Duration(i)*time.Minute).UnixMilli()
		localMsgs = append(localMsgs, store.Message{
			ServerID:    fmt.Sprintf("m_%02d", i),
			ConvID:      convID,
			SenderUID:   "2002",
			CreatedAtUS: ts * 1000,
			TimestampMS: ts,
			MsgType:     "text",
			Visible:     true,
			Content:     fmt.Sprintf("msg %d", i),
		})
	}
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{ConvID: convID, ShortID: 101, ConvType: 1, PeerUID: "2002", Name: "Alice"},
	})
	f := false
	_, err = st.UpsertConversationMessages(ctx, convID, localMsgs, store.CoverageUpdate{
		UpdateHead:          true,
		HeadCoveredServerID: "m_19",
		HeadCoveredTimeMS:   localMsgs[19].TimestampMS,
		UpdateOldest:        true,
		OldestCoveredCursor: localMsgs[0].CreatedAtUS - 1,
		OldestCoveredTimeMS: localMsgs[0].TimestampMS,
		HistoryExhausted:    &f,
		ClearHeadDirty:      true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Mark upstream auth_expired and trigger engine into auth_expired state.
	up.authExpired = true
	authMgr := auth.NewManager(shortDir(t))
	_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "expired_tok"}, "", nil)
	dyClient := douyin.NewClient(douyin.Config{
		BaseURL: up.srv.URL, IMAPIBaseURL: up.srv.URL,
		CookieHeader: "sessionid=expired_tok", DisableThrottle: true,
	})
	eng := synceng.NewEngine(synceng.Config{Store: st, Client: dyClient, Auth: authMgr})
	_, _ = eng.PollOnce(ctx)
	if eng.Status(ctx).AuthState != synceng.StateAuthExpired {
		t.Fatalf("expected auth_expired state, got %s", eng.Status(ctx).AuthState)
	}

	app, err := channel.New(channel.Config{
		MorningURL: "http://127.0.0.1:19999",
		Store:      st,
		Sync:       eng,
	})
	if err != nil {
		t.Fatal(err)
	}

	call := func(args map[string]any) (int, map[string]any) {
		raw, _ := json.Marshal(args)
		body, _ := json.Marshal(map[string]any{"callID": id.NewTypeID("call"), "name": "message.list", "arguments": json.RawMessage(raw)})
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		app.Service().ServeHTTP(rec, req)
		var resp map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		return rec.Code, resp
	}

	// Local page 1 (limit=10, before="END") -> 200 OK with 10 items + before_cursor!
	code, resp := call(map[string]any{"sessionID": convID, "before": "END", "limit": 10})
	if code != http.StatusOK {
		t.Fatalf("local page 1 under auth_expired expected 200, got %d: %+v", code, resp)
	}
	p1Cursor := resp["data"].(map[string]any)["pagination"].(map[string]any)["before_cursor"].(string)

	// Local page 2 (items m_00..m_09) -> 200 OK with has_more_before=true + before_cursor!
	code, resp = call(map[string]any{"sessionID": convID, "before": p1Cursor, "limit": 10})
	if code != http.StatusOK {
		t.Fatalf("local page 2 under auth_expired expected 200, got %d: %+v", code, resp)
	}
	p2Pag := resp["data"].(map[string]any)["pagination"].(map[string]any)
	if !p2Pag["has_more_before"].(bool) {
		t.Fatalf("expected has_more_before=true at floor when history_exhausted=0")
	}
	p2Cursor := p2Pag["before_cursor"].(string)

	// Crossing local floor -> MUST return HTTP 503 with code channel.action_required!
	code, resp = call(map[string]any{"sessionID": convID, "before": p2Cursor, "limit": 10})
	if code != http.StatusServiceUnavailable || resp["code"] != "channel.action_required" {
		t.Fatalf("crossing local floor under auth_expired expected 503 channel.action_required, got %d %+v", code, resp)
	}
}

func TestAcceptance5_MediaHead_ConcurrentRangeCancel_SSRF_AndFileResolve(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Create 4 KiB synthetic JPEG encrypted with AES-256-GCM.
	plain := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("A"), 4092)...)
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	block, _ := aes.NewCipher(key)
	gcm, _ := cipher.NewGCM(block)
	nonce := make([]byte, gcm.NonceSize())
	_, _ = rand.Read(nonce)
	cipherBytes := gcm.Seal(nonce, nonce, plain, nil)
	skey := hex.EncodeToString(key)

	var upstreamHits atomic.Int32
	gate := make(chan struct{})
	cdnSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect-ssrf" {
			http.Redirect(w, r, "https://127.0.0.1/secret", http.StatusFound)
			return
		}
		upstreamHits.Add(1)
		<-gate
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(cipherBytes)
	}))
	defer cdnSrv.Close()

	// Register media assets in SQLite store (whitelisted CDN host via custom dial/resolve test seam).
	imgAsset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "enc_img_1",
		Kind:      "image",
		OriginURL: "https://p3-pc.douyinpic.com/img.enc",
		SKey:      skey,
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}
	ssrfAsset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "ssrf_img_1",
		Kind:      "image",
		OriginURL: "https://p3-pc.douyinpic.com/redirect-ssrf",
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}

	mediaSvc := media.NewService(ctx, media.Config{
		MediaDir: shortDir(t),
		Store:    st,
		TestDialContext: func(dCtx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(dCtx, network, cdnSrv.Listener.Addr().String())
		},
		TestTLSConfig: &tls.Config{InsecureSkipVerify: true},
		TestResolveIP: func(_ context.Context, host string) ([]netip.Addr, error) {
			if host == "p3-pc.douyinpic.com" {
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			}
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		},
	})

	app, err := channel.New(channel.Config{
		MorningURL: "http://127.0.0.1:19999",
		Store:      st,
		Media:      mediaSvc,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := app.Service()

	// 1. HEAD /files/<fileID>.jpg must NOT trigger upstream download!
	recHead := httptest.NewRecorder()
	h.ServeHTTP(recHead, httptest.NewRequest(http.MethodHead, "/files/"+imgAsset.FileID+".jpg", nil))
	if recHead.Code != http.StatusOK || upstreamHits.Load() != 0 {
		t.Fatalf("HEAD triggered upstream or failed: status=%d hits=%d", recHead.Code, upstreamHits.Load())
	}

	// 2. file.resolve returns empty URL (never exposes CDN URL or skey!).
	resBody, _ := json.Marshal(map[string]any{
		"callID":    id.NewTypeID("call"),
		"name":      "file.resolve",
		"arguments": map[string]any{"refs": []string{"media://" + imgAsset.FileID + ".jpg"}},
	})
	recResolve := httptest.NewRecorder()
	reqResolve := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(resBody))
	reqResolve.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(recResolve, reqResolve)
	if strings.Contains(recResolve.Body.String(), "douyinpic.com") || strings.Contains(recResolve.Body.String(), skey) {
		t.Fatalf("file.resolve leaked origin URL or skey: %s", recResolve.Body.String())
	}

	// 3. 5 concurrent GET Range: bytes=0-1023, cancel 1st request mid-flight -> singleflight 1 upstream hit, others get 206!
	var wg sync.WaitGroup
	statuses := make([]int, 5)
	lengths := make([]int, 5)
	req0Ctx, cancelReq0 := context.WithCancel(ctx)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rCtx := ctx
			if idx == 0 {
				rCtx = req0Ctx
			}
			req := httptest.NewRequest(http.MethodGet, "/files/"+imgAsset.FileID+".jpg", nil).WithContext(rCtx)
			req.Header.Set("Range", "bytes=0-1023")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			statuses[idx] = rec.Code
			lengths[idx] = rec.Body.Len()
		}(i)
	}
	// Wait for the single upstream request to arrive, cancel caller 0, then release gate.
	for upstreamHits.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	cancelReq0()
	time.Sleep(30 * time.Millisecond)
	close(gate)
	wg.Wait()

	if hits := upstreamHits.Load(); hits != 1 {
		t.Fatalf("singleflight expected exactly 1 upstream download, got %d", hits)
	}
	for i := 1; i < 5; i++ {
		if statuses[i] != http.StatusPartialContent || lengths[i] != 1024 {
			t.Fatalf("caller %d expected 206 with 1024 bytes, got status=%d len=%d", i, statuses[i], lengths[i])
		}
	}

	// 4. 302 redirect to loopback blocked by per-hop anti-SSRF!
	recSSRF := httptest.NewRecorder()
	h.ServeHTTP(recSSRF, httptest.NewRequest(http.MethodGet, "/files/"+ssrfAsset.FileID+".jpg", nil))
	if recSSRF.Code != http.StatusForbidden {
		t.Fatalf("expected 403 SSRF blocked on loopback redirect, got %d: %s", recSSRF.Code, recSSRF.Body.String())
	}
}

func TestAcceptance3_Search_Trigram_ShortCJK_AndSpecialChars_AndFullTimelineCompleteness(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	up := newProtoUpstream(t)
	dmConv := "0:1:1001:2002"
	grpConv := "group:24members"
	baseTS := time.Now().Add(-2 * time.Hour).UnixMilli()

	// DM has 2 messages; 24-member group has 65 visible messages + 2 invisible messages (so >50 requires backfill).
	up.inboxSignals[2] = []douyin.RawMessage{
		rawText(dmConv, 1, 101, "10001", "2002", "sec_2002", baseTS+1000, "dm"),
		rawText(grpConv, 2, 202, "20065", "2002", "sec_2002", baseTS+65000, "group latest"),
	}
	participants := make([]douyin.Participant, 0, 24)
	for i := 1; i <= 24; i++ {
		uid := fmt.Sprintf("%d", 1000+i)
		sec := "sec_" + uid
		participants = append(participants, douyin.Participant{UID: uid, SecUID: sec})
		up.users[sec] = douyin.UserProfile{UID: uid, SecUID: sec, Nickname: "Member_" + uid}
	}
	up.convInfos[dmConv] = douyin.ConversationInfo{
		ConvID: dmConv, ShortID: 101, ConvType: 1, MemberCount: 2,
		Participants: participants[:2],
	}
	up.convInfos[grpConv] = douyin.ConversationInfo{
		ConvID: grpConv, ShortID: 202, ConvType: 2, MemberCount: 24,
		Participants: participants,
		CoreInfo:     douyin.ConversationCoreInfo{Name: "24人火锅群", OwnerUID: "1001"},
	}
	up.convMsgs[dmConv] = []douyin.RawMessage{
		rawText(dmConv, 1, 101, "10002", "2002", "sec_2002", baseTS+2000, "literal a%b match"),
		rawText(dmConv, 1, 101, "10001", "1001", "sec_1001", baseTS+1000, "hello"),
	}

	var wantVisibleGroupIDs []string
	var grpMsgs []douyin.RawMessage
	for i := 65; i >= 1; i-- {
		sid := fmt.Sprintf("%d", 20000+i)
		text := fmt.Sprintf("群消息 %d", i)
		if i == 10 {
			text = "今晚一起吃火锅吧"
		}
		grpMsgs = append(grpMsgs, rawText(grpConv, 2, 202, sid, "1002", "sec_1002", baseTS+int64(i)*1000, text))
		wantVisibleGroupIDs = append(wantVisibleGroupIDs, sid)
	}
	// Inject 2 invisible messages (s:invisible and type_code=50002) that must NEVER appear in timeline or search.
	inv1 := rawText(grpConv, 2, 202, "29991", "1002", "sec_1002", baseTS+66000, "吃火锅 invisible")
	inv1.Ext = map[string]string{"s:invisible": "true"}
	inv2 := douyin.RawMessage{ConvID: grpConv, ConvType: 2, ShortID: 202, ServerID: "29992", CreatedAtUS: uint64(baseTS+67000) * 1000, TimestampMS: baseTS + 67000, TypeCode: 50002, RawContent: `{"text":"吃火锅 ctrl"}`}
	grpMsgs = append([]douyin.RawMessage{inv2, inv1}, grpMsgs...)
	up.convMsgs[grpConv] = grpMsgs

	authMgr := auth.NewManager(shortDir(t))
	_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "ok_sess"}, "", nil)
	dyClient := douyin.NewClient(douyin.Config{
		BaseURL: up.srv.URL, IMAPIBaseURL: up.srv.URL,
		CookieHeader: "sessionid=ok_sess", DisableThrottle: true,
	})
	eng := synceng.NewEngine(synceng.Config{Store: st, Client: dyClient, Auth: authMgr})
	if _, err := eng.PollOnce(ctx); err != nil {
		t.Fatalf("bootstrap failed: %v", err)
	}

	app, err := channel.New(channel.Config{MorningURL: "http://127.0.0.1:19999", Store: st, Sync: eng})
	if err != nil {
		t.Fatal(err)
	}
	h := app.Service()

	call := func(name string, args map[string]any) map[string]any {
		raw, _ := json.Marshal(args)
		body, _ := json.Marshal(map[string]any{"callID": id.NewTypeID("call"), "name": name, "arguments": json.RawMessage(raw)})
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("tool %s failed status=%d body=%s", name, rec.Code, rec.Body.String())
		}
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out["data"].(map[string]any)
	}

	// Page backwards from before="END" all the way to the beginning of grpConv -> must equal ALL 65 visible IDs with zero gaps and zero invisible msgs!
	var collected []string
	cursor := "END"
	for {
		data := call("message.list", map[string]any{"sessionID": grpConv, "before": cursor, "limit": 20})
		for _, it := range data["items"].([]any) {
			collected = append(collected, it.(map[string]any)["id"].(string))
		}
		pag := data["pagination"].(map[string]any)
		if !pag["has_more_before"].(bool) {
			break
		}
		cursor = pag["before_cursor"].(string)
	}
	slices.Sort(collected)
	slices.Sort(wantVisibleGroupIDs)
	if !slices.Equal(collected, wantVisibleGroupIDs) {
		t.Fatalf("collected visible IDs (%d) != upstream cmd=301 visible IDs (%d)", len(collected), len(wantVisibleGroupIDs))
	}

	// Search tests: 2-char "火锅", 3-char "吃火锅", and special char literal "a%b"!
	for _, tc := range []struct {
		kw     string
		wantID string
	}{
		{"火锅", "20010"},
		{"吃火锅", "20010"},
		{"a%b", "10002"},
	} {
		data := call("message.search", map[string]any{"keyword": tc.kw})
		items := data["items"].([]any)
		if len(items) != 1 || items[0].(map[string]any)["id"] != tc.wantID {
			t.Fatalf("search(%q) got %+v, want single match %s", tc.kw, items, tc.wantID)
		}
	}

	// session.list with filter.contactID="2002"
	sData := call("session.list", map[string]any{"filter": map[string]any{"contactID": "2002"}})
	sItems := sData["items"].([]any)
	if len(sItems) != 1 || sItems[0].(map[string]any)["id"] != dmConv {
		t.Fatalf("session.list(filter.contactID=2002) got %+v, want %s", sItems, dmConv)
	}
}
