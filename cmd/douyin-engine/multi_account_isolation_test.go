package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

// multiAccountUpstream serves distinct ProfileSelf, cmd=200, cmd=610, and cmd=301 payloads
// keyed by session cookie token so Codex's M1/M3/M6 multi-account scenarios execute end-to-end.
type multiAccountUpstream struct {
	mu       sync.Mutex
	accounts map[string]*acctFixture // sessionid token -> fixture

	pauseToken string
	pauseHit   chan struct{}
	pauseGate  chan struct{}

	srv *httptest.Server
}

type acctFixture struct {
	uid          string
	secUID       string
	nickname     string
	inboxCursor  uint64
	inboxSignals map[uint64][]douyin.RawMessage
	convInfos    map[string]douyin.ConversationInfo
	convMsgs     map[string][]douyin.RawMessage
	users        map[string]douyin.UserProfile
}

func newMultiAccountUpstream(t *testing.T) *multiAccountUpstream {
	t.Helper()
	u := &multiAccountUpstream{
		accounts: make(map[string]*acctFixture),
	}
	u.srv = httptest.NewServer(http.HandlerFunc(u.serveHTTP))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *multiAccountUpstream) fixtureForCookie(cookie string) (*acctFixture, string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for tok, f := range u.accounts {
		if strings.Contains(cookie, tok) {
			return f, tok
		}
	}
	return nil, ""
}

func (u *multiAccountUpstream) serveHTTP(w http.ResponseWriter, r *http.Request) {
	cookie := r.Header.Get("Cookie")
	fix, tok := u.fixtureForCookie(cookie)

	if r.URL.Path == "/aweme/v1/web/user/profile/self/" {
		u.mu.Lock()
		pTok := u.pauseToken
		pHit := u.pauseHit
		pGate := u.pauseGate
		u.mu.Unlock()
		if pTok != "" && tok == pTok && pGate != nil {
			if pHit != nil {
				select {
				case pHit <- struct{}{}:
				default:
				}
			}
			select {
			case <-pGate:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if fix == nil {
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"not login"}`))
			return
		}
		_, _ = fmt.Fprintf(w, `{"status_code":0,"user":{"uid":"%s","sec_uid":"%s","nickname":"%s","unique_id":"dy_%s"}}`,
			fix.uid, fix.secUID, fix.nickname, fix.uid)
		return
	}

	if fix == nil {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	switch r.URL.Path {
	case "/aweme/v1/web/im/user/info/":
		_ = r.ParseForm()
		var secIDs []string
		_ = json.Unmarshal([]byte(r.FormValue("sec_user_ids")), &secIDs)
		u.mu.Lock()
		data := make([]map[string]any, 0, len(secIDs))
		for _, s := range secIDs {
			if p, ok := fix.users[s]; ok {
				data = append(data, map[string]any{"uid": p.UID, "sec_uid": p.SecUID, "nickname": p.Nickname, "unique_id": p.UniqueID})
			}
		}
		u.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status_code": 0, "data": data})

	case "/v1/message/get_by_user":
		body, _ := io.ReadAll(r.Body)
		seq, inbox, inner := decodeIMRequest(body)
		var cursor uint64 = 1
		for _, f := range inner {
			if f.Num == 1 && f.Wire == 0 {
				cursor = f.Var
			}
		}
		u.mu.Lock()
		sigs := append([]douyin.RawMessage(nil), fix.inboxSignals[inbox]...)
		nextCursor := fix.inboxCursor
		u.mu.Unlock()
		var parts [][]byte
		if cursor < nextCursor {
			for _, s := range sigs {
				parts = append(parts, douyin.EncodeBytesField(1, encodeRawMsgProto(s)))
			}
		}
		parts = append(parts, douyin.EncodeVarintField(2, nextCursor))
		parts = append(parts, douyin.EncodeVarintField(3, 0))
		_, _ = w.Write(buildIMResp(200, seq, 0, "", douyin.ConcatBytes(parts...)))

	case "/v2/conversation/get_info_list":
		body, _ := io.ReadAll(r.Body)
		seq, _, inner := decodeIMRequest(body)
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
			if info, ok := fix.convInfos[cid]; ok {
				parts = append(parts, douyin.EncodeBytesField(1, encodeConvInfoProto(info)))
			}
		}
		u.mu.Unlock()
		_, _ = w.Write(buildIMResp(610, seq, 0, "", douyin.ConcatBytes(parts...)))

	case "/v1/message/get_by_conversation":
		body, _ := io.ReadAll(r.Body)
		seq, _, inner := decodeIMRequest(body)
		var convID string
		for _, f := range inner {
			if f.Num == 1 {
				convID = string(f.Data)
			}
		}
		u.mu.Lock()
		msgs := append([]douyin.RawMessage(nil), fix.convMsgs[convID]...)
		u.mu.Unlock()
		var parts [][]byte
		for _, m := range msgs {
			parts = append(parts, douyin.EncodeBytesField(1, encodeRawMsgProto(m)))
		}
		parts = append(parts, douyin.EncodeVarintField(2, 0))
		parts = append(parts, douyin.EncodeVarintField(3, 0))
		_, _ = w.Write(buildIMResp(301, seq, 0, "", douyin.ConcatBytes(parts...)))

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func makeThreeMsgFixture(uid, nick string, inboxCursor uint64, baseTS int64) *acctFixture {
	f := &acctFixture{
		uid:          uid,
		secUID:       "sec_" + uid,
		nickname:     nick,
		inboxCursor:  inboxCursor,
		inboxSignals: make(map[uint64][]douyin.RawMessage),
		convInfos:    make(map[string]douyin.ConversationInfo),
		convMsgs:     make(map[string][]douyin.RawMessage),
		users:        make(map[string]douyin.UserProfile),
	}
	for i := 1; i <= 3; i++ {
		peer := fmt.Sprintf("%s%d", uid[:3], i+2)
		cid := fmt.Sprintf("0:1:%s:%s", uid, peer)
		sid := fmt.Sprintf("%s000%d", uid, i)
		msg := rawText(cid, 1, uint64(100+i), sid, peer, "sec_"+peer, baseTS+int64(i)*1000, fmt.Sprintf("msg from %s #%d", uid, i))
		f.inboxSignals[2] = append(f.inboxSignals[2], msg)
		f.convInfos[cid] = douyin.ConversationInfo{
			ConvID: cid, ShortID: uint64(100 + i), ConvType: 1, MemberCount: 2,
			Participants: []douyin.Participant{{UID: uid, SecUID: "sec_" + uid}, {UID: peer, SecUID: "sec_" + peer}},
		}
		f.convMsgs[cid] = []douyin.RawMessage{msg}
		f.users["sec_"+peer] = douyin.UserProfile{UID: peer, SecUID: "sec_" + peer, Nickname: "Peer_" + peer}
	}
	return f
}

// TestCodexR1_M1_BoundAccountNoCrossAccountDBWrite reproduces Codex R1 M1:
// Account A (1001) is synced with 3 messages and cursor=11.
// Attempting to update dy_1001 with Account B (2002) using --no-verify (or injecting B's cookie directly)
// MUST NEVER allow B's messages/cursors to be written into A's database!
func TestCodexR1_M1_BoundAccountNoCrossAccountDBWrite(t *testing.T) {
	up := newMultiAccountUpstream(t)
	baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
	up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
	up.accounts["sess_B_2002"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)

	hostSrv := startMinimalMorningHost(t)
	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_POLL_INTERVAL", "200ms")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
	}()

	ctl := control.NewClient(dataDir)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx); err == nil && st.ServiceRunning {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for daemon")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 1. Add Account A and wait until online + 3 messages bootstrapped.
	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader("sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &out, &errBuf); code != 0 {
		t.Fatalf("add A failed: %s", errBuf.String())
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx); err == nil && len(st.Accounts) == 1 && st.Accounts[0].Online && st.Accounts[0].DBStats.Messages == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for A online & 3 messages")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 2. Attempt `ctl account update --account dy_1001 --stdin --no-verify` with Account B -> MUST be rejected!
	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "account", "update", "--account", "dy_1001", "--stdin", "--no-verify", "--data-dir", dataDir, "--json"},
		strings.NewReader("sessionid=sess_B_2002; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &out, &errBuf); code == 0 {
		t.Fatalf("M1: expected --no-verify update on already-bound account dy_1001 to be rejected, stdout=%s", out.String())
	}

	// 3. Also test repeat `ctl account add --no-verify --account dy_1001 --stdin` with B -> MUST be rejected!
	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "account", "add", "--no-verify", "--account", "dy_1001", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader("sessionid=sess_B_2002; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &out, &errBuf); code == 0 {
		t.Fatalf("M1: expected repeat --no-verify add on bound account dy_1001 to be rejected, stdout=%s", out.String())
	}

	// 4. Even if B's cookie is written directly to dy_1001's credentials.json while stopped and daemon restarts,
	// sync engine MUST verify via ProfileSelf BEFORE cmd=200/cmd=301 and refuse to write B's messages/cursors!
	cancel()
	<-done

	credPath, _ := accounts.NewLayout(dataDir).CredentialsPath("dy_1001")
	rawCred, err := os.ReadFile(credPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := strings.ReplaceAll(string(rawCred), "sess_A_1001", "sess_B_2002")
	if err := os.WriteFile(credPath, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		done2 <- runDaemon(ctx2, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
	}()
	deadline = time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx2); err == nil && st.ServiceRunning {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for daemon #2")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Give startup/sync a brief window; even trigger sync explicitly.
	_, _ = ctl.SyncAccounts(ctx2, control.AccountSyncRequest{AccountID: "dy_1001"})
	time.Sleep(150 * time.Millisecond)
	cancel2()
	<-done2

	// Verify A's DB STILL has bound_uid=1001, ONLY A's 3 messages, and both inbox cursors == 11 (NEVER 22)!
	dbPath, _ := accounts.NewLayout(dataDir).DBPath("dy_1001")
	stCheck, err := store.OpenReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer stCheck.Close()
	meta, err := stCheck.GetAccountMeta(context.Background())
	if err != nil || meta.BoundUID != "1001" {
		t.Fatalf("M1: expected bound_uid=1001, got %+v err=%v", meta, err)
	}
	stats, err := stCheck.Stats(context.Background())
	if err != nil || stats.Messages != 3 || stats.Conversations != 3 {
		t.Fatalf("M1: A's DB contaminated! stats=%+v err=%v", stats, err)
	}
	cursors, err := stCheck.ListSyncCursors(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cursors {
		if c.Cursor != 11 {
			t.Fatalf("M1: inbox %d cursor mutated to %d (expected 11)!", c.Inbox, c.Cursor)
		}
	}
}

// TestCodexR1_M3_StopDuringDaemonStartupStaysStopped reproduces Codex R1 M3:
// Pause ProfileSelf for A while A & B are enabled -> stop A & B via IPC -> release A ->
// BOTH must remain enabled=false, running=false, online=false.
func TestCodexR1_M3_StopDuringDaemonStartupStaysStopped(t *testing.T) {
	up := newMultiAccountUpstream(t)
	baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
	up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
	up.accounts["sess_B_2002"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)

	hostSrv := startMinimalMorningHost(t)
	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

	// Offline add A and B (both enabled=true).
	for _, tok := range []string{"sess_A_1001", "sess_B_2002"} {
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid="+tok+"; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("offline add %s failed: %s", tok, e.String())
		}
	}

	// Pause ProfileSelf for A when daemon starts!
	pauseHit := make(chan struct{}, 4)
	pauseGate := make(chan struct{})
	up.mu.Lock()
	up.pauseToken = "sess_A_1001"
	up.pauseHit = pauseHit
	up.pauseGate = pauseGate
	up.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
	}()

	// Wait until ProfileSelf for A has been entered and Control IPC is reachable.
	select {
	case <-pauseHit:
	case <-time.After(5 * time.Second):
		close(pauseGate)
		t.Fatal("timed out waiting for paused ProfileSelf for A")
	}

	// Stop BOTH A and B while A is still mid-startup!
	for _, id := range []string{"dy_1001", "dy_2002"} {
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "stop", "--account", id, "--data-dir", dataDir, "--json"}, nil, &o, &e); code != 0 {
			close(pauseGate)
			t.Fatalf("M3: stop %s failed: %s", id, e.String())
		}
		var act control.AccountActionResponse
		if err := json.Unmarshal(o.Bytes(), &act); err != nil || act.Account.Enabled || act.Account.Running {
			close(pauseGate)
			t.Fatalf("M3: unexpected stop %s response: %s", id, o.String())
		}
	}

	// Release A's ProfileSelf gate and wait briefly -> NEITHER A nor B may come back online!
	close(pauseGate)
	time.Sleep(250 * time.Millisecond)

	ctl := control.NewClient(dataDir)
	st, err := ctl.Status(ctx)
	if err != nil {
		t.Fatalf("status after release: %v", err)
	}
	for _, a := range st.Accounts {
		if a.Enabled || a.Running || a.Online {
			t.Fatalf("M3: stopped account %s came back online! summary=%+v", a.ID, a)
		}
	}

	cancel()
	<-done
}

// TestCodexR1_M4_TargetAccountDaemonRejectsStartingOtherAccount reproduces Codex R1 M4:
// daemon --account dy_1001 must refuse starting dy_2002 via IPC (start/restart/add).
func TestCodexR1_M4_TargetAccountDaemonRejectsStartingOtherAccount(t *testing.T) {
	srv, _, _ := startSyntheticProfileServer(t)
	hostSrv := startMinimalMorningHost(t)
	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", srv.URL)

	for _, tok := range []string{"sess_acct_A_secret", "sess_acct_B_secret"} {
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid="+tok+"; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("add failed: %s", e.String())
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runDaemon(ctx, globalOpts{
			DataDir:       dataDir,
			MorningURL:    hostSrv.URL,
			Key:           "target-key",
			ChannelType:   "douyin",
			TargetAccount: "dy_1001",
		})
	}()

	ctl := control.NewClient(dataDir)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx); err == nil && st.OnlineAccounts == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for dy_1001 online")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Attempt to start/restart dy_2002 via IPC -> MUST be rejected and dy_2002 must stay stopped!
	for _, action := range []string{"start", "restart"} {
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", action, "--account", "dy_2002", "--data-dir", dataDir, "--json"}, nil, &o, &e); code == 0 {
			t.Fatalf("M4: expected %s dy_2002 rejected in --account dy_1001 mode, stdout=%s", action, o.String())
		}
		if !strings.Contains(e.String(), "target_account_restricted") {
			t.Fatalf("M4: expected target_account_restricted for %s, got stderr=%s", action, e.String())
		}
	}

	st, err := ctl.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.OnlineAccounts != 1 {
		t.Fatalf("M4: expected only 1 online account, got %d (%+v)", st.OnlineAccounts, st.Accounts)
	}
	for _, a := range st.Accounts {
		if a.ID == "dy_2002" && (a.Running || a.Online || a.ChannelID != "") {
			t.Fatalf("M4: non-target account dy_2002 started/registered! %+v", a)
		}
	}

	cancel()
	<-done
}

// TestCodexR1_M5_SupervisedEOFWithLockedSQLiteExitsUnder2sWithCode0 reproduces Codex R1 M5:
// Two enabled accounts A & B; another SQLite connection holds BEGIN EXCLUSIVE on B's douyin.db.
// Supervised stdin EOF MUST exit with code 0 in well under 2s, releasing IPC and daemon.lock!
func TestCodexR1_M5_SupervisedEOFWithLockedSQLiteExitsUnder2sWithCode0(t *testing.T) {
	srv, _, _ := startSyntheticProfileServer(t)
	hostSrv := startMinimalMorningHost(t)
	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", srv.URL)

	for _, tok := range []string{"sess_acct_A_secret", "sess_acct_B_secret"} {
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid="+tok+"; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("add failed: %s", e.String())
		}
	}

	// Hold BEGIN EXCLUSIVE on B's DB!
	dbB, _ := accounts.NewLayout(dataDir).DBPath("dy_2002")
	rawDB, err := sql.Open("sqlite", dbB)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	conn, err := rawDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		_ = conn.Close()
	}()
	if _, err := conn.ExecContext(context.Background(), "BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}

	t.Setenv("MORNING_SERVICE_SUPERVISED", "1")
	pr, pw := io.Pipe()
	var stdout, stderr bytes.Buffer
	exitCh := make(chan int, 1)
	go func() {
		exitCh <- runCLI([]string{"daemon", "--data-dir", dataDir, "--morning-url", hostSrv.URL, "--key", "k"}, pr, &stdout, &stderr)
	}()

	// Wait until daemon is serving IPC and A is running while B is blocked on DB lock.
	ctl := control.NewClient(dataDir)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(context.Background()); err == nil && st.ServiceRunning {
			aRunning := false
			for _, a := range st.Accounts {
				if a.ID == "dy_1001" && a.Running {
					aRunning = true
				}
			}
			if aRunning {
				break
			}
		}
		if time.Now().After(deadline) {
			_ = pw.Close()
			t.Fatalf("timed out waiting for A running; stderr=%s", stderr.String())
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Send stdin EOF while BEGIN EXCLUSIVE is STILL held on B!
	start := time.Now()
	_ = pw.Close()
	select {
	case code := <-exitCh:
		elapsed := time.Since(start)
		if code != 0 {
			t.Fatalf("M5: supervised daemon exited with code %d (want 0) in %v; stderr=%s", code, elapsed, stderr.String())
		}
		if elapsed >= 2*time.Second {
			t.Fatalf("M5: supervised daemon took %v (>= 2s budget) with locked SQLite DB", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("M5: supervised daemon hung past 2s budget on EOF while B's SQLite DB was locked")
	}

	if held, err := auth.IsDaemonLockHeld(dataDir); err != nil || held {
		t.Fatalf("M5: daemon.lock still held after exit: held=%v err=%v", held, err)
	}
	if _, err := os.Stat(control.SocketPath(dataDir)); !os.IsNotExist(err) {
		t.Fatalf("M5: control.sock still exists after exit: err=%v", err)
	}
}

// TestCodexR1_M6_CustomAccountNoVerifyWritesBackUIDAndDedupsLaterAdd reproduces Codex R1 M6:
// add --no-verify --account work -> daemon boots & verifies uid=1001 -> later `add --stdin` with
// same cookie MUST return created=false, account.id=="work", single runtime (online, after restart, offline).
func TestCodexR1_M6_CustomAccountNoVerifyWritesBackUIDAndDedupsLaterAdd(t *testing.T) {
	srv, _, _ := startSyntheticProfileServer(t)
	hostSrv := startMinimalMorningHost(t)
	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", srv.URL)

	cookieA := "sessionid=sess_acct_A_secret; sid_guard=tok%7C1800000000%7C5184000%7CMon"

	// 1. Offline add --no-verify --account work
	var o, e bytes.Buffer
	if code := runCLI([]string{"ctl", "account", "add", "--no-verify", "--account", "work", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader(cookieA), &o, &e); code != 0 {
		t.Fatalf("add work failed: %s", e.String())
	}

	// 2. Start daemon -> work boots, verifies uid=1001, and writes uid=1001 back to accounts.json!
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
	}()

	ctl := control.NewClient(dataDir)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx); err == nil && len(st.Accounts) == 1 && st.Accounts[0].Online && st.Accounts[0].UID == "1001" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for work online with uid=1001")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Check accounts.json on disk now has UID=="1001" for "work"!
	accs, err := accounts.NewLayout(dataDir).LoadAccounts()
	if err != nil {
		t.Fatal(err)
	}
	if entry, _, ok := accs.FindByID("work"); !ok || entry.UID != "1001" {
		t.Fatalf("M6: expected accounts.json work.uid=1001 after verification, got %+v", accs.Accounts)
	}

	// 3. Online `ctl account add --stdin` with same cookie -> MUST dedup onto "work" (created=false, single runtime)!
	o.Reset()
	e.Reset()
	if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader(cookieA), &o, &e); code != 0 {
		t.Fatalf("M6 online re-add failed: %s", e.String())
	}
	var addRes control.AccountAddResponse
	if err := json.Unmarshal(o.Bytes(), &addRes); err != nil || addRes.Created || addRes.Account.ID != "work" {
		t.Fatalf("M6: expected created=false account.id=work online, got %s", o.String())
	}
	if st, err := ctl.Status(ctx); err != nil || st.TotalAccounts != 1 || st.OnlineAccounts != 1 {
		t.Fatalf("M6: expected single account online, got %+v err=%v", st, err)
	}

	// 4. Restart daemon -> re-add online after restart STILL dedups onto "work" with single runtime!
	cancel()
	<-done

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		done2 <- runDaemon(ctx2, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
	}()
	deadline = time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx2); err == nil && st.TotalAccounts == 1 && st.OnlineAccounts == 1 && st.Accounts[0].ID == "work" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for work online after restart")
		}
		time.Sleep(25 * time.Millisecond)
	}
	o.Reset()
	e.Reset()
	if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader(cookieA), &o, &e); code != 0 {
		t.Fatalf("M6 post-restart re-add failed: %s", e.String())
	}
	if err := json.Unmarshal(o.Bytes(), &addRes); err != nil || addRes.Created || addRes.Account.ID != "work" {
		t.Fatalf("M6: expected created=false account.id=work after restart, got %s", o.String())
	}
	if st, err := ctl.Status(ctx2); err != nil || st.TotalAccounts != 1 || st.OnlineAccounts != 1 {
		t.Fatalf("M6: expected single account online after restart, got %+v err=%v", st, err)
	}

	// 5. Stop daemon -> offline `ctl account add --stdin` with same cookie -> STILL dedups onto "work"!
	cancel2()
	<-done2

	o.Reset()
	e.Reset()
	if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader(cookieA), &o, &e); code != 0 {
		t.Fatalf("M6 offline re-add failed: %s", e.String())
	}
	if err := json.Unmarshal(o.Bytes(), &addRes); err != nil || addRes.Created || addRes.Account.ID != "work" {
		t.Fatalf("M6: expected created=false account.id=work offline, got %s", o.String())
	}
}

// TestCodexR1_M7_RemovePurgeFailureKeepsEntryAndAllowsRetry reproduces Codex R1 M7:
// Both offline and online: chmod 0500 account dir -> remove --purge fails -> entry stays in accounts.json ->
// chmod 0700 -> retry remove --purge succeeds and removes both directory and manifest entry!
func TestCodexR1_M7_RemovePurgeFailureKeepsEntryAndAllowsRetry(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Fatalf("chmod 0500 test requires POSIX permissions")
	}
	srv, _, _ := startSyntheticProfileServer(t)
	t.Setenv("DOUYIN_API_BASE_URL", srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", srv.URL)

	runScenario := func(t *testing.T, online bool) {
		dataDir := shortDir(t)
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid=sess_acct_A_secret; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("add failed: %s", e.String())
		}

		var cancel context.CancelFunc
		var done chan error
		if online {
			hostSrv := startMinimalMorningHost(t)
			var ctx context.Context
			ctx, cancel = context.WithCancel(context.Background())
			done = make(chan error, 1)
			go func() {
				done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
			}()
			ctl := control.NewClient(dataDir)
			deadline := time.Now().Add(5 * time.Second)
			for {
				if st, err := ctl.Status(ctx); err == nil && st.OnlineAccounts == 1 {
					break
				}
				if time.Now().After(deadline) {
					cancel()
					t.Fatal("timed out waiting for daemon online")
				}
				time.Sleep(25 * time.Millisecond)
			}
			defer func() {
				cancel()
				<-done
			}()
		}

		accDir, _ := accounts.NewLayout(dataDir).AccountDir("dy_1001")
		if err := os.Chmod(accDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(accDir, 0o700) })

		// 1. remove --purge MUST fail AND keep dy_1001 in accounts.json!
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "remove", "--account", "dy_1001", "--purge", "--data-dir", dataDir, "--json"}, nil, &o, &e); code == 0 {
			t.Fatalf("M7: expected remove --purge to fail on 0500 account dir, stdout=%s", o.String())
		}
		accs, err := accounts.NewLayout(dataDir).LoadAccounts()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, ok := accs.FindByID("dy_1001"); !ok {
			t.Fatalf("M7: account dy_1001 vanished from accounts.json despite purge failure!")
		}

		// 2. Restore 0700 -> retry remove --purge MUST succeed and remove BOTH directory and accounts.json entry!
		if err := os.Chmod(accDir, 0o700); err != nil {
			t.Fatal(err)
		}
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "remove", "--account", "dy_1001", "--purge", "--data-dir", dataDir, "--json"}, nil, &o, &e); code != 0 {
			t.Fatalf("M7: retry remove --purge failed: code=%d stderr=%s", code, e.String())
		}
		if _, err := os.Stat(accDir); !os.IsNotExist(err) {
			t.Fatalf("M7: expected account dir deleted after retry, err=%v", err)
		}
		accs2, err := accounts.NewLayout(dataDir).LoadAccounts()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, ok := accs2.FindByID("dy_1001"); ok {
			t.Fatalf("M7: expected dy_1001 removed from accounts.json after retry")
		}
	}

	t.Run("offline", func(t *testing.T) { runScenario(t, false) })
	t.Run("online", func(t *testing.T) { runScenario(t, true) })
}
