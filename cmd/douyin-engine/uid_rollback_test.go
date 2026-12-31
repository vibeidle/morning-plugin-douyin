package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
)

// TestCodexR2_M1_LateFirstVerificationUIDCollision reproduces Codex R2 M1:
// (a) add --no-verify --account work -> daemon boots with paused ProfileSelf for work ->
//
//	ctl account add --stdin with same A completes as dy_1001 -> release work ->
//	only ONE runtime (dy_1001) registers/syncs for UID 1001 (including after restart & re-add).
//
// (b) offline add --no-verify --account work + offline normal add --stdin with A ->
//
//	daemon boots -> only ONE runtime registers/syncs for UID 1001.
func TestCodexR2_M1_LateFirstVerificationUIDCollision(t *testing.T) {
	t.Run("inflight_add_while_work_verifying_and_restart", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		// Pause ONLY the first ProfileSelf request (from work startup) so the subsequent `ctl account add` succeeds first!
		var pauseOnce sync.Once
		pauseHit := make(chan struct{}, 2)
		pauseGate := make(chan struct{})
		origHandler := up.srv.Config.Handler
		up.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/aweme/v1/web/user/profile/self/" && strings.Contains(r.Header.Get("Cookie"), "sess_A_1001") {
				shouldPause := false
				pauseOnce.Do(func() { shouldPause = true })
				if shouldPause {
					pauseHit <- struct{}{}
					select {
					case <-pauseGate:
					case <-r.Context().Done():
						return
					}
				}
			}
			origHandler.ServeHTTP(w, r)
		})

		hostSrv := startMinimalMorningHost(t)
		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		cookieA := "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"

		// 1. Offline add --no-verify --account work
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--no-verify", "--account", "work", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(cookieA), &o, &e); code != 0 {
			t.Fatalf("add work failed: %s", e.String())
		}

		// 2. Start daemon -> work enters paused first ProfileSelf.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
		}()

		select {
		case <-pauseHit:
		case <-time.After(5 * time.Second):
			close(pauseGate)
			t.Fatal("timed out waiting for work ProfileSelf pause")
		}

		// 3. While work is paused, run normal `ctl account add --stdin` with same cookie A -> creates dy_1001!
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(cookieA), &o, &e); code != 0 {
			close(pauseGate)
			t.Fatalf("concurrent add A failed: %s", e.String())
		}
		var addRes control.AccountAddResponse
		if err := json.Unmarshal(o.Bytes(), &addRes); err != nil || !addRes.Created || addRes.Account.ID != "dy_1001" {
			close(pauseGate)
			t.Fatalf("expected dy_1001 created first, got %s", o.String())
		}

		// Wait until dy_1001 is online with 3 messages.
		ctl := control.NewClient(dataDir)
		deadline := time.Now().Add(5 * time.Second)
		for {
			if st, err := ctl.Status(ctx); err == nil {
				dyReady := false
				for _, a := range st.Accounts {
					if a.ID == "dy_1001" && a.Online && a.DBStats.Messages == 3 {
						dyReady = true
					}
				}
				if dyReady {
					break
				}
			}
			if time.Now().After(deadline) {
				close(pauseGate)
				t.Fatal("timed out waiting for dy_1001 online & synced")
			}
			time.Sleep(25 * time.Millisecond)
		}

		// 4. Release work's paused ProfileSelf -> work MUST detect UID 1001 conflict and NEVER start/register/sync!
		close(pauseGate)
		time.Sleep(250 * time.Millisecond)

		st, err := ctl.Status(ctx)
		if err != nil {
			t.Fatalf("status after release: %v", err)
		}
		assertSingleActiveUID1001(t, st, "dy_1001", "work")

		// 5. Restart daemon -> STILL only dy_1001 runs for UID 1001!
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
			if st2, err := ctl.Status(ctx2); err == nil && st2.OnlineAccounts == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for dy_1001 after restart")
			}
			time.Sleep(25 * time.Millisecond)
		}
		time.Sleep(200 * time.Millisecond)
		st2, err := ctl.Status(ctx2)
		if err != nil {
			t.Fatalf("status after restart: %v", err)
		}
		assertSingleActiveUID1001(t, st2, "dy_1001", "work")

		// 6. Re-adding cookie A matches dy_1001 (created=false) and keeps single active channel!
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(cookieA), &o, &e); code != 0 {
			t.Fatalf("re-add A after restart failed: %s", e.String())
		}
		if err := json.Unmarshal(o.Bytes(), &addRes); err != nil || addRes.Created || addRes.Account.ID != "dy_1001" {
			t.Fatalf("expected re-add A to update dy_1001 (created=false), got %s", o.String())
		}

		cancel2()
		<-done2
	})

	t.Run("offline_pair_work_and_dy1001_then_boot", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		hostSrv := startMinimalMorningHost(t)
		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		cookieA := "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"

		// Offline add work (--no-verify) + offline normal add A (creates dy_1001 with uid=1001).
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--no-verify", "--account", "work", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(cookieA), &o, &e); code != 0 {
			t.Fatalf("offline add work failed: %s", e.String())
		}
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(cookieA), &o, &e); code != 0 {
			t.Fatalf("offline add A failed: %s", e.String())
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
		}()

		ctl := control.NewClient(dataDir)
		deadline := time.Now().Add(5 * time.Second)
		for {
			if st, err := ctl.Status(ctx); err == nil && st.OnlineAccounts >= 1 {
				for _, a := range st.Accounts {
					if a.ID == "dy_1001" && a.Online && a.DBStats.Messages == 3 {
						goto booted
					}
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for dy_1001 online")
			}
			time.Sleep(25 * time.Millisecond)
		}
	booted:
		time.Sleep(200 * time.Millisecond)

		st, err := ctl.Status(ctx)
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		assertSingleActiveUID1001(t, st, "dy_1001", "work")

		cancel()
		<-done
	})
}

func assertSingleActiveUID1001(t *testing.T, st *control.StatusResponse, ownerID, dupID string) {
	t.Helper()
	if st.OnlineAccounts != 1 {
		t.Fatalf("R2 M1: expected exactly 1 online account for UID 1001, got %d (%+v)", st.OnlineAccounts, st.Accounts)
	}
	var owner, dup *control.AccountSummary
	for i := range st.Accounts {
		switch st.Accounts[i].ID {
		case ownerID:
			owner = &st.Accounts[i]
		case dupID:
			dup = &st.Accounts[i]
		}
	}
	if owner == nil || !owner.Running || !owner.Online || owner.UID != "1001" {
		t.Fatalf("R2 M1: expected owner %s running+online with uid=1001, got %+v", ownerID, owner)
	}
	if dup == nil {
		t.Fatalf("R2 M1: expected %s entry preserved in accounts list", dupID)
	}
	if dup.Running || dup.Online || dup.ChannelID != "" || dup.DBStats.Messages != 0 {
		t.Fatalf("R2 M1: duplicate account %s MUST NOT run, register, or sync! got %+v", dupID, dup)
	}
	if !strings.Contains(dup.LastError, "account_uid_mismatch") {
		t.Fatalf("R2 M1: expected account_uid_mismatch lastError on %s, got %+v", dupID, dup)
	}
}

// TestCodexR2_M2_RollbackPreservesConcurrentProfileWriteAndRevertsTarget reproduces Codex R2 M2
// for BOTH AddAccount rollback and UpdateAccount rollback while account A's syncProfileToManifest
// concurrently bumps accounts.json generation between manifest save and SQLite BindAccount failure!
func TestCodexR2_M2_RollbackPreservesConcurrentProfileWriteAndRevertsTarget(t *testing.T) {
	t.Run("add_rollback_with_concurrent_manifest_write", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_B_old"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)
		up.accounts["sess_B_new"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)

		hostSrv := startMinimalMorningHost(t)
		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		// 1. Offline add unverified A as work, add B normally, then remove B WITHOUT --purge (keeps B's DB, deletes credentials.json per Opus #1).
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--no-verify", "--account", "work", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("add work: %s", e.String())
		}
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "add", "--label", "original", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid=sess_B_old; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("add B: %s", e.String())
		}
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "remove", "--account", "dy_2002", "--data-dir", dataDir, "--json"}, nil, &o, &e); code != 0 {
			t.Fatalf("remove B: %s", e.String())
		}

		layout := accounts.NewLayout(dataDir)
		credBPath, _ := layout.CredentialsPath("dy_2002")
		if _, err := os.Stat(credBPath); !os.IsNotExist(err) {
			t.Fatalf("Opus #1: expected credentials.json deleted on remove without --purge, err=%v", err)
		}

		// 2. Start daemon with A's first ProfileSelf paused!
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

		select {
		case <-pauseHit:
		case <-time.After(5 * time.Second):
			close(pauseGate)
			t.Fatal("timed out waiting for A ProfileSelf pause")
		}
		waitForIPC(t, ctx, control.NewClient(dataDir))

		// 3. Hold BEGIN EXCLUSIVE on B's DB so B's AddAccount saves accounts.json (gen 4) and then blocks in BindAccount!
		dbB, _ := layout.DBPath("dy_2002")
		rawDB, err := sql.Open("sqlite", dbB)
		if err != nil {
			close(pauseGate)
			t.Fatal(err)
		}
		defer rawDB.Close()
		conn, err := rawDB.Conn(context.Background())
		if err != nil {
			close(pauseGate)
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(context.Background(), "BEGIN EXCLUSIVE"); err != nil {
			close(pauseGate)
			t.Fatal(err)
		}
		releasedDB := false
		releaseDB := func() {
			if !releasedDB {
				releasedDB = true
				_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
				_ = conn.Close()
			}
		}
		defer releaseDB()

		genBefore, _ := layout.LoadAccounts()
		addDone := make(chan int, 1)
		var addOut, addErr bytes.Buffer
		go func() {
			addDone <- runCLI([]string{"ctl", "account", "add", "--label", "modified", "--stdin", "--data-dir", dataDir, "--json"},
				strings.NewReader("sessionid=sess_B_new; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &addOut, &addErr)
		}()

		// 4. Wait until B has written accounts.json (generation advanced and dy_2002 present), THEN release A!
		deadline := time.Now().Add(5 * time.Second)
		for {
			accs, lerr := layout.LoadAccounts()
			if lerr == nil && accs.Generation > genBefore.Generation {
				if _, _, ok := accs.FindByID("dy_2002"); ok {
					break
				}
			}
			if time.Now().After(deadline) {
				close(pauseGate)
				t.Fatal("timed out waiting for B manifest write before DB bind")
			}
			time.Sleep(15 * time.Millisecond)
		}
		genAfterBWrite, _ := layout.LoadAccounts()

		// Release A so syncProfileToManifest bumps accounts.json generation BEFORE B's BindAccount times out!
		close(pauseGate)
		deadline = time.Now().Add(5 * time.Second)
		for {
			accs, lerr := layout.LoadAccounts()
			if lerr == nil && accs.Generation > genAfterBWrite.Generation {
				if w, _, ok := accs.FindByID("work"); ok && w.UID == "1001" {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for A's concurrent syncProfileToManifest generation bump")
			}
			time.Sleep(15 * time.Millisecond)
		}

		// Wait for B's AddAccount to fail with SQLITE_BUSY and roll back!
		code := <-addDone
		releaseDB()
		if code == 0 {
			t.Fatalf("expected B AddAccount to fail under BEGIN EXCLUSIVE, stdout=%s", addOut.String())
		}

		// Verify: (1) B's new credentials rolled back (removed because none existed prior); (2) A's UID=1001 preserved in accounts.json;
		// (3) B is NOT in accounts.json!
		if _, err := os.Stat(credBPath); !os.IsNotExist(err) {
			t.Fatalf("R2 M2: B credentials not rolled back (should remain absent)! err=%v", err)
		}
		finalAccs, err := layout.LoadAccounts()
		if err != nil {
			t.Fatal(err)
		}
		if w, _, ok := finalAccs.FindByID("work"); !ok || w.UID != "1001" {
			t.Fatalf("R2 M2: rollback clobbered A's verified UID! accounts=%+v", finalAccs.Accounts)
		}
		if _, _, ok := finalAccs.FindByID("dy_2002"); ok {
			t.Fatalf("R2 M2: failed AddAccount left dy_2002 in accounts.json! accounts=%+v", finalAccs.Accounts)
		}

		cancel()
		<-done
	})

	t.Run("update_rollback_with_concurrent_manifest_write", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_B_old"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)
		up.accounts["sess_B_new"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)

		hostSrv := startMinimalMorningHost(t)
		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		// Offline add work (--no-verify), add B (label="original"), stop B (enabled=false).
		var o, e bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--no-verify", "--account", "work", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("add work: %s", e.String())
		}
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "add", "--label", "original", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid=sess_B_old; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &o, &e); code != 0 {
			t.Fatalf("add B: %s", e.String())
		}
		o.Reset()
		e.Reset()
		if code := runCLI([]string{"ctl", "account", "stop", "--account", "dy_2002", "--data-dir", dataDir, "--json"}, nil, &o, &e); code != 0 {
			t.Fatalf("stop B: %s", e.String())
		}

		layout := accounts.NewLayout(dataDir)
		credBPath, _ := layout.CredentialsPath("dy_2002")
		origCredB, err := os.ReadFile(credBPath)
		if err != nil {
			t.Fatal(err)
		}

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

		select {
		case <-pauseHit:
		case <-time.After(5 * time.Second):
			close(pauseGate)
			t.Fatal("timed out waiting for A ProfileSelf pause")
		}
		waitForIPC(t, ctx, control.NewClient(dataDir))

		dbB, _ := layout.DBPath("dy_2002")
		rawDB, err := sql.Open("sqlite", dbB)
		if err != nil {
			close(pauseGate)
			t.Fatal(err)
		}
		defer rawDB.Close()
		conn, err := rawDB.Conn(context.Background())
		if err != nil {
			close(pauseGate)
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(context.Background(), "BEGIN EXCLUSIVE"); err != nil {
			close(pauseGate)
			t.Fatal(err)
		}
		releasedDB := false
		releaseDB := func() {
			if !releasedDB {
				releasedDB = true
				_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
				_ = conn.Close()
			}
		}
		defer releaseDB()

		genBefore, _ := layout.LoadAccounts()
		updDone := make(chan int, 1)
		var updOut, updErr bytes.Buffer
		go func() {
			updDone <- runCLI([]string{"ctl", "account", "update", "--account", "dy_2002", "--label", "modified", "--stdin", "--data-dir", dataDir, "--json"},
				strings.NewReader("sessionid=sess_B_new; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &updOut, &updErr)
		}()

		deadline := time.Now().Add(5 * time.Second)
		for {
			accs, lerr := layout.LoadAccounts()
			if lerr == nil && accs.Generation > genBefore.Generation {
				if b, _, ok := accs.FindByID("dy_2002"); ok && b.Label == "modified" {
					break
				}
			}
			if time.Now().After(deadline) {
				close(pauseGate)
				t.Fatal("timed out waiting for B update manifest write")
			}
			time.Sleep(15 * time.Millisecond)
		}
		genAfterBWrite, _ := layout.LoadAccounts()

		close(pauseGate)
		deadline = time.Now().Add(5 * time.Second)
		for {
			accs, lerr := layout.LoadAccounts()
			if lerr == nil && accs.Generation > genAfterBWrite.Generation {
				if w, _, ok := accs.FindByID("work"); ok && w.UID == "1001" {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for A's concurrent syncProfileToManifest")
			}
			time.Sleep(15 * time.Millisecond)
		}

		code := <-updDone
		releaseDB()
		if code == 0 {
			t.Fatalf("expected B UpdateAccount to fail under BEGIN EXCLUSIVE, stdout=%s", updOut.String())
		}

		afterCredB, err := os.ReadFile(credBPath)
		if err != nil || !bytes.Equal(afterCredB, origCredB) {
			t.Fatalf("R2 M2: B credentials not rolled back byte-for-byte! err=%v", err)
		}
		finalAccs, err := layout.LoadAccounts()
		if err != nil {
			t.Fatal(err)
		}
		if w, _, ok := finalAccs.FindByID("work"); !ok || w.UID != "1001" {
			t.Fatalf("R2 M2: update rollback clobbered A's verified UID! accounts=%+v", finalAccs.Accounts)
		}
		if b, _, ok := finalAccs.FindByID("dy_2002"); !ok || b.Label != "original" || b.Enabled {
			t.Fatalf("R2 M2: failed UpdateAccount leaked label/enabled! got %+v", b)
		}

		cancel()
		<-done
	})
}
