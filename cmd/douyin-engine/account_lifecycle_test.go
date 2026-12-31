package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

// TestOpus1_RemoveWithoutPurge_DeletesCredentialsKeepsDBAndMedia verifies both offline and online
// `ctl account remove` without `--purge` delete credentials.json while keeping db/ and media/,
// and fail closed if credentials.json cannot be deleted.
func TestOpus1_RemoveWithoutPurge_DeletesCredentialsKeepsDBAndMedia(t *testing.T) {
	t.Run("offline_remove_without_purge", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)

		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		cookieA := "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"
		var out, errBuf bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--label", "工作号", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(cookieA), &out, &errBuf); code != 0 {
			t.Fatalf("offline add A: %s", errBuf.String())
		}

		layout := accounts.NewLayout(dataDir)
		credPath, _ := layout.CredentialsPath("dy_1001")
		dbPath, _ := layout.DBPath("dy_1001")
		mediaDir, _ := layout.MediaDir("dy_1001")
		mediaFile := filepath.Join(mediaDir, "sample.jpg")
		if err := os.WriteFile(mediaFile, []byte("fake-media"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Fail-closed test on non-root Unix: read-only account dir blocks os.Remove(credentials.json) ->
		// remove MUST fail and keep entry in accounts.json so it remains retryable!
		if runtime.GOOS != "windows" && os.Geteuid() != 0 {
			accDir, _ := layout.AccountDir("dy_1001")
			if err := os.Chmod(accDir, 0o500); err != nil {
				t.Fatal(err)
			}
			out.Reset()
			errBuf.Reset()
			code := runCLI([]string{"ctl", "account", "remove", "--account", "dy_1001", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf)
			_ = os.Chmod(accDir, 0o700)
			if code == 0 {
				t.Fatalf("Opus #1: expected offline remove to fail closed when credentials.json cannot be removed, stdout=%s", out.String())
			}
			accs, err := layout.LoadAccounts()
			if err != nil {
				t.Fatal(err)
			}
			if _, _, ok := accs.FindByID("dy_1001"); !ok {
				t.Fatalf("Opus #1: fail-closed remove must keep dy_1001 in accounts.json for retry")
			}
		}

		// Normal remove without --purge: deletes credentials.json, preserves db/douyin.db and media/sample.jpg!
		out.Reset()
		errBuf.Reset()
		if code := runCLI([]string{"ctl", "account", "remove", "--account", "dy_1001", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
			t.Fatalf("offline remove without --purge failed: %s", errBuf.String())
		}
		var rmResp control.AccountRemoveResponse
		if err := json.Unmarshal(out.Bytes(), &rmResp); err != nil || !rmResp.OK || rmResp.Purged {
			t.Fatalf("unexpected remove response: %s", out.String())
		}
		if _, err := os.Stat(credPath); !os.IsNotExist(err) {
			t.Fatalf("Opus #1: offline remove without --purge MUST delete credentials.json, err=%v", err)
		}
		if _, err := os.Stat(dbPath); err != nil {
			t.Fatalf("Opus #1: offline remove without --purge MUST preserve db/douyin.db, err=%v", err)
		}
		if _, err := os.Stat(mediaFile); err != nil {
			t.Fatalf("Opus #1: offline remove without --purge MUST preserve media/, err=%v", err)
		}
	})

	t.Run("online_remove_without_purge", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		hostSrv := startMinimalMorningHost(t)

		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
		}()

		ctl := control.NewClient(dataDir)
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err := ctl.Status(ctx); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for daemon IPC")
			}
			time.Sleep(25 * time.Millisecond)
		}

		cookieA := "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"
		if _, err := ctl.AddAccount(ctx, control.AccountAddRequest{Raw: cookieA, Label: "在线号", HasLabel: true}); err != nil {
			t.Fatalf("online AddAccount: %v", err)
		}

		deadline = time.Now().Add(5 * time.Second)
		for {
			if st, err := ctl.Status(ctx); err == nil && st.OnlineAccounts == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for dy_1001 online")
			}
			time.Sleep(25 * time.Millisecond)
		}

		layout := accounts.NewLayout(dataDir)
		credPath, _ := layout.CredentialsPath("dy_1001")
		dbPath, _ := layout.DBPath("dy_1001")
		mediaDir, _ := layout.MediaDir("dy_1001")
		mediaFile := filepath.Join(mediaDir, "keep.jpg")
		if err := os.WriteFile(mediaFile, []byte("keep-media"), 0o600); err != nil {
			t.Fatal(err)
		}

		rmResp, err := ctl.RemoveAccount(ctx, control.AccountRemoveRequest{AccountID: "dy_1001", Purge: false})
		if err != nil || !rmResp.OK || rmResp.Purged {
			t.Fatalf("online RemoveAccount: resp=%+v err=%v", rmResp, err)
		}
		if _, err := os.Stat(credPath); !os.IsNotExist(err) {
			t.Fatalf("Opus #1: online remove without --purge MUST delete credentials.json, err=%v", err)
		}
		if _, err := os.Stat(dbPath); err != nil {
			t.Fatalf("Opus #1: online remove without --purge MUST preserve db/douyin.db, err=%v", err)
		}
		if _, err := os.Stat(mediaFile); err != nil {
			t.Fatalf("Opus #1: online remove without --purge MUST preserve media/, err=%v", err)
		}

		cancel()
		<-done
	})
}

// TestOpus2_AppRunError_RecordsLastError_DoctorWarns_AndBackoffRecovers reproduces Opus #2:
// mock host returns 401 on channel registration -> status exposes lastError != "" ->
// doctor reports accounts=warn and overall=warn -> once host stops returning 401,
// account automatically retries with backoff and comes online (doctor overall=ok).
func TestOpus2_AppRunError_RecordsLastError_DoctorWarns_AndBackoffRecovers(t *testing.T) {
	up := newMultiAccountUpstream(t)
	baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
	up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)

	host := startFakeMorningHost(t)
	host.rejectRegister.Store(true)
	rejectReg, regAttempts, hostSrv := &host.rejectRegister, &host.registerCount, host.srv

	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_RESTART_BACKOFF", "120ms,240ms,480ms,960ms")

	cookieA := "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"
	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"ctl", "account", "add", "--label", "测试号", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader(cookieA), &out, &errBuf); code != 0 {
		t.Fatalf("offline add A: %s", errBuf.String())
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "bad-key", ChannelType: "douyin"})
	}()

	ctl := control.NewClient(dataDir)
	// Wait until registration fails at least once and status exposes lastError != "".
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx); err == nil && len(st.Accounts) == 1 {
			a := st.Accounts[0]
			if !a.Running && a.LastError != "" {
				break
			}
		}
		if time.Now().After(deadline) {
			st, _ := ctl.Status(ctx)
			t.Fatalf("Opus #2: timed out waiting for lastError after 401 rejection; attempts=%d status=%+v", regAttempts.Load(), st)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Doctor MUST report accounts check = warn and overall >= warn (never ok)!
	doc, err := ctl.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if doc.Overall == "ok" {
		t.Fatalf("Opus #2: doctor overall MUST NOT be ok when enabled account failed registration: %+v", doc)
	}
	var acctCheck *control.DoctorCheck
	for i := range doc.Checks {
		if doc.Checks[i].ID == "accounts" {
			acctCheck = &doc.Checks[i]
		}
	}
	if acctCheck == nil || acctCheck.Status != "warn" {
		t.Fatalf("Opus #2: expected accounts check status=warn, got %+v", acctCheck)
	}

	// Allow host to accept registration -> backoff retry MUST bring account online automatically!
	rejectReg.Store(false)
	deadline = time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(ctx); err == nil && len(st.Accounts) == 1 {
			a := st.Accounts[0]
			if a.Running && a.Online && a.LastError == "" {
				break
			}
		}
		if time.Now().After(deadline) {
			st, _ := ctl.Status(ctx)
			t.Fatalf("Opus #2: timed out waiting for backoff retry recovery; attempts=%d status=%+v", regAttempts.Load(), st)
		}
		time.Sleep(30 * time.Millisecond)
	}

	docOK, err := ctl.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor after recovery: %v", err)
	}
	if docOK.Overall != "ok" {
		t.Fatalf("expected doctor overall=ok after recovery, got %+v", docOK)
	}

	// Verify StopAccount cancels a pending long backoff immediately (<500ms) in a fresh supervisor.
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("daemon did not shut down promptly")
	}

	t.Run("stop_cancels_long_backoff_immediately", func(t *testing.T) {
		rejectReg.Store(true)
		startAttempts := regAttempts.Load()
		dataDir2 := shortDir(t)
		t.Setenv("DOUYIN_RESTART_BACKOFF", "60s")

		var o2, e2 bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--label", "退避号", "--stdin", "--data-dir", dataDir2, "--json"},
			strings.NewReader(cookieA), &o2, &e2); code != 0 {
			t.Fatalf("offline add A (subtest): %s", e2.String())
		}

		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		done2 := make(chan error, 1)
		go func() {
			done2 <- runDaemon(ctx2, globalOpts{DataDir: dataDir2, MorningURL: hostSrv.URL, Key: "bad-key", ChannelType: "douyin"})
		}()

		ctl2 := control.NewClient(dataDir2)
		dl := time.Now().Add(5 * time.Second)
		for {
			if st, err := ctl2.Status(ctx2); err == nil && len(st.Accounts) == 1 {
				if !st.Accounts[0].Running && st.Accounts[0].LastError != "" {
					break
				}
			}
			if time.Now().After(dl) {
				t.Fatal("timed out waiting for 401 backoff entry")
			}
			time.Sleep(25 * time.Millisecond)
		}

		stopStart := time.Now()
		if _, err := ctl2.StopAccount(ctx2, "dy_1001"); err != nil {
			t.Fatalf("StopAccount during 60s backoff: %v", err)
		}
		if elapsed := time.Since(stopStart); elapsed > time.Second {
			t.Fatalf("Opus #2: StopAccount during 60s backoff took too long: %v", elapsed)
		}
		if got := regAttempts.Load(); got != startAttempts+1 {
			t.Fatalf("expected exactly 1 registration attempt during 60s backoff, got %d", got-startAttempts)
		}

		shutdownStart := time.Now()
		cancel2()
		select {
		case <-done2:
		case <-time.After(2 * time.Second):
			t.Fatal("daemon did not shut down promptly after stopping backed-off account")
		}
		if elapsed := time.Since(shutdownStart); elapsed > time.Second {
			t.Fatalf("daemon shutdown took too long: %v", elapsed)
		}
	})
}

// TestOpus3_UpdateCredentialsDuringStartup_UsesNewCookie reproduces Opus #3 for BOTH:
// (a) UpdateAccount completes while startup is still in-flight (s.starting active), and
// (b) UpdateAccount starts before startup finishes, and its ProfileSelf verification finishes AFTER startup promotes rt.
func TestOpus3_UpdateCredentialsDuringStartup_UsesNewCookie(t *testing.T) {
	runCase := func(t *testing.T, finishVerifyAfterPromote bool) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_old"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_A_new"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)

		var (
			armed         atomic.Bool
			oldPausedOnce sync.Once
			newPausedOnce sync.Once
			oldHit        = make(chan struct{}, 2)
			oldGate       = make(chan struct{})
			newHit        = make(chan struct{}, 2)
			newGate       = make(chan struct{})
			oldInvalid    atomic.Bool
			newGetByUser  atomic.Int32
			oldGetByUser  atomic.Int32
		)

		origHandler := up.srv.Config.Handler
		up.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cookie := r.Header.Get("Cookie")
			if armed.Load() && r.URL.Path == "/aweme/v1/web/user/profile/self/" {
				if strings.Contains(cookie, "sess_A_old") {
					shouldPause := false
					oldPausedOnce.Do(func() { shouldPause = true })
					if shouldPause {
						oldHit <- struct{}{}
						select {
						case <-oldGate:
						case <-r.Context().Done():
							return
						}
					} else if oldInvalid.Load() {
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"not login"}`))
						return
					}
				}
				if finishVerifyAfterPromote && strings.Contains(cookie, "sess_A_new") {
					shouldPause := false
					newPausedOnce.Do(func() { shouldPause = true })
					if shouldPause {
						newHit <- struct{}{}
						select {
						case <-newGate:
						case <-r.Context().Done():
							return
						}
					}
				}
			}
			if r.URL.Path == "/v1/message/get_by_user" {
				if strings.Contains(cookie, "sess_A_new") {
					newGetByUser.Add(1)
				} else if strings.Contains(cookie, "sess_A_old") {
					oldGetByUser.Add(1)
					if oldInvalid.Load() {
						w.WriteHeader(http.StatusUnauthorized)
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
		t.Setenv("DOUYIN_POLL_INTERVAL", "100ms")

		oldCookie := "sessionid=sess_A_old; sid_guard=tok%7C1800000000%7C5184000%7CMon"
		newCookie := "sessionid=sess_A_new; sid_guard=tok%7C1800000000%7C5184000%7CMon"

		// Offline add with old cookie.
		var out, errBuf bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--label", "旧备注", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(oldCookie), &out, &errBuf); code != 0 {
			t.Fatalf("offline add: %s", errBuf.String())
		}

		// Arm startup ProfileSelf pause now that offline add completed.
		armed.Store(true)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostSrv.URL, Key: "k", ChannelType: "douyin"})
		}()

		// Wait until daemon startup enters ProfileSelf(sess_A_old) inside s.starting.
		select {
		case <-oldHit:
		case <-time.After(5 * time.Second):
			close(oldGate)
			close(newGate)
			t.Fatal("timed out waiting for startup ProfileSelf pause")
		}

		ctl := control.NewClient(dataDir)
		// Wait until Control IPC is reachable.
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err := ctl.Status(ctx); err == nil {
				break
			}
			if time.Now().After(deadline) {
				close(oldGate)
				close(newGate)
				t.Fatal("timed out waiting for control IPC")
			}
			time.Sleep(20 * time.Millisecond)
		}

		updErrCh := make(chan error, 1)
		go func() {
			_, err := ctl.UpdateAccount(ctx, control.AccountUpdateRequest{
				AccountID: "dy_1001",
				Label:     "新备注",
				HasLabel:  true,
				Raw:       newCookie,
				HasRaw:    true,
			})
			updErrCh <- err
		}()

		if finishVerifyAfterPromote {
			// Wait until UpdateAccount is paused inside ProfileSelf(sess_A_new), BEFORE rt is promoted.
			select {
			case <-newHit:
			case <-time.After(5 * time.Second):
				close(oldGate)
				close(newGate)
				t.Fatal("timed out waiting for UpdateAccount ProfileSelf pause")
			}
			// Now release startup so rt is promoted into s.runtimes BEFORE UpdateAccount finishes verify!
			close(oldGate)
			deadline = time.Now().Add(5 * time.Second)
			for {
				if st, err := ctl.Status(ctx); err == nil && st.OnlineAccounts == 1 {
					break
				}
				if time.Now().After(deadline) {
					close(newGate)
					t.Fatal("timed out waiting for dy_1001 to come online")
				}
				time.Sleep(25 * time.Millisecond)
			}
			// Now let UpdateAccount finish verification and persist new credentials!
			close(newGate)
			if err := <-updErrCh; err != nil {
				t.Fatalf("UpdateAccount failed: %v", err)
			}
			// Invalidate old cookie -> subsequent polls MUST use sess_A_new and stay ready!
			oldInvalid.Store(true)
		} else {
			// UpdateAccount finishes while startup is STILL in s.starting!
			close(newGate)
			if err := <-updErrCh; err != nil {
				close(oldGate)
				t.Fatalf("UpdateAccount while starting failed: %v", err)
			}
			// Invalidate old cookie BEFORE releasing startup!
			oldInvalid.Store(true)
			close(oldGate)
		}

		// Wait until runtime reaches online and issues get_by_user with sess_A_new!
		deadline = time.Now().Add(5 * time.Second)
		for {
			if newGetByUser.Load() > 0 {
				if st, err := ctl.Status(ctx); err == nil && len(st.Accounts) == 1 && st.Accounts[0].Online {
					break
				}
			}
			if time.Now().After(deadline) {
				st, _ := ctl.Status(ctx)
				t.Fatalf("Opus #3: sync did NOT switch to sess_A_new! newGetByUser=%d oldGetByUser=%d status=%+v",
					newGetByUser.Load(), oldGetByUser.Load(), st)
			}
			time.Sleep(30 * time.Millisecond)
		}

		// Trigger an explicit sync to ensure active runtime stays ready (not auth_expired) with new label.
		syncRes, err := ctl.SyncAccounts(ctx, control.AccountSyncRequest{AccountID: "dy_1001"})
		if err != nil || len(syncRes.Results) != 1 || !syncRes.Results[0].OK {
			t.Fatalf("Opus #3: SyncAccounts after update failed: res=%+v err=%v", syncRes, err)
		}
		st, err := ctl.Status(ctx)
		if err != nil || len(st.Accounts) != 1 {
			t.Fatalf("status after update: st=%+v err=%v", st, err)
		}
		if st.Accounts[0].AuthState != synceng.StateReady {
			t.Fatalf("Opus #3: expected AuthState=ready with new cookie, got %+v", st.Accounts[0])
		}
		if st.Accounts[0].DisplayName != "新备注" {
			t.Fatalf("Opus #3: expected updated DisplayName=新备注, got %+v", st.Accounts[0])
		}
		if !finishVerifyAfterPromote && oldGetByUser.Load() != 0 {
			t.Fatalf("Opus #3: startup finished after UpdateAccount yet still polled with old cookie %d times", oldGetByUser.Load())
		}

		cancel()
		<-done
	}

	t.Run("update_completes_while_starting_in_flight", func(t *testing.T) {
		runCase(t, false)
	})
	t.Run("update_verify_finishes_after_startup_promotes", func(t *testing.T) {
		runCase(t, true)
	})
}

// TestCodexR1_M3_RetryNeverRestartsStoppedAccountInTargetMode verifies that even in TargetAccount
// mode (StartInitial ignoreEnabled=true), stopping an account during backoff NEVER allows a retry
// to relaunch it, and a retry handoff always re-checks enabled under s.mu.
func TestCodexR1_M3_RetryNeverRestartsStoppedAccountInTargetMode(t *testing.T) {
	up := newMultiAccountUpstream(t)
	baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
	up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)

	host := startFakeMorningHost(t)
	host.rejectRegister.Store(true)
	rejectReg, regAttempts, hostSrv := &host.rejectRegister, &host.registerCount, host.srv

	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_RESTART_BACKOFF", "40ms,40ms,40ms")

	cookieA := "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"
	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"ctl", "account", "add", "--label", "目标号", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader(cookieA), &out, &errBuf); code != 0 {
		t.Fatalf("offline add A: %s", errBuf.String())
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sup := NewAccountSupervisor(ctx, globalOpts{
		DataDir:       dataDir,
		MorningURL:    hostSrv.URL,
		Key:           "bad-key",
		ChannelType:   "douyin",
		TargetAccount: "dy_1001",
	})
	defer sup.StopAll()

	// Disable account in manifest, then trigger scheduleRestartLocked
	// (simulating TargetAccount / SingleAccountKeyMode retry firing right as StopAccount disables it).
	if _, err := sup.StopAccount(ctx, "dy_1001"); err != nil {
		t.Fatalf("StopAccount: %v", err)
	}
	rejectReg.Store(false)

	sup.mu.Lock()
	sup.scheduleRestartLocked("dy_1001")
	sup.mu.Unlock()

	time.Sleep(150 * time.Millisecond)

	st, err := sup.Status(ctx)
	if err != nil || len(st.Accounts) != 1 {
		t.Fatalf("Status: st=%+v err=%v", st, err)
	}
	if st.Accounts[0].Running || st.Accounts[0].Online || regAttempts.Load() != 0 {
		t.Fatalf("Codex R1 M3: retry MUST NOT bypass enabled=false in TargetAccount mode! attempts=%d acct=%+v",
			regAttempts.Load(), st.Accounts[0])
	}
}

// TestCodexR1_M4_StaleFirstVerificationFailureDoesNotAbortUpdatedAccount reproduces Codex R1 M4
// for both UpdateAccount on an unbound --no-verify account and AddAccount replacing an unbound account.
func TestCodexR1_M4_StaleFirstVerificationFailureDoesNotAbortUpdatedAccount(t *testing.T) {
	runSub := func(t *testing.T, accountID string, useAdd bool) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_B_2002"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)

		var (
			armed       atomic.Bool
			pauseOnce   sync.Once
			pauseHit    = make(chan struct{}, 2)
			pauseGate   = make(chan struct{})
			origHandler = up.srv.Config.Handler
		)
		up.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if armed.Load() && r.URL.Path == "/aweme/v1/web/user/profile/self/" && strings.Contains(r.Header.Get("Cookie"), "sess_A_1001") {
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
		cookieB := "sessionid=sess_B_2002; sid_guard=tok%7C1800000000%7C5184000%7CMon"

		// Offline add --no-verify with unbound Account A under accountID.
		var out, errBuf bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "add", "--no-verify", "--account", accountID, "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader(cookieA), &out, &errBuf); code != 0 {
			t.Fatalf("offline add --no-verify: %s", errBuf.String())
		}

		armed.Store(true)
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
			t.Fatal("timed out waiting for stale A ProfileSelf pause")
		}

		ctl := control.NewClient(dataDir)
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err := ctl.Status(ctx); err == nil {
				break
			}
			if time.Now().After(deadline) {
				close(pauseGate)
				t.Fatal("timed out waiting for daemon IPC")
			}
			time.Sleep(20 * time.Millisecond)
		}

		// While stale A verification is paused, commit verified Account B onto the same accountID!
		if useAdd {
			res, err := ctl.AddAccount(ctx, control.AccountAddRequest{Raw: cookieB, Label: "新B号", HasLabel: true})
			if err != nil || !res.OK || res.Account.ID != accountID {
				close(pauseGate)
				t.Fatalf("AddAccount B: res=%+v err=%v", res, err)
			}
		} else {
			res, err := ctl.UpdateAccount(ctx, control.AccountUpdateRequest{
				AccountID: accountID,
				Label:     "新B号",
				HasLabel:  true,
				Raw:       cookieB,
				HasRaw:    true,
			})
			if err != nil || !res.OK {
				close(pauseGate)
				t.Fatalf("UpdateAccount B: res=%+v err=%v", res, err)
			}
		}

		// Release stale A ProfileSelf -> startup MUST reload fresh B credentials and come online automatically!
		close(pauseGate)

		deadline = time.Now().Add(5 * time.Second)
		for {
			if st, err := ctl.Status(ctx); err == nil && len(st.Accounts) == 1 {
				a := st.Accounts[0]
				if a.Running && a.Online && a.UID == "2002" && a.LastError == "" {
					break
				}
			}
			if time.Now().After(deadline) {
				st, _ := ctl.Status(ctx)
				t.Fatalf("Codex R1 M4: account %s did not recover onto B after stale A verification failed! status=%+v", accountID, st)
			}
			time.Sleep(30 * time.Millisecond)
		}

		cancel()
		<-done
	}

	t.Run("update_unbound_work_while_first_verify_paused", func(t *testing.T) {
		runSub(t, "work", false)
	})
	t.Run("add_replaces_unbound_dy2002_while_first_verify_paused", func(t *testing.T) {
		runSub(t, "dy_2002", true)
	})
}

func countContextChildren(ctx context.Context) int {
	v := reflect.ValueOf(ctx)
	if !v.IsValid() || v.Kind() != reflect.Pointer {
		return -1
	}
	elem := v.Elem()
	f := elem.FieldByName("children")
	if !f.IsValid() {
		return -1
	}
	// Read unexported cancelCtx.children map under its mu using reflect+unsafe (test-only diagnostic).
	muField := elem.FieldByName("mu")
	if muField.IsValid() && muField.CanAddr() {
		mu := (*sync.Mutex)(unsafe.Pointer(muField.UnsafeAddr()))
		mu.Lock()
		defer mu.Unlock()
	}
	return f.Len()
}

// TestCodexR1_M6_RepeatedRegistrationFailuresDoNotLeakContextChildren verifies that repeated
// 401 registration failures + natural backoff expirations + StopAccount leave 0 leaked children
// attached to supervisor.baseCtx.
func TestCodexR1_M6_RepeatedRegistrationFailuresDoNotLeakContextChildren(t *testing.T) {
	up := newMultiAccountUpstream(t)
	baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
	up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)

	host := startFakeMorningHost(t)
	host.rejectRegister.Store(true)
	regAttempts, hostSrv := &host.registerCount, host.srv

	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_RESTART_BACKOFF", "20ms,20ms,20ms,20ms,20ms,60s")

	cookieA := "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon"
	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"ctl", "account", "add", "--label", "泄漏测试", "--stdin", "--data-dir", dataDir, "--json"},
		strings.NewReader(cookieA), &out, &errBuf); code != 0 {
		t.Fatalf("offline add A: %s", errBuf.String())
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	defer baseCancel()
	initialChildren := countContextChildren(baseCtx)
	if initialChildren < 0 {
		t.Skip("runtime context.cancelCtx layout changed; cannot inspect children")
	}

	sup := NewAccountSupervisor(baseCtx, globalOpts{
		DataDir:     dataDir,
		MorningURL:  hostSrv.URL,
		Key:         "bad-key",
		ChannelType: "douyin",
	})
	defer sup.StopAll()

	if err := sup.StartInitial(); err != nil {
		t.Fatalf("StartInitial: %v", err)
	}

	// Wait for 6 registration attempts (5 natural retry expirations + 6th entering 60s backoff).
	deadline := time.Now().Add(5 * time.Second)
	for {
		if regAttempts.Load() >= 6 {
			sup.mu.Lock()
			st := sup.accounts["dy_1001"]
			inRetry := st != nil && st.retry != nil
			running := st != nil && st.runtime != nil
			starting := st != nil && st.starting != nil
			sup.mu.Unlock()
			if inRetry && !running && !starting {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 6 registration attempts; got %d", regAttempts.Load())
		}
		time.Sleep(15 * time.Millisecond)
	}

	if _, err := sup.StopAccount(baseCtx, "dy_1001"); err != nil {
		t.Fatalf("StopAccount: %v", err)
	}

	afterChildren := countContextChildren(baseCtx)
	if afterChildren != initialChildren {
		t.Fatalf("Codex R1 M6: leaked context children on baseCtx! initial=%d after=%d attempts=%d",
			initialChildren, afterChildren, regAttempts.Load())
	}
}

type rewriteHostTransport struct {
	target *url.URL
	base   http.RoundTripper
}

func (rt *rewriteHostTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.URL.Scheme = rt.target.Scheme
	clone.URL.Host = rt.target.Host
	return rt.base.RoundTrip(clone)
}

// TestCodexR2_M1_IntraPollSetCookieSessionRotationBlocksCrossAccountSync reproduces Codex R2 M1
// using real douyin.Client + http.Client + auth.Manager CookieJar over local HTTP:
// (a) Set-Cookie: sessionid=<B> on inbox=0 response immediately blocks inbox=2 & cmd=301 within the SAME PollOnce!
// (b) Set-Cookie: sessionid=<B> on inbox=2 response blocks subsequent cmd=301 & SyncNow!
// (c) Set-Cookie: ttwid=<new> (without sessionid change) still reuses verified identity (ProfileSelf == 1)!
func TestCodexR2_M1_IntraPollSetCookieSessionRotationBlocksCrossAccountSync(t *testing.T) {
	runCase := func(t *testing.T, rotateOnInbox uint64, rotateCookieHeader string, advanceACursorOnRotate bool, expectMismatchInPoll bool, expectMismatchInSyncNow bool, wantProfileCalls int32) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_B_2002"] = makeThreeMsgFixture("2002", "AcctB", 22, baseTS)

		var (
			armed        atomic.Bool
			rotatedOnce  atomic.Bool
			profileCalls atomic.Int32
			pollsB       atomic.Int32
			convB        atomic.Int32
		)
		origHandler := up.srv.Config.Handler
		up.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cookie := r.Header.Get("Cookie")
			switch r.URL.Path {
			case "/aweme/v1/web/user/profile/self/":
				profileCalls.Add(1)
			case "/v1/message/get_by_user":
				if strings.Contains(cookie, "sess_B_2002") {
					pollsB.Add(1)
				}
				if armed.Load() && !rotatedOnce.Load() {
					var bodyCopy bytes.Buffer
					_, _ = bodyCopy.ReadFrom(r.Body)
					r.Body = http.NoBody
					_, inbox, _ := decodeIMRequest(bodyCopy.Bytes())
					r.Body = ioNopCloser(bytes.NewReader(bodyCopy.Bytes()))
					if inbox == rotateOnInbox && rotatedOnce.CompareAndSwap(false, true) {
						w.Header().Add("Set-Cookie", rotateCookieHeader)
						if advanceACursorOnRotate {
							up.mu.Lock()
							up.accounts["sess_A_1001"].inboxCursor = 15
							up.accounts["sess_A_1001"].inboxSignals[2] = nil
							up.mu.Unlock()
						}
					}
				}
			case "/v1/message/get_by_conversation":
				if strings.Contains(cookie, "sess_B_2002") {
					convB.Add(1)
				}
			}
			origHandler.ServeHTTP(w, r)
		})

		ctx := context.Background()
		st, err := store.OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		authMgr := auth.NewManager(t.TempDir(), auth.WithDebounce(time.Hour))
		defer authMgr.Close()
		if _, err := authMgr.SavePrepared(ctx, map[string]string{"sessionid": "sess_A_1001", "ttwid": "ttwid_v1"}, "", nil); err != nil {
			t.Fatal(err)
		}

		srvURL, err := url.Parse(up.srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		dyClient := douyin.NewClient(douyin.Config{
			BaseURL:      "https://www.douyin.com",
			IMAPIBaseURL: "https://imapi.douyin.com",
			HTTPClient: &http.Client{
				Timeout:   10 * time.Second,
				Jar:       authMgr.Jar(),
				Transport: &rewriteHostTransport{target: srvURL, base: http.DefaultTransport},
			},
			Throttle: time.Nanosecond,
		})

		now := time.Now().UTC()
		eng := synceng.NewEngine(synceng.Config{
			Store:  st,
			Client: dyClient,
			Auth:   authMgr,
			Now:    func() time.Time { return now },
		})

		// Initial bootstrap for Account A: bound_uid=1001, inbox 2 cursor=11, 3 messages.
		if _, err := eng.PollOnce(ctx); err != nil {
			t.Fatalf("bootstrap A PollOnce: %v", err)
		}
		if stats, err := st.Stats(ctx); err != nil || stats.Messages != 3 {
			t.Fatalf("expected 3 messages after A bootstrap, got %+v err=%v", stats, err)
		}
		if profileCalls.Load() != 1 {
			t.Fatalf("expected 1 ProfileSelf during bootstrap, got %d", profileCalls.Load())
		}

		// Arm mid-poll Set-Cookie rotation and run next PollOnce!
		armed.Store(true)
		now = now.Add(5 * time.Second)
		_, pollErr := eng.PollOnce(ctx)
		if expectMismatchInPoll {
			if !errors.Is(pollErr, auth.ErrAccountMismatch) {
				t.Fatalf("Codex R2 M1: expected ErrAccountMismatch during PollOnce after inbox=%d sessionid rotation, got %v (pollsB=%d convB=%d)",
					rotateOnInbox, pollErr, pollsB.Load(), convB.Load())
			}
		} else if pollErr != nil {
			t.Fatalf("unexpected PollOnce error: %v", pollErr)
		}

		if expectMismatchInSyncNow {
			now = now.Add(5 * time.Second)
			if _, syncErr := eng.SyncNow(ctx); !errors.Is(syncErr, auth.ErrAccountMismatch) {
				t.Fatalf("Codex R2 M1: expected ErrAccountMismatch on SyncNow after inbox=%d sessionid rotation, got %v", rotateOnInbox, syncErr)
			}
		}

		if pollsB.Load() != 0 || convB.Load() != 0 {
			t.Fatalf("Codex R2 M1: Account B message requests MUST be 0! pollsB=%d convB=%d", pollsB.Load(), convB.Load())
		}
		meta, err := st.GetAccountMeta(ctx)
		if err != nil || meta == nil || meta.BoundUID != "1001" {
			t.Fatalf("expected bound_uid=1001 preserved, got %+v err=%v", meta, err)
		}
		wantCursor := int64(11)
		if advanceACursorOnRotate {
			wantCursor = 15
		}
		sc, err := st.GetSyncCursor(ctx, 2)
		if err != nil || sc.Cursor != wantCursor {
			t.Fatalf("expected inbox 2 cursor=%d preserved, got %+v err=%v", wantCursor, sc, err)
		}
		stats, err := st.Stats(ctx)
		if err != nil || stats.Messages != 3 || stats.Conversations != 3 {
			t.Fatalf("expected A DB preserved (3 convs, 3 msgs), got %+v err=%v", stats, err)
		}
		if wantProfileCalls > 0 && profileCalls.Load() != wantProfileCalls {
			t.Fatalf("ProfileSelf calls = %d, want %d", profileCalls.Load(), wantProfileCalls)
		}
	}

	t.Run("inbox_0_sessionid_rotation_blocks_inbox_2_and_cmd301", func(t *testing.T) {
		runCase(t, 0, "sessionid=sess_B_2002; Domain=.douyin.com; Path=/", false, true, false, 2)
	})
	t.Run("inbox_2_sessionid_rotation_blocks_fast_check_cmd301_same_poll", func(t *testing.T) {
		runCase(t, 2, "sessionid=sess_B_2002; Domain=.douyin.com; Path=/", true, true, false, 2)
	})
	t.Run("inbox_2_sessionid_rotation_blocks_subsequent_sync", func(t *testing.T) {
		runCase(t, 2, "sessionid=sess_B_2002; Domain=.douyin.com; Path=/", false, false, true, 2)
	})
	t.Run("inbox_0_ttwid_only_rotation_reuses_verified_identity", func(t *testing.T) {
		runCase(t, 0, "ttwid=ttwid_v2; Domain=.douyin.com; Path=/", false, false, false, 1)
	})
}

func ioNopCloser(r *bytes.Reader) *nopReadCloser {
	return &nopReadCloser{r}
}

type nopReadCloser struct {
	*bytes.Reader
}

func (*nopReadCloser) Close() error { return nil }
