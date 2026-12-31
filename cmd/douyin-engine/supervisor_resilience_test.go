package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
	"github.com/vibeidle/morning-plugin-douyin/internal/version"
)

func TestDefaults_DevVersionAndKeyPriority(t *testing.T) {
	if version.Version != "0.0.0-dev" {
		t.Fatalf("default version.Version=%q, want 0.0.0-dev", version.Version)
	}
	t.Setenv("MORNING_API_KEY", "generic-api-key")
	t.Setenv("MORNING_CHANNEL_KEY", "generic-channel-key")
	t.Setenv("DOUYIN_MORNING_KEY", "dedicated-douyin-key")

	if got := resolveMorningKey(""); got != "dedicated-douyin-key" {
		t.Fatalf("DOUYIN_MORNING_KEY priority failed: got %q", got)
	}
	if got := resolveMorningKey("explicit-flag-key"); got != "explicit-flag-key" {
		t.Fatalf("--key flag priority failed: got %q", got)
	}
	t.Setenv("DOUYIN_MORNING_KEY", "")
	t.Setenv("MORNING_CHANNEL_KEY", "")
	if got := resolveMorningKey(""); got != "generic-api-key" {
		t.Fatalf("MORNING_API_KEY fallback failed: got %q", got)
	}
}

func TestSupervisor_OnlineAddAndClearSerialized(t *testing.T) {
	var blockMu sync.Mutex
	blockToken := "sess_first_slow"
	blockHit := make(chan struct{}, 2)
	unblock := make(chan struct{})
	profileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		blockMu.Lock()
		tok, ch := blockToken, unblock
		blockMu.Unlock()
		if tok != "" && strings.Contains(r.Header.Get("Cookie"), tok) {
			select {
			case blockHit <- struct{}{}:
			default:
			}
			<-ch
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status_code":0,"user":{"uid":"1001","sec_uid":"sec_1001","nickname":"SerialUser","unique_id":"s1"}}`))
	}))
	defer profileSrv.Close()

	host := startFakeMorningHost(t)
	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", profileSrv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", profileSrv.URL)

	ctx, stop, cli := startTestDaemon(t, dataDir, host.srv.URL)
	defer stop()

	// Concurrent adds serialized by opMu.
	errCh1, errCh2 := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := cli.AddAccount(ctx, control.AccountAddRequest{Raw: "sessionid=sess_first_slow"})
		errCh1 <- err
	}()
	<-blockHit
	go func() {
		_, err := cli.AddAccount(ctx, control.AccountAddRequest{Raw: "sessionid=sess_second_newer"})
		errCh2 <- err
	}()
	time.Sleep(80 * time.Millisecond)
	blockMu.Lock()
	blockToken = ""
	blockMu.Unlock()
	close(unblock)
	if err := <-errCh1; err != nil {
		t.Fatalf("add 1: %v", err)
	}
	if err := <-errCh2; err != nil {
		t.Fatalf("add 2: %v", err)
	}
	for len(blockHit) > 0 {
		<-blockHit
	}

	// ClearAccountAuth racing slow AddAccount never resurrects cleared credentials.
	unblockClear := make(chan struct{})
	blockMu.Lock()
	blockToken, unblock = "sess_slow_before_clear", unblockClear
	blockMu.Unlock()
	errCh3, errChClear := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := cli.AddAccount(ctx, control.AccountAddRequest{Raw: "sessionid=sess_slow_before_clear"})
		errCh3 <- err
	}()
	<-blockHit
	go func() { _, err := cli.ClearAccountAuth(ctx, "dy_1001"); errChClear <- err }()
	time.Sleep(80 * time.Millisecond)
	close(unblockClear)
	if err := <-errCh3; err != nil {
		t.Fatalf("add 3: %v", err)
	}
	if err := <-errChClear; err != nil {
		t.Fatalf("clear-auth: %v", err)
	}
	if st, err := cli.Status(ctx); err != nil || len(st.Accounts) != 1 || st.Accounts[0].AuthState != synceng.StateUnconfigured {
		t.Fatalf("slow add resurrected cleared auth: %+v err=%v", st, err)
	}
}

func TestSupervisor_DuplicateUIDRefusesDualStartAndAllowsStopRemove(t *testing.T) {
	up := newMultiAccountUpstream(t)
	up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, time.Now().Add(-2*time.Minute).UnixMilli())
	host := startFakeMorningHost(t)
	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

	layout := accounts.NewLayout(dataDir)
	for _, id := range []string{"dy_a", "dy_b"} {
		dir, err := layout.EnsureAccountDirs(id)
		if err != nil {
			t.Fatal(err)
		}
		mgr := auth.NewManager(dir)
		_, _ = mgr.SavePrepared(context.Background(), map[string]string{"sessionid": "sess_A_1001", "sid_guard": "tok%7C1800000000%7C5184000%7CMon"}, "1001", nil)
		_ = mgr.Close()
	}
	now := time.Now().UTC()
	_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
		{ID: "dy_a", UID: "1001", SecUID: "sec_1001", Nickname: "AcctA", UniqueID: "dy_1001", Enabled: true, CreatedAt: now, UpdatedAt: now},
		{ID: "dy_b", UID: "1001", SecUID: "sec_1001", Nickname: "AcctA", UniqueID: "dy_1001", Enabled: true, CreatedAt: now, UpdatedAt: now},
	}})

	ctx, stop, ctl := startTestDaemon(t, dataDir, host.srv.URL)
	defer stop()
	time.Sleep(350 * time.Millisecond)

	_, _ = ctl.StartAccount(ctx, "dy_a")
	_, _ = ctl.StartAccount(ctx, "dy_b")
	st, err := ctl.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	running := 0
	for _, a := range st.Accounts {
		if a.Running {
			running++
		}
	}
	if running > 1 {
		t.Fatalf("duplicate UID dual-started: running=%d accounts=%+v", running, st.Accounts)
	}

	mustRunCLI(t, []string{"ctl", "account", "stop", "--account", "dy_b", "--data-dir", dataDir, "--json"}, "")
	mustRunCLI(t, []string{"ctl", "account", "remove", "--account", "dy_b", "--data-dir", dataDir, "--json"}, "")
	mustRunCLI(t, []string{"ctl", "account", "start", "--account", "dy_a", "--data-dir", dataDir, "--json"}, "")
}

func TestSupervisor_ShortRestartDeliversEventsAndManualSyncRefusesWhenTunnelOffline(t *testing.T) {
	runCase := func(t *testing.T, gateTunnel bool) {
		up := newProtoUpstream(t)
		dmConv := "0:1:1001:2002"
		baseTS := time.Now().Add(-3 * time.Minute).UnixMilli()
		up.inboxSignals[2] = []douyin.RawMessage{rawText(dmConv, 1, 101, "90001", "2002", "sec_2002", baseTS, "m1")}
		up.convInfos[dmConv] = douyin.ConversationInfo{ConvID: dmConv, ShortID: 101, ConvType: 1, MemberCount: 2, Participants: []douyin.Participant{{UID: "1001", SecUID: "sec_1001"}, {UID: "2002", SecUID: "sec_2002"}}}
		up.users["sec_2002"] = douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}
		up.convMsgs[dmConv] = []douyin.RawMessage{rawText(dmConv, 1, 101, "90001", "2002", "sec_2002", baseTS, "m1")}

		host := startFakeMorningHost(t)
		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_POLL_INTERVAL", "80ms")
		mustRunCLI(t, []string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"}, "sessionid=restart_sess; sid_guard=tok%7C1800000000%7C5184000%7CMon")

		// Daemon #1 bootstraps m1.
		ctx1, stop1, ctl := startTestDaemon(t, dataDir, host.srv.URL)
		waitUntil(t, 5*time.Second, "daemon #1 bootstrap", func() bool {
			st, err := ctl.Status(ctx1)
			return err == nil && st.TotalMessages >= 1 && len(st.Accounts) == 1 && st.Accounts[0].Online && st.Accounts[0].LastSyncAt != ""
		})
		stop1()

		// Append m2 while stopped.
		up.mu.Lock()
		m2 := rawText(dmConv, 1, 101, "90002", "2002", "sec_2002", baseTS+60000, "m2 during restart")
		up.inboxSignals[2] = append(up.inboxSignals[2], m2)
		up.convMsgs[dmConv] = append([]douyin.RawMessage{m2}, up.convMsgs[dmConv]...)
		up.mu.Unlock()
		host.ResetEvents()

		if gateTunnel {
			host.BlockTunnel()
		}
		ctx2, stop2, ctl2 := startTestDaemon(t, dataDir, host.srv.URL)
		defer stop2()

		if gateTunnel {
			waitUntil(t, 5*time.Second, "daemon #2 running", func() bool {
				st, err := ctl2.Status(ctx2)
				return err == nil && st.ServiceRunning && len(st.Accounts) == 1 && st.Accounts[0].Running
			})
			rawOut := mustRunCLI(t, []string{"ctl", "account", "sync", "--account", "dy_1001", "--data-dir", dataDir, "--json"}, "")
			var syncResp control.AccountSyncResponse
			if err := json.Unmarshal([]byte(rawOut), &syncResp); err != nil || len(syncResp.Results) != 1 || syncResp.Results[0].OK || !strings.Contains(syncResp.Results[0].Error, "channel_offline") {
				t.Fatalf("expected channel_offline before tunnel ready, got %s", rawOut)
			}
			host.ReleaseTunnel()
		}

		waitUntil(t, 5*time.Second, "message.created [90002]", func() bool {
			got := host.CreatedMsgIDs()
			return len(got) == 1 && got[0] == "90002"
		})
	}

	t.Run("direct_restart", func(t *testing.T) { runCase(t, false) })
	t.Run("manual_sync_while_tunnel_offline", func(t *testing.T) { runCase(t, true) })
}

func TestSupervisor_BackoffRetryResilienceAndOfflineDoctorWarn(t *testing.T) {
	t.Run("backoff_survives_transient_lock_contention", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, time.Now().Add(-2*time.Minute).UnixMilli())
		host := startFakeMorningHost(t)
		host.rejectRegister.Store(true)

		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_RESTART_BACKOFF", "60ms,60ms,60ms")

		ctx, stop, ctl := startTestDaemon(t, dataDir, host.srv.URL)
		defer stop()
		if _, err := ctl.AddAccount(ctx, control.AccountAddRequest{Raw: "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon", Label: "重试号", HasLabel: true}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, 5*time.Second, "initial 401 exit", func() bool {
			st, err := ctl.Status(ctx)
			return err == nil && len(st.Accounts) == 1 && !st.Accounts[0].Running && st.Accounts[0].LastError != ""
		})

		heldLock, err := accounts.NewLayout(dataDir).AcquireAccountLock("dy_1001")
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(180 * time.Millisecond)
		if st, err := ctl.Status(ctx); err != nil || len(st.Accounts) != 1 || st.Accounts[0].Running {
			_ = heldLock.Close()
			t.Fatalf("expected dy_1001 not running while lock held: %+v err=%v", st, err)
		}
		host.rejectRegister.Store(false)
		_ = heldLock.Close()
		waitUntil(t, 5*time.Second, "backoff recovery online", func() bool {
			st, err := ctl.Status(ctx)
			return err == nil && st.OnlineAccounts == 1
		})
	})

	t.Run("doctor_warns_when_running_but_offline", func(t *testing.T) {
		// Unit check on assembleDoctorResponse.
		doc := assembleDoctorResponse("/tmp/data", true, true, false, []control.AccountSummary{
			{ID: "dy_1001", DisplayName: "工作号", Enabled: true, Running: true, Online: false, AuthState: "ready", LastError: "connect: connection refused"},
		}, "")
		if doc.Overall != "warn" {
			t.Fatalf("expected overall=warn, got %q", doc.Overall)
		}

		// E2E check: closing host sessions + listener triggers accounts=warn & overall=warn.
		up := newMultiAccountUpstream(t)
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, time.Now().Add(-2*time.Minute).UnixMilli())
		host := startFakeMorningHost(t)
		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		ctx, stop, ctl := startTestDaemon(t, dataDir, host.srv.URL)
		defer stop()
		_, _ = ctl.AddAccount(ctx, control.AccountAddRequest{Raw: "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon", Label: "断连号", HasLabel: true})
		waitUntil(t, 5*time.Second, "dy_1001 online", func() bool {
			st, err := ctl.Status(ctx)
			return err == nil && st.OnlineAccounts == 1
		})

		host.CloseSessions()
		host.srv.Close()
		waitUntil(t, 6*time.Second, "doctor accounts=warn after host disconnect", func() bool {
			docLive, err := ctl.Doctor(ctx)
			if err != nil || docLive == nil || len(docLive.Accounts) != 1 || docLive.Accounts[0].Online || docLive.Overall != "warn" {
				return false
			}
			for _, c := range docLive.Checks {
				if c.ID == "accounts" && c.Status == "warn" {
					return true
				}
			}
			return false
		})
	})
}

func TestSupervisor_FutureSchemaIsolationAndConcurrentRestartNoRace(t *testing.T) {
	t.Run("per_account_future_version_isolation", func(t *testing.T) {
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		now := time.Now().UTC()
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
			{ID: "dy_good", UID: "1001", Nickname: "GoodAcct", Enabled: true, CreatedAt: now, UpdatedAt: now},
			{ID: "dy_future", UID: "2002", Nickname: "FutureAcct", Enabled: true, CreatedAt: now, UpdatedAt: now},
		}})
		for _, tc := range []struct {
			id     string
			setVer int
		}{{"dy_good", 0}, {"dy_future", 99}} {
			_, _ = layout.EnsureAccountDirs(tc.id)
			dbPath, _ := layout.DBPath(tc.id)
			st, err := store.Open(dbPath)
			if err != nil {
				t.Fatal(err)
			}
			if tc.setVer > 0 {
				_, _ = st.DB().Exec(`PRAGMA user_version = 99;`)
			}
			_ = st.Close()
		}

		host := startFakeMorningHost(t)
		ctx, stop, ctl := startTestDaemon(t, dataDir, host.srv.URL)
		defer stop()
		waitUntil(t, 5*time.Second, "dy_good running and dy_future schema error", func() bool {
			st, err := ctl.Status(ctx)
			if err != nil {
				return false
			}
			var goodRun, futRun bool
			var futErr string
			for _, a := range st.Accounts {
				if a.ID == "dy_good" {
					goodRun = a.Running
				}
				if a.ID == "dy_future" {
					futRun, futErr = a.Running, a.LastError
				}
			}
			return goodRun && !futRun && strings.Contains(futErr, "schema version")
		})
	})

	t.Run("concurrent_storage_stats_during_restart_no_race", func(t *testing.T) {
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		now := time.Now().UTC()
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
			{ID: "dy_1001", UID: "1001", Nickname: "RestartRace", Enabled: true, CreatedAt: now, UpdatedAt: now},
		}})
		_, _ = layout.EnsureAccountDirs("dy_1001")
		dbPath, _ := layout.DBPath("dy_1001")
		seedSt, err := store.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, _, _ = seedSt.UpsertUsers(context.Background(), []store.User{{UID: "2002", Nickname: "Alice"}})
		_ = seedSt.Close()

		host := startFakeMorningHost(t)
		ctx, stop, ctl := startTestDaemon(t, dataDir, host.srv.URL)
		defer stop()
		waitUntil(t, 5*time.Second, "dy_1001 running", func() bool {
			st, err := ctl.Status(ctx)
			return err == nil && len(st.Accounts) == 1 && st.Accounts[0].Running
		})

		stopPoll := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopPoll:
						return
					default:
						_, _ = ctl.StorageStats(ctx, "dy_1001")
						_, _ = ctl.Status(ctx)
					}
				}
			}()
		}
		for r := 0; r < 3; r++ {
			if _, err := ctl.RestartAccount(ctx, "dy_1001"); err != nil {
				close(stopPoll)
				wg.Wait()
				t.Fatalf("restart #%d: %v", r, err)
			}
		}
		close(stopPoll)
		wg.Wait()
	})

	t.Run("startup_handoff_concurrent_update_account_no_race_or_517", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		baseTS := time.Now().Add(-2 * time.Minute).UnixMilli()
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_A_new_1"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_A_new_2"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		up.accounts["sess_A_new_3"] = makeThreeMsgFixture("1001", "AcctA", 11, baseTS)
		host := startFakeMorningHost(t)

		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_POLL_INTERVAL", "50ms")

		layout := accounts.NewLayout(dataDir)
		accDir, err := layout.EnsureAccountDirs("dy_1001")
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		if err := layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
			{ID: "dy_1001", UID: "1001", SecUID: "sec_1001", Nickname: "AcctA", UniqueID: "dy_1001", Enabled: true, CreatedAt: now, UpdatedAt: now},
		}}); err != nil {
			t.Fatal(err)
		}
		mgr := auth.NewManager(accDir)
		if _, err := mgr.SavePrepared(context.Background(), map[string]string{
			"sessionid": "sess_A_1001",
			"sid_guard": "tok%7C1800000000%7C5184000%7CMon",
		}, "1001", nil); err != nil {
			_ = mgr.Close()
			t.Fatal(err)
		}
		_ = mgr.Close()

		ctx, stop, ctl := startTestDaemon(t, dataDir, host.srv.URL)
		defer stop()

		tokens := []string{"sess_A_new_1", "sess_A_new_2", "sess_A_new_3"}
		errCh := make(chan error, len(tokens))
		var wg sync.WaitGroup
		for i, tok := range tokens {
			wg.Add(1)
			go func(idx int, sess string) {
				defer wg.Done()
				_, uerr := ctl.UpdateAccount(ctx, control.AccountUpdateRequest{
					AccountID: "dy_1001",
					Label:     fmt.Sprintf("更新号%d", idx+1),
					HasLabel:  true,
					Raw:       fmt.Sprintf("sessionid=%s; sid_guard=tok%%7C1800000000%%7C5184000%%7CMon", sess),
					HasRaw:    true,
				})
				errCh <- uerr
			}(i, tok)
		}
		wg.Wait()
		close(errCh)
		for uerr := range errCh {
			if uerr != nil {
				t.Fatalf("concurrent UpdateAccount during startup handoff failed: %v", uerr)
			}
		}

		waitUntil(t, 10*time.Second, "dy_1001 online and synced after concurrent UpdateAccount", func() bool {
			st, err := ctl.Status(ctx)
			if err != nil || len(st.Accounts) != 1 {
				return false
			}
			a := st.Accounts[0]
			return a.Running && a.Online && a.LastError == "" && a.DBStats.Messages >= 3
		})
	})

	t.Run("offline_add_account_respects_account_lock", func(t *testing.T) {
		up := newMultiAccountUpstream(t)
		up.accounts["sess_A_1001"] = makeThreeMsgFixture("1001", "AcctA", 11, time.Now().Add(-2*time.Minute).UnixMilli())

		dataDir := shortDir(t)
		t.Setenv("DOUYIN_API_BASE_URL", up.srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", up.srv.URL)

		layout := accounts.NewLayout(dataDir)
		if _, err := layout.EnsureAccountDirs("dy_1001"); err != nil {
			t.Fatal(err)
		}
		// Hold dy_1001/account.lock while daemon.lock is free.
		accLock, err := layout.AcquireAccountLock("dy_1001")
		if err != nil {
			t.Fatalf("AcquireAccountLock: %v", err)
		}

		sup := NewOfflineSupervisor(context.Background(), dataDir)
		req := control.AccountAddRequest{
			Raw:      "sessionid=sess_A_1001; sid_guard=tok%7C1800000000%7C5184000%7CMon",
			Label:    "离线加锁测试",
			HasLabel: true,
		}

		shortCtx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		if _, err := sup.AddAccount(shortCtx, req); !errors.Is(err, context.DeadlineExceeded) {
			_ = accLock.Close()
			t.Fatalf("expected offline AddAccount to block on account.lock until ctx deadline, got: %v", err)
		}

		// Verify zero DB written and clean rollback of manifest/credentials while locked.
		dbPath, _ := layout.DBPath("dy_1001")
		if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
			_ = accLock.Close()
			t.Fatalf("offline AddAccount must NOT create DB while account.lock is held; stat err=%v", statErr)
		}
		if accs, lerr := layout.LoadAccounts(); lerr == nil {
			if _, _, found := accs.FindByID("dy_1001"); found {
				_ = accLock.Close()
				t.Fatalf("expected dy_1001 rolled back from accounts.json after lock timeout")
			}
		}

		// Release account.lock -> retry must succeed cleanly and bind account_meta.
		if err := accLock.Close(); err != nil {
			t.Fatal(err)
		}
		res, err := sup.AddAccount(context.Background(), req)
		if err != nil || !res.OK || res.Account.ID != "dy_1001" {
			t.Fatalf("offline AddAccount after account.lock release failed: res=%+v err=%v", res, err)
		}
		ro, err := store.OpenReadOnly(dbPath)
		if err != nil {
			t.Fatalf("OpenReadOnly after add: %v", err)
		}
		defer ro.Close()
		meta, err := ro.GetAccountMeta(context.Background())
		if err != nil || meta.BoundUID != "1001" {
			t.Fatalf("expected bound UID 1001, got meta=%+v err=%v", meta, err)
		}
	})
}
