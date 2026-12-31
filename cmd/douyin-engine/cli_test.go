package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
	"github.com/vibeidle/morning-plugin-douyin/internal/updater"
	"github.com/vibeidle/morning-plugin-douyin/internal/version"
)

func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("", "dycli-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

func startSyntheticProfileServer(t *testing.T) (*httptest.Server, *sync.Mutex, *map[string]string) {
	t.Helper()
	var mu sync.Mutex
	sessions := map[string]string{
		"sess_acct_A_secret": "1001",
		"sess_acct_B_secret": "2002",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie := r.Header.Get("Cookie")
		mu.Lock()
		var uid string
		for tok, u := range sessions {
			if strings.Contains(cookie, tok) {
				uid = u
				break
			}
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if uid == "" {
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"not login"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status_code":0,"user":{"uid":"` + uid + `","sec_uid":"sec_` + uid + `","nickname":"User_` + uid + `","unique_id":"uniq_` + uid + `"}}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &mu, &sessions
}

func startMinimalMorningHost(t *testing.T) *httptest.Server {
	t.Helper()
	return startFakeMorningHost(t).srv
}

func TestCLI_ParamPriority_Rd(t *testing.T) {
	fakeHome := shortDir(t)
	fakeMorningHome := filepath.Join(fakeHome, "custom-morning")

	t.Setenv("HOME", fakeHome)
	t.Setenv("MORNING_HOME", fakeMorningHome)
	t.Setenv("MORNING_PLUGIN_DATA_DIR", "/tmp/from-plugin")
	t.Setenv("DOUYIN_DATA_DIR", "/tmp/from-env")

	if got := resolveDataDir(""); got != "/tmp/from-env" {
		t.Fatalf("expected DOUYIN_DATA_DIR over MORNING_PLUGIN_DATA_DIR, got %q", got)
	}
	if got := resolveDataDir("/tmp/from-flag"); got != "/tmp/from-flag" {
		t.Fatalf("expected --data-dir over env, got %q", got)
	}
	t.Setenv("DOUYIN_DATA_DIR", "")
	if got := resolveDataDir(""); got != "/tmp/from-plugin" {
		t.Fatalf("expected MORNING_PLUGIN_DATA_DIR fallback, got %q", got)
	}
	t.Setenv("MORNING_PLUGIN_DATA_DIR", "")
	wantMH := filepath.Join(fakeMorningHome, "data", "plugins", "douyin")
	if got := resolveDataDir(""); got != wantMH {
		t.Fatalf("expected $MORNING_HOME/data/plugins/douyin (%q), got %q", wantMH, got)
	}
	t.Setenv("MORNING_HOME", "")
	wantHome := filepath.Join(fakeHome, ".morning", "data", "plugins", "douyin")
	if got := resolveDataDir(""); got != wantHome {
		t.Fatalf("expected $HOME/.morning/data/plugins/douyin (%q), got %q", wantHome, got)
	}

	base := shortDir(t)
	realDir := filepath.Join(base, "real-data")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(base, "link-data")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	if gotReal, gotLink := resolveDataDir(realDir), resolveDataDir(linkDir); gotReal != gotLink {
		t.Fatalf("expected symlinked dataDir %q to match real %q", gotLink, gotReal)
	}

	t.Setenv("DOUYIN_MORNING_URL", "http://from-douyin")
	t.Setenv("MORNING_CHANNEL_ADDRESS", "http://from-channel-addr")
	if got := resolveMorningURL(""); got != "http://from-channel-addr" {
		t.Fatalf("expected MORNING_CHANNEL_ADDRESS over DOUYIN_MORNING_URL, got %q", got)
	}
	if got := resolveMorningURL("http://from-flag"); got != "http://from-flag" {
		t.Fatalf("expected --morning-url over env, got %q", got)
	}

	t.Setenv("DOUYIN_CREATOR_BASE_URL", "")
	if got, custom := resolveCreatorBaseURL(); got != "https://creator.douyin.com" || custom {
		t.Fatalf("expected default creator base URL, got %q custom=%v", got, custom)
	}
	t.Setenv("DOUYIN_CREATOR_BASE_URL", "http://127.0.0.1:18888")
	if got, custom := resolveCreatorBaseURL(); got != "http://127.0.0.1:18888" || !custom {
		t.Fatalf("expected custom creator base URL, got %q custom=%v", got, custom)
	}
}

func TestCLI_VersionAndLegacyCommandsRejected(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"version", "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("version --json failed: code=%d stderr=%s", code, errBuf.String())
	}
	var info version.Info
	if err := json.Unmarshal(out.Bytes(), &info); err != nil || info.Version != version.Version {
		t.Fatalf("unexpected version output: %s", out.String())
	}

	// Legacy commands must NOT exist.
	for _, legacy := range [][]string{{"serve"}, {"ctl", "auth", "status"}, {"ctl", "sync", "now"}} {
		out.Reset()
		errBuf.Reset()
		if code := runCLI(legacy, nil, &out, &errBuf); code == 0 {
			t.Fatalf("expected legacy command %v to be rejected", legacy)
		}
	}

	// ctl account add must reject positional cookie arguments.
	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "account", "add", "sessionid=inline_forbidden"}, nil, &out, &errBuf); code == 0 {
		t.Fatalf("expected positional cookie arg to be rejected")
	}
}

func TestCLI_MultiAccountOfflineCRUD_Dedup_UIDMismatch_AndReadOnly0500(t *testing.T) {
	srv, _, _ := startSyntheticProfileServer(t)
	t.Setenv("DOUYIN_API_BASE_URL", srv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", srv.URL)

	dataDir := shortDir(t)
	cookieA := `curl 'https://www.douyin.com/chat' -H 'cookie: sessionid=sess_acct_A_secret; sid_guard=tok%7C1800000000%7C5184000%7CMon'`
	cookieB := `sessionid=sess_acct_B_secret; sid_guard=tok%7C1800000000%7C5184000%7CMon`

	// 1. Add Account A offline -> created=true, dy_1001, displayName="工作号", zero secret leak.
	var out, errBuf bytes.Buffer
	code := runCLI([]string{"ctl", "account", "add", "--label", "工作号", "--stdin", "--data-dir", dataDir, "--json"}, strings.NewReader(cookieA), &out, &errBuf)
	if code != 0 {
		t.Fatalf("add A failed: code=%d stdout=%s stderr=%s", code, out.String(), errBuf.String())
	}
	if strings.Contains(out.String(), "sess_acct_A_secret") || strings.Contains(errBuf.String(), "sess_acct_A_secret") {
		t.Fatalf("secret A leaked!")
	}
	var addA control.AccountAddResponse
	if err := json.Unmarshal(out.Bytes(), &addA); err != nil {
		t.Fatalf("decode addA: %v (%s)", err, out.String())
	}
	if !addA.OK || !addA.Created || addA.Account.ID != "dy_1001" || addA.Account.UID != "1001" || addA.Account.DisplayName != "工作号" {
		t.Fatalf("unexpected addA: %+v", addA)
	}

	// Verify 0600 permissions on accounts.json and accounts/dy_1001/credentials.json.
	if runtime.GOOS != "windows" {
		for _, p := range []string{
			filepath.Join(dataDir, "accounts.json"),
			filepath.Join(dataDir, "accounts", "dy_1001", "credentials.json"),
		} {
			st, err := os.Stat(p)
			if err != nil || st.Mode().Perm() != 0o600 {
				t.Fatalf("%s perm mismatch: err=%v mode=%v", p, err, st.Mode().Perm())
			}
		}
	}

	// 2. Re-add same UID 1001 -> updates in place (created=false), no duplicate!
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"ctl", "account", "add", "--label", "主号", "--stdin", "--data-dir", dataDir, "--json"}, strings.NewReader(cookieA), &out, &errBuf)
	if code != 0 {
		t.Fatalf("re-add A failed: %s", errBuf.String())
	}
	var addADup control.AccountAddResponse
	if err := json.Unmarshal(out.Bytes(), &addADup); err != nil || addADup.Created || addADup.Account.ID != "dy_1001" || addADup.Account.DisplayName != "主号" {
		t.Fatalf("expected in-place update created=false, got: %s", out.String())
	}

	// 3. Add Account B (no label -> displayName="User_2002").
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"}, strings.NewReader(cookieB), &out, &errBuf)
	if code != 0 {
		t.Fatalf("add B failed: %s", errBuf.String())
	}
	var addB control.AccountAddResponse
	if err := json.Unmarshal(out.Bytes(), &addB); err != nil || !addB.Created || addB.Account.ID != "dy_2002" || addB.Account.DisplayName != "User_2002" {
		t.Fatalf("unexpected addB: %s", out.String())
	}

	// 4. ctl account update dy_1001 with Account B's cookie -> rejected with account_uid_mismatch (zero secret leak!).
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"ctl", "account", "update", "--account", "dy_1001", "--stdin", "--data-dir", dataDir, "--json"}, strings.NewReader(cookieB), &out, &errBuf)
	if code == 0 || !strings.Contains(errBuf.String(), "account_uid_mismatch") {
		t.Fatalf("expected account_uid_mismatch, code=%d stderr=%s", code, errBuf.String())
	}
	if strings.Contains(errBuf.String(), "sess_acct_B_secret") {
		t.Fatalf("secret B leaked in error!")
	}

	// 5. Strict read-only offline status / doctor / storage stats in 0500 read-only dir (zero sidecar files!).
	if runtime.GOOS != "windows" {
		for _, d := range []string{
			filepath.Join(dataDir, "accounts", "dy_1001", "db"),
			filepath.Join(dataDir, "accounts", "dy_1001"),
			filepath.Join(dataDir, "accounts", "dy_2002", "db"),
			filepath.Join(dataDir, "accounts", "dy_2002"),
			filepath.Join(dataDir, "accounts"),
			dataDir,
		} {
			if err := os.Chmod(d, 0o500); err != nil {
				t.Fatal(err)
			}
		}
		t.Cleanup(func() {
			for _, d := range []string{
				dataDir,
				filepath.Join(dataDir, "accounts"),
				filepath.Join(dataDir, "accounts", "dy_1001"),
				filepath.Join(dataDir, "accounts", "dy_1001", "db"),
				filepath.Join(dataDir, "accounts", "dy_2002"),
				filepath.Join(dataDir, "accounts", "dy_2002", "db"),
			} {
				_ = os.Chmod(d, 0o700)
			}
		})
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "status", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("offline ctl status in 0500 dir failed: %s", errBuf.String())
	}
	var statResp control.StatusResponse
	if err := json.Unmarshal(out.Bytes(), &statResp); err != nil || !statResp.OK || statResp.TotalAccounts != 2 {
		t.Fatalf("unexpected status in 0500 dir: %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "doctor", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("offline ctl doctor in 0500 dir failed: %s", errBuf.String())
	}
	var docResp control.DoctorResponse
	if err := json.Unmarshal(out.Bytes(), &docResp); err != nil || !docResp.OK || len(docResp.Accounts) != 2 || len(docResp.Checks) == 0 {
		t.Fatalf("unexpected doctor in 0500 dir: %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "storage", "stats", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("offline ctl storage stats in 0500 dir failed: %s", errBuf.String())
	}
	var storResp control.StorageStatsResponse
	if err := json.Unmarshal(out.Bytes(), &storResp); err != nil || !storResp.OK || len(storResp.Accounts) != 2 {
		t.Fatalf("unexpected storage stats in 0500 dir: %s", out.String())
	}

	// Verify ZERO -wal/-shm sidecars exist in db dir!
	for _, accID := range []string{"dy_1001", "dy_2002"} {
		for _, suffix := range []string{"-wal", "-shm"} {
			if _, err := os.Stat(filepath.Join(dataDir, "accounts", accID, "db", "douyin.db"+suffix)); !os.IsNotExist(err) {
				t.Fatalf("read-only command created sidecar %s for %s!", suffix, accID)
			}
		}
	}

	// Restore writable dirs for stop/clear-auth/remove tests.
	if runtime.GOOS != "windows" {
		for _, d := range []string{
			dataDir,
			filepath.Join(dataDir, "accounts"),
			filepath.Join(dataDir, "accounts", "dy_1001"),
			filepath.Join(dataDir, "accounts", "dy_1001", "db"),
			filepath.Join(dataDir, "accounts", "dy_2002"),
			filepath.Join(dataDir, "accounts", "dy_2002", "db"),
		} {
			_ = os.Chmod(d, 0o700)
		}
	}

	// 6. Offline stop / start / clear-auth / remove --purge
	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "account", "stop", "--account", "dy_2002", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("offline stop failed: %s", errBuf.String())
	}
	var actResp control.AccountActionResponse
	if err := json.Unmarshal(out.Bytes(), &actResp); err != nil || actResp.Account.Enabled {
		t.Fatalf("expected enabled=false after stop, got %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "account", "clear-auth", "--account", "dy_2002", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("offline clear-auth failed: %s", errBuf.String())
	}
	if err := json.Unmarshal(out.Bytes(), &actResp); err != nil || actResp.Account.AuthState != synceng.StateUnconfigured {
		t.Fatalf("expected authState=unconfigured after clear-auth, got %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "account", "remove", "--account", "dy_2002", "--purge", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("offline remove --purge failed: %s", errBuf.String())
	}
	if _, err := os.Stat(filepath.Join(dataDir, "accounts", "dy_2002")); !os.IsNotExist(err) {
		t.Fatalf("expected purged account dir removed, err=%v", err)
	}
}

func TestCLI_StorageStatsAndCleanMedia_PerAccountAndAll(t *testing.T) {
	dataDir := shortDir(t)
	layout := accounts.NewLayout(dataDir)
	now := time.Now().UTC()
	accs := &accounts.AccountsFile{
		Accounts: []accounts.AccountEntry{
			{ID: "dy_1001", UID: "1001", Nickname: "Alice", Enabled: true, CreatedAt: now, UpdatedAt: now},
			{ID: "dy_2002", UID: "2002", Nickname: "Bob", Enabled: true, CreatedAt: now, UpdatedAt: now},
		},
	}
	if err := layout.SaveAccounts(0, accs); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	seedMedia := func(accID string, size int) (string, string) {
		dbPath, _ := layout.DBPath(accID)
		st, err := store.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		asset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
			SourceKey: "img_" + accID,
			Kind:      "image",
			OriginURL: "https://p3-pc.douyinpic.com/" + accID + ".jpg",
			Ext:       "jpg",
		})
		if err != nil {
			t.Fatal(err)
		}
		mediaDir, _ := layout.MediaDir(accID)
		_ = os.MkdirAll(mediaDir, 0o700)
		cachedPath := filepath.Join(mediaDir, asset.FileID+".jpg")
		payload := bytes.Repeat([]byte("M"), size)
		if err := os.WriteFile(cachedPath, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := st.UpdateMediaAssetStatus(ctx, asset.FileID, store.MediaAssetUpdate{
			Status:    "cached",
			LocalPath: cachedPath,
			MIMEType:  "image/jpeg",
			SizeBytes: int64(size),
		}); err != nil {
			t.Fatal(err)
		}
		_ = st.Close()
		return asset.FileID, cachedPath
	}

	fid1, path1 := seedMedia("dy_1001", 2048)
	_, path2 := seedMedia("dy_2002", 1024)

	// 1. ctl storage stats --json aggregates across both accounts.
	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"ctl", "storage", "stats", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("storage stats failed: %s", errBuf.String())
	}
	var stats control.StorageStatsResponse
	if err := json.Unmarshal(out.Bytes(), &stats); err != nil {
		t.Fatal(err)
	}
	if !stats.OK || stats.MediaCacheBytes != 3072 || stats.MediaFileCount != 2 || len(stats.Accounts) != 2 {
		t.Fatalf("unexpected storage stats: %+v", stats)
	}

	// 2. Clean ONLY dy_1001 -> dy_2002 media remains untouched!
	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "storage", "clean", "--account", "dy_1001", "--target", "media", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("storage clean dy_1001 failed: %s", errBuf.String())
	}
	var cleanResp control.StorageCleanResponse
	if err := json.Unmarshal(out.Bytes(), &cleanResp); err != nil {
		t.Fatal(err)
	}
	if !cleanResp.OK || cleanResp.Target != "media" || cleanResp.FilesRemoved != 1 || cleanResp.BytesFreed != 2048 || len(cleanResp.Accounts) != 1 {
		t.Fatalf("unexpected clean resp: %+v", cleanResp)
	}
	if _, err := os.Stat(path1); !os.IsNotExist(err) {
		t.Fatalf("expected path1 deleted")
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("expected path2 untouched, err=%v", err)
	}

	db1, _ := layout.DBPath("dy_1001")
	st1, err := store.OpenReadOnly(db1)
	if err != nil {
		t.Fatal(err)
	}
	a1, err := st1.GetMediaAsset(ctx, fid1)
	_ = st1.Close()
	if err != nil || a1.LocalPath != "" || a1.SizeBytes != 0 {
		t.Fatalf("expected dy_1001 asset reset, got %+v err=%v", a1, err)
	}
}

func TestCLI_UpdateCheckAndApply(t *testing.T) {
	newBin := []byte("#!/bin/sh\necho douyin-engine 0.2.0\n")
	var tarBuf bytes.Buffer
	gz := gzip.NewWriter(&tarBuf)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "douyin-engine", Mode: 0o755, Size: int64(len(newBin))})
	_, _ = tw.Write(newBin)
	_ = tw.Close()
	_ = gz.Close()
	archiveBytes := tarBuf.Bytes()
	sum := sha256.Sum256(archiveBytes)
	platform := runtime.GOOS + "/" + runtime.GOARCH

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/manifest.json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"schemaVersion":1,"channels":{"latest":"0.2.0"},"versions":{"0.2.0":{"assets":{%q:{"url":%q,"sha256":%q,"size":%d}}}}}`,
				platform, srvURL+"/engine.tar.gz", hex.EncodeToString(sum[:]), len(archiveBytes))
		case "/engine.tar.gz":
			_, _ = w.Write(archiveBytes)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"ctl", "update", "check", "--manifest-url", srv.URL + "/manifest.json", "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("ctl update check failed: %s", errBuf.String())
	}
	var chk updater.CheckResult
	if err := json.Unmarshal(out.Bytes(), &chk); err != nil || !chk.UpdateAvailable || chk.LatestVersion != "0.2.0" {
		t.Fatalf("unexpected update check: %+v", chk)
	}

	targetBin := filepath.Join(shortDir(t), "douyin-engine")
	if err := os.WriteFile(targetBin, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "update", "apply", "--manifest-url", srv.URL + "/manifest.json", "--target", targetBin, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("ctl update apply failed: %s", errBuf.String())
	}
	gotBytes, err := os.ReadFile(targetBin)
	if err != nil || !bytes.Equal(gotBytes, newBin) {
		t.Fatalf("target binary mismatch after apply")
	}
}

func TestDaemon_MultiAccountLiveLifecycle_AndSupervisedStdinEOFUnder2500ms(t *testing.T) {
	profSrv, _, _ := startSyntheticProfileServer(t)
	t.Setenv("DOUYIN_API_BASE_URL", profSrv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", profSrv.URL)
	hostSrv := startMinimalMorningHost(t)

	dataDir := shortDir(t)
	t.Setenv("MORNING_SERVICE_SUPERVISED", "1")
	pr, pw := io.Pipe()

	var stdout, stderr bytes.Buffer
	exitCh := make(chan int, 1)
	go func() {
		exitCh <- runCLI([]string{
			"daemon",
			"--data-dir", dataDir,
			"--morning-url", hostSrv.URL,
			"--key", "supervised-test-key",
		}, pr, &stdout, &stderr)
	}()

	// 1. Daemon stays alive with 0 accounts serving Control IPC!
	ctl := control.NewClient(dataDir)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(context.Background()); err == nil && st.ServiceRunning {
			if st.TotalAccounts != 0 || len(st.Accounts) != 0 {
				t.Fatalf("expected 0 accounts initially, got %+v", st)
			}
			break
		}
		if time.Now().After(deadline) {
			_ = pw.Close()
			t.Fatalf("timed out waiting for 0-account daemon; stderr=%s", stderr.String())
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 2. Add two accounts live via CLI -> Control IPC -> both start and register online!
	for _, tc := range []struct {
		label  string
		cookie string
		wantID string
	}{
		{"一号", "sessionid=sess_acct_A_secret; sid_guard=tok%7C1800000000%7C5184000%7CMon", "dy_1001"},
		{"二号", "sessionid=sess_acct_B_secret; sid_guard=tok%7C1800000000%7C5184000%7CMon", "dy_2002"},
	} {
		var o, e bytes.Buffer
		code := runCLI([]string{"ctl", "account", "add", "--label", tc.label, "--stdin", "--data-dir", dataDir, "--json"}, strings.NewReader(tc.cookie), &o, &e)
		if code != 0 {
			_ = pw.Close()
			t.Fatalf("live add %s failed: %s", tc.wantID, e.String())
		}
	}

	// Wait for BOTH accounts to become online with distinct channelIds!
	deadline = time.Now().Add(5 * time.Second)
	for {
		st, err := ctl.Status(context.Background())
		if err == nil && st.TotalAccounts == 2 && st.OnlineAccounts == 2 {
			if st.Accounts[0].ChannelID == "" || st.Accounts[1].ChannelID == "" || st.Accounts[0].ChannelID == st.Accounts[1].ChannelID {
				t.Fatalf("expected distinct channelIds for both accounts, got %+v", st.Accounts)
			}
			break
		}
		if time.Now().After(deadline) {
			_ = pw.Close()
			t.Fatalf("timed out waiting for 2 accounts online")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 3. Live stop + restart + update label
	var o, e bytes.Buffer
	if code := runCLI([]string{"ctl", "account", "stop", "--account", "dy_2002", "--data-dir", dataDir, "--json"}, nil, &o, &e); code != 0 {
		_ = pw.Close()
		t.Fatalf("live stop failed: %s", e.String())
	}
	if st, err := ctl.Status(context.Background()); err != nil || st.OnlineAccounts != 1 {
		_ = pw.Close()
		t.Fatalf("expected 1 online account after stopping dy_2002, got %+v err=%v", st, err)
	}
	o.Reset()
	e.Reset()
	if code := runCLI([]string{"ctl", "account", "start", "--account", "dy_2002", "--data-dir", dataDir, "--json"}, nil, &o, &e); code != 0 {
		_ = pw.Close()
		t.Fatalf("live start failed: %s", e.String())
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(context.Background()); err == nil && st.OnlineAccounts == 2 {
			break
		}
		if time.Now().After(deadline) {
			_ = pw.Close()
			t.Fatalf("timed out waiting for dy_2002 restart online")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 4. Close stdin -> BOTH running accounts + Control IPC MUST shut down cleanly within <2.5s!
	stopStart := time.Now()
	_ = pw.Close()
	select {
	case code := <-exitCh:
		if code != 0 {
			t.Fatalf("supervised multi-account daemon exited %d on stdin EOF; stderr=%s", code, stderr.String())
		}
		if dur := time.Since(stopStart); dur >= 2500*time.Millisecond {
			t.Fatalf("multi-account shutdown took %v (>= 2.5s budget)", dur)
		}
	case <-time.After(2500 * time.Millisecond):
		t.Fatalf("supervised multi-account daemon exceeded 2.5s shutdown budget on stdin EOF")
	}

	if held, err := auth.IsDaemonLockHeld(dataDir); err != nil || held {
		t.Fatalf("daemon.lock still held after exit: held=%v err=%v", held, err)
	}
	if _, err := os.Stat(control.SocketPath(dataDir)); !os.IsNotExist(err) {
		t.Fatalf("control.sock still exists after exit: err=%v", err)
	}
}

func TestM1_SupervisedEOF_CancelsInFlightControlAdd(t *testing.T) {
	hostSrv := startMinimalMorningHost(t)
	profileEntered := make(chan struct{})
	profileGate := make(chan struct{})
	profileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-profileEntered:
		default:
			close(profileEntered)
		}
		select {
		case <-profileGate:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status_code":0,"user":{"uid":"1001","sec_uid":"sec_1001","nickname":"Slow","unique_id":"s1"}}`))
	}))
	defer func() {
		close(profileGate)
		profileSrv.Close()
	}()

	dataDir := shortDir(t)
	t.Setenv("DOUYIN_API_BASE_URL", profileSrv.URL)
	t.Setenv("DOUYIN_IMAPI_BASE_URL", profileSrv.URL)
	t.Setenv("MORNING_SERVICE_SUPERVISED", "1")
	pr, pw := io.Pipe()

	var stdout, stderr bytes.Buffer
	exitCh := make(chan int, 1)
	go func() {
		exitCh <- runCLI([]string{"daemon", "--data-dir", dataDir, "--morning-url", hostSrv.URL, "--key", "k"}, pr, &stdout, &stderr)
	}()

	ctl := control.NewClient(dataDir)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := ctl.Status(context.Background()); err == nil && st.ServiceRunning {
			break
		}
		if time.Now().After(deadline) {
			_ = pw.Close()
			t.Fatalf("timed out waiting for daemon; stderr=%s", stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	addDone := make(chan error, 1)
	go func() {
		_, err := ctl.AddAccount(context.Background(), control.AccountAddRequest{Raw: "sessionid=slow_inflight_tok"})
		addDone <- err
	}()
	select {
	case <-profileEntered:
	case <-time.After(3 * time.Second):
		_ = pw.Close()
		t.Fatal("timed out waiting for ProfileSelf")
	}

	_ = pw.Close()
	select {
	case code := <-exitCh:
		if code != 0 {
			t.Fatalf("M1: daemon exited %d on EOF during in-flight add; stderr=%s", code, stderr.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("M1: daemon exceeded 2s budget on EOF during in-flight add")
	}
	<-addDone
}

func TestM2_LockedNoIPC_ZeroSQLiteWrites_AndCredentialsRollbackOnAccountsWriteFailure(t *testing.T) {
	t.Run("locked_no_ipc_forbids_offline_writes_and_never_touches_sqlite", func(t *testing.T) {
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		now := time.Now().UTC()
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{
			Accounts: []accounts.AccountEntry{{ID: "dy_1001", UID: "1001", Enabled: true, CreatedAt: now, UpdatedAt: now}},
		})
		dbPath, _ := layout.DBPath("dy_1001")
		_ = os.MkdirAll(filepath.Dir(dbPath), 0o700)
		_ = os.WriteFile(dbPath, nil, 0o600)

		lock, err := auth.AcquireDaemonLock(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()

		var out, errBuf bytes.Buffer
		if code := runCLI([]string{"ctl", "storage", "stats", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code == 0 || !strings.Contains(errBuf.String(), "service_unreachable") {
			t.Fatalf("M2: expected service_unreachable from storage stats when locked, code=%d stderr=%s", code, errBuf.String())
		}
		out.Reset()
		errBuf.Reset()
		if code := runCLI([]string{"ctl", "account", "stop", "--account", "dy_1001", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code == 0 || !strings.Contains(errBuf.String(), "service_unreachable") {
			t.Fatalf("M2: expected service_unreachable from account stop when locked, code=%d stderr=%s", code, errBuf.String())
		}
		out.Reset()
		errBuf.Reset()
		if code := runCLI([]string{"ctl", "doctor", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
			t.Fatalf("M2: doctor failed: %s", errBuf.String())
		}
		var doc control.DoctorResponse
		if err := json.Unmarshal(out.Bytes(), &doc); err != nil || doc.Overall != "error" || doc.ServiceRunning {
			t.Fatalf("M2: expected overall=error serviceRunning=false, got %+v", doc)
		}
		fi, err := os.Stat(dbPath)
		if err != nil || fi.Size() != 0 {
			t.Fatalf("M2: 0-byte douyin.db mutated while locked! size=%d err=%v", fi.Size(), err)
		}
	})

	t.Run("accounts_json_write_failure_rolls_back_credentials_json", func(t *testing.T) {
		srv, _, _ := startSyntheticProfileServer(t)
		t.Setenv("DOUYIN_API_BASE_URL", srv.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", srv.URL)

		dataDir := shortDir(t)
		// Place a non-empty directory at accounts.json so atomic rename to accounts.json fails deterministically!
		accsBlocker := filepath.Join(dataDir, "accounts.json")
		if err := os.MkdirAll(filepath.Join(accsBlocker, "blocker"), 0o700); err != nil {
			t.Fatal(err)
		}

		var out, errBuf bytes.Buffer
		code := runCLI([]string{"ctl", "account", "add", "--stdin", "--data-dir", dataDir, "--json"},
			strings.NewReader("sessionid=sess_acct_A_secret; sid_guard=tok%7C1800000000%7C5184000%7CMon"), &out, &errBuf)
		if code == 0 {
			t.Fatalf("expected add to fail when accounts.json rename is blocked")
		}

		// credentials.json MUST have been rolled back (removed)!
		credPath := filepath.Join(dataDir, "accounts", "dy_1001", "credentials.json")
		if _, err := os.Stat(credPath); !os.IsNotExist(err) {
			t.Fatalf("credentials.json was NOT rolled back after accounts.json write failure! err=%v", err)
		}
	})
}

func TestM4_OfflineStorageClean_SQLiteExclusiveLockAndReadOnlyMediaDir(t *testing.T) {
	dataDir := shortDir(t)
	layout := accounts.NewLayout(dataDir)
	now := time.Now().UTC()
	_ = layout.SaveAccounts(0, &accounts.AccountsFile{
		Accounts: []accounts.AccountEntry{{ID: "dy_1001", UID: "1001", Enabled: true, CreatedAt: now, UpdatedAt: now}},
	})

	ctx := context.Background()
	dbPath, _ := layout.DBPath("dy_1001")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	asset, err := st.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: "m4_img_1",
		Kind:      "image",
		OriginURL: "https://p3-pc.douyinpic.com/m4.jpg",
		Ext:       "jpg",
	})
	if err != nil {
		t.Fatal(err)
	}
	mediaDir, _ := layout.MediaDir("dy_1001")
	_ = os.MkdirAll(mediaDir, 0o700)
	cachedPath := filepath.Join(mediaDir, asset.FileID+".jpg")
	if err := os.WriteFile(cachedPath, []byte("12345"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateMediaAssetStatus(ctx, asset.FileID, store.MediaAssetUpdate{
		Status: "cached", LocalPath: cachedPath, MIMEType: "image/jpeg", SizeBytes: 5,
	}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Part 1: Exclusive SQLite transaction blocks cleanup before touching media file.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := rawDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	code := runCLI([]string{"ctl", "storage", "clean", "--target", "media", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf)
	if code == 0 {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		t.Fatalf("M4: storage clean must fail under BEGIN EXCLUSIVE lock")
	}
	if _, err := os.Stat(cachedPath); err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		t.Fatalf("M4: cached file deleted despite DB lock failure")
	}
	_, _ = conn.ExecContext(ctx, "ROLLBACK")
	_ = conn.Close()
	_ = rawDB.Close()

	// Part 2: Read-only mediaDir (0500) preserves cached DB record when unlink is denied.
	if runtime.GOOS != "windows" {
		if err := os.Chmod(mediaDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(mediaDir, 0o700) })

		out.Reset()
		errBuf.Reset()
		if code := runCLI([]string{"ctl", "storage", "clean", "--target", "media", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code == 0 {
			t.Fatalf("M4: expected storage clean to fail on 0500 mediaDir")
		}
		stRO, err := store.OpenReadOnly(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		got, err := stRO.GetMediaAsset(ctx, asset.FileID)
		_ = stRO.Close()
		if err != nil || got.Status != "cached" || got.LocalPath != cachedPath || got.SizeBytes != 5 {
			t.Fatalf("M4: undeleted file lost cached DB record: %+v err=%v", got, err)
		}
		_ = os.Chmod(mediaDir, 0o700)
	}

	// Part 3: Writable retry succeeds and resets media_assets!
	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"ctl", "storage", "clean", "--target", "media", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code != 0 {
		t.Fatalf("M4: retry failed: %s", errBuf.String())
	}
	var cleanResp control.StorageCleanResponse
	if err := json.Unmarshal(out.Bytes(), &cleanResp); err != nil || !cleanResp.OK || cleanResp.FilesRemoved != 1 || cleanResp.BytesFreed != 5 {
		t.Fatalf("M4: unexpected retry clean resp: %s", out.String())
	}
	if _, err := os.Stat(cachedPath); !os.IsNotExist(err) {
		t.Fatalf("M4: expected file deleted on retry")
	}
	stAfter, err := store.OpenReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	gotAfter, err := stAfter.GetMediaAsset(ctx, asset.FileID)
	_ = stAfter.Close()
	if err != nil || gotAfter.Status != "pending" || gotAfter.LocalPath != "" {
		t.Fatalf("M4: expected asset reset to pending, got %+v err=%v", gotAfter, err)
	}
}
