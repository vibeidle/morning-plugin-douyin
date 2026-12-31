package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func TestStorageAndStatus_MtimeCacheInPlaceResizeAndMalformedAccounts(t *testing.T) {
	t.Run("media_dir_mtime_cache_subdirs_and_status_counts", func(t *testing.T) {
		origNow := mediaDirNow
		t.Cleanup(func() {
			mediaDirNow = origNow
			resetMediaDirCache()
		})
		resetMediaDirCache()

		mediaDir := t.TempDir()
		_ = os.WriteFile(filepath.Join(mediaDir, "a.jpg"), make([]byte, 100), 0o600)
		baseNow := time.Now()
		mediaDirNow = func() time.Time { return baseNow }

		if b, n := measureMediaDir(mediaDir); b != 100 || n != 1 {
			t.Fatalf("initial = (%d,%d) want (100,1)", b, n)
		}
		// Within 2s window forces rescan.
		_ = os.WriteFile(filepath.Join(mediaDir, "b.jpg"), make([]byte, 250), 0o600)
		if b, n := measureMediaDir(mediaDir); b != 350 || n != 2 {
			t.Fatalf("within 2s = (%d,%d) want (350,2)", b, n)
		}

		// Nested subdir mtime tracking after aging >= 2s.
		subDir := filepath.Join(mediaDir, "shard01")
		_ = os.MkdirAll(subDir, 0o700)
		_ = os.WriteFile(filepath.Join(subDir, "c.jpg"), make([]byte, 400), 0o600)
		oldTS := baseNow.Add(-10 * time.Second)
		_ = os.Chtimes(subDir, oldTS, oldTS)
		_ = os.Chtimes(mediaDir, oldTS, oldTS)
		if b, n := measureMediaDir(mediaDir); b != 750 || n != 3 {
			t.Fatalf("aged = (%d,%d) want (750,3)", b, n)
		}

		f4 := filepath.Join(subDir, "d.jpg")
		_ = os.WriteFile(f4, make([]byte, 500), 0o600)
		_ = os.Chtimes(mediaDir, oldTS, oldTS)
		if b, n := measureMediaDir(mediaDir); b != 1250 || n != 4 {
			t.Fatalf("subdir add = (%d,%d) want (1250,4)", b, n)
		}
		_ = os.Remove(f4)
		if b, n := measureMediaDir(mediaDir); b != 750 || n != 3 {
			t.Fatalf("subdir remove = (%d,%d) want (750,3)", b, n)
		}

		// Offline CLI & online Supervisor Status expose mediaFiles & totalMediaFiles.
		dataDir := t.TempDir()
		layout := accounts.NewLayout(dataDir)
		accs := &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
			{ID: "dy_1001", UID: "1001", Nickname: "A", Enabled: true},
			{ID: "dy_1002", UID: "1002", Nickname: "B", Enabled: true},
		}}
		for i, acc := range accs.Accounts {
			_, _ = layout.EnsureAccountDirs(acc.ID)
			md, _ := layout.MediaDir(acc.ID)
			for j := 0; j < i+2; j++ {
				_ = os.WriteFile(filepath.Join(md, "m"+string(rune('a'+j))+".jpg"), make([]byte, 128), 0o600)
			}
		}
		_ = layout.SaveAccounts(0, accs)

		rawOut := mustRunCLI(t, []string{"ctl", "status", "--data-dir", dataDir, "--json"}, "")
		var statusResp control.StatusResponse
		if err := json.Unmarshal([]byte(rawOut), &statusResp); err != nil || statusResp.TotalMediaFiles != 5 || statusResp.Accounts[0].MediaFiles != 2 || statusResp.Accounts[1].MediaFiles != 3 {
			t.Fatalf("offline status mediaFiles mismatch: %+v err=%v", statusResp, err)
		}
		sup := NewAccountSupervisor(context.Background(), globalOpts{DataDir: dataDir, MorningURL: "http://127.0.0.1:1"})
		if onlineResp, err := sup.Status(context.Background()); err != nil || onlineResp.TotalMediaFiles != 5 {
			t.Fatalf("online status mediaFiles mismatch: %+v err=%v", onlineResp, err)
		}
	})

	t.Run("in_place_file_resize_refreshes_storage_stats_and_status_ttl", func(t *testing.T) {
		origNow := mediaDirNow
		t.Cleanup(func() {
			mediaDirNow = origNow
			resetMediaDirCache()
		})
		resetMediaDirCache()

		ctx := context.Background()
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		_, _ = layout.EnsureAccountDirs("dy_1001")
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{{ID: "dy_1001", UID: "1001", Nickname: "User", Enabled: false}}})

		mediaDir, _ := layout.MediaDir("dy_1001")
		shardDir := filepath.Join(mediaDir, "shard01")
		_ = os.MkdirAll(shardDir, 0o700)
		rootFile, shardFile := filepath.Join(mediaDir, "root.jpg"), filepath.Join(shardDir, "sub.jpg")
		_ = os.WriteFile(rootFile, make([]byte, 128), 0o600)
		_ = os.WriteFile(shardFile, make([]byte, 128), 0o600)

		curTime := time.Now()
		oldTS := curTime.Add(-10 * time.Second)
		_ = os.Chtimes(shardDir, oldTS, oldTS)
		_ = os.Chtimes(mediaDir, oldTS, oldTS)
		mediaDirNow = func() time.Time { return curTime }

		sup := NewAccountSupervisor(ctx, globalOpts{DataDir: dataDir, MorningURL: "http://127.0.0.1:1"})
		if st1, err := sup.StorageStats(ctx, "dy_1001"); err != nil || st1.MediaCacheBytes != 256 {
			t.Fatalf("initial StorageStats=%+v err=%v", st1, err)
		}
		if stat1, err := sup.Status(ctx); err != nil || stat1.TotalMediaCacheBytes != 256 {
			t.Fatalf("initial Status=%+v err=%v", stat1, err)
		}

		resize := func(p string, sz int) {
			f, err := os.OpenFile(p, os.O_WRONLY|os.O_TRUNC, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.Write(make([]byte, sz))
			_ = f.Close()
		}
		resize(rootFile, 2048)
		resize(shardFile, 2048)
		_ = os.Chtimes(shardDir, oldTS, oldTS)
		_ = os.Chtimes(mediaDir, oldTS, oldTS)

		if st2, err := sup.StorageStats(ctx, "dy_1001"); err != nil || st2.MediaCacheBytes != 4096 {
			t.Fatalf("StorageStats after resize=%+v err=%v want 4096", st2, err)
		}
		if stat2, err := sup.Status(ctx); err != nil || stat2.TotalMediaCacheBytes != 4096 {
			t.Fatalf("Status after StorageStats=%+v err=%v want 4096", stat2, err)
		}

		resize(rootFile, 4096)
		_ = os.Chtimes(mediaDir, oldTS, oldTS)
		curTime = curTime.Add(31 * time.Second)
		if stat3, err := sup.Status(ctx); err != nil || stat3.TotalMediaCacheBytes != 6144 {
			t.Fatalf("Status after 30s TTL=%+v err=%v want 6144", stat3, err)
		}
	})

	t.Run("online_status_and_doctor_structured_json_on_malformed_accounts", func(t *testing.T) {
		ctx := context.Background()
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		_ = layout.EnsureRootDir()
		sup := NewAccountSupervisor(ctx, globalOpts{DataDir: dataDir, MorningURL: "http://127.0.0.1:1"})
		srv, err := control.StartServer(ctx, dataDir, sup)
		if err != nil {
			t.Fatal(err)
		}
		defer srv.Close()
		_ = os.WriteFile(layout.AccountsFilePath(), []byte("{malformed json"), 0o600)

		var doc control.DoctorResponse
		if err := json.Unmarshal([]byte(mustRunCLI(t, []string{"ctl", "doctor", "--data-dir", dataDir, "--json"}, "")), &doc); err != nil || !doc.OK || doc.Overall != "error" {
			t.Fatalf("doctor on malformed accounts: %+v err=%v", doc, err)
		}
		var foundStorageErr bool
		for _, c := range doc.Checks {
			if c.ID == "storage" && c.Status == "error" && strings.Contains(c.Detail, "accounts.json") {
				foundStorageErr = true
			}
		}
		if !foundStorageErr {
			t.Fatalf("expected storage error check in doctor: %+v", doc.Checks)
		}

		var stat control.StatusResponse
		if err := json.Unmarshal([]byte(mustRunCLI(t, []string{"ctl", "status", "--data-dir", dataDir, "--json"}, "")), &stat); err != nil || !stat.OK || !stat.ServiceRunning || !stat.ControlSocketReachable {
			t.Fatalf("status on malformed accounts: %+v err=%v", stat, err)
		}

		var out, errBuf bytes.Buffer
		if code := runCLI([]string{"ctl", "account", "stop", "--account", "dy_1001", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code == 0 {
			t.Fatalf("write command must fail closed on malformed accounts.json")
		}
	})
}

func TestCLI_OnlineOfflineParityAndReadOnlyMediaDir(t *testing.T) {
	t.Run("online_storage_clean_preserves_0500_media_dir", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			return
		}
		ctx := context.Background()
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		_, _ = layout.EnsureAccountDirs("dy_1001")
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{{ID: "dy_1001", UID: "1001", Nickname: "StoppedUser", Enabled: false}}})
		dbPath, _ := layout.DBPath("dy_1001")
		st, _ := store.Open(dbPath)
		asset, _ := st.EnsureMediaAsset(ctx, store.MediaAsset{SourceKey: "img:ro_online", Kind: "image"})
		mediaDir, _ := layout.MediaDir("dy_1001")
		cachedPath := filepath.Join(mediaDir, asset.FileID+".jpg")
		_ = os.WriteFile(cachedPath, make([]byte, 512), 0o600)
		_ = st.UpdateMediaAssetStatus(ctx, asset.FileID, store.MediaAssetUpdate{Status: "cached", LocalPath: cachedPath, SizeBytes: 512})
		_ = st.Close()

		_ = os.Chmod(mediaDir, 0o500)
		t.Cleanup(func() { _ = os.Chmod(mediaDir, 0o700) })

		sup := NewAccountSupervisor(ctx, globalOpts{DataDir: dataDir, MorningURL: "http://127.0.0.1:1"})
		srv, err := control.StartServer(ctx, dataDir, sup)
		if err != nil {
			t.Fatal(err)
		}
		defer srv.Close()

		var out, errBuf bytes.Buffer
		if code := runCLI([]string{"ctl", "storage", "clean", "--account", "dy_1001", "--target", "media", "--data-dir", dataDir, "--json"}, nil, &out, &errBuf); code == 0 {
			t.Fatalf("expected clean to fail on 0500 mediaDir")
		}
		if fi, _ := os.Stat(mediaDir); fi.Mode().Perm() != 0o500 {
			t.Fatalf("mediaDir perm mutated to %04o", fi.Mode().Perm())
		}
		ro, _ := store.OpenReadOnly(dbPath)
		gotAsset, _ := ro.GetMediaAsset(ctx, asset.FileID)
		_ = ro.Close()
		if gotAsset.Status != "cached" {
			t.Fatalf("expected media_assets row preserved as cached, got %+v", gotAsset)
		}

		_ = os.Chmod(mediaDir, 0o700)
		var cleanResp control.StorageCleanResponse
		if err := json.Unmarshal([]byte(mustRunCLI(t, []string{"ctl", "storage", "clean", "--account", "dy_1001", "--target", "media", "--data-dir", dataDir, "--json"}, "")), &cleanResp); err != nil || cleanResp.FilesRemoved != 1 || cleanResp.BytesFreed != 512 {
			t.Fatalf("clean after restore failed: %+v err=%v", cleanResp, err)
		}
	})

	t.Run("online_offline_error_code_parity", func(t *testing.T) {
		fakeAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(r.Header.Get("Cookie"), "other_uid_sess") {
				_, _ = w.Write([]byte(`{"status_code":0,"user":{"uid":"2002","sec_uid":"sec_2002","nickname":"Other"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status_code":8,"status_msg":"not login"}`))
		}))
		defer fakeAPI.Close()
		t.Setenv("DOUYIN_API_BASE_URL", fakeAPI.URL)
		t.Setenv("DOUYIN_IMAPI_BASE_URL", fakeAPI.URL)

		setupEnv := func(online bool) (string, func()) {
			ctx := context.Background()
			dataDir := shortDir(t)
			layout := accounts.NewLayout(dataDir)
			_, _ = layout.EnsureAccountDirs("dy_1001")
			_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{{ID: "dy_1001", UID: "1001", Nickname: "BoundA", Enabled: false}}})
			mediaDir, _ := layout.MediaDir("dy_1001")
			_ = os.WriteFile(filepath.Join(mediaDir, "x.jpg"), []byte("1234"), 0o600)
			if runtime.GOOS != "windows" {
				_ = os.Chmod(mediaDir, 0o500)
			}
			var srv *control.Server
			if online {
				sup := NewAccountSupervisor(ctx, globalOpts{DataDir: dataDir, MorningURL: "http://127.0.0.1:1"})
				var err error
				if srv, err = control.StartServer(ctx, dataDir, sup); err != nil {
					t.Fatal(err)
				}
			}
			return dataDir, func() {
				if srv != nil {
					_ = srv.Close()
				}
				_ = os.Chmod(mediaDir, 0o700)
			}
		}

		onlineDir, cleanupOn := setupEnv(true)
		defer cleanupOn()
		offlineDir, cleanupOff := setupEnv(false)
		defer cleanupOff()

		decodeCode := func(dir string, args []string, stdin string) string {
			t.Helper()
			full := append(append([]string(nil), args...), "--data-dir", dir)
			var out, errBuf bytes.Buffer
			var code int
			if stdin != "" {
				code = runCLI(full, strings.NewReader(stdin), &out, &errBuf)
			} else {
				code = runCLI(full, nil, &out, &errBuf)
			}
			if code == 0 {
				t.Fatalf("expected error for %v, got stdout=%s", args, out.String())
			}
			var p struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(errBuf.Bytes(), &p); err != nil {
				t.Fatalf("parse stderr JSON %q: %v", errBuf.String(), err)
			}
			return p.Code
		}

		for _, tc := range []struct {
			name, stdin, want string
			args              []string
			posixOnly         bool
		}{
			{"add_no_verify_missing_account", "sessionid=abc", "invalid_argument", []string{"ctl", "account", "add", "--no-verify", "--stdin", "--json"}, false},
			{"add_missing_sessionid", "ttwid=only", "invalid_argument", []string{"ctl", "account", "add", "--stdin", "--json"}, false},
			{"add_auth_expired", "sessionid=expired_sess", "auth_expired", []string{"ctl", "account", "add", "--stdin", "--json"}, false},
			{"update_missing_account", "", "account_not_found", []string{"ctl", "account", "update", "--account", "dy_missing", "--label", "X", "--json"}, false},
			{"update_no_verify_on_bound", "sessionid=other_uid_sess", "invalid_argument", []string{"ctl", "account", "update", "--account", "dy_1001", "--no-verify", "--stdin", "--json"}, false},
			{"update_uid_mismatch", "sessionid=other_uid_sess", "account_uid_mismatch", []string{"ctl", "account", "update", "--account", "dy_1001", "--stdin", "--json"}, false},
			{"start_missing_account", "", "account_not_found", []string{"ctl", "account", "start", "--account", "dy_missing", "--json"}, false},
			{"stop_missing_account", "", "account_not_found", []string{"ctl", "account", "stop", "--account", "dy_missing", "--json"}, false},
			{"clear_auth_missing_account", "", "account_not_found", []string{"ctl", "account", "clear-auth", "--account", "dy_missing", "--json"}, false},
			{"remove_missing_account", "", "account_not_found", []string{"ctl", "account", "remove", "--account", "dy_missing", "--json"}, false},
			{"storage_stats_missing_account", "", "account_not_found", []string{"ctl", "storage", "stats", "--account", "dy_missing", "--json"}, false},
			{"storage_clean_missing_account", "", "account_not_found", []string{"ctl", "storage", "clean", "--account", "dy_missing", "--target", "media", "--json"}, false},
			{"storage_clean_readonly_media_dir", "", "storage_failed", []string{"ctl", "storage", "clean", "--account", "dy_1001", "--target", "media", "--json"}, true},
		} {
			if tc.posixOnly && runtime.GOOS == "windows" {
				continue
			}
			t.Run(tc.name, func(t *testing.T) {
				on, off := decodeCode(onlineDir, tc.args, tc.stdin), decodeCode(offlineDir, tc.args, tc.stdin)
				if on != tc.want || off != tc.want {
					t.Fatalf("code drift: online=%q offline=%q want=%q", on, off, tc.want)
				}
			})
		}
	})
}

func TestStatus_StructuredStatsAvailabilityFlags(t *testing.T) {
	decodeRawStatus := func(t *testing.T, dataDir string) map[string]any {
		t.Helper()
		rawOut := mustRunCLI(t, []string{"ctl", "status", "--data-dir", dataDir, "--json"}, "")
		var m map[string]any
		if err := json.Unmarshal([]byte(rawOut), &m); err != nil {
			t.Fatalf("decode status json %q: %v", rawOut, err)
		}
		return m
	}

	assertBoolField := func(t *testing.T, m map[string]any, key string, want bool) {
		t.Helper()
		val, ok := m[key]
		if !ok {
			t.Fatalf("missing JSON field %q in %v", key, m)
		}
		got, ok := val.(bool)
		if !ok || got != want {
			t.Fatalf("JSON field %q = %v (ok=%v), want %v", key, val, ok, want)
		}
	}

	t.Run("healthy_account_sets_statsAvailable_true", func(t *testing.T) {
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		_, _ = layout.EnsureAccountDirs("dy_1001")
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
			{ID: "dy_1001", UID: "1001", Nickname: "Good", Enabled: true},
		}})
		dbPath, _ := layout.DBPath("dy_1001")
		st, err := store.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_ = st.Close()

		m := decodeRawStatus(t, dataDir)
		assertBoolField(t, m, "storageStatsAvailable", true)
		accts := m["accounts"].([]any)
		assertBoolField(t, accts[0].(map[string]any), "statsAvailable", true)
	})

	t.Run("corrupt_db_sets_statsAvailable_false", func(t *testing.T) {
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		_, _ = layout.EnsureAccountDirs("dy_corrupt")
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
			{ID: "dy_corrupt", UID: "1001", Nickname: "Corrupt", Enabled: true},
		}})
		dbPath, _ := layout.DBPath("dy_corrupt")
		if err := os.WriteFile(dbPath, []byte("not a valid sqlite database payload at all!"), 0o600); err != nil {
			t.Fatal(err)
		}

		m := decodeRawStatus(t, dataDir)
		assertBoolField(t, m, "storageStatsAvailable", false)
		accts := m["accounts"].([]any)
		assertBoolField(t, accts[0].(map[string]any), "statsAvailable", false)
	})

	t.Run("future_user_version_99_sets_statsAvailable_false", func(t *testing.T) {
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		_, _ = layout.EnsureAccountDirs("dy_future")
		_ = layout.SaveAccounts(0, &accounts.AccountsFile{Accounts: []accounts.AccountEntry{
			{ID: "dy_future", UID: "2002", Nickname: "Future", Enabled: true},
		}})
		dbPath, _ := layout.DBPath("dy_future")
		st, err := store.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.DB().Exec(`PRAGMA user_version = 99;`); err != nil {
			_ = st.Close()
			t.Fatal(err)
		}
		_ = st.Close()

		m := decodeRawStatus(t, dataDir)
		assertBoolField(t, m, "storageStatsAvailable", false)
		accts := m["accounts"].([]any)
		assertBoolField(t, accts[0].(map[string]any), "statsAvailable", false)
	})

	t.Run("malformed_accounts_json_sets_storageStatsAvailable_false", func(t *testing.T) {
		dataDir := shortDir(t)
		layout := accounts.NewLayout(dataDir)
		_ = layout.EnsureRootDir()
		_ = os.WriteFile(layout.AccountsFilePath(), []byte("{malformed"), 0o600)

		m := decodeRawStatus(t, dataDir)
		assertBoolField(t, m, "storageStatsAvailable", false)
	})
}
