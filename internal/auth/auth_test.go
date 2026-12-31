package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	synthSessionID = "SYNTH_SESSIONID_SECRET_998877665544"
	synthTTWID     = "SYNTH_TTWID_TOKEN_11223344"
	synthSIDGuard  = "SYNTH_GUARD_TOKEN_ABCDEF0123456789%7C1760000000%7C5184000%7CMon%2C+08-Dec-2025+00%3A00%3A00+GMT"
)

func TestParseCookies_ThreeFormatsAndDomainFilter(t *testing.T) {
	t.Run("raw cookie header", func(t *testing.T) {
		raw := fmt.Sprintf("Cookie: sessionid=%s; ttwid=%s; sid_guard=%s\r\n", synthSessionID, synthTTWID, synthSIDGuard)
		got, err := ParseCookies([]byte(raw))
		if err != nil {
			t.Fatalf("ParseCookies(raw) error: %v", err)
		}
		if got["sessionid"] != synthSessionID || got["ttwid"] != synthTTWID {
			t.Fatalf("unexpected cookies keys=%d", len(got))
		}
	})

	t.Run("chrome copy as curl with -b -H quotes and ansi-c", func(t *testing.T) {
		curl := strings.Join([]string{
			`curl 'https://www.douyin.com/aweme/v1/web/user/profile/self/' \`,
			`  -H 'accept: application/json' \`,
			`  -H $'cookie: ttwid=` + synthTTWID + `; extra=val\'1' \`,
			`  -b "sessionid=` + synthSessionID + `; sid_guard=` + synthSIDGuard + `"`,
		}, "\n")
		got, err := ParseCookies([]byte(curl))
		if err != nil {
			t.Fatalf("ParseCookies(curl) error: %v", err)
		}
		if got["sessionid"] != synthSessionID {
			t.Fatalf("missing sessionid in parsed curl")
		}
		if got["ttwid"] != synthTTWID {
			t.Fatalf("missing ttwid in parsed curl")
		}
		if got["extra"] != "val'1" {
			t.Fatalf("expected ANSI-C escaped value val'1, got %q", got["extra"])
		}
	})

	t.Run("curl targeting non-douyin host rejected", func(t *testing.T) {
		curl := `curl 'https://evil.notdouyin.com/api' -b "sessionid=` + synthSessionID + `"`
		_, err := ParseCookies([]byte(curl))
		if err == nil {
			t.Fatalf("expected error for non-douyin host in curl")
		}
		if strings.Contains(err.Error(), synthSessionID) {
			t.Fatalf("secret leaked in error: %v", err)
		}
	})

	t.Run("cookie-editor JSON array filters non-douyin domains", func(t *testing.T) {
		payload := `[
			{"name":"sessionid","value":"` + synthSessionID + `","domain":".douyin.com"},
			{"name":"ttwid","value":"` + synthTTWID + `","domain":"www.douyin.com"},
			{"name":"root_cookie","value":"ok","domain":"douyin.com"},
			{"name":"evil_suffix","value":"nope","domain":"notdouyin.com"},
			{"name":"other_site","value":"nope","domain":".example.com"}
		]`
		got, err := ParseCookies([]byte(payload))
		if err != nil {
			t.Fatalf("ParseCookies(json) error: %v", err)
		}
		if got["sessionid"] != synthSessionID || got["ttwid"] != synthTTWID || got["root_cookie"] != "ok" {
			t.Fatalf("missing expected douyin cookies")
		}
		if _, exists := got["evil_suffix"]; exists {
			t.Fatalf("notdouyin.com cookie should be filtered out")
		}
		if _, exists := got["other_site"]; exists {
			t.Fatalf("example.com cookie should be filtered out")
		}
	})

	t.Run("missing sessionid rejected without leaking input", func(t *testing.T) {
		secretVal := "SUPER_SECRET_OTHER_COOKIE_12345"
		_, err := ParseCookies([]byte("ttwid=" + secretVal))
		if !errors.Is(err, ErrMissingSessionID) {
			t.Fatalf("expected ErrMissingSessionID, got %v", err)
		}
		if strings.Contains(err.Error(), secretVal) {
			t.Fatalf("cookie secret leaked in error message")
		}
	})
}

func TestParseSIDGuard_TTLAndExpiringSoon(t *testing.T) {
	info, err := ParseSIDGuard(synthSIDGuard)
	if err != nil {
		t.Fatalf("ParseSIDGuard error: %v", err)
	}
	wantIssued := time.Unix(1760000000, 0).UTC()
	wantExpires := wantIssued.Add(5184000 * time.Second)
	if !info.IssuedAt.Equal(wantIssued) {
		t.Fatalf("IssuedAt=%v want %v", info.IssuedAt, wantIssued)
	}
	if !info.ExpiresAt.Equal(wantExpires) {
		t.Fatalf("ExpiresAt=%v want %v", info.ExpiresAt, wantExpires)
	}
	// 10 days before expiry -> not expiring soon
	now10d := wantExpires.Add(-10 * 24 * time.Hour)
	if info.ExpiringSoon(now10d) {
		t.Fatalf("expected ExpiringSoon=false at 10 days remaining")
	}
	if days := info.RemainingDays(now10d); days < 9.9 || days > 10.1 {
		t.Fatalf("RemainingDays=%.2f want ~10", days)
	}
	// 5 days before expiry -> expiring soon (< 7d)
	now5d := wantExpires.Add(-5 * 24 * time.Hour)
	if !info.ExpiringSoon(now5d) {
		t.Fatalf("expected ExpiringSoon=true at 5 days remaining")
	}
	if info.Expired(now5d) {
		t.Fatalf("expected Expired=false at 5 days remaining")
	}
	// After expiry
	if !info.Expired(wantExpires.Add(time.Second)) {
		t.Fatalf("expected Expired=true after ExpiresAt")
	}
}

func TestLocksAndPermissions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "douyin-data")
	// Pre-create with overly permissive mode to verify EnsureDataDir tightens to 0700.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := EnsureDataDir(dir); err != nil {
		t.Fatalf("EnsureDataDir error: %v", err)
	}
	st, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if perm := st.Mode().Perm(); perm != 0o700 {
		t.Fatalf("data dir perm=%o want 0700", perm)
	}

	// Acquire daemon.lock
	lock1, err := AcquireDaemonLock(dir)
	if err != nil {
		t.Fatalf("AcquireDaemonLock error: %v", err)
	}
	defer lock1.Close()

	lockStat, err := os.Stat(filepath.Join(dir, "daemon.lock"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := lockStat.Mode().Perm(); perm != 0o600 {
		t.Fatalf("daemon.lock perm=%o want 0600", perm)
	}

	// Second acquire must fail with ErrDaemonLockHeld
	if _, err := AcquireDaemonLock(dir); !errors.Is(err, ErrDaemonLockHeld) {
		t.Fatalf("second AcquireDaemonLock err=%v want ErrDaemonLockHeld", err)
	}

	held, err := IsDaemonLockHeld(dir)
	if err != nil || !held {
		t.Fatalf("IsDaemonLockHeld=(%v, %v) want (true, nil)", held, err)
	}

	// Release daemon.lock
	if err := lock1.Close(); err != nil {
		t.Fatal(err)
	}
	held, err = IsDaemonLockHeld(dir)
	if err != nil || held {
		t.Fatalf("after Close, IsDaemonLockHeld=(%v, %v) want (false, nil)", held, err)
	}

	// Verify credentials.lock serializes concurrent writers
	var mu sync.Mutex
	inCritical := 0
	maxConcurrent := 0
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := WithCredentialsLock(dir, func() error {
				mu.Lock()
				inCritical++
				if inCritical > maxConcurrent {
					maxConcurrent = inCritical
				}
				mu.Unlock()
				time.Sleep(15 * time.Millisecond)
				mu.Lock()
				inCritical--
				mu.Unlock()
				return nil
			})
			if err != nil {
				t.Errorf("WithCredentialsLock error: %v", err)
			}
		}()
	}
	wg.Wait()
	if maxConcurrent != 1 {
		t.Fatalf("credentials.lock failed mutual exclusion: maxConcurrent=%d", maxConcurrent)
	}
}

func saveRawForTest(ctx context.Context, mgr *Manager, raw, boundUID string) (*Credentials, error) {
	cookies, err := ParseCookies([]byte(raw))
	if err != nil {
		return nil, err
	}
	return mgr.SavePrepared(ctx, cookies, boundUID, nil)
}

func TestManager_SaveLoadGenerationAndBoundUID(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	ctx := context.Background()

	mgr := NewManager(dir)
	defer mgr.Close()

	// Save account A -> generation 1
	rawA := fmt.Sprintf("sessionid=%s; ttwid=%s; sid_guard=%s", synthSessionID, synthTTWID, synthSIDGuard)
	creds, err := saveRawForTest(ctx, mgr, rawA, "uid_account_A")
	if err != nil {
		t.Fatalf("SavePrepared(A) error: %v", err)
	}
	if creds.Generation != 1 || creds.BoundUID != "uid_account_A" {
		t.Fatalf("unexpected creds: gen=%d uid=%q", creds.Generation, creds.BoundUID)
	}

	// File permissions must be 0600
	st, err := os.Stat(filepath.Join(dir, "credentials.json"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("credentials.json perm=%o want 0600", st.Mode().Perm())
	}

	// Redaction check: String() and GoString() MUST NOT contain secrets
	for _, rendered := range []string{creds.String(), creds.GoString(), fmt.Sprintf("%v", creds), fmt.Sprintf("%#v", creds)} {
		if strings.Contains(rendered, synthSessionID) || strings.Contains(rendered, synthTTWID) || strings.Contains(rendered, "SYNTH_GUARD_TOKEN") {
			t.Fatalf("credential secret leaked in formatted output: %s", rendered)
		}
	}

	// Cross-account save (account B) MUST fail with ErrAccountMismatch
	_, err = saveRawForTest(ctx, mgr, "sessionid=SESSION_B", "uid_account_B")
	if !errors.Is(err, ErrAccountMismatch) {
		t.Fatalf("SavePrepared(B) err=%v want ErrAccountMismatch", err)
	}
	if strings.Contains(err.Error(), "SESSION_B") {
		t.Fatalf("secret leaked in ErrAccountMismatch: %v", err)
	}

	// Same account re-import increments generation to 2
	creds2, err := saveRawForTest(ctx, mgr, rawA, "uid_account_A")
	if err != nil {
		t.Fatalf("second SavePrepared(A) error: %v", err)
	}
	if creds2.Generation != 2 {
		t.Fatalf("second SavePrepared(A) gen=%d want 2", creds2.Generation)
	}
}

func TestCookieJar_SetCookieFlushAndGenerationConflictReload(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	ctx := context.Background()

	mgr := NewManager(dir, WithDebounce(20*time.Millisecond))
	defer mgr.Close()

	raw1 := fmt.Sprintf("sessionid=%s; ttwid=OLD_TTWID", synthSessionID)
	if _, err := saveRawForTest(ctx, mgr, raw1, ""); err != nil {
		t.Fatalf("initial SavePrepared error: %v", err)
	}

	douyinURL, _ := url.Parse("https://www.douyin.com/chat")
	otherURL, _ := url.Parse("https://example.com/")

	// Jar must NOT send douyin cookies to non-douyin hosts
	if leaked := mgr.Jar().Cookies(otherURL); len(leaked) != 0 {
		t.Fatalf("cookies leaked to non-douyin host: %v", leaked)
	}
	if got := mgr.Jar().Cookies(douyinURL); len(got) < 2 {
		t.Fatalf("expected >=2 cookies for douyin.com, got %d", len(got))
	}

	// Normal Set-Cookie absorption (ttwid rotation) -> debounced write updates disk
	mgr.Jar().SetCookies(douyinURL, []*http.Cookie{{Name: "ttwid", Value: "ROTATED_TTWID_1"}})
	reloaded, err := mgr.FlushPending(ctx)
	if err != nil {
		t.Fatalf("FlushPending error: %v", err)
	}
	if reloaded {
		t.Fatalf("expected normal flush without reload")
	}
	diskData, err := os.ReadFile(filepath.Join(dir, "credentials.json"))
	if err != nil {
		t.Fatal(err)
	}
	var onDisk Credentials
	if err := json.Unmarshal(diskData, &onDisk); err != nil {
		t.Fatal(err)
	}
	if onDisk.Cookies["ttwid"] != "ROTATED_TTWID_1" {
		t.Fatalf("disk ttwid=%q want ROTATED_TTWID_1", onDisk.Cookies["ttwid"])
	}

	// Simulate stale Set-Cookie conflict:
	// 1. Jar absorbs a pending Set-Cookie based on current generation (gen=2)
	mgr.Jar().SetCookies(douyinURL, []*http.Cookie{{Name: "ttwid", Value: "STALE_TTWID_MUST_DROP"}})

	// 2. Concurrently (before flush), disk generation advances to 3 with a brand-new sessionid!
	newerSession := "NEWER_SESSIONID_GEN3"
	newerDisk := Credentials{
		Generation: onDisk.Generation + 1,
		Cookies: map[string]string{
			"sessionid": newerSession,
			"ttwid":     "FRESH_DISK_TTWID",
		},
		UpdatedAt: time.Now().UTC(),
	}
	rawNewer, _ := json.Marshal(newerDisk)
	if err := os.WriteFile(filepath.Join(dir, "credentials.json"), rawNewer, 0o600); err != nil {
		t.Fatal(err)
	}

	// 3. FlushPending MUST detect disk generation mismatch, discard STALE_TTWID_MUST_DROP, and reload disk credentials!
	reloaded, err = mgr.FlushPending(ctx)
	if err != nil {
		t.Fatalf("FlushPending(conflict) error: %v", err)
	}
	if !reloaded {
		t.Fatalf("expected reloaded=true on disk generation conflict")
	}

	// Verify disk was NOT overwritten
	afterDiskBytes, _ := os.ReadFile(filepath.Join(dir, "credentials.json"))
	var afterDisk Credentials
	_ = json.Unmarshal(afterDiskBytes, &afterDisk)
	if afterDisk.Cookies["sessionid"] != newerSession || afterDisk.Cookies["ttwid"] != "FRESH_DISK_TTWID" {
		t.Fatalf("disk credentials were clobbered by stale Set-Cookie flush!")
	}

	// Verify in-memory manager & jar reloaded the newer disk credentials
	cur := mgr.Current()
	if cur == nil || cur.Generation != newerDisk.Generation || cur.Cookies["sessionid"] != newerSession || cur.Cookies["ttwid"] != "FRESH_DISK_TTWID" {
		t.Fatalf("manager failed to reload newer disk credentials")
	}

	// Verify Clear removes file and Load returns ErrNotConfigured
	if err := mgr.Clear(ctx); err != nil {
		t.Fatalf("Clear error: %v", err)
	}
	if _, err := mgr.Load(ctx); !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("Load after Clear err=%v want ErrNotConfigured", err)
	}
}

func TestManager_LoadAfterRestartAndDebouncedAutoFlush(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	ctx := context.Background()

	mgr1 := NewManager(dir, WithDebounce(30*time.Millisecond))
	defer mgr1.Close()

	raw := fmt.Sprintf("sessionid=%s; ttwid=INIT_TTWID", synthSessionID)
	if _, err := saveRawForTest(ctx, mgr1, raw, ""); err != nil {
		t.Fatalf("SavePrepared error: %v", err)
	}
	u, _ := url.Parse("https://www.douyin.com/chat")
	mgr1.Jar().SetCookies(u, []*http.Cookie{{Name: "ttwid", Value: "AUTO_FLUSHED_TTWID"}})

	// Wait for debounced auto-flush (generous timeout, no tight wall-clock assumption)
	deadline := time.Now().Add(2 * time.Second)
	var loaded *Credentials
	for time.Now().Before(deadline) {
		mgr2 := NewManager(dir)
		c, err := mgr2.Load(ctx)
		_ = mgr2.Close()
		if err == nil && c.Cookies["ttwid"] == "AUTO_FLUSHED_TTWID" {
			loaded = c
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if loaded == nil {
		t.Fatalf("debounced auto-flush did not persist rotated ttwid")
	}
}

func TestM3_ClearNotResurrectedByConcurrentFlushReloadOrLoad(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	ctx := context.Background()

	blockLoad := make(chan struct{})
	loadEntered := make(chan struct{})
	var shouldBlock bool
	var mu sync.Mutex

	mgr := NewManager(dir, WithValidator(func(_ context.Context, _ *Credentials) (string, error) {
		mu.Lock()
		b := shouldBlock
		mu.Unlock()
		if b {
			close(loadEntered)
			<-blockLoad
		}
		return "uid_A", nil
	}))
	defer mgr.Close()

	if _, err := saveRawForTest(ctx, mgr, "sessionid=S1; ttwid=T1", "uid_A"); err != nil {
		t.Fatal(err)
	}

	// Queue a pending Set-Cookie at gen 1, then advance disk externally to gen 2 to force FlushPending conflict reload.
	douyinURL, _ := url.Parse("https://www.douyin.com/chat")
	mgr.Jar().SetCookies(douyinURL, []*http.Cookie{{Name: "ttwid", Value: "PENDING_T1"}})
	gen2Bytes, _ := json.Marshal(Credentials{
		Generation: 2,
		BoundUID:   "uid_A",
		Cookies:    map[string]string{"sessionid": "S2", "ttwid": "T2"},
		UpdatedAt:  time.Now().UTC(),
	})
	if err := os.WriteFile(filepath.Join(dir, CredentialsFileName), gen2Bytes, 0o600); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	shouldBlock = true
	mu.Unlock()

	flushDone := make(chan error, 1)
	go func() {
		_, err := mgr.FlushPending(ctx)
		flushDone <- err
	}()

	select {
	case <-loadEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("FlushPending conflict reload did not enter validator")
	}

	// Clear while conflict reload is in-flight in validator!
	if err := mgr.Clear(ctx); err != nil {
		t.Fatalf("Clear error: %v", err)
	}
	close(blockLoad)
	<-flushDone

	if cur := mgr.Current(); cur != nil {
		t.Fatalf("Clear was resurrected by stale FlushPending reload: Current=%v", cur)
	}
	if cookies := mgr.Jar().Cookies(douyinURL); len(cookies) != 0 {
		t.Fatalf("Clear was resurrected in Jar: got %d cookies", len(cookies))
	}
}

func TestM4_LoadTightensCredentialsPermissionsTo0600AndValueRedaction(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	ctx := context.Background()

	mgr := NewManager(dir)
	defer mgr.Close()
	if _, err := saveRawForTest(ctx, mgr, "sessionid="+synthSessionID+"; ttwid="+synthTTWID, ""); err != nil {
		t.Fatal(err)
	}

	credPath := filepath.Join(dir, CredentialsFileName)
	if err := os.Chmod(credPath, 0o644); err != nil {
		t.Fatal(err)
	}

	mgr2 := NewManager(dir)
	defer mgr2.Close()
	loaded, err := mgr2.Load(ctx)
	if err != nil {
		t.Fatalf("Load error: %v", err)
	}
	st, err := os.Stat(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if perm := st.Mode().Perm(); perm != 0o600 {
		t.Fatalf("Load did not tighten credentials.json to 0600: got %04o", perm)
	}
	// Value-form formatting (*loaded) must also redact secrets
	if rendered := fmt.Sprintf("%v %#v", *loaded, *loaded); strings.Contains(rendered, synthSessionID) || strings.Contains(rendered, synthTTWID) {
		t.Fatalf("value-form Credentials leaked secret: %s", rendered)
	}
}

func TestM3_R2_LoadRetriesOnConcurrentDiskAdvanceInsteadOfFalseSuccess(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	ctx := context.Background()

	// Seed gen 1 on disk via writer manager
	writer := NewManager(dir)
	defer writer.Close()
	if _, err := saveRawForTest(ctx, writer, "sessionid=GEN1_S; ttwid=GEN1_T", ""); err != nil {
		t.Fatal(err)
	}

	// Reader pauses on 1st validation (gen 1) while writer advances disk to gen 2.
	var valCount int
	enteredFirstVal := make(chan struct{})
	releaseFirstVal := make(chan struct{})
	reader := NewManager(dir, WithValidator(func(_ context.Context, creds *Credentials) (string, error) {
		valCount++
		if valCount == 1 {
			close(enteredFirstVal)
			<-releaseFirstVal
		}
		return "uid_A", nil
	}))
	defer reader.Close()

	type loadRes struct {
		creds *Credentials
		err   error
	}
	resCh := make(chan loadRes, 1)
	go func() {
		c, err := reader.Load(ctx)
		resCh <- loadRes{c, err}
	}()

	select {
	case <-enteredFirstVal:
	case <-time.After(3 * time.Second):
		t.Fatal("reader Load did not enter validator")
	}

	// Writer advances disk to gen 2 while reader is validating gen 1
	if _, err := saveRawForTest(ctx, writer, "sessionid=GEN2_S; ttwid=GEN2_T", ""); err != nil {
		t.Fatalf("writer SavePrepared error: %v", err)
	}
	close(releaseFirstVal)

	res := <-resCh
	if res.err != nil {
		t.Fatalf("reader Load error: %v", res.err)
	}
	if res.creds == nil || res.creds.Generation != 2 || res.creds.Cookies["sessionid"] != "GEN2_S" {
		t.Fatalf("expected Load to retry and return gen=2 GEN2_S, got %v", res.creds)
	}
	if cur := reader.Current(); cur == nil || cur.Generation != 2 {
		t.Fatalf("reader.Current()=%v want gen=2", cur)
	}
}

func TestCookieJar_SendsCookiesToCreatorAndWebAndIMAPI(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr := NewManager(dir)
	defer mgr.Close()

	_, err := saveRawForTest(ctx, mgr, fmt.Sprintf("sessionid=%s; ttwid=%s; sid_guard=%s", synthSessionID, synthTTWID, synthSIDGuard), "")
	if err != nil {
		t.Fatalf("SavePrepared error: %v", err)
	}

	allowed := []string{
		"https://creator.douyin.com/janus/douyin/creator/pc/work_list",
		"https://creator.douyin.com/aweme/janus/creator/data/overview/all/",
		"https://www.douyin.com/aweme/v1/web/notice/",
		"https://imapi.douyin.com/v1/message/send",
	}
	for _, rawURL := range allowed {
		u, err := url.Parse(rawURL)
		if err != nil {
			t.Fatal(err)
		}
		for _, jar := range []http.CookieJar{mgr.Jar(), mgr.Jar().(*CookieJar).SnapshotJar()} {
			cookies := jar.Cookies(u)
			got := make(map[string]string, len(cookies))
			for _, c := range cookies {
				got[c.Name] = c.Value
			}
			if got["sessionid"] != synthSessionID || got["ttwid"] != synthTTWID {
				t.Fatalf("expected douyin cookies sent to %s, got keys=%v", rawURL, got)
			}
		}
	}

	blocked := []string{
		"https://evilcreator.notdouyin.com/janus/douyin/creator/pc/work_list",
		"https://example.com/",
	}
	for _, rawURL := range blocked {
		u, err := url.Parse(rawURL)
		if err != nil {
			t.Fatal(err)
		}
		if cookies := mgr.Jar().Cookies(u); len(cookies) != 0 {
			t.Fatalf("expected 0 cookies sent to %s, got %d", rawURL, len(cookies))
		}
	}
}

func TestCodexR1_M2_CloseWaitsForInFlightFlush(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr := NewManager(dir, WithDebounce(20*time.Millisecond))
	if _, err := saveRawForTest(ctx, mgr, "sessionid=sess_A; ttwid=v1", ""); err != nil {
		t.Fatal(err)
	}

	// Hold credentials.lock so the debounced FlushPending goroutine starts and blocks on credentials.lock!
	lockHeld := make(chan struct{})
	releaseLock := make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		lockDone <- WithCredentialsLockContext(ctx, dir, func() error {
			close(lockHeld)
			<-releaseLock
			return nil
		})
	}()
	<-lockHeld

	u, _ := url.Parse("https://www.douyin.com/aweme/v1/web/im/")
	mgr.Jar().SetCookies(u, []*http.Cookie{{Name: "ttwid", Value: "v2", Domain: ".douyin.com"}})
	// Wait past 20ms debounce so the timer fires and enters FlushPending (blocked on credentials.lock).
	time.Sleep(60 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		_ = mgr.Close()
		close(closeDone)
	}()

	// Close() MUST wait until the in-flight FlushPending finishes (i.e. MUST NOT return while lock is held)!
	select {
	case <-closeDone:
		close(releaseLock)
		<-lockDone
		t.Fatal("Codex R1 M2: Manager.Close() returned while an in-flight debounced FlushPending was still running!")
	case <-time.After(80 * time.Millisecond):
	}

	close(releaseLock)
	if err := <-lockDone; err != nil {
		t.Fatalf("lock holder err: %v", err)
	}
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Manager.Close() did not finish after FlushPending released credentials.lock")
	}

	if err := RemoveCredentialsLocked(ctx, dir); err != nil {
		t.Fatalf("RemoveCredentialsLocked: %v", err)
	}
	if _, err := os.Stat(mgr.CredentialsPath()); !os.IsNotExist(err) {
		t.Fatalf("expected credentials.json deleted and not recreated, err=%v", err)
	}
}
