package accounts

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestValidateAccountIDAndDisplayName(t *testing.T) {
	for _, valid := range []string{"dy_1001", "a", "A9_test-1", "123456"} {
		if err := ValidateAccountID(valid); err != nil {
			t.Fatalf("expected %q valid, got %v", valid, err)
		}
	}
	for _, invalid := range []string{"", "../etc", "-bad", "_bad", "has space", "a/b", string(make([]byte, 65))} {
		if err := ValidateAccountID(invalid); !errors.Is(err, ErrInvalidAccountID) {
			t.Fatalf("expected %q invalid, got %v", invalid, err)
		}
	}

	if got, err := AccountIDFromUID("10086"); err != nil || got != "dy_10086" {
		t.Fatalf("AccountIDFromUID(10086) = %q, %v", got, err)
	}

	if got := DisplayName("工作号", "张三"); got != "工作号" {
		t.Fatalf("DisplayName(label, nick) = %q", got)
	}
	if got := DisplayName("", "张三"); got != "张三" {
		t.Fatalf("DisplayName(\"\", nick) = %q", got)
	}
	if got := DisplayName("", ""); got != "抖音" {
		t.Fatalf("DisplayName(\"\", \"\") = %q", got)
	}
}

func TestAccountsFile_AtomicSaveGenerationAndReadOnly0500(t *testing.T) {
	dir := t.TempDir()
	layout := NewLayout(dir)

	// Missing accounts.json loads cleanly as empty gen=0 without creating files.
	accs, err := layout.LoadAccounts()
	if err != nil {
		t.Fatalf("LoadAccounts missing: %v", err)
	}
	if accs.Generation != 0 || len(accs.Accounts) != 0 {
		t.Fatalf("unexpected initial accounts: %+v", accs)
	}

	now := time.Now().UTC().Truncate(time.Second)
	accs.Accounts = append(accs.Accounts, AccountEntry{
		ID:        "dy_1001",
		UID:       "1001",
		SecUID:    "sec_1001",
		Nickname:  "Alice",
		Label:     "主号",
		Enabled:   true,
		CreatedAt: now,
		UpdatedAt: now,
	})
	if err := layout.SaveAccounts(0, accs); err != nil {
		t.Fatalf("SaveAccounts: %v", err)
	}
	if accs.Generation != 1 {
		t.Fatalf("expected generation=1, got %d", accs.Generation)
	}

	if runtime.GOOS != "windows" {
		st, err := os.Stat(layout.AccountsFilePath())
		if err != nil {
			t.Fatalf("stat accounts.json: %v", err)
		}
		if perm := st.Mode().Perm(); perm != 0o600 {
			t.Fatalf("accounts.json perm = %o, want 0600", perm)
		}
	}

	// Generation conflict rejected.
	if err := layout.SaveAccounts(0, accs); !errors.Is(err, ErrGenerationConflict) {
		t.Fatalf("expected ErrGenerationConflict, got %v", err)
	}

	// Reload in 0500 read-only dir succeeds.
	if runtime.GOOS != "windows" {
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	}
	reloaded, err := layout.LoadAccounts()
	if err != nil {
		t.Fatalf("LoadAccounts in 0500 dir: %v", err)
	}
	entry, idx, ok := reloaded.FindByUID("1001")
	if !ok || idx != 0 || entry.ID != "dy_1001" || entry.DisplayName() != "主号" {
		t.Fatalf("unexpected reloaded entry: ok=%v idx=%d entry=%+v", ok, idx, entry)
	}
	byID, idxID, okID := reloaded.FindByID("dy_1001")
	if !okID || idxID != 0 || byID.UID != "1001" {
		t.Fatalf("FindByID(dy_1001) = ok=%v idx=%d entry=%+v", okID, idxID, byID)
	}
	if _, _, okMissing := reloaded.FindByID("missing"); okMissing {
		t.Fatalf("expected FindByID(missing) false")
	}
	_ = filepath.Join(dir, "accounts.json")
}

func TestLayoutPathsDirsAndAccountLock(t *testing.T) {
	dir := t.TempDir()
	layout := NewLayout(dir)

	if err := layout.EnsureRootDir(); err != nil {
		t.Fatalf("EnsureRootDir: %v", err)
	}
	if got := layout.AccountsDir(); got != filepath.Join(dir, "accounts") {
		t.Fatalf("AccountsDir = %q", got)
	}
	if _, err := layout.EnsureAccountDirs("dy_1001"); err != nil {
		t.Fatalf("EnsureAccountDirs: %v", err)
	}
	for _, fn := range []func(string) (string, error){
		layout.AccountDir,
		layout.CredentialsPath,
		layout.DBPath,
		layout.MediaDir,
		layout.StateDir,
	} {
		p, err := fn("dy_1001")
		if err != nil || p == "" {
			t.Fatalf("layout path valid ID failed: %q, %v", p, err)
		}
		if _, err := fn("../bad"); !errors.Is(err, ErrInvalidAccountID) {
			t.Fatalf("layout path invalid ID expected ErrInvalidAccountID, got %v", err)
		}
	}

	lk, err := layout.AcquireAccountLock("dy_1001")
	if err != nil {
		t.Fatalf("AcquireAccountLock: %v", err)
	}
	if _, err := layout.AcquireAccountLock("dy_1001"); err == nil {
		t.Fatalf("expected second AcquireAccountLock on same account to fail while held")
	}
	_ = lk.Close()
	lk2, err := layout.AcquireAccountLock("dy_1001")
	if err != nil {
		t.Fatalf("AcquireAccountLock after release: %v", err)
	}
	_ = lk2.Close()
}
