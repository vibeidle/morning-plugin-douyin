package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/vibeidle/morning/pkg/id"
)

func TestOpenSchemaPermissionsAndPragmas(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data", "db")
	dbPath := filepath.Join(dir, "douyin.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(%s) failed: %v", dbPath, err)
	}
	defer st.Close()

	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("expected dir perm 0700, got %04o", perm)
	}

	fileInfo, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db file: %v", err)
	}
	if perm := fileInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected db file perm 0600, got %04o", perm)
	}

	var journalMode string
	if err := st.DB().QueryRow("PRAGMA journal_mode;").Scan(&journalMode); err != nil {
		t.Fatalf("pragma journal_mode: %v", err)
	}
	if strings.ToLower(journalMode) != "wal" {
		t.Fatalf("expected WAL journal_mode, got %q", journalMode)
	}

	var fk int
	if err := st.DB().QueryRow("PRAGMA foreign_keys;").Scan(&fk); err != nil {
		t.Fatalf("pragma foreign_keys: %v", err)
	}
	if fk != 1 {
		t.Fatalf("expected foreign_keys=1, got %d", fk)
	}

	var busyTimeout int
	if err := st.DB().QueryRow("PRAGMA busy_timeout;").Scan(&busyTimeout); err != nil {
		t.Fatalf("pragma busy_timeout: %v", err)
	}
	if busyTimeout <= 0 {
		t.Fatalf("expected busy_timeout > 0, got %d", busyTimeout)
	}

	wantTables := []string{
		"account_meta",
		"directory_meta",
		"sync_cursors",
		"conversations",
		"users",
		"messages",
		"message_raw",
		"messages_fts",
		"messages_bigrams_fts",
		"store_stats",
		"inbox_signals",
		"media_assets",
	}
	for _, tbl := range wantTables {
		var name string
		err := st.DB().QueryRow("SELECT name FROM sqlite_master WHERE type='table' AND name = ?", tbl).Scan(&name)
		if err != nil {
			t.Fatalf("expected table %q to exist: %v", tbl, err)
		}
	}

	seq, err := st.GetDirectorySeq(context.Background())
	if err != nil {
		t.Fatalf("GetDirectorySeq: %v", err)
	}
	if seq != 1 {
		t.Fatalf("expected initial directory_seq=1, got %d", seq)
	}
}

func TestFileTypeIDFormat(t *testing.T) {
	seen := make(map[string]struct{}, 32)
	for range 32 {
		fid := id.NewTypeID("file")
		if !strings.HasPrefix(fid, "file_") {
			t.Fatalf("expected prefix file_, got %q", fid)
		}
		if len(fid) != len("file_")+26 {
			t.Fatalf("expected 26-char suffix, got %q (len=%d)", fid, len(fid))
		}
		if !id.ValidTypeID(fid, "file") {
			t.Fatalf("morning pkg/id.ValidTypeID rejected generated id %q", fid)
		}
		if _, dup := seen[fid]; dup {
			t.Fatalf("duplicate generated file ID %q", fid)
		}
		seen[fid] = struct{}{}
	}
}

func TestAccountBindMismatchAndResetSameAccount(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	if _, err := st.GetAccountMeta(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound before bind, got %v", err)
	}

	meta, err := st.BindAccount(ctx, "uid_A", AccountProfile{
		SecUID:   "sec_A",
		UniqueID: "handle_A",
		Nickname: "Alice",
	})
	if err != nil {
		t.Fatalf("BindAccount(uid_A): %v", err)
	}
	if meta.BoundUID != "uid_A" || meta.Nickname != "Alice" || meta.SecUID != "sec_A" {
		t.Fatalf("unexpected bound meta: %+v", meta)
	}

	// Same account re-bind updates mutable fields without error.
	meta2, err := st.BindAccount(ctx, "uid_A", AccountProfile{
		Nickname:     "Alice Updated",
		AvatarFileID: "file_avatar_1",
	})
	if err != nil {
		t.Fatalf("re-bind same account: %v", err)
	}
	if meta2.BoundUID != "uid_A" || meta2.Nickname != "Alice Updated" || meta2.SecUID != "sec_A" || meta2.AvatarFileID != "file_avatar_1" {
		t.Fatalf("unexpected re-bound meta: %+v", meta2)
	}

	// Cross-account bind must fail with ErrAccountMismatch.
	if _, err := st.BindAccount(ctx, "uid_B", AccountProfile{Nickname: "Bob"}); !errors.Is(err, ErrAccountMismatch) {
		t.Fatalf("expected ErrAccountMismatch for uid_B, got %v", err)
	}

	// bound_uid must be preserved, so uid_B is still rejected and uid_A still succeeds.
	gotMeta, err := st.GetAccountMeta(ctx)
	if err != nil || gotMeta.BoundUID != "uid_A" {
		t.Fatalf("expected bound_uid uid_A preserved, got (%+v, %v)", gotMeta, err)
	}
	if _, err := st.BindAccount(ctx, "uid_A", AccountProfile{Nickname: "Alice Rebuilt"}); err != nil {
		t.Fatalf("expected uid_A bind to succeed, got %v", err)
	}
}

// TestBindAccount_ConcurrentWritesNoBusySnapshot517 verifies that BindAccount uses BEGIN IMMEDIATE
// so concurrent write transactions on separate SQLite handles never fail with SQLITE_BUSY_SNAPSHOT (517).
func TestBindAccount_ConcurrentWritesNoBusySnapshot517(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "bind_517.db")

	st1, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st1.Close()

	st2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	if _, err := st1.BindAccount(ctx, "1001", AccountProfile{Nickname: "Init"}); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_, _, _ = st1.UpsertUsers(ctx, []User{{UID: fmt.Sprintf("u_%d", i%10), Nickname: fmt.Sprintf("N%d", i)}})
		}
	}()

	var bindErr error
	for i := 0; i < 80; i++ {
		if _, err := st2.BindAccount(ctx, "1001", AccountProfile{Nickname: fmt.Sprintf("Nick_%d", i)}); err != nil {
			bindErr = err
			break
		}
	}
	close(stop)
	wg.Wait()

	if bindErr != nil {
		t.Fatalf("concurrent BindAccount failed (expected 0 SQLITE_BUSY_SNAPSHOT errors): %v", bindErr)
	}
}
