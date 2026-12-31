package fsutil

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestWriteFileAtomic_CreatesAndOverwritesWithPerms(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested")
	target := filepath.Join(dir, "state.json")

	if err := WriteFileAtomic(target, []byte("v1"), 0o600, ".state-*.tmp", true); err != nil {
		t.Fatalf("first WriteFileAtomic: %v", err)
	}
	got, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("unexpected v1 content: %q err=%v", got, err)
	}
	if runtime.GOOS != "windows" {
		if fi, err := os.Stat(target); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 file perm, got %04o err=%v", fi.Mode().Perm(), err)
		}
		if di, err := os.Stat(dir); err != nil || di.Mode().Perm() != 0o700 {
			t.Fatalf("expected 0700 dir perm, got %04o err=%v", di.Mode().Perm(), err)
		}
	}

	if err := WriteFileAtomic(target, []byte("v2-updated"), 0o600, "", false); err != nil {
		t.Fatalf("overwrite WriteFileAtomic: %v", err)
	}
	got, err = os.ReadFile(target)
	if err != nil || !bytes.Equal(got, []byte("v2-updated")) {
		t.Fatalf("unexpected v2 content: %q err=%v", got, err)
	}
	// Ensure no leftover temp files remain.
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "state.json" {
		t.Fatalf("expected only state.json in dir, got %v err=%v", entries, err)
	}
}
