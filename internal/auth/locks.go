package auth

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

const (
	DaemonLockName      = "daemon.lock"
	AccountLockName     = "account.lock"
	CredentialsLockName = "credentials.lock"
	CredentialsFileName = "credentials.json"
)

var errLockWouldBlock = errors.New("auth: lock already held")

// EnsureDataDir ensures dir exists and tightens its mode to 0700 (best-effort on Windows).
func EnsureDataDir(dir string) error {
	if dir == "" {
		return fmt.Errorf("auth: empty data dir")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("auth: create data dir: %w", err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(dir, 0o700); err != nil {
			return fmt.Errorf("auth: chmod data dir 0700: %w", err)
		}
	}
	return nil
}

// FileLock holds an advisory exclusive file lock on a lock file.
type FileLock struct {
	f *os.File
}

// Close releases the lock and closes the underlying file descriptor.
func (l *FileLock) Close() error {
	if l == nil || l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	unlockErr := unlockFile(f)
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}

// AcquireDaemonLock acquires a non-blocking exclusive lock on <dataDir>/daemon.lock (0600).
// Returns ErrDaemonLockHeld if another instance already owns the lock.
func AcquireDaemonLock(dataDir string) (*FileLock, error) {
	return acquireNamedLock(dataDir, DaemonLockName, ErrDaemonLockHeld)
}

// AcquireAccountLock acquires a non-blocking exclusive lock on <accountDir>/account.lock (0600).
// Returns ErrAccountLockHeld if another runtime already owns the account lock.
func AcquireAccountLock(accountDir string) (*FileLock, error) {
	return acquireNamedLock(accountDir, AccountLockName, ErrAccountLockHeld)
}

func acquireNamedLock(dir, name string, heldErr error) (*FileLock, error) {
	if err := EnsureDataDir(dir); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, name)
	f, err := openLockFile(path)
	if err != nil {
		return nil, err
	}
	if err := tryLockFile(f); err != nil {
		_ = f.Close()
		if errors.Is(err, errLockWouldBlock) {
			return nil, heldErr
		}
		return nil, fmt.Errorf("auth: lock %s: %w", name, err)
	}
	return &FileLock{f: f}, nil
}

// IsDaemonLockHeld probes whether <dataDir>/daemon.lock is currently held.
// Never creates a lock file or mutates directory permissions if daemon.lock does not exist.
func IsDaemonLockHeld(dataDir string) (bool, error) {
	path := filepath.Join(dataDir, DaemonLockName)
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		if errors.Is(err, os.ErrPermission) {
			// Read-only directory/file (e.g. 0500 offline diagnostics): probe lock read-only if possible.
			rf, rerr := os.Open(path)
			if rerr != nil {
				return false, rerr
			}
			defer rf.Close()
			if lerr := tryLockFile(rf); lerr != nil {
				if errors.Is(lerr, errLockWouldBlock) {
					return true, nil
				}
				return false, nil
			}
			_ = unlockFile(rf)
			return false, nil
		}
		return false, fmt.Errorf("auth: open daemon.lock: %w", err)
	}
	defer f.Close()
	if err := tryLockFile(f); err != nil {
		if errors.Is(err, errLockWouldBlock) {
			return true, nil
		}
		return false, fmt.Errorf("auth: probe daemon.lock: %w", err)
	}
	_ = unlockFile(f)
	return false, nil
}

// WithCredentialsLock serializes operations across daemon and offline CLI using <dataDir>/credentials.lock (0600).
func WithCredentialsLock(dataDir string, fn func() error) error {
	return WithCredentialsLockContext(context.Background(), dataDir, fn)
}

// WithCredentialsLockContext acquires <dataDir>/credentials.lock (0600) while respecting ctx cancellation.
func WithCredentialsLockContext(ctx context.Context, dataDir string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := EnsureDataDir(dataDir); err != nil {
		return err
	}
	path := filepath.Join(dataDir, CredentialsLockName)
	f, err := openLockFile(path)
	if err != nil {
		return err
	}
	defer f.Close()

	if err := lockFileContext(ctx, f); err != nil {
		return err
	}
	defer func() {
		_ = unlockFile(f)
	}()
	return fn()
}

func lockFileContext(ctx context.Context, f *os.File) error {
	if err := tryLockFile(f); err == nil {
		return nil
	} else if !errors.Is(err, errLockWouldBlock) {
		return fmt.Errorf("auth: lock credentials.lock: %w", err)
	}

	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := tryLockFile(f); err == nil {
				return nil
			} else if !errors.Is(err, errLockWouldBlock) {
				return fmt.Errorf("auth: lock credentials.lock: %w", err)
			}
		}
	}
}

func openLockFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("auth: open lock file: %w", err)
	}
	if runtime.GOOS != "windows" {
		if err := f.Chmod(0o600); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("auth: chmod lock file 0600: %w", err)
		}
	}
	return f, nil
}
