//go:build !windows

package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// MaxUnixSocketPathLen returns the maximum byte length for a Unix domain socket path
// on the current platform (103 on Darwin, 107 on Linux).
func MaxUnixSocketPathLen() int {
	var raw syscall.RawSockaddrUnix
	return len(raw.Path) - 1
}

// ValidateSocketPath verifies that sockPath fits within the platform sun_path limit.
func ValidateSocketPath(sockPath string) error {
	trimmed := strings.TrimSpace(sockPath)
	if trimmed == "" {
		return &APIError{
			Status:  400,
			Code:    "socket_path_too_long",
			Message: "control socket path is empty",
		}
	}
	maxLen := MaxUnixSocketPathLen()
	if len(trimmed) > maxLen {
		return &APIError{
			Status:  400,
			Code:    "socket_path_too_long",
			Message: fmt.Sprintf("control socket path length %d exceeds platform limit %d: %s", len(trimmed), maxLen, trimmed),
			Hint:    "shorten MORNING_HOME or pass a shorter --data-dir",
		}
	}
	return nil
}

// SocketPath returns <dataDir>/control.sock on Unix platforms.
func SocketPath(dataDir string) string {
	return filepath.Join(dataDir, SocketFileName)
}

func listenControl(sockPath string) (net.Listener, error) {
	if err := ValidateSocketPath(sockPath); err != nil {
		return nil, err
	}
	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("control: remove stale socket: %w", err)
	}
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("control: listen unix socket: %w", err)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(sockPath)
		return nil, fmt.Errorf("control: chmod socket 0600: %w", err)
	}
	return ln, nil
}

func cleanupControl(sockPath string) {
	_ = os.Remove(sockPath)
}

func dialControl(ctx context.Context, sockPath string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	return dialer.DialContext(ctx, "unix", sockPath)
}
