package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
)

func runDaemonCmd(args []string, leadingDataDir string, stdin io.Reader, _ io.Writer, stderr io.Writer) int {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		dataDirFlag     string
		morningURLFlag  string
		keyFlag         string
		channelTypeFlag string
		accountFlag     string
		accountIDAlias  string
	)
	fs.StringVar(&dataDirFlag, "data-dir", leadingDataDir, "data directory")
	fs.StringVar(&morningURLFlag, "morning-url", "", "morning Channel endpoint URL or unix:// socket")
	fs.StringVar(&keyFlag, "key", "", "morning API key")
	fs.StringVar(&channelTypeFlag, "channel-type", "", "channel type (default douyin)")
	fs.StringVar(&accountFlag, "account", "", "optional single target account ID")
	fs.StringVar(&accountIDAlias, "account-id", "", "alias for --account")
	if err := fs.Parse(args); err != nil {
		writeCLIError(stderr, "invalid_argument", "invalid flags for daemon", "")
		return 1
	}

	targetAccount := firstNonEmpty(accountFlag, accountIDAlias)
	singleKeyMode := strings.TrimSpace(keyFlag) != "" || strings.TrimSpace(os.Getenv("MORNING_CHANNEL_KEY")) != ""

	opts := globalOpts{
		DataDir:              resolveDataDir(dataDirFlag),
		MorningURL:           resolveMorningURL(morningURLFlag),
		Key:                  resolveMorningKey(keyFlag),
		ChannelType:          resolveChannelType(channelTypeFlag),
		TargetAccount:        targetAccount,
		SingleAccountKeyMode: singleKeyMode,
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ctx, cancel := context.WithCancel(sigCtx)
	defer cancel()

	// Guide §4 / Authoring §5.4: When supervised by morning, exit promptly on stdin EOF so SQLite,
	// daemon.lock, account.lock, and control IPC are released within the 2.5s shutdown budget.
	if os.Getenv("MORNING_SERVICE_SUPERVISED") == "1" && stdin != nil {
		watchStdinEOF(stdin, cancel)
	}

	if err := runDaemon(ctx, opts); err != nil && !errors.Is(err, context.Canceled) {
		code := "daemon_failed"
		if errors.Is(err, accounts.ErrAccountNotFound) {
			code = "account_not_found"
		} else if errors.Is(err, accounts.ErrInvalidAccountID) {
			code = "invalid_argument"
		}
		writeCLIError(stderr, code, err.Error(), "")
		return 1
	}
	return 0
}

func watchStdinEOF(r io.Reader, cancel context.CancelFunc) {
	go func() {
		_, _ = io.Copy(io.Discard, r)
		cancel()
	}()
}

func runDaemon(ctx context.Context, opts globalOpts) error {
	if opts.ChannelType == "" {
		opts.ChannelType = "douyin"
	}

	layout := accounts.NewLayout(opts.DataDir)
	if err := layout.EnsureRootDir(); err != nil {
		return err
	}

	// 1. Single-instance exclusive lock on <dataDir>/daemon.lock (0600).
	daemonLock, err := auth.AcquireDaemonLock(opts.DataDir)
	if err != nil {
		return err
	}
	defer daemonLock.Close()

	// 2. Construct multi-account supervisor.
	sup := NewAccountSupervisor(ctx, opts)
	defer sup.StopAll()

	// 3. Start local Control IPC BEFORE/ALONGSIDE account runtimes so 0-account mode and live ops work immediately.
	ctlSrv, err := control.StartServer(ctx, opts.DataDir, sup)
	if err != nil {
		return fmt.Errorf("start control server: %w", err)
	}
	defer ctlSrv.Close()

	// 4. Start initial enabled accounts (or targeted --account).
	if err := sup.StartInitial(); err != nil {
		return err
	}

	// 5. Stay alive serving IPC and supervising runtimes until ctx is canceled.
	<-ctx.Done()
	return ctx.Err()
}
