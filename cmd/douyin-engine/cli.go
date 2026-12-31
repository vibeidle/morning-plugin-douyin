package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/proxy"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	"github.com/vibeidle/morning-plugin-douyin/internal/updater"
	"github.com/vibeidle/morning-plugin-douyin/internal/version"
)

type globalOpts struct {
	DataDir              string
	MorningURL           string
	Key                  string
	ChannelType          string
	TargetAccount        string
	SingleAccountKeyMode bool
}

func resolveMorningHome() string {
	if mh := strings.TrimSpace(os.Getenv("MORNING_HOME")); mh != "" {
		return mh
	}
	home := firstNonEmpty(os.Getenv("HOME"), os.Getenv("USERPROFILE"))
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil && h != "" {
			home = h
		}
	}
	if home == "" {
		return ".morning"
	}
	return filepath.Join(home, ".morning")
}

// resolveDataDir follows Guide §4 precedence:
//  1. --data-dir
//  2. DOUYIN_DATA_DIR
//  3. MORNING_PLUGIN_DATA_DIR
//  4. $MORNING_HOME/data/plugins/douyin
func resolveDataDir(flagVal string) string {
	raw := firstNonEmpty(
		flagVal,
		os.Getenv("DOUYIN_DATA_DIR"),
		os.Getenv("MORNING_PLUGIN_DATA_DIR"),
	)
	if raw == "" {
		raw = filepath.Join(resolveMorningHome(), "data", "plugins", "douyin")
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return raw
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil && resolved != "" {
		return resolved
	}
	return abs
}

func resolveMorningURL(flagVal string) string {
	if v := firstNonEmpty(flagVal, os.Getenv("MORNING_CHANNEL_ADDRESS"), os.Getenv("DOUYIN_MORNING_URL")); v != "" {
		return v
	}
	return "unix://" + filepath.Join(resolveMorningHome(), "run", "channel.sock")
}

func resolveMorningKey(flagVal string) string {
	// M11: explicit --key > dedicated DOUYIN_MORNING_KEY > compatibility fallbacks.
	return firstNonEmpty(
		flagVal,
		os.Getenv("DOUYIN_MORNING_KEY"),
		os.Getenv("MORNING_CHANNEL_KEY"),
		os.Getenv("MORNING_API_KEY"),
	)
}

func resolveChannelType(flagVal string) string {
	return firstNonEmpty(flagVal, os.Getenv("MORNING_CHANNEL_TYPE"), "douyin")
}

func resolveAPIBaseURLs() (apiBase, imapiBase string) {
	api := strings.TrimSpace(os.Getenv("DOUYIN_API_BASE_URL"))
	imapi := strings.TrimSpace(os.Getenv("DOUYIN_IMAPI_BASE_URL"))
	if api == "" {
		api = douyin.DefaultBaseURL
	}
	if imapi == "" {
		imapi = douyin.DefaultIMAPIBaseURL
	}
	return api, imapi
}

func resolveCreatorBaseURL() (creatorBase string, isCustom bool) {
	v := strings.TrimSpace(os.Getenv("DOUYIN_CREATOR_BASE_URL"))
	if v != "" {
		return v, true
	}
	return douyin.DefaultCreatorBaseURL, false
}

func resolveWebHJBaseURL() string {
	if v := strings.TrimSpace(os.Getenv("DOUYIN_WEB_HJ_BASE_URL")); v != "" {
		return v
	}
	return douyin.DefaultWebHJBaseURL
}

func resolveVODBaseURL() string {
	if v := strings.TrimSpace(os.Getenv("DOUYIN_VOD_BASE_URL")); v != "" {
		return v
	}
	return douyin.DefaultVODBaseURL
}

func resolveFrontierWSURL() string {
	return strings.TrimSpace(os.Getenv("DOUYIN_FRONTIER_WS_URL"))
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

type cliEnv struct {
	dataDir string
	stdin   io.Reader
	stdout  io.Writer
	stderr  io.Writer
}

type cliHandler func(args []string, env cliEnv) int

func dispatchSubcommand(group string, table map[string]cliHandler, args []string, env cliEnv) int {
	if len(args) == 0 {
		writeCLIError(env.stderr, "invalid_argument", fmt.Sprintf("%s requires a subcommand", group), "")
		return 1
	}
	fn, ok := table[args[0]]
	if !ok {
		writeCLIError(env.stderr, "invalid_argument", fmt.Sprintf("unknown %s subcommand %q", group, args[0]), "")
		return 1
	}
	return fn(args[1:], env)
}

func runCLI(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 1
	}

	var leadingDataDir string
	for len(args) > 0 && strings.HasPrefix(args[0], "-") {
		if args[0] == "--data-dir" && len(args) >= 2 {
			leadingDataDir = args[1]
			args = args[2:]
			continue
		}
		if v, ok := strings.CutPrefix(args[0], "--data-dir="); ok {
			leadingDataDir = v
			args = args[1:]
			continue
		}
		if args[0] == "-h" || args[0] == "--help" {
			printUsage(stdout)
			return 0
		}
		if args[0] == "--version" || args[0] == "-v" {
			_, _ = fmt.Fprintf(stdout, "douyin-engine %s\n", version.Version)
			return 0
		}
		break
	}
	if len(args) == 0 {
		printUsage(stderr)
		return 1
	}

	env := cliEnv{dataDir: leadingDataDir, stdin: stdin, stdout: stdout, stderr: stderr}
	switch args[0] {
	case "version":
		return runVersionCmd(args[1:], env)
	case "daemon":
		return runDaemonCmd(args[1:], leadingDataDir, stdin, stdout, stderr)
	case "ctl":
		return runCtlCmd(args[1:], env)
	case "help", "-h", "--help":
		printUsage(stdout)
		return 0
	default:
		writeCLIError(stderr, "invalid_argument", fmt.Sprintf("unknown subcommand %q", args[0]), "")
		return 1
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage: douyin-engine <daemon|ctl|version> [flags]")
	_, _ = fmt.Fprintln(w, "  daemon                     Run the multi-account Douyin engine daemon")
	_, _ = fmt.Fprintln(w, "  ctl status                 Show daemon and multi-account status")
	_, _ = fmt.Fprintln(w, "  ctl doctor                 Inspect service, accounts, auth, proxy, and storage health")
	_, _ = fmt.Fprintln(w, "  ctl account <add|update|start|stop|restart|sync|clear-auth|remove>")
	_, _ = fmt.Fprintln(w, "  ctl storage <stats|clean>  Inspect or clean local media cache")
	_, _ = fmt.Fprintln(w, "  ctl update <check|apply>   Check for or apply douyin-engine updates")
	_, _ = fmt.Fprintln(w, "  version [--json]           Print engine version")
}

func runVersionCmd(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var jsonFlag bool
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for version", "")
		return 1
	}
	info := version.Current()
	if jsonFlag {
		writeJSONOut(env.stdout, info)
		return 0
	}
	_, _ = fmt.Fprintf(env.stdout, "douyin-engine %s\n", info.Version)
	return 0
}

func runCtlCmd(args []string, env cliEnv) int {
	for len(args) > 0 && strings.HasPrefix(args[0], "-") {
		if args[0] == "--data-dir" && len(args) >= 2 {
			env.dataDir = args[1]
			args = args[2:]
			continue
		}
		if v, ok := strings.CutPrefix(args[0], "--data-dir="); ok {
			env.dataDir = v
			args = args[1:]
			continue
		}
		break
	}
	return dispatchSubcommand("ctl", map[string]cliHandler{
		"status": runStatusCmd,
		"doctor": runDoctorCmd,
		"account": func(rest []string, e cliEnv) int {
			return dispatchSubcommand("ctl account", map[string]cliHandler{
				"add":        runAccountAdd,
				"update":     runAccountUpdate,
				"start":      func(a []string, e cliEnv) int { return runAccountAction(a, e, "start") },
				"stop":       func(a []string, e cliEnv) int { return runAccountAction(a, e, "stop") },
				"restart":    func(a []string, e cliEnv) int { return runAccountAction(a, e, "restart") },
				"clear-auth": func(a []string, e cliEnv) int { return runAccountAction(a, e, "clear-auth") },
				"sync":       runAccountSync,
				"remove":     runAccountRemove,
			}, rest, e)
		},
		"storage": func(rest []string, e cliEnv) int {
			return dispatchSubcommand("ctl storage", map[string]cliHandler{
				"stats": runStorageStats,
				"clean": runStorageClean,
			}, rest, e)
		},
		"update": func(rest []string, e cliEnv) int {
			return dispatchSubcommand("ctl update", map[string]cliHandler{
				"check": runUpdateCheck,
				"apply": runUpdateApply,
			}, rest, e)
		},
	}, args, env)
}

// invokeControl executes fn against the running daemon over Control IPC first,
// falling back to an in-process offline-mode AccountSupervisor when IPC is unreachable.
func invokeControl[Res any](ctx context.Context, dataDir string, fn func(control.Handler) (*Res, error)) (*Res, error) {
	res, err := fn(control.NewClient(dataDir))
	if err == nil {
		return res, nil
	}
	if !errors.Is(err, control.ErrSocketUnavailable) {
		return nil, err
	}
	return fn(NewOfflineSupervisor(ctx, dataDir))
}

func runControlOp[Res any](
	env cliEnv,
	dataDirFlag string,
	timeout time.Duration,
	jsonFlag bool,
	call func(context.Context, control.Handler) (*Res, error),
	formatText func(io.Writer, *Res),
) int {
	dataDir := resolveDataDir(dataDirFlag)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	res, err := invokeControl(ctx, dataDir, func(h control.Handler) (*Res, error) {
		return call(ctx, h)
	})
	if err != nil {
		apiErr := control.ToAPIError(err)
		writeCLIError(env.stderr, apiErr.Code, apiErr.Message, apiErr.Hint)
		return 1
	}
	if jsonFlag {
		writeJSONOut(env.stdout, res)
	} else if formatText != nil {
		formatText(env.stdout, res)
	}
	return 0
}

// --- ctl status & ctl doctor ---

func runStatusCmd(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl status", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dataDirFlag string
	var jsonFlag bool
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl status", "")
		return 1
	}
	dataDir := resolveDataDir(dataDirFlag)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res, err := invokeControl(ctx, dataDir, func(h control.Handler) (*control.StatusResponse, error) { return h.Status(ctx) })
	if err != nil || res == nil {
		res = assembleStatusResponse(dataDir, true, true, []control.AccountSummary{})
		res.StorageStatsAvailable = false
	}
	if jsonFlag {
		writeJSONOut(env.stdout, res)
	} else {
		_, _ = fmt.Fprintf(env.stdout, "version=%s serviceRunning=%t accounts=%d online=%d conversations=%d messages=%d mediaCacheBytes=%d\n",
			res.Version, res.ServiceRunning, res.TotalAccounts, res.OnlineAccounts, res.TotalConversations, res.TotalMessages, res.TotalMediaCacheBytes)
	}
	return 0
}

func runDoctorCmd(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl doctor", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dataDirFlag string
	var jsonFlag bool
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl doctor", "")
		return 1
	}
	dataDir := resolveDataDir(dataDirFlag)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res, err := invokeControl(ctx, dataDir, func(h control.Handler) (*control.DoctorResponse, error) { return h.Doctor(ctx) })
	if err != nil || res == nil {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		res = assembleDoctorResponse(dataDir, true, true, false, nil, errMsg)
	}
	if jsonFlag {
		writeJSONOut(env.stdout, res)
	} else {
		_, _ = fmt.Fprintf(env.stdout, "overall=%s version=%s serviceRunning=%t accounts=%d proxy=%s\n",
			res.Overall, res.Version, res.ServiceRunning, len(res.Accounts), res.ProxySummary)
	}
	return 0
}

// --- ctl account <add|update|start|stop|restart|sync|clear-auth|remove> ---

func runAccountAdd(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl account add", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		dataDirFlag  string
		labelFlag    string
		noVerifyFlag bool
		accountFlag  string
		stdinFlag    bool
		fileFlag     string
		jsonFlag     bool
	)
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.StringVar(&labelFlag, "label", "", "optional account label")
	fs.BoolVar(&noVerifyFlag, "no-verify", false, "skip upstream ProfileSelf verification")
	fs.StringVar(&accountFlag, "account", "", "account ID (required with --no-verify)")
	fs.BoolVar(&stdinFlag, "stdin", false, "read cookie input from stdin")
	fs.StringVar(&fileFlag, "file", "", "optional cookie input file")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl account add", "")
		return 1
	}
	if fs.NArg() > 0 {
		writeCLIError(env.stderr, "invalid_argument", "ctl account add does not accept positional cookie arguments; pass via --stdin", "")
		return 1
	}

	hasLabel := flagVisited(fs, "label")
	var (
		raw []byte
		err error
	)
	if fileFlag != "" {
		raw, err = os.ReadFile(fileFlag)
	} else if env.stdin != nil {
		raw, err = io.ReadAll(io.LimitReader(env.stdin, 1<<20))
	}
	if err != nil {
		writeCLIError(env.stderr, "invalid_argument", "failed to read credential input", "")
		return 1
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		writeCLIError(env.stderr, "invalid_argument", "credential input is empty", "")
		return 1
	}

	req := control.AccountAddRequest{
		Raw:       string(raw),
		Label:     labelFlag,
		HasLabel:  hasLabel,
		NoVerify:  noVerifyFlag,
		AccountID: accountFlag,
	}
	return runControlOp(env, dataDirFlag, 30*time.Second, jsonFlag,
		func(ctx context.Context, h control.Handler) (*control.AccountAddResponse, error) {
			return h.AddAccount(ctx, req)
		},
		func(w io.Writer, r *control.AccountAddResponse) {
			_, _ = fmt.Fprintf(w, "account=%s created=%t displayName=%s\n", r.Account.ID, r.Created, r.Account.DisplayName)
		})
}

func runAccountUpdate(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl account update", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		dataDirFlag  string
		accountFlag  string
		labelFlag    string
		noVerifyFlag bool
		stdinFlag    bool
		jsonFlag     bool
	)
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.StringVar(&accountFlag, "account", "", "account ID")
	fs.StringVar(&labelFlag, "label", "", "updated label")
	fs.BoolVar(&noVerifyFlag, "no-verify", false, "skip upstream verification")
	fs.BoolVar(&stdinFlag, "stdin", false, "read updated cookie from stdin")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl account update", "")
		return 1
	}
	if fs.NArg() > 0 {
		writeCLIError(env.stderr, "invalid_argument", "ctl account update does not accept positional arguments", "")
		return 1
	}
	accountID := strings.TrimSpace(accountFlag)
	if err := accounts.ValidateAccountID(accountID); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "valid --account is required", "")
		return 1
	}

	hasLabel := flagVisited(fs, "label")
	if !hasLabel && !stdinFlag {
		writeCLIError(env.stderr, "invalid_argument", "specify --label and/or --stdin", "")
		return 1
	}

	var raw []byte
	if stdinFlag {
		if env.stdin == nil {
			writeCLIError(env.stderr, "invalid_argument", "credential input is empty", "")
			return 1
		}
		var err error
		raw, err = io.ReadAll(io.LimitReader(env.stdin, 1<<20))
		if err != nil || len(strings.TrimSpace(string(raw))) == 0 {
			writeCLIError(env.stderr, "invalid_argument", "credential input is empty", "")
			return 1
		}
	}

	req := control.AccountUpdateRequest{
		AccountID: accountID,
		Label:     labelFlag,
		HasLabel:  hasLabel,
		Raw:       string(raw),
		HasRaw:    stdinFlag,
		NoVerify:  noVerifyFlag,
	}
	return runControlOp(env, dataDirFlag, 30*time.Second, jsonFlag,
		func(ctx context.Context, h control.Handler) (*control.AccountUpdateResponse, error) {
			return h.UpdateAccount(ctx, req)
		},
		func(w io.Writer, r *control.AccountUpdateResponse) {
			_, _ = fmt.Fprintf(w, "account=%s displayName=%s\n", r.Account.ID, r.Account.DisplayName)
		})
}

func runAccountAction(args []string, env cliEnv, action string) int {
	fs := flag.NewFlagSet("ctl account "+action, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dataDirFlag, accountFlag string
	var jsonFlag bool
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.StringVar(&accountFlag, "account", "", "account ID")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl account "+action, "")
		return 1
	}
	accountID := strings.TrimSpace(accountFlag)
	if err := accounts.ValidateAccountID(accountID); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "valid --account is required", "")
		return 1
	}
	timeout := 20 * time.Second
	if action == "clear-auth" {
		timeout = 15 * time.Second
	}
	return runControlOp(env, dataDirFlag, timeout, jsonFlag,
		func(ctx context.Context, h control.Handler) (*control.AccountActionResponse, error) {
			switch action {
			case "start":
				return h.StartAccount(ctx, accountID)
			case "stop":
				return h.StopAccount(ctx, accountID)
			case "restart":
				return h.RestartAccount(ctx, accountID)
			default:
				return h.ClearAccountAuth(ctx, accountID)
			}
		},
		func(w io.Writer, r *control.AccountActionResponse) {
			if action == "clear-auth" {
				_, _ = fmt.Fprintf(w, "cleared auth for %s\n", accountID)
				return
			}
			_, _ = fmt.Fprintf(w, "account=%s enabled=%t running=%t\n", r.Account.ID, r.Account.Enabled, r.Account.Running)
		})
}

func runAccountSync(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl account sync", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		dataDirFlag     string
		accountFlag     string
		sessionFlag     string
		maxPagesFlag    int
		refreshMetaFlag bool
		jsonFlag        bool
	)
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.StringVar(&accountFlag, "account", "", "optional account ID (default: all running accounts)")
	fs.StringVar(&sessionFlag, "session", "", "optional conversation ID to sync/backfill")
	fs.IntVar(&maxPagesFlag, "max-pages", 5, "max pages to backfill when --session is set")
	fs.BoolVar(&refreshMetaFlag, "refresh-meta", false, "refresh conversation metadata when --session is set")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl account sync", "")
		return 1
	}
	req := control.AccountSyncRequest{
		AccountID:   strings.TrimSpace(accountFlag),
		SessionID:   strings.TrimSpace(sessionFlag),
		MaxPages:    maxPagesFlag,
		RefreshMeta: refreshMetaFlag,
	}
	return runControlOp(env, dataDirFlag, 60*time.Second, jsonFlag,
		func(ctx context.Context, h control.Handler) (*control.AccountSyncResponse, error) {
			return h.SyncAccounts(ctx, req)
		},
		func(w io.Writer, r *control.AccountSyncResponse) {
			_, _ = fmt.Fprintf(w, "synced %d account(s)\n", len(r.Results))
		})
}

func runAccountRemove(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl account remove", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dataDirFlag, accountFlag string
	var purgeFlag, jsonFlag bool
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.StringVar(&accountFlag, "account", "", "account ID")
	fs.BoolVar(&purgeFlag, "purge", false, "also delete local account data directory")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl account remove", "")
		return 1
	}
	accountID := strings.TrimSpace(accountFlag)
	if err := accounts.ValidateAccountID(accountID); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "valid --account is required", "")
		return 1
	}
	req := control.AccountRemoveRequest{AccountID: accountID, Purge: purgeFlag}
	return runControlOp(env, dataDirFlag, 20*time.Second, jsonFlag,
		func(ctx context.Context, h control.Handler) (*control.AccountRemoveResponse, error) {
			return h.RemoveAccount(ctx, req)
		},
		func(w io.Writer, r *control.AccountRemoveResponse) {
			_, _ = fmt.Fprintf(w, "removed account=%s purged=%t\n", r.AccountID, r.Purged)
		})
}

// --- ctl storage <stats|clean> ---

func runStorageStats(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl storage stats", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dataDirFlag, accountFlag string
	var jsonFlag bool
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.StringVar(&accountFlag, "account", "", "optional account ID")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl storage stats", "")
		return 1
	}
	accountID := strings.TrimSpace(accountFlag)
	return runControlOp(env, dataDirFlag, 15*time.Second, jsonFlag,
		func(ctx context.Context, h control.Handler) (*control.StorageStatsResponse, error) {
			return h.StorageStats(ctx, accountID)
		},
		func(w io.Writer, r *control.StorageStatsResponse) {
			_, _ = fmt.Fprintf(w, "dbBytes=%d mediaCacheBytes=%d mediaFiles=%d totalBytes=%d\n",
				r.DBBytes, r.MediaCacheBytes, r.MediaFileCount, r.TotalBytes)
		})
}

func runStorageClean(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl storage clean", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dataDirFlag, accountFlag, targetFlag string
	var jsonFlag bool
	fs.StringVar(&dataDirFlag, "data-dir", env.dataDir, "data directory")
	fs.StringVar(&accountFlag, "account", "", "optional account ID")
	fs.StringVar(&targetFlag, "target", "", "cleanup target (media)")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl storage clean", "")
		return 1
	}
	if strings.TrimSpace(targetFlag) != "media" {
		writeCLIError(env.stderr, "invalid_argument", "ctl storage clean requires --target media", "")
		return 1
	}
	req := control.StorageCleanRequest{AccountID: strings.TrimSpace(accountFlag), Target: targetFlag}
	return runControlOp(env, dataDirFlag, 30*time.Second, jsonFlag,
		func(ctx context.Context, h control.Handler) (*control.StorageCleanResponse, error) {
			return h.StorageClean(ctx, req)
		},
		func(w io.Writer, r *control.StorageCleanResponse) {
			_, _ = fmt.Fprintf(w, "cleaned target=%s filesRemoved=%d bytesFreed=%d\n",
				r.Target, r.FilesRemoved, r.BytesFreed)
		})
}

// --- ctl update <check|apply> ---

func runUpdateCheck(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl update check", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var manifestURL, channelName, targetVer string
	var jsonFlag bool
	fs.StringVar(&manifestURL, "manifest-url", "", "engine manifest URL")
	fs.StringVar(&channelName, "channel", updater.DefaultChannel, "release channel")
	fs.StringVar(&targetVer, "version", "", "optional explicit SemVer version")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl update check", "")
		return 1
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	res, err := updater.Check(ctx, updater.CheckOptions{
		CurrentVersion: version.Version,
		Channel:        channelName,
		TargetVersion:  targetVer,
		ManifestURL:    updater.ResolveManifestURL(manifestURL, os.Getenv),
	})
	if err != nil {
		writeUpdaterErr(env.stderr, err)
		return 1
	}
	if jsonFlag {
		writeJSONOut(env.stdout, res)
	} else {
		_, _ = fmt.Fprintf(env.stdout, "current=%s latest=%s updateAvailable=%t\n", res.CurrentVersion, res.LatestVersion, res.UpdateAvailable)
	}
	return 0
}

func runUpdateApply(args []string, env cliEnv) int {
	fs := flag.NewFlagSet("ctl update apply", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var manifestURL, channelName, targetVer, targetPath string
	var forceFlag, jsonFlag bool
	fs.StringVar(&manifestURL, "manifest-url", "", "engine manifest URL")
	fs.StringVar(&channelName, "channel", updater.DefaultChannel, "release channel")
	fs.StringVar(&targetVer, "version", "", "optional explicit SemVer version")
	fs.StringVar(&targetPath, "target", "", "optional target binary path")
	fs.BoolVar(&forceFlag, "force", false, "force reinstall even when current version matches")
	fs.BoolVar(&jsonFlag, "json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		writeCLIError(env.stderr, "invalid_argument", "invalid flags for ctl update apply", "")
		return 1
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	res, err := updater.Apply(ctx, updater.ApplyOptions{
		CheckOptions: updater.CheckOptions{
			CurrentVersion: version.Version,
			Channel:        channelName,
			TargetVersion:  targetVer,
			ManifestURL:    updater.ResolveManifestURL(manifestURL, os.Getenv),
		},
		TargetPath: targetPath,
		Force:      forceFlag,
	})
	if err != nil {
		writeUpdaterErr(env.stderr, err)
		return 1
	}
	if jsonFlag {
		writeJSONOut(env.stdout, res)
	} else {
		_, _ = fmt.Fprintf(env.stdout, "updated=%t previous=%s version=%s binaryPath=%s\n",
			res.Updated, res.PreviousVersion, res.Version, res.BinaryPath)
	}
	return 0
}

func writeUpdaterErr(stderr io.Writer, err error) {
	var uerr *updater.Error
	if errors.As(err, &uerr) {
		writeCLIError(stderr, uerr.Code, uerr.Message, "")
		return
	}
	writeCLIError(stderr, "update_failed", err.Error(), "")
}

func flagVisited(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

// --- Shared helpers ---

const (
	mediaDirCacheMinAge     = 2 * time.Second
	mediaDirCacheTTL        = 30 * time.Second
	mediaDirCacheMaxEntries = 1024
)

type mediaDirSubStat struct {
	path  string
	mtime time.Time
}

type mediaDirCacheEntry struct {
	rootMtime time.Time
	cachedAt  time.Time
	subDirs   []mediaDirSubStat
	bytes     int64
	files     int64
}

var (
	mediaDirCacheMu sync.Mutex
	mediaDirCache   = make(map[string]mediaDirCacheEntry)
	mediaDirNow     = time.Now
)

func invalidateMediaDirCache(mediaDir string) {
	if strings.TrimSpace(mediaDir) == "" {
		return
	}
	clean := filepath.Clean(mediaDir)
	mediaDirCacheMu.Lock()
	delete(mediaDirCache, clean)
	mediaDirCacheMu.Unlock()
}

func resetMediaDirCache() {
	mediaDirCacheMu.Lock()
	mediaDirCache = make(map[string]mediaDirCacheEntry)
	mediaDirCacheMu.Unlock()
}

func measureMediaDir(mediaDir string) (int64, int64) {
	b, n, _ := measureMediaDirMode(mediaDir, false)
	return b, n
}

func measureMediaDirChecked(mediaDir string) (int64, int64, error) {
	return measureMediaDirMode(mediaDir, false)
}

// measureMediaDirFresh bypasses the mtime fast-path (catching in-place file resizes)
// and refreshes the shared cache entry so subsequent status polls reflect the updated size.
func measureMediaDirFresh(mediaDir string) (int64, int64) {
	b, n, _ := measureMediaDirMode(mediaDir, true)
	return b, n
}

func measureMediaDirMode(mediaDir string, bypassCache bool) (int64, int64, error) {
	if strings.TrimSpace(mediaDir) == "" {
		return 0, 0, nil
	}
	cleanDir := filepath.Clean(mediaDir)
	rootInfo, err := os.Stat(cleanDir)
	if err != nil {
		invalidateMediaDirCache(cleanDir)
		if errors.Is(err, os.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	if !rootInfo.IsDir() {
		invalidateMediaDirCache(cleanDir)
		return 0, 0, fmt.Errorf("media path is not a directory: %s", cleanDir)
	}
	rootMtime := rootInfo.ModTime()
	now := mediaDirNow()

	// Only trust cached stats when not bypassed, within bounded TTL, and the directory
	// (plus every tracked subdirectory) has an unchanged mtime older than 2s.
	if !bypassCache && now.Sub(rootMtime) >= mediaDirCacheMinAge {
		mediaDirCacheMu.Lock()
		cached, ok := mediaDirCache[cleanDir]
		mediaDirCacheMu.Unlock()
		if ok && rootMtime.Equal(cached.rootMtime) && now.Sub(cached.cachedAt) < mediaDirCacheTTL {
			valid := true
			for _, sub := range cached.subDirs {
				sfi, serr := os.Stat(sub.path)
				if serr != nil || !sfi.IsDir() || !sfi.ModTime().Equal(sub.mtime) || now.Sub(sfi.ModTime()) < mediaDirCacheMinAge {
					valid = false
					break
				}
			}
			if valid {
				return cached.bytes, cached.files, nil
			}
		}
	}

	var (
		bytesTotal int64
		fileCount  int64
		subDirs    []mediaDirSubStat
		allOld     = now.Sub(rootMtime) >= mediaDirCacheMinAge
		walkErr    error
	)

	stack := []string{cleanDir}
	for len(stack) > 0 {
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		entries, rerr := os.ReadDir(dir)
		if rerr != nil {
			if walkErr == nil {
				walkErr = rerr
			}
			continue
		}
		for _, ent := range entries {
			fi, ierr := ent.Info()
			if ierr != nil {
				if walkErr == nil {
					walkErr = ierr
				}
				continue
			}
			if ent.IsDir() {
				subPath := filepath.Join(dir, ent.Name())
				subMtime := fi.ModTime()
				if now.Sub(subMtime) < mediaDirCacheMinAge {
					allOld = false
				}
				subDirs = append(subDirs, mediaDirSubStat{path: subPath, mtime: subMtime})
				stack = append(stack, subPath)
				continue
			}
			bytesTotal += fi.Size()
			fileCount++
		}
	}

	mediaDirCacheMu.Lock()
	if allOld && walkErr == nil {
		if len(mediaDirCache) >= mediaDirCacheMaxEntries {
			mediaDirCache = make(map[string]mediaDirCacheEntry)
		}
		mediaDirCache[cleanDir] = mediaDirCacheEntry{
			rootMtime: rootMtime,
			cachedAt:  now,
			subDirs:   subDirs,
			bytes:     bytesTotal,
			files:     fileCount,
		}
	} else {
		delete(mediaDirCache, cleanDir)
	}
	mediaDirCacheMu.Unlock()

	return bytesTotal, fileCount, walkErr
}

func newOneShotDouyinClient(apiBase, imapiBase, cookieHeader string) *douyin.Client {
	creatorBase, _ := resolveCreatorBaseURL()
	return douyin.NewClient(douyin.Config{
		BaseURL:                   apiBase,
		IMAPIBaseURL:              imapiBase,
		CreatorBaseURL:            creatorBase,
		CookieHeader:              cookieHeader,
		HTTPClient:                &http.Client{Timeout: 15 * time.Second, Transport: proxy.NewTransport()},
		DisableThrottleOnLoopback: true,
	})
}

func newCredentialAuthHooks(st *store.Store, expectedUID, apiBase, imapiBase string, onBound func(douyin.UserProfile) error) (auth.BoundUIDValidator, auth.BoundUIDCommitter) {
	var verifiedProfile *douyin.UserProfile
	validator := func(ctx context.Context, creds *auth.Credentials) (string, error) {
		verifiedProfile = nil
		isNewImport := creds.Generation == 0
		client := newOneShotDouyinClient(apiBase, imapiBase, creds.CookieHeader())

		profile, err := client.ProfileSelf(ctx)
		if err != nil {
			if isNewImport {
				return "", err
			}
			if meta, merr := st.GetAccountMeta(ctx); merr == nil && meta != nil && meta.BoundUID != "" {
				if creds.BoundUID != "" && creds.BoundUID != meta.BoundUID {
					return "", auth.ErrAccountMismatch
				}
				return meta.BoundUID, nil
			}
			if expectedUID != "" {
				return expectedUID, nil
			}
			return creds.BoundUID, nil
		}

		if expectedUID != "" && profile.UID != expectedUID {
			return "", auth.ErrAccountMismatch
		}
		if meta, merr := st.GetAccountMeta(ctx); merr == nil && meta != nil && meta.BoundUID != "" && meta.BoundUID != profile.UID {
			return "", auth.ErrAccountMismatch
		}
		cp := *profile
		verifiedProfile = &cp
		return profile.UID, nil
	}

	committer := func(ctx context.Context, uid string) error {
		if verifiedProfile == nil {
			return nil
		}
		// R2 M1: Claim UID ownership in accounts.json FIRST so a late-verifying duplicate
		// entry fails closed before binding its local SQLite DB or starting a second channel.
		if onBound != nil {
			if err := onBound(*verifiedProfile); err != nil {
				return err
			}
		}
		if _, err := st.BindAccount(ctx, uid, store.AccountProfile{
			SecUID:   verifiedProfile.SecUID,
			UniqueID: verifiedProfile.UniqueID,
			Nickname: verifiedProfile.Nickname,
		}); err != nil {
			if errors.Is(err, store.ErrAccountMismatch) {
				return auth.ErrAccountMismatch
			}
			return err
		}
		return nil
	}

	return validator, committer
}

func writeJSONOut(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeCLIError(w io.Writer, code, msg, hint string) {
	payload := map[string]string{
		"code":  code,
		"error": msg,
	}
	if hint != "" {
		payload["hint"] = hint
	}
	writeJSONOut(w, payload)
}
