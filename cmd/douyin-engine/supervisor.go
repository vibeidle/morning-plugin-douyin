package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	morningchannel "github.com/vibeidle/morning/pkg/channel"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/channel"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/proxy"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
	"github.com/vibeidle/morning-plugin-douyin/internal/version"
)

type accountRuntime struct {
	accountID string
	entry     accounts.AccountEntry
	lock      *auth.FileLock
	store     *store.Store
	auth      *auth.Manager
	media     *media.Service
	app       *channel.App
	sync      *synceng.Engine
	cancel    context.CancelFunc
	done      chan struct{}
}

type startingHandle struct {
	cancel       context.CancelFunc
	done         chan struct{}
	dbReady      chan struct{} // closed once store.OpenContext finishes (or startup exits before opening DB)
	storeMu      sync.Mutex    // guards store handoff/cleanup so bindAccountProfile never races Close()
	store        *store.Store  // non-nil after OpenContext succeeds until handed off to runtime or closed on failure
	credsUpdated bool
	labelUpdated bool
}

func newStartingHandle(cancel context.CancelFunc) *startingHandle {
	return &startingHandle{
		cancel:  cancel,
		done:    make(chan struct{}),
		dbReady: make(chan struct{}),
	}
}

var defaultRestartBackoff = []time.Duration{
	5 * time.Second,
	15 * time.Second,
	30 * time.Second,
	60 * time.Second,
}

func resolveRestartBackoff() []time.Duration {
	raw := strings.TrimSpace(os.Getenv("DOUYIN_RESTART_BACKOFF"))
	if raw == "" {
		return append([]time.Duration(nil), defaultRestartBackoff...)
	}
	parts := strings.Split(raw, ",")
	out := make([]time.Duration, 0, len(parts))
	for _, p := range parts {
		if d, err := time.ParseDuration(strings.TrimSpace(p)); err == nil && d > 0 {
			out = append(out, d)
		}
	}
	if len(out) == 0 {
		return append([]time.Duration(nil), defaultRestartBackoff...)
	}
	return out
}

type accountState struct {
	runtime       *accountRuntime
	starting      *startingHandle
	retry         *startingHandle
	retryAttempts int
	failedError   string
}

// AccountSupervisor manages independent multi-account Douyin runtimes inside a single daemon process.
// Lock hierarchy (strictly ordered to prevent deadlocks): opMu -> mu -> manifestMu.
// Never hold mu while waiting on done channels or performing network/DB I/O.
type AccountSupervisor struct {
	opts           globalOpts
	layout         accounts.Layout
	baseCtx        context.Context
	restartBackoff []time.Duration
	offline        bool

	opMu       sync.Mutex // Serializes lifecycle ops, add/update/remove, and storage clean.
	mu         sync.Mutex // Protects accounts state map.
	manifestMu sync.Mutex // Leaf lock exclusively for accounts.json read-modify-write.
	accounts   map[string]*accountState
}

// NewAccountSupervisor creates a supervisor rooted at opts.DataDir.
func NewAccountSupervisor(ctx context.Context, opts globalOpts) *AccountSupervisor {
	if ctx == nil {
		ctx = context.Background()
	}
	return &AccountSupervisor{
		opts:           opts,
		layout:         accounts.NewLayout(opts.DataDir),
		baseCtx:        ctx,
		restartBackoff: resolveRestartBackoff(),
		accounts:       make(map[string]*accountState),
	}
}

func (s *AccountSupervisor) acctLocked(accountID string) *accountState {
	st := s.accounts[accountID]
	if st == nil {
		st = &accountState{}
		s.accounts[accountID] = st
	}
	return st
}

func (s *AccountSupervisor) runtimeOf(accountID string) *accountRuntime {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.accounts[accountID]; st != nil {
		return st.runtime
	}
	return nil
}

func (s *AccountSupervisor) runningSnapshot() map[string]*accountRuntime {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := make(map[string]*accountRuntime, len(s.accounts))
	for id, st := range s.accounts {
		if st.runtime != nil {
			snap[id] = st.runtime
		}
	}
	return snap
}

// NewOfflineSupervisor creates an in-process offline-mode supervisor used by CLI commands
// when no daemon control socket is reachable. It enforces daemon.lock guards and never spawns runtimes.
func NewOfflineSupervisor(ctx context.Context, dataDir string) *AccountSupervisor {
	sup := NewAccountSupervisor(ctx, globalOpts{DataDir: dataDir})
	sup.offline = true
	return sup
}

func (s *AccountSupervisor) checkOfflineDaemonUnlocked() error {
	if !s.offline {
		return nil
	}
	held, err := auth.IsDaemonLockHeld(s.opts.DataDir)
	if err != nil {
		return err
	}
	if held {
		return &control.APIError{
			Status:  http.StatusServiceUnavailable,
			Code:    "service_unreachable",
			Message: "服务正在运行但控制通道不可达，禁止离线操作。",
		}
	}
	return nil
}

func (s *AccountSupervisor) acquireOfflineLock() (*auth.FileLock, error) {
	if !s.offline {
		return nil, nil
	}
	lock, err := auth.AcquireDaemonLock(s.opts.DataDir)
	if err != nil {
		if errors.Is(err, auth.ErrDaemonLockHeld) {
			return nil, &control.APIError{
				Status:  http.StatusServiceUnavailable,
				Code:    "service_unreachable",
				Message: "服务正在运行但控制通道不可达，禁止离线写盘。",
			}
		}
		return nil, err
	}
	return lock, nil
}

func (s *AccountSupervisor) targetRestricted(accountID string) bool {
	return s.opts.TargetAccount != "" && accountID != s.opts.TargetAccount
}

func (s *AccountSupervisor) targetRestrictedErr(accountID string) *control.APIError {
	return &control.APIError{
		Status:  http.StatusConflict,
		Code:    "target_account_restricted",
		Message: fmt.Sprintf("当前进程仅限定运行账号 %s，不能启动其他账号 %s。", s.opts.TargetAccount, accountID),
	}
}

func (s *AccountSupervisor) loadAccountsLocked() (*accounts.AccountsFile, error) {
	s.manifestMu.Lock()
	defer s.manifestMu.Unlock()
	return s.layout.LoadAccounts()
}

// checkTargetUIDUnique verifies that no account other than targetID already owns uid.
func checkTargetUIDUnique(accs *accounts.AccountsFile, targetID, uid string) error {
	uid = strings.TrimSpace(uid)
	if uid == "" || accs == nil {
		return nil
	}
	for _, other := range accs.Accounts {
		if other.ID != targetID && strings.TrimSpace(other.UID) == uid {
			return fmt.Errorf("%w: uid %s already belongs to account %s", auth.ErrAccountMismatch, uid, other.ID)
		}
	}
	return nil
}

// mutateManifest is the single serialized read-modify-write path for accounts.json.
// When checkTargetID is non-empty, UID uniqueness for checkTargetID is ALWAYS enforced
// against all other entries even if fn made no changes (preventing dual-start on pre-existing
// duplicate UIDs), while disabling/removing/rolling back passes "" so conflict resolution is never blocked.
func (s *AccountSupervisor) mutateManifest(checkTargetID string, fn func(accs *accounts.AccountsFile) (changed bool, err error)) error {
	s.manifestMu.Lock()
	defer s.manifestMu.Unlock()

	accs, err := s.layout.LoadAccounts()
	if err != nil {
		return err
	}
	changed, err := fn(accs)
	if err != nil {
		return err
	}
	if checkTargetID != "" {
		if target, _, ok := accs.FindByID(checkTargetID); ok {
			if err := checkTargetUIDUnique(accs, checkTargetID, target.UID); err != nil {
				return err
			}
		}
	}
	if !changed {
		return nil
	}
	return s.layout.SaveAccounts(accs.Generation, accs)
}

// syncProfileToManifest persists verified UID & profile fields back to accounts.json atomically (M6).
// R2 M1: Fails closed with auth.ErrAccountMismatch if another entry in accounts.json already owns prof.UID.
func (s *AccountSupervisor) syncProfileToManifest(accountID string, prof douyin.UserProfile) error {
	uid := strings.TrimSpace(prof.UID)
	if uid == "" {
		return nil
	}
	var (
		updated accounts.AccountEntry
		changed bool
	)
	if err := s.mutateManifest(accountID, func(accs *accounts.AccountsFile) (bool, error) {
		if err := checkTargetUIDUnique(accs, accountID, uid); err != nil {
			return false, err
		}
		entry, idx, ok := accs.FindByID(accountID)
		if !ok {
			return false, nil
		}
		if entry.UID != "" && entry.UID != uid {
			return false, fmt.Errorf("%w: account %s bound to uid %s, got %s", auth.ErrAccountMismatch, accountID, entry.UID, uid)
		}
		if entry.UID != uid {
			entry.UID = uid
			changed = true
		}
		if prof.SecUID != "" && entry.SecUID != prof.SecUID {
			entry.SecUID = prof.SecUID
			changed = true
		}
		if prof.Nickname != "" && entry.Nickname != prof.Nickname {
			entry.Nickname = prof.Nickname
			changed = true
		}
		if prof.UniqueID != "" && entry.UniqueID != prof.UniqueID {
			entry.UniqueID = prof.UniqueID
			changed = true
		}
		if changed {
			entry.UpdatedAt = time.Now().UTC()
			accs.Accounts[idx] = entry
			updated = entry
		}
		return changed, nil
	}); err != nil {
		return err
	}
	if changed {
		s.mu.Lock()
		if st := s.accounts[accountID]; st != nil && st.runtime != nil {
			st.runtime.entry = updated
		}
		s.mu.Unlock()
	}
	return nil
}

// upsertManifestEntry reloads the latest accounts.json under manifestMu, verifies no other entry
// owns entry.UID, upserts ONLY entry.ID, and saves with the fresh generation (R2 M2).
func (s *AccountSupervisor) upsertManifestEntry(entry accounts.AccountEntry) (prev accounts.AccountEntry, existed bool, err error) {
	err = s.mutateManifest(entry.ID, func(accs *accounts.AccountsFile) (bool, error) {
		if cur, idx, ok := accs.FindByID(entry.ID); ok {
			prev = cur
			existed = true
			accs.Accounts[idx] = entry
		} else {
			accs.Accounts = append(accs.Accounts, entry)
		}
		return true, nil
	})
	return prev, existed, err
}

// rollbackManifestEntry reloads the latest accounts.json under manifestMu and reverts ONLY accountID,
// preserving any concurrent syncProfileToManifest writes for other accounts (R2 M2).
func (s *AccountSupervisor) rollbackManifestEntry(accountID string, prev accounts.AccountEntry, existed bool) error {
	return s.mutateManifest("", func(accs *accounts.AccountsFile) (bool, error) {
		_, idx, ok := accs.FindByID(accountID)
		if existed {
			if ok {
				accs.Accounts[idx] = prev
			} else {
				accs.Accounts = append(accs.Accounts, prev)
			}
			return true, nil
		}
		if !ok {
			return false, nil
		}
		accs.Accounts = append(accs.Accounts[:idx], accs.Accounts[idx+1:]...)
		return true, nil
	})
}

func (s *AccountSupervisor) setAccountEnabled(accountID string, enabled bool) (accounts.AccountEntry, error) {
	var updated accounts.AccountEntry
	checkID := ""
	if enabled {
		checkID = accountID
	}
	err := s.mutateManifest(checkID, func(accs *accounts.AccountsFile) (bool, error) {
		entry, idx, ok := accs.FindByID(accountID)
		if !ok {
			return false, fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, accountID)
		}
		updated = entry
		if entry.Enabled == enabled {
			return false, nil
		}
		entry.Enabled = enabled
		entry.UpdatedAt = time.Now().UTC()
		accs.Accounts[idx] = entry
		updated = entry
		return true, nil
	})
	return updated, err
}

// StartInitial launches either the explicitly requested --account, the sole account in --key check mode,
// or all enabled accounts in accounts.json asynchronously (0 accounts is valid; daemon stays alive serving IPC).
// Each startup handle is registered before StartInitial returns so StopAccount (M3) and StopAll (M5)
// can cancel in-flight startups immediately.
func (s *AccountSupervisor) StartInitial() error {
	accs, err := s.loadAccountsLocked()
	if err != nil {
		return err
	}

	if target := strings.TrimSpace(s.opts.TargetAccount); target != "" {
		if err := accounts.ValidateAccountID(target); err != nil {
			return err
		}
		if _, _, ok := accs.FindByID(target); !ok {
			return fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, target)
		}
		return s.launchAccountAsync(target, true)
	}

	if s.opts.SingleAccountKeyMode && len(accs.Accounts) == 1 {
		return s.launchAccountAsync(accs.Accounts[0].ID, true)
	}

	for _, entry := range accs.Accounts {
		if !entry.Enabled {
			continue
		}
		_ = s.launchAccountAsync(entry.ID, false)
	}
	return nil
}

// StopAll gracefully cancels all in-flight startups, pending backoff retries, and running account runtimes
// in parallel so supervised stdin EOF shutdown finishes well under 2.5s (M5).
func (s *AccountSupervisor) StopAll() {
	s.mu.Lock()
	ids := make([]string, 0, len(s.accounts))
	for id, st := range s.accounts {
		if st.runtime != nil || st.starting != nil || st.retry != nil {
			ids = append(ids, id)
		}
	}
	s.mu.Unlock()

	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func(accID string) {
			defer wg.Done()
			_ = s.stopAccountRuntime(accID)
		}(id)
	}
	wg.Wait()
}

func (s *AccountSupervisor) cancelRetry(accountID string) {
	s.mu.Lock()
	var rh *startingHandle
	if st := s.accounts[accountID]; st != nil && st.retry != nil {
		rh = st.retry
		st.retry = nil
	}
	s.mu.Unlock()
	if rh != nil {
		rh.cancel()
		<-rh.done
	}
}

func (s *AccountSupervisor) restartDelay(attempt int) time.Duration {
	if len(s.restartBackoff) == 0 {
		return 5 * time.Second
	}
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= len(s.restartBackoff) {
		return s.restartBackoff[len(s.restartBackoff)-1]
	}
	return s.restartBackoff[attempt]
}

// scheduleRestartLocked schedules a cancellable exponential-backoff restart for accountID.
// Caller MUST hold s.mu.
func (s *AccountSupervisor) scheduleRestartLocked(accountID string) {
	st := s.acctLocked(accountID)
	if st.retry != nil {
		st.retry.cancel()
	}
	attempt := st.retryAttempts
	st.retryAttempts = attempt + 1
	delay := s.restartDelay(attempt)

	retryCtx, retryCancel := context.WithCancel(s.baseCtx)
	rh := newStartingHandle(retryCancel)
	st.retry = rh

	go func() {
		defer retryCancel()
		defer close(rh.done)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-retryCtx.Done():
			s.mu.Lock()
			if cur := s.accounts[accountID]; cur != nil && cur.retry == rh {
				cur.retry = nil
			}
			s.mu.Unlock()
			return
		case <-timer.C:
		}

		// M3: Perform retry ownership check, enabled re-check (never bypass enabled on retry!),
		// and starting registration atomically under s.mu (lock order mu -> manifestMu) so
		// StopAccount can NEVER miss the handoff between retry expiry and starting registration.
		s.mu.Lock()
		curSt := s.accounts[accountID]
		if curSt == nil || curSt.retry != rh || retryCtx.Err() != nil || s.baseCtx.Err() != nil {
			s.mu.Unlock()
			return
		}
		if s.targetRestricted(accountID) || curSt.runtime != nil || curSt.starting != nil {
			curSt.retry = nil
			s.mu.Unlock()
			return
		}
		accs, lerr := s.loadAccountsLocked()
		if lerr != nil {
			curSt.retry = nil
			s.mu.Unlock()
			return
		}
		cur, _, ok := accs.FindByID(accountID)
		if !ok || !cur.Enabled {
			curSt.retry = nil
			s.mu.Unlock()
			return
		}
		startCtx, startCancel := context.WithCancel(s.baseCtx)
		sh := newStartingHandle(startCancel)
		curSt.retry = nil
		curSt.starting = sh
		s.mu.Unlock()

		s.spawnStartupGoroutine(startCtx, startCancel, accountID, false, sh, true)
	}()
}

func (s *AccountSupervisor) spawnStartupGoroutine(startCtx context.Context, startCancel context.CancelFunc, accountID string, ignoreEnabled bool, sh *startingHandle, retryOnFail bool) {
	go func() {
		handedOff, _ := s.runAccountStartup(startCtx, startCancel, accountID, ignoreEnabled, sh, retryOnFail)
		if !handedOff {
			startCancel()
		}
	}()
}

func (s *AccountSupervisor) launchAccountAsync(accountID string, ignoreEnabled bool) error {
	if s.targetRestricted(accountID) {
		return s.targetRestrictedErr(accountID)
	}
	s.cancelRetry(accountID)

	s.mu.Lock()
	st := s.acctLocked(accountID)
	if st.runtime != nil || st.starting != nil {
		s.mu.Unlock()
		return nil
	}
	startCtx, startCancel := context.WithCancel(s.baseCtx)
	sh := newStartingHandle(startCancel)
	st.starting = sh
	s.mu.Unlock()

	s.spawnStartupGoroutine(startCtx, startCancel, accountID, ignoreEnabled, sh, !ignoreEnabled)
	return nil
}

func (s *AccountSupervisor) startAccountSync(accountID string, ignoreEnabled bool) error {
	if s.targetRestricted(accountID) {
		return s.targetRestrictedErr(accountID)
	}
	s.cancelRetry(accountID)

	s.mu.Lock()
	st := s.acctLocked(accountID)
	if st.runtime != nil {
		s.mu.Unlock()
		return nil
	}
	if existing := st.starting; existing != nil {
		s.mu.Unlock()
		<-existing.done
		s.mu.Lock()
		cur := s.accounts[accountID]
		running := cur != nil && cur.runtime != nil
		var failErr string
		if cur != nil {
			failErr = cur.failedError
		}
		s.mu.Unlock()
		if running {
			return nil
		}
		if failErr != "" {
			return errors.New(failErr)
		}
		return nil
	}
	startCtx, startCancel := context.WithCancel(s.baseCtx)
	sh := newStartingHandle(startCancel)
	st.starting = sh
	s.mu.Unlock()

	handedOff, err := s.runAccountStartup(startCtx, startCancel, accountID, ignoreEnabled, sh, false)
	if !handedOff {
		startCancel()
	}
	return err
}

func (s *AccountSupervisor) runAccountStartup(startCtx context.Context, startCancel context.CancelFunc, accountID string, ignoreEnabled bool, sh *startingHandle, retryOnFail bool) (handedOff bool, err error) {
	defer close(sh.done)
	var dbReadyOnce sync.Once
	markDBReady := func() {
		dbReadyOnce.Do(func() {
			if sh.dbReady != nil {
				close(sh.dbReady)
			}
		})
	}
	defer func() {
		if handedOff {
			return
		}
		recordErr := err != nil && !errors.Is(err, context.Canceled) && startCtx.Err() == nil && s.baseCtx.Err() == nil
		shouldRetry := recordErr && retryOnFail &&
			!errors.Is(err, auth.ErrAccountMismatch) &&
			!errors.Is(err, accounts.ErrAccountNotFound) &&
			!errors.Is(err, store.ErrSchemaTooNew)

		s.mu.Lock()
		st := s.accounts[accountID]
		stillOwned := st != nil && st.starting == sh
		if stillOwned {
			st.starting = nil
		}
		if stillOwned && recordErr && startCtx.Err() == nil && s.baseCtx.Err() == nil {
			st.failedError = safeErrorText(err)
			if shouldRetry && st.runtime == nil {
				if accs, lerr := s.loadAccountsLocked(); lerr == nil {
					if cur, _, ok := accs.FindByID(accountID); ok && cur.Enabled {
						s.scheduleRestartLocked(accountID)
					}
				}
			}
		}
		s.mu.Unlock()
	}()
	defer markDBReady()

	if startCtx.Err() != nil {
		return false, startCtx.Err()
	}

	accs, err := s.loadAccountsLocked()
	if err != nil {
		return false, err
	}
	entry, _, ok := accs.FindByID(accountID)
	if !ok {
		return false, fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, accountID)
	}
	// M3: Re-check latest enabled state before doing any work.
	if !ignoreEnabled && !entry.Enabled {
		return false, nil
	}
	// M1: Refuse starting an account whose bound UID conflicts with another manifest entry.
	if err := checkTargetUIDUnique(accs, accountID, entry.UID); err != nil {
		return false, err
	}

	var cleanups []func()
	defer func() {
		if handedOff {
			return
		}
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}()

	accountDir, err := s.layout.EnsureAccountDirs(accountID)
	if err != nil {
		return false, err
	}
	accLock, err := s.layout.AcquireAccountLock(accountID)
	if err != nil {
		return false, err
	}
	cleanups = append(cleanups, func() { _ = accLock.Close() })

	dbPath, err := s.layout.DBPath(accountID)
	if err != nil {
		return false, err
	}
	mediaDir, err := s.layout.MediaDir(accountID)
	if err != nil {
		return false, err
	}
	stateDir, err := s.layout.StateDir(accountID)
	if err != nil {
		return false, err
	}

	// M5: Cancellable SQLite open aborts promptly on EOF/stop even when another process holds BEGIN EXCLUSIVE.
	st, err := store.OpenContext(startCtx, dbPath)
	if err != nil {
		return false, err
	}
	sh.storeMu.Lock()
	sh.store = st
	sh.storeMu.Unlock()
	cleanups = append(cleanups, func() {
		sh.storeMu.Lock()
		sh.store = nil
		sh.storeMu.Unlock()
		_ = st.Close()
	})
	markDBReady()

	rtCtx, cancel := context.WithCancel(startCtx)
	cleanups = append(cleanups, cancel)

	apiBase, imapiBase := resolveAPIBaseURLs()
	creatorBase, _ := resolveCreatorBaseURL()
	webHJBase := resolveWebHJBaseURL()
	vodBase := resolveVODBaseURL()
	frontierWS := resolveFrontierWSURL()
	onBoundErr := func(p douyin.UserProfile) error {
		return s.syncProfileToManifest(accountID, p)
	}
	onBoundAsync := func(p douyin.UserProfile) {
		if err := s.syncProfileToManifest(accountID, p); err != nil {
			s.mu.Lock()
			st := s.acctLocked(accountID)
			st.failedError = safeErrorText(err)
			if st.runtime != nil {
				st.runtime.cancel()
			}
			s.mu.Unlock()
		}
	}
	var authMgr *auth.Manager
	cleanups = append(cleanups, func() {
		if authMgr != nil {
			_ = authMgr.Close()
		}
	})
	for loadAttempt := 0; loadAttempt < 3; loadAttempt++ {
		if loadAttempt > 0 {
			if latestAccs, lerr := s.loadAccountsLocked(); lerr == nil {
				if latest, _, ok := latestAccs.FindByID(accountID); ok {
					entry = latest
				} else {
					return false, nil
				}
			}
		}
		validator, committer := newCredentialAuthHooks(st, entry.UID, apiBase, imapiBase, onBoundErr)
		authMgr = auth.NewManager(accountDir, auth.WithValidator(validator), auth.WithCommitter(committer))

		_, loadErr := authMgr.Load(rtCtx)
		if loadErr == nil || errors.Is(loadErr, auth.ErrNotConfigured) {
			break
		}
		if errors.Is(loadErr, context.Canceled) || errors.Is(loadErr, context.DeadlineExceeded) || rtCtx.Err() != nil {
			return false, loadErr
		}
		// M4: If UpdateAccount/AddAccount persisted fresh credentials while the old verification
		// was in-flight, clear credsUpdated and retry loading the freshly committed credentials!
		s.mu.Lock()
		retryingFresh := sh.credsUpdated
		if retryingFresh {
			sh.credsUpdated = false
		}
		s.mu.Unlock()
		if retryingFresh && loadAttempt < 2 {
			_ = authMgr.Close()
			authMgr = nil
			continue
		}
		if errors.Is(loadErr, auth.ErrAccountMismatch) {
			return false, loadErr
		}
		// Other non-fatal load issues leave credentials unconfigured until re-import.
		break
	}

	clientCfg := douyin.Config{
		BaseURL:                   apiBase,
		IMAPIBaseURL:              imapiBase,
		CreatorBaseURL:            creatorBase,
		WebHJBaseURL:              webHJBase,
		VODBaseURL:                vodBase,
		FrontierWSURL:             frontierWS,
		HTTPClient:                &http.Client{Timeout: 20 * time.Second, Jar: authMgr.Jar(), Transport: proxy.NewTransport()},
		DisableThrottleOnLoopback: true,
	}
	if douyin.IsLoopbackURL(apiBase) || douyin.IsLoopbackURL(imapiBase) || douyin.IsLoopbackURL(creatorBase) || douyin.IsLoopbackURL(webHJBase) || douyin.IsLoopbackURL(frontierWS) {
		clientCfg.CookieProvider = func() string {
			if c := authMgr.Current(); c != nil {
				return c.CookieHeader()
			}
			return ""
		}
	}
	dyClient := douyin.NewClient(clientCfg)

	var globalMaxBytes int64
	if rawMax := strings.TrimSpace(os.Getenv("DOUYIN_MEDIA_CACHE_MAX_BYTES")); rawMax != "" {
		if parsed, perr := strconv.ParseInt(rawMax, 10, 64); perr == nil && parsed > 0 {
			globalMaxBytes = parsed
		}
	}

	var syncEngine *synceng.Engine
	mediaSvc := media.NewService(rtCtx, media.Config{
		MediaDir:       mediaDir,
		Store:          st,
		GlobalMaxBytes: globalMaxBytes,
		Refresher: func(rCtx context.Context, asset *media.AssetRecord) (string, string, error) {
			if syncEngine == nil || asset == nil || asset.ConvID == "" || asset.MsgServerID == "" {
				return "", "", media.ErrNotFound
			}
			return syncEngine.RefreshMessageMedia(rCtx, asset.ConvID, asset.MsgServerID, asset.SourceKey)
		},
		FileURLResolver: func(rCtx context.Context, convID, msgServerID, tosKey string) (string, error) {
			if syncEngine == nil || convID == "" || msgServerID == "" || tosKey == "" {
				return "", media.ErrNotFound
			}
			return syncEngine.ResolveFileURL(rCtx, convID, msgServerID, tosKey)
		},
		ImageResigner: func(rCtx context.Context, tosKey string) (string, error) {
			if syncEngine == nil || tosKey == "" {
				return "", media.ErrNotFound
			}
			return syncEngine.ResignImageURL(rCtx, tosKey)
		},
		InlineFallback: func(rCtx context.Context, asset *media.AssetRecord) ([]byte, error) {
			if asset == nil || asset.Kind != "image" || asset.MsgServerID == "" {
				return nil, media.ErrNotFound
			}
			msg, merr := st.GetMessageAny(rCtx, asset.MsgServerID)
			if merr != nil || msg == nil {
				return nil, media.ErrNotFound
			}
			data, ok := douyin.ExtractInlinePic(msg.RawJSON)
			if !ok {
				return nil, media.ErrNotFound
			}
			return data, nil
		},
	})

	// Reload latest entry before constructing App so any label/UID updates during Load are reflected.
	if latestAccs, lerr := s.loadAccountsLocked(); lerr == nil {
		if latest, _, ok := latestAccs.FindByID(accountID); ok {
			entry = latest
		} else {
			return false, nil
		}
	}

	app, err := channel.New(channel.Config{
		MorningURL:  s.opts.MorningURL,
		Key:         s.opts.Key,
		ChannelType: s.opts.ChannelType,
		AccountID:   entry.ID,
		Label:       entry.Label,
		StateDir:    stateDir,
		DataDir:     accountDir,
		Store:       st,
		Media:       mediaSvc,
	})
	if err != nil {
		return false, err
	}

	pollInterval := synceng.DefaultPollInterval
	if rawPoll := strings.TrimSpace(os.Getenv("DOUYIN_POLL_INTERVAL")); rawPoll != "" {
		if d, derr := time.ParseDuration(rawPoll); derr == nil && d > 0 {
			pollInterval = d
		}
	}
	syncEngine = synceng.NewEngine(synceng.Config{
		Store:           st,
		Client:          dyClient,
		Auth:            authMgr,
		Emitter:         app,
		ChannelIcon:     channel.DouyinIcon(),
		Label:           entry.Label,
		OnTaskProgress:  app.ReportTaskProgress,
		OnIdentityBound: onBoundAsync,
		PollInterval:    pollInterval,
	})
	app.AttachSync(syncEngine)

	rt := &accountRuntime{
		accountID: accountID,
		entry:     entry,
		lock:      accLock,
		store:     st,
		auth:      authMgr,
		media:     mediaSvc,
		app:       app,
		sync:      syncEngine,
		cancel:    cancel,
		done:      make(chan struct{}),
	}

	// M3: Final gate before publishing runtime — verify startup wasn't canceled and account is still enabled!
	if !ignoreEnabled {
		latestAccs, lerr := s.loadAccountsLocked()
		if lerr != nil {
			return false, lerr
		}
		latest, _, ok := latestAccs.FindByID(accountID)
		if !ok || !latest.Enabled {
			return false, nil
		}
		rt.entry = latest
	}

	s.mu.Lock()
	accSt := s.accounts[accountID]
	if accSt == nil || accSt.starting != sh || startCtx.Err() != nil {
		s.mu.Unlock()
		return false, startCtx.Err()
	}
	if accSt.runtime != nil {
		s.mu.Unlock()
		return false, nil
	}
	needCredReload := sh.credsUpdated
	needLabelReload := sh.labelUpdated
	accSt.starting = nil
	accSt.failedError = ""
	accSt.runtime = rt
	s.mu.Unlock()

	// Clear startup store handle outside s.mu BEFORE launching the runtime goroutine
	// so any in-flight bindAccountProfile finishes before rt.store.Close() can ever run.
	sh.storeMu.Lock()
	sh.store = nil
	sh.storeMu.Unlock()

	go func() {
		defer close(rt.done)

		var runErr error
		defer func() {
			// Snapshot rtCtx.Err() before cancelling rtCtx/startCtx so we know whether
			// exit was externally cancelled vs natural app.Run error (M6).
			extCanceled := rtCtx.Err() != nil || s.baseCtx.Err() != nil
			cancel()
			startCancel()

			dyClient.CloseFrontier()
			_ = rt.auth.Close()
			_ = rt.store.Close()
			_ = rt.lock.Close()

			shouldRetry := runErr != nil && !errors.Is(runErr, context.Canceled) && !extCanceled
			if shouldRetry {
				enabled := false
				if accs, lerr := s.loadAccountsLocked(); lerr == nil {
					if cur, _, ok := accs.FindByID(accountID); ok && cur.Enabled {
						enabled = true
					}
				}
				if !enabled {
					shouldRetry = false
				}
			}

			s.mu.Lock()
			curSt := s.acctLocked(accountID)
			if curSt.runtime == rt {
				curSt.runtime = nil
			}
			if shouldRetry && !extCanceled && s.baseCtx.Err() == nil {
				curSt.failedError = safeErrorText(runErr)
				s.scheduleRestartLocked(accountID)
			}
			s.mu.Unlock()
		}()

		// Opus #3: If credentials or label were updated while startup was in-flight,
		// reload from disk BEFORE launching bootstrap or sync so stale credentials are never used.
		if needCredReload {
			if _, rerr := rt.auth.ReloadFromDisk(rtCtx); rerr != nil && !errors.Is(rerr, auth.ErrNotConfigured) {
				if errors.Is(rerr, auth.ErrAccountMismatch) {
					s.mu.Lock()
					s.acctLocked(accountID).failedError = safeErrorText(rerr)
					s.mu.Unlock()
					return
				}
			}
			rt.sync.NotifyCredentialsChanged()
		}
		if needLabelReload {
			if latestAccs, lerr := s.loadAccountsLocked(); lerr == nil {
				if latest, _, ok := latestAccs.FindByID(accountID); ok {
					s.mu.Lock()
					rt.entry = latest
					s.mu.Unlock()
					rt.app.SetLabel(latest.Label)
					rt.sync.SetLabel(latest.Label)
				}
			}
		}

		// Pre-tunnel initial Bootstrap only (never emits message.created); short restarts wait for PhaseOnline (M4).
		if rt.auth.Current().HasSessionID() && !rt.sync.IsBootstrapped(rtCtx) {
			initCtx, cancelInit := context.WithTimeout(rtCtx, 8*time.Second)
			_, _ = rt.sync.PollOnce(initCtx)
			cancelInit()
		}

		syncCtx, cancelSync := context.WithCancel(rtCtx)
		syncDone := make(chan struct{})
		go func() {
			defer close(syncDone)
			if err := rt.app.WaitOnline(syncCtx); err != nil {
				return
			}
			s.mu.Lock()
			if cur := s.accounts[accountID]; cur != nil {
				cur.retryAttempts = 0
				cur.failedError = ""
			}
			s.mu.Unlock()
			_ = rt.sync.Run(syncCtx)
		}()

		runErr = rt.app.Run(rtCtx)
		cancelSync()
		<-syncDone
	}()

	return true, nil
}

func (s *AccountSupervisor) stopAccountRuntime(accountID string) error {
	for {
		s.mu.Lock()
		var rh, sh *startingHandle
		var rt *accountRuntime
		if st := s.accounts[accountID]; st != nil {
			st.failedError = ""
			st.retryAttempts = 0
			rh, st.retry = st.retry, nil
			sh, st.starting = st.starting, nil
			rt = st.runtime
		}
		s.mu.Unlock()

		if rh != nil {
			rh.cancel()
			<-rh.done
			continue
		}
		if sh != nil {
			sh.cancel()
			<-sh.done
			// Re-check in case rt was promoted just before we grabbed s.mu.
			continue
		}
		if rt != nil {
			rt.cancel()
			<-rt.done
			continue
		}
		return nil
	}
}

// --- control.Handler implementation ---

func unreachableSummaries(accs *accounts.AccountsFile) []control.AccountSummary {
	if accs == nil {
		return nil
	}
	out := make([]control.AccountSummary, 0, len(accs.Accounts))
	for _, a := range accs.Accounts {
		out = append(out, control.AccountSummary{
			ID:             a.ID,
			UID:            a.UID,
			SecUID:         a.SecUID,
			Nickname:       a.Nickname,
			UniqueID:       a.UniqueID,
			Label:          a.Label,
			DisplayName:    a.DisplayName(),
			Enabled:        a.Enabled,
			AuthState:      synceng.StateUnconfigured,
			StatsAvailable: false,
			LastError:      "service_unreachable: daemon.lock is held but control IPC is unreachable",
		})
	}
	return out
}

func (s *AccountSupervisor) Status(ctx context.Context) (*control.StatusResponse, error) {
	if s.offline {
		accs, loadErr := s.layout.LoadAccounts()
		if loadErr != nil {
			resp := assembleStatusResponse(s.opts.DataDir, false, false, []control.AccountSummary{})
			resp.StorageStatsAvailable = false
			return resp, nil
		}
		// Never open SQLite offline if daemon.lock is held!
		if held, herr := auth.IsDaemonLockHeld(s.opts.DataDir); herr == nil && held {
			resp := assembleStatusResponse(s.opts.DataDir, false, false, unreachableSummaries(accs))
			resp.StorageStatsAvailable = false
			return resp, nil
		}
		return assembleStatusResponse(s.opts.DataDir, false, false, s.buildAccountSummaries(ctx, accs.Accounts)), nil
	}
	accs, err := s.loadAccountsLocked()
	if err != nil {
		resp := assembleStatusResponse(s.opts.DataDir, true, true, []control.AccountSummary{})
		resp.StorageStatsAvailable = false
		return resp, nil
	}
	return assembleStatusResponse(s.opts.DataDir, true, true, s.buildAccountSummaries(ctx, accs.Accounts)), nil
}

func (s *AccountSupervisor) Doctor(ctx context.Context) (*control.DoctorResponse, error) {
	if s.offline {
		if held, herr := auth.IsDaemonLockHeld(s.opts.DataDir); herr == nil && held {
			accs, _ := s.layout.LoadAccounts()
			return assembleDoctorResponse(s.opts.DataDir, false, false, true, unreachableSummaries(accs), ""), nil
		}
		accs, loadErr := s.layout.LoadAccounts()
		if loadErr != nil {
			return assembleDoctorResponse(s.opts.DataDir, false, false, false, nil, loadErr.Error()), nil
		}
		// Re-check daemon.lock before reading SQLite read-only.
		if held, herr := auth.IsDaemonLockHeld(s.opts.DataDir); herr == nil && held {
			return assembleDoctorResponse(s.opts.DataDir, false, false, true, nil, ""), nil
		}
		return assembleDoctorResponse(s.opts.DataDir, false, false, false, s.buildAccountSummaries(ctx, accs.Accounts), ""), nil
	}
	accs, err := s.loadAccountsLocked()
	if err != nil {
		return assembleDoctorResponse(s.opts.DataDir, true, true, false, nil, err.Error()), nil
	}
	return assembleDoctorResponse(s.opts.DataDir, true, true, false, s.buildAccountSummaries(ctx, accs.Accounts), ""), nil
}

// commitAccountCredentials persists credentials.json (0600), updates accounts.json, binds SQLite
// (with single-account rollback on failure), and notifies/launches live runtimes when online.
func (s *AccountSupervisor) commitAccountCredentials(
	ctx context.Context,
	entry accounts.AccountEntry,
	cookies map[string]string,
	verifiedProfile *douyin.UserProfile,
	hasRaw, hasLabel, launchIfStopped bool,
) error {
	var usedRT *accountRuntime
	if hasRaw {
		accountDir, err := s.layout.EnsureAccountDirs(entry.ID)
		if err != nil {
			return err
		}
		if !s.offline {
			usedRT = s.runtimeOf(entry.ID)
		}
		var mgr *auth.Manager
		if usedRT != nil {
			mgr = usedRT.auth
		} else {
			mgr = auth.NewManager(accountDir)
			defer mgr.Close()
		}

		verifiedUID := ""
		if verifiedProfile != nil {
			verifiedUID = verifiedProfile.UID
		}
		afterWrite := func(_ *auth.Credentials) error {
			prevEntry, existed, err := s.upsertManifestEntry(entry)
			if err != nil {
				return err
			}
			if verifiedProfile != nil {
				if err := s.bindAccountProfile(ctx, entry.ID, usedRT, verifiedProfile); err != nil {
					_ = s.rollbackManifestEntry(entry.ID, prevEntry, existed)
					return err
				}
			}
			return nil
		}
		if _, err := mgr.SavePrepared(ctx, cookies, verifiedUID, afterWrite); err != nil {
			return err
		}
	} else {
		if _, _, err := s.upsertManifestEntry(entry); err != nil {
			return err
		}
	}

	if s.offline {
		return nil
	}

	// Re-read runtime under s.mu AFTER persisting credentials & manifest.
	// If startup is still in-flight, flag it to reload from disk before launching sync.
	s.mu.Lock()
	var liveRT *accountRuntime
	var activeStart *startingHandle
	if st := s.accounts[entry.ID]; st != nil {
		liveRT = st.runtime
		if liveRT == nil {
			activeStart = st.starting
			if activeStart != nil {
				if hasRaw {
					activeStart.credsUpdated = true
				}
				if hasLabel {
					activeStart.labelUpdated = true
				}
			}
		} else {
			liveRT.entry = entry
		}
	}
	s.mu.Unlock()

	if liveRT != nil {
		if hasRaw && liveRT != usedRT {
			_, _ = liveRT.auth.ReloadFromDisk(ctx)
		}
		if hasLabel {
			liveRT.app.SetLabel(entry.Label)
			liveRT.sync.SetLabel(entry.Label)
		}
		if hasRaw {
			liveRT.sync.NotifyCredentialsChanged()
		}
		if liveRT.app.IsOnline() {
			_ = liveRT.app.EmitChannelUpdated(ctx, liveRT.app.CurrentChannelInfo(ctx))
		}
	} else if launchIfStopped && activeStart == nil && entry.Enabled && !s.targetRestricted(entry.ID) {
		if startErr := s.startAccountSync(entry.ID, false); startErr != nil {
			s.mu.Lock()
			s.acctLocked(entry.ID).failedError = safeErrorText(startErr)
			s.mu.Unlock()
		}
	}
	return nil
}

func (s *AccountSupervisor) AddAccount(ctx context.Context, req control.AccountAddRequest) (*control.AccountAddResponse, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	if err := s.checkOfflineDaemonUnlocked(); err != nil {
		return nil, err
	}

	cookies, err := auth.ParseCookies([]byte(req.Raw))
	if err != nil {
		return nil, err
	}

	var (
		verifiedProfile *douyin.UserProfile
		accountID       string
		warnings        []string
	)
	if req.NoVerify {
		accountID = strings.TrimSpace(req.AccountID)
		if accountID == "" {
			return nil, &control.APIError{
				Status:  http.StatusBadRequest,
				Code:    "invalid_argument",
				Message: "--account is required when --no-verify is set",
			}
		}
		if err := accounts.ValidateAccountID(accountID); err != nil {
			return nil, err
		}
		warnings = append(warnings, "skipped upstream verification (--no-verify)")
	} else {
		prof, perr := verifyCookiesUpstream(ctx, cookies)
		if perr != nil {
			return nil, perr
		}
		verifiedProfile = prof
		accountID, err = accounts.AccountIDFromUID(prof.UID)
		if err != nil {
			return nil, err
		}
	}

	// Offline invariant: validate/verify BEFORE acquiring daemon.lock, then hold daemon.lock across commit.
	lock, err := s.acquireOfflineLock()
	if err != nil {
		return nil, err
	}
	if lock != nil {
		defer lock.Close()
	}

	runningSnap := s.runningSnapshot()

	accs, err := s.loadAccountsLocked()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()

	var (
		entry   accounts.AccountEntry
		created = true
	)
	if verifiedProfile != nil {
		if existing, _, ok := findExistingAccountByUID(ctx, s.layout, accs, verifiedProfile.UID, runningSnap); ok {
			entry, created = existing, false
			accountID = existing.ID
		}
	}
	if created {
		if existing, _, ok := accs.FindByID(accountID); ok {
			entry, created = existing, false
		}
	}

	// M1: Never allow unverified --no-verify credential overwrite onto an already-bound account!
	if !created && req.NoVerify {
		if boundUID := resolveAccountBoundUID(ctx, s.layout, entry, runningSnap[accountID]); boundUID != "" {
			return nil, &control.APIError{
				Status:  http.StatusBadRequest,
				Code:    "invalid_argument",
				Message: "已绑定账号重新导入登录信息时不支持 --no-verify，请先完成账号归属验证。",
			}
		}
	}

	if created {
		entry = accounts.AccountEntry{
			ID:        accountID,
			Label:     strings.TrimSpace(req.Label),
			Enabled:   true,
			CreatedAt: now,
			UpdatedAt: now,
		}
	} else {
		if req.HasLabel || strings.TrimSpace(req.Label) != "" {
			entry.Label = strings.TrimSpace(req.Label)
		}
		entry.UpdatedAt = now
	}
	if verifiedProfile != nil {
		entry.UID = verifiedProfile.UID
		entry.SecUID = verifiedProfile.SecUID
		entry.Nickname = verifiedProfile.Nickname
		entry.UniqueID = verifiedProfile.UniqueID
	}

	if err := s.commitAccountCredentials(ctx, entry, cookies, verifiedProfile, true, true, true); err != nil {
		return nil, err
	}

	return &control.AccountAddResponse{
		OK:       true,
		Created:  created,
		Account:  s.buildOneSummary(ctx, entry),
		Warnings: warnings,
	}, nil
}

func (s *AccountSupervisor) UpdateAccount(ctx context.Context, req control.AccountUpdateRequest) (*control.AccountUpdateResponse, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	accountID := strings.TrimSpace(req.AccountID)
	if err := accounts.ValidateAccountID(accountID); err != nil {
		return nil, err
	}
	if !req.HasLabel && !req.HasRaw {
		return nil, &control.APIError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_argument",
			Message: "at least one of --label or --stdin must be specified",
		}
	}
	if err := s.checkOfflineDaemonUnlocked(); err != nil {
		return nil, err
	}

	accs, err := s.loadAccountsLocked()
	if err != nil {
		return nil, err
	}
	entry, _, ok := accs.FindByID(accountID)
	if !ok {
		return nil, fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, accountID)
	}

	rt := s.runtimeOf(accountID)

	var (
		cookies         map[string]string
		verifiedProfile *douyin.UserProfile
	)
	if req.HasRaw {
		cookies, err = auth.ParseCookies([]byte(req.Raw))
		if err != nil {
			return nil, err
		}
		expectedUID := resolveAccountBoundUID(ctx, s.layout, entry, rt)
		if req.NoVerify {
			if expectedUID != "" {
				return nil, &control.APIError{
					Status:  http.StatusBadRequest,
					Code:    "invalid_argument",
					Message: "已绑定账号更新登录信息时不支持 --no-verify，请先完成账号归属验证。",
				}
			}
		} else {
			prof, perr := verifyCookiesUpstream(ctx, cookies)
			if perr != nil {
				return nil, perr
			}
			if expectedUID != "" && prof.UID != expectedUID {
				return nil, &control.APIError{
					Status:  http.StatusConflict,
					Code:    "account_uid_mismatch",
					Message: "登录凭据对应的抖音账号与目标账号不一致。",
				}
			}
			verifiedProfile = prof
		}
	}

	// Offline invariant: acquire daemon.lock AFTER validation and re-read manifest under lock.
	lock, err := s.acquireOfflineLock()
	if err != nil {
		return nil, err
	}
	if lock != nil {
		defer lock.Close()
		freshAccs, lerr := s.loadAccountsLocked()
		if lerr != nil {
			return nil, lerr
		}
		freshEntry, _, ok := freshAccs.FindByID(accountID)
		if !ok {
			return nil, fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, accountID)
		}
		entry = freshEntry
		if req.HasRaw {
			expectedUID := resolveAccountBoundUID(ctx, s.layout, entry, nil)
			if req.NoVerify && expectedUID != "" {
				return nil, &control.APIError{
					Status:  http.StatusBadRequest,
					Code:    "invalid_argument",
					Message: "已绑定账号更新登录信息时不支持 --no-verify，请先完成账号归属验证。",
				}
			}
			if verifiedProfile != nil && expectedUID != "" && verifiedProfile.UID != expectedUID {
				return nil, &control.APIError{
					Status:  http.StatusConflict,
					Code:    "account_uid_mismatch",
					Message: "登录凭据对应的抖音账号与目标账号不一致。",
				}
			}
		}
	}

	if req.HasLabel {
		entry.Label = strings.TrimSpace(req.Label)
	}
	if verifiedProfile != nil {
		entry.UID = verifiedProfile.UID
		entry.SecUID = verifiedProfile.SecUID
		entry.Nickname = verifiedProfile.Nickname
		entry.UniqueID = verifiedProfile.UniqueID
	}
	entry.UpdatedAt = time.Now().UTC()

	if err := s.commitAccountCredentials(ctx, entry, cookies, verifiedProfile, req.HasRaw, req.HasLabel, false); err != nil {
		return nil, err
	}

	return &control.AccountUpdateResponse{
		OK:      true,
		Account: s.buildOneSummary(ctx, entry),
	}, nil
}

func (s *AccountSupervisor) setAccountLifecycle(ctx context.Context, accountID string, enabled, stopFirst, startAfter bool) (*control.AccountActionResponse, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	if err := accounts.ValidateAccountID(accountID); err != nil {
		return nil, err
	}
	if startAfter && s.targetRestricted(accountID) {
		return nil, s.targetRestrictedErr(accountID)
	}
	lock, err := s.acquireOfflineLock()
	if err != nil {
		return nil, err
	}
	if lock != nil {
		defer lock.Close()
	}

	entry, err := s.setAccountEnabled(accountID, enabled)
	if err != nil {
		return nil, err
	}
	if !s.offline {
		if stopFirst {
			_ = s.stopAccountRuntime(accountID)
		}
		if startAfter {
			if err := s.startAccountSync(accountID, false); err != nil {
				return nil, err
			}
		}
	}
	return &control.AccountActionResponse{
		OK:      true,
		Account: s.buildOneSummary(ctx, entry),
	}, nil
}

func (s *AccountSupervisor) StartAccount(ctx context.Context, accountID string) (*control.AccountActionResponse, error) {
	return s.setAccountLifecycle(ctx, accountID, true, false, true)
}

func (s *AccountSupervisor) StopAccount(ctx context.Context, accountID string) (*control.AccountActionResponse, error) {
	return s.setAccountLifecycle(ctx, accountID, false, true, false)
}

func (s *AccountSupervisor) RestartAccount(ctx context.Context, accountID string) (*control.AccountActionResponse, error) {
	if s.offline {
		return nil, &control.APIError{
			Status:  http.StatusServiceUnavailable,
			Code:    "service_unreachable",
			Message: "服务未运行，无法重启账号。",
		}
	}
	return s.setAccountLifecycle(ctx, accountID, true, true, true)
}

func (s *AccountSupervisor) SyncAccounts(ctx context.Context, req control.AccountSyncRequest) (*control.AccountSyncResponse, error) {
	if s.offline {
		return nil, &control.APIError{
			Status:  http.StatusServiceUnavailable,
			Code:    "service_unreachable",
			Message: "服务未运行或控制通道不可达，无法触发同步。",
		}
	}
	accs, err := s.loadAccountsLocked()
	if err != nil {
		return nil, err
	}

	var targetIDs []string
	if req.AccountID != "" {
		if err := accounts.ValidateAccountID(req.AccountID); err != nil {
			return nil, err
		}
		if _, _, ok := accs.FindByID(req.AccountID); !ok {
			return nil, fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, req.AccountID)
		}
		targetIDs = []string{req.AccountID}
	} else {
		s.mu.Lock()
		for _, a := range accs.Accounts {
			if st := s.accounts[a.ID]; st != nil && st.runtime != nil {
				targetIDs = append(targetIDs, a.ID)
			}
		}
		s.mu.Unlock()
	}

	results := make([]control.AccountSyncResult, 0, len(targetIDs))
	for _, id := range targetIDs {
		rt := s.runtimeOf(id)
		if rt == nil {
			results = append(results, control.AccountSyncResult{
				AccountID: id,
				OK:        false,
				Error:     "account_not_running: 账号当前未运行",
			})
			continue
		}

		var (
			syncRes synceng.SyncResult
			syncErr error
		)
		if strings.TrimSpace(req.SessionID) != "" {
			syncRes, syncErr = rt.sync.SyncConversation(ctx, req.SessionID, req.MaxPages, req.RefreshMeta)
		} else {
			if rt.app != nil && !rt.app.IsOnline() {
				results = append(results, control.AccountSyncResult{
					AccountID: id,
					OK:        false,
					Error:     "channel_offline: 通道隧道尚未连接就绪，请待上线后再触发手动同步",
				})
				continue
			}
			syncRes, syncErr = rt.sync.SyncNow(ctx)
		}
		if syncErr != nil {
			results = append(results, control.AccountSyncResult{
				AccountID: id,
				OK:        false,
				Error:     safeErrorText(syncErr),
			})
			continue
		}
		results = append(results, control.AccountSyncResult{
			AccountID:           id,
			OK:                  true,
			ConversationsSynced: syncRes.ConversationsSynced,
			MessagesInserted:    syncRes.MessagesInserted,
			MessagesUpdated:     syncRes.MessagesUpdated,
		})
	}

	return &control.AccountSyncResponse{
		OK:      true,
		Results: results,
	}, nil
}

func (s *AccountSupervisor) ClearAccountAuth(ctx context.Context, accountID string) (*control.AccountActionResponse, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	if err := accounts.ValidateAccountID(accountID); err != nil {
		return nil, err
	}
	lock, err := s.acquireOfflineLock()
	if err != nil {
		return nil, err
	}
	if lock != nil {
		defer lock.Close()
	}

	accs, err := s.loadAccountsLocked()
	if err != nil {
		return nil, err
	}
	entry, _, ok := accs.FindByID(accountID)
	if !ok {
		return nil, fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, accountID)
	}

	var rt *accountRuntime
	if !s.offline {
		rt = s.runtimeOf(accountID)
	}

	if rt != nil {
		if err := rt.auth.Clear(ctx); err != nil {
			return nil, err
		}
		rt.sync.NotifyCredentialsChanged()
	} else {
		accountDir, err := s.layout.AccountDir(accountID)
		if err != nil {
			return nil, err
		}
		mgr := auth.NewManager(accountDir)
		err = mgr.Clear(ctx)
		_ = mgr.Close()
		if err != nil {
			return nil, err
		}
		if !s.offline {
			s.mu.Lock()
			var liveRT *accountRuntime
			if st := s.accounts[accountID]; st != nil {
				liveRT = st.runtime
				if liveRT == nil && st.starting != nil {
					st.starting.credsUpdated = true
				}
			}
			s.mu.Unlock()
			if liveRT != nil {
				_, _ = liveRT.auth.ReloadFromDisk(ctx)
				liveRT.sync.NotifyCredentialsChanged()
			}
		}
	}

	return &control.AccountActionResponse{
		OK:      true,
		Account: s.buildOneSummary(ctx, entry),
	}, nil
}

func (s *AccountSupervisor) RemoveAccount(ctx context.Context, req control.AccountRemoveRequest) (*control.AccountRemoveResponse, error) {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	accountID := strings.TrimSpace(req.AccountID)
	if err := accounts.ValidateAccountID(accountID); err != nil {
		return nil, err
	}
	lock, err := s.acquireOfflineLock()
	if err != nil {
		return nil, err
	}
	if lock != nil {
		defer lock.Close()
	}

	// Persist enabled=false FIRST so a failed purge/delete won't leave an enabled half-removed account,
	// and stop any live/starting runtime before touching disk.
	if _, err := s.setAccountEnabled(accountID, false); err != nil {
		return nil, err
	}
	if !s.offline {
		_ = s.stopAccountRuntime(accountID)
	}

	// M7 & Opus #1: When --purge is requested, delete the entire account directory FIRST.
	// When purge == false, ALWAYS delete credentials.json (fail-closed on non-ErrNotExist error)
	// while preserving db/ and media/. ONLY remove from accounts.json AFTER deletion succeeds!
	dir, err := s.layout.AccountDir(accountID)
	if err != nil {
		return nil, err
	}
	if req.Purge {
		if err := os.RemoveAll(dir); err != nil {
			return nil, &control.APIError{
				Status:  http.StatusInternalServerError,
				Code:    "remove_failed",
				Message: fmt.Sprintf("purge account directory: %v", err),
			}
		}
	} else if err := auth.RemoveCredentialsLocked(ctx, dir); err != nil {
		return nil, &control.APIError{
			Status:  http.StatusInternalServerError,
			Code:    "remove_failed",
			Message: fmt.Sprintf("remove account credentials: %v", err),
		}
	}

	if err := s.mutateManifest("", func(accs *accounts.AccountsFile) (bool, error) {
		_, idx, ok := accs.FindByID(accountID)
		if !ok {
			return false, nil
		}
		accs.Accounts = append(accs.Accounts[:idx], accs.Accounts[idx+1:]...)
		return true, nil
	}); err != nil {
		return nil, err
	}

	s.mu.Lock()
	if st := s.accounts[accountID]; st != nil && st.runtime == nil && st.starting == nil && st.retry == nil {
		delete(s.accounts, accountID)
	}
	s.mu.Unlock()

	return &control.AccountRemoveResponse{
		OK:        true,
		AccountID: accountID,
		Purged:    req.Purge,
	}, nil
}

func (s *AccountSupervisor) StorageStats(ctx context.Context, accountID string) (*control.StorageStatsResponse, error) {
	if err := s.checkOfflineDaemonUnlocked(); err != nil {
		return nil, err
	}
	accs, err := s.loadAccountsLocked()
	if err != nil {
		return nil, &control.APIError{Status: http.StatusInternalServerError, Code: "storage_failed", Message: err.Error()}
	}
	entries, err := selectAccountEntries(accs, accountID)
	if err != nil {
		return nil, err
	}

	var runningMap map[string]*accountRuntime
	if !s.offline {
		runningMap = s.runningSnapshot()
	}

	resp := &control.StorageStatsResponse{
		OK:       true,
		DataDir:  s.opts.DataDir,
		Accounts: make([]control.AccountStorageStats, 0, len(entries)),
	}
	for _, entry := range entries {
		var st *store.Store
		var closeStore bool
		if rt := runningMap[entry.ID]; rt != nil {
			st = rt.store
		} else if dbPath, derr := s.layout.DBPath(entry.ID); derr == nil {
			opened, oerr := store.OpenReadOnly(dbPath)
			if oerr != nil && !errors.Is(oerr, store.ErrNotFound) {
				return nil, &control.APIError{
					Status:  http.StatusInternalServerError,
					Code:    "storage_failed",
					Message: fmt.Sprintf("account %s: %v", entry.ID, oerr),
				}
			}
			if opened != nil {
				st = opened
				closeStore = true
			}
		}
		item, serr := computeAccountStorageStats(ctx, s.layout, entry, st)
		if closeStore && st != nil {
			_ = st.Close()
		}
		if serr != nil {
			return nil, &control.APIError{Status: http.StatusInternalServerError, Code: "storage_failed", Message: serr.Error()}
		}
		resp.Accounts = append(resp.Accounts, item)
		resp.DBBytes += item.DBBytes
		resp.MediaCacheBytes += item.MediaCacheBytes
		resp.MediaFileCount += item.MediaFileCount
		resp.TotalBytes += item.TotalBytes
	}
	return resp, nil
}

func (s *AccountSupervisor) StorageClean(ctx context.Context, req control.StorageCleanRequest) (*control.StorageCleanResponse, error) {
	if strings.TrimSpace(req.Target) != "media" {
		return nil, &control.APIError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_argument",
			Message: "unsupported storage clean target (expected media)",
		}
	}

	s.opMu.Lock()
	defer s.opMu.Unlock()

	lock, err := s.acquireOfflineLock()
	if err != nil {
		return nil, err
	}
	if lock != nil {
		defer lock.Close()
	}

	accs, err := s.loadAccountsLocked()
	if err != nil {
		return nil, &control.APIError{Status: http.StatusInternalServerError, Code: "storage_failed", Message: err.Error()}
	}
	entries, err := selectAccountEntries(accs, req.AccountID)
	if err != nil {
		return nil, err
	}

	resp := &control.StorageCleanResponse{
		OK:       true,
		Target:   "media",
		Accounts: make([]control.AccountStorageCleanResult, 0, len(entries)),
	}

	for _, entry := range entries {
		var rt *accountRuntime
		if !s.offline {
			rt = s.runtimeOf(entry.ID)
		}

		var (
			st         *store.Store
			closeStore bool
			accLock    *auth.FileLock
		)
		if rt != nil {
			st = rt.store
		} else {
			// Acquire <accountDir>/account.lock directly without EnsureAccountDirs so read-only
			// media/ subdirectories are NEVER forcibly chmodded back to 0700 before cleanup.
			accountDir, aerr := s.layout.AccountDir(entry.ID)
			if aerr != nil {
				return nil, aerr
			}
			if _, statErr := os.Stat(accountDir); statErr == nil {
				l, lerr := auth.AcquireAccountLock(accountDir)
				if lerr != nil {
					return nil, &control.APIError{Status: http.StatusInternalServerError, Code: "storage_failed", Message: lerr.Error()}
				}
				accLock = l
			}
			dbPath, derr := s.layout.DBPath(entry.ID)
			if derr != nil {
				if accLock != nil {
					_ = accLock.Close()
				}
				return nil, &control.APIError{Status: http.StatusInternalServerError, Code: "storage_failed", Message: derr.Error()}
			}
			if _, statErr := os.Stat(dbPath); statErr == nil {
				opened, oerr := store.OpenContext(ctx, dbPath)
				if oerr != nil {
					if accLock != nil {
						_ = accLock.Close()
					}
					return nil, &control.APIError{
						Status:  http.StatusInternalServerError,
						Code:    "storage_failed",
						Message: fmt.Sprintf("failed to open local database before media cleanup: %v", oerr),
					}
				}
				st = opened
				closeStore = true
			} else if !errors.Is(statErr, os.ErrNotExist) {
				if accLock != nil {
					_ = accLock.Close()
				}
				return nil, &control.APIError{Status: http.StatusInternalServerError, Code: "storage_failed", Message: statErr.Error()}
			}
		}

		res, cerr := cleanAccountMediaTarget(ctx, s.layout, entry.ID, st)
		if closeStore && st != nil {
			_ = st.Close()
		}
		if accLock != nil {
			_ = accLock.Close()
		}
		if cerr != nil {
			return nil, &control.APIError{Status: http.StatusInternalServerError, Code: "storage_failed", Message: cerr.Error()}
		}

		resp.Accounts = append(resp.Accounts, res)
		resp.FilesRemoved += res.FilesRemoved
		resp.BytesFreed += res.BytesFreed
	}

	return resp, nil
}

// --- Identity lookup & Summary helpers ---

func resolveAccountBoundUID(ctx context.Context, layout accounts.Layout, entry accounts.AccountEntry, rt *accountRuntime) string {
	if uid := strings.TrimSpace(entry.UID); uid != "" {
		return uid
	}
	if rt != nil && rt.store != nil {
		if meta, err := rt.store.GetAccountMeta(ctx); err == nil && meta != nil && strings.TrimSpace(meta.BoundUID) != "" {
			return strings.TrimSpace(meta.BoundUID)
		}
	}
	if dbPath, err := layout.DBPath(entry.ID); err == nil {
		if st, oerr := store.OpenReadOnly(dbPath); oerr == nil {
			meta, merr := st.GetAccountMeta(ctx)
			_ = st.Close()
			if merr == nil && meta != nil && strings.TrimSpace(meta.BoundUID) != "" {
				return strings.TrimSpace(meta.BoundUID)
			}
		}
	}
	if credPath, err := layout.CredentialsPath(entry.ID); err == nil {
		if c, cerr := auth.InspectCredentialsReadOnly(credPath); cerr == nil && c != nil && strings.TrimSpace(c.BoundUID) != "" {
			return strings.TrimSpace(c.BoundUID)
		}
	}
	return ""
}

func findExistingAccountByUID(ctx context.Context, layout accounts.Layout, accs *accounts.AccountsFile, uid string, running map[string]*accountRuntime) (accounts.AccountEntry, int, bool) {
	uid = strings.TrimSpace(uid)
	if accs == nil || uid == "" {
		return accounts.AccountEntry{}, -1, false
	}
	if existing, idx, ok := accs.FindByUID(uid); ok {
		return existing, idx, true
	}
	// M6 defense-in-depth: also inspect any entry whose manifest UID was still empty against its DB/credentials.
	for i, entry := range accs.Accounts {
		if strings.TrimSpace(entry.UID) != "" {
			continue
		}
		var rt *accountRuntime
		if running != nil {
			rt = running[entry.ID]
		}
		if resolveAccountBoundUID(ctx, layout, entry, rt) == uid {
			return entry, i, true
		}
	}
	return accounts.AccountEntry{}, -1, false
}

func (s *AccountSupervisor) buildAccountSummaries(ctx context.Context, entries []accounts.AccountEntry) []control.AccountSummary {
	out := make([]control.AccountSummary, 0, len(entries))
	for _, entry := range entries {
		out = append(out, s.buildOneSummary(ctx, entry))
	}
	return out
}

func (s *AccountSupervisor) buildOneSummary(ctx context.Context, entry accounts.AccountEntry) control.AccountSummary {
	s.mu.Lock()
	var rt *accountRuntime
	var failErr string
	if st := s.accounts[entry.ID]; st != nil {
		rt = st.runtime
		failErr = st.failedError
	}
	s.mu.Unlock()

	sum := control.AccountSummary{
		ID:          entry.ID,
		UID:         entry.UID,
		SecUID:      entry.SecUID,
		Nickname:    entry.Nickname,
		UniqueID:    entry.UniqueID,
		Label:       entry.Label,
		DisplayName: entry.DisplayName(),
		Enabled:     entry.Enabled,
		AuthState:   synceng.StateUnconfigured,
	}

	dbStatsOK := true
	if rt != nil {
		snap := rt.sync.Status(ctx)
		if stats, statsErr := rt.store.Stats(ctx); statsErr == nil {
			sum.DBStats = stats
		} else {
			dbStatsOK = false
		}
		sum.UID = firstNonEmpty(snap.BoundUID, entry.UID)
		sum.SecUID = firstNonEmpty(snap.SecUID, entry.SecUID)
		sum.Nickname = firstNonEmpty(snap.Nickname, entry.Nickname)
		sum.UniqueID = firstNonEmpty(snap.UniqueID, entry.UniqueID)
		sum.DisplayName = accounts.DisplayName(entry.Label, sum.Nickname)
		sum.Running = true
		sum.Online = rt.app.IsOnline()
		sum.ChannelID = rt.app.ChannelID()
		sum.AuthState = snap.AuthState
		sum.ExpiresAt = snap.ExpiresAt
		sum.RemainingDays = snap.RemainingDays
		sum.LastSyncAt = snap.LastSyncAt
		sum.LastError = strings.TrimSpace(snap.LastError)
		if !sum.Online && sum.LastError == "" && rt.app.Service() != nil {
			cs := rt.app.Service().State()
			if ce := strings.TrimSpace(cs.Error); ce != "" {
				sum.LastError = ce
			} else if cs.Phase == morningchannel.PhaseConflict || cs.Phase == morningchannel.PhaseAuthFailed {
				sum.LastError = "channel " + string(cs.Phase)
			} else if cs.Phase == morningchannel.PhaseOffline && !cs.ChangedAt.IsZero() && time.Since(cs.ChangedAt) >= time.Second {
				sum.LastError = "channel offline"
			}
		}
	} else {
		if credPath, err := s.layout.CredentialsPath(entry.ID); err == nil {
			if creds, cerr := auth.InspectCredentialsReadOnly(credPath); cerr == nil && creds != nil && creds.HasSessionID() {
				sum.AuthState = synceng.StateReady
				if sum.UID == "" {
					sum.UID = creds.BoundUID
				}
				if creds.SIDGuard != nil && !creds.SIDGuard.ExpiresAt.IsZero() {
					sum.ExpiresAt = creds.SIDGuard.ExpiresAt.UTC().Format(time.RFC3339)
					rem := creds.SIDGuard.RemainingDays(time.Now().UTC())
					sum.RemainingDays = &rem
					if creds.SIDGuard.Expired(time.Now().UTC()) {
						sum.AuthState = synceng.StateAuthExpired
					}
				}
			}
		}
		if dbPath, err := s.layout.DBPath(entry.ID); err == nil {
			st, openErr := store.OpenReadOnly(dbPath)
			if openErr != nil && !errors.Is(openErr, store.ErrNotFound) {
				dbStatsOK = false
				sum.LastError = fmt.Sprintf("open local database failed: %v", openErr)
			} else if st != nil {
				if meta, merr := st.GetAccountMeta(ctx); merr == nil && meta != nil {
					sum.UID = firstNonEmpty(sum.UID, meta.BoundUID)
					sum.SecUID = firstNonEmpty(meta.SecUID, sum.SecUID)
					sum.Nickname = firstNonEmpty(meta.Nickname, sum.Nickname)
					sum.UniqueID = firstNonEmpty(meta.UniqueID, sum.UniqueID)
					sum.DisplayName = accounts.DisplayName(sum.Label, sum.Nickname)
				}
				if stats, serr := st.Stats(ctx); serr == nil {
					sum.DBStats = stats
				} else {
					dbStatsOK = false
					if sum.LastError == "" {
						sum.LastError = fmt.Sprintf("query local database stats failed: %v", serr)
					}
				}
				if cursors, cerr := st.ListSyncCursors(ctx); cerr == nil && len(cursors) > 0 {
					var maxUpd int64
					for _, c := range cursors {
						if c.UpdatedAt > maxUpd {
							maxUpd = c.UpdatedAt
						}
					}
					if maxUpd > 0 {
						sum.LastSyncAt = time.UnixMilli(maxUpd).UTC().Format(time.RFC3339)
					}
				}
				_ = st.Close()
			}
		} else {
			dbStatsOK = false
		}
		if failErr != "" && sum.LastError == "" {
			sum.LastError = failErr
		}
	}

	mediaStatsOK := true
	if mediaDir, err := s.layout.MediaDir(entry.ID); err == nil {
		diskBytes, fileCount, merr := measureMediaDirChecked(mediaDir)
		if merr != nil {
			mediaStatsOK = false
		} else {
			if diskBytes > 0 {
				sum.DBStats.MediaCacheBytes = diskBytes
			}
			sum.MediaFiles = fileCount
		}
	} else {
		mediaStatsOK = false
	}
	sum.StatsAvailable = dbStatsOK && mediaStatsOK
	return sum
}

func assembleStatusResponse(dataDir string, serviceRunning, ipcReachable bool, summaries []control.AccountSummary) *control.StatusResponse {
	if summaries == nil {
		summaries = []control.AccountSummary{}
	}
	resp := &control.StatusResponse{
		OK:                     true,
		Version:                version.Version,
		DataDir:                dataDir,
		ControlSock:            control.SocketPath(dataDir),
		ServiceRunning:         serviceRunning,
		ControlSocketReachable: ipcReachable,
		ProxySummary:           proxy.ResolveSystemProxy().EffectiveSummary(),
		TotalAccounts:          len(summaries),
		Accounts:               summaries,
	}
	storageOK := !(serviceRunning && !ipcReachable)
	for _, a := range summaries {
		if !a.StatsAvailable {
			storageOK = false
		}
		if a.Online {
			resp.OnlineAccounts++
		}
		resp.TotalConversations += a.DBStats.Conversations
		resp.TotalMessages += a.DBStats.Messages
		resp.TotalMediaCacheBytes += a.DBStats.MediaCacheBytes
		resp.TotalMediaFiles += a.MediaFiles
	}
	resp.StorageStatsAvailable = resp.OK && storageOK
	return resp
}

func assembleDoctorResponse(dataDir string, serviceRunning, ipcReachable, lockHeldNoIPC bool, summaries []control.AccountSummary, globalErr string) *control.DoctorResponse {
	if summaries == nil {
		summaries = []control.AccountSummary{}
	}
	proxySummary := proxy.ResolveSystemProxy().EffectiveSummary()
	checks := make([]control.DoctorCheck, 0, 5)

	switch {
	case serviceRunning && ipcReachable:
		checks = append(checks, control.DoctorCheck{
			ID:      "service",
			Name:    "服务运行状态",
			Status:  "ok",
			Summary: "服务正在运行，本地控制通道正常",
		})
	case lockHeldNoIPC:
		checks = append(checks, control.DoctorCheck{
			ID:      "service",
			Name:    "服务运行状态",
			Status:  "error",
			Summary: "服务进程占用锁但控制通道不可达",
			Detail:  "service_unreachable: daemon.lock is held but control IPC is unreachable",
		})
	default:
		checks = append(checks, control.DoctorCheck{
			ID:      "service",
			Name:    "服务运行状态",
			Status:  "warn",
			Summary: "服务未运行（离线模式）",
		})
	}

	if len(summaries) == 0 {
		checks = append(checks, control.DoctorCheck{
			ID:      "accounts",
			Name:    "账号接入状态",
			Status:  "warn",
			Summary: "尚未添加抖音账号",
		})
	} else {
		enabledCount := 0
		onlineCount := 0
		runningEnabledCount := 0
		var accountIssues []string
		for _, a := range summaries {
			if a.Enabled {
				enabledCount++
				if a.Running {
					runningEnabledCount++
				} else if serviceRunning {
					accountIssues = append(accountIssues, fmt.Sprintf("%s 未运行", a.DisplayName))
				}
				if serviceRunning && strings.TrimSpace(a.LastError) != "" {
					accountIssues = append(accountIssues, fmt.Sprintf("%s: %s", a.DisplayName, a.LastError))
				}
			}
			if a.Online {
				onlineCount++
			}
		}
		st := "ok"
		summary := fmt.Sprintf("已配置 %d 个账号，启用 %d 个，在线 %d 个", len(summaries), enabledCount, onlineCount)
		detail := ""
		if enabledCount == 0 {
			st = "warn"
		} else if serviceRunning && (runningEnabledCount < enabledCount || len(accountIssues) > 0) {
			st = "warn"
			detail = strings.Join(accountIssues, "; ")
		}
		checks = append(checks, control.DoctorCheck{
			ID:      "accounts",
			Name:    "账号接入状态",
			Status:  st,
			Summary: summary,
			Detail:  detail,
		})
	}

	authStatus := "ok"
	var authIssues []string
	for _, a := range summaries {
		if !a.Enabled {
			continue
		}
		switch a.AuthState {
		case synceng.StateAuthExpired:
			authStatus = "error"
			authIssues = append(authIssues, fmt.Sprintf("%s 登录已过期", a.DisplayName))
		case synceng.StateUnconfigured:
			if authStatus != "error" {
				authStatus = "warn"
			}
			authIssues = append(authIssues, fmt.Sprintf("%s 未配置登录信息", a.DisplayName))
		case synceng.StateDegraded:
			if authStatus != "error" {
				authStatus = "warn"
			}
			authIssues = append(authIssues, fmt.Sprintf("%s 连接降级", a.DisplayName))
		default:
			if a.RemainingDays != nil && *a.RemainingDays < 7 {
				if authStatus != "error" {
					authStatus = "warn"
				}
				authIssues = append(authIssues, fmt.Sprintf("%s 登录信息即将过期（剩余 %.1f 天）", a.DisplayName, *a.RemainingDays))
			}
		}
	}
	authSummary := "所有启用账号登录状态正常"
	if len(summaries) == 0 {
		authSummary = "暂无启用账号"
	} else if len(authIssues) > 0 {
		authSummary = strings.Join(authIssues, "；")
	}
	checks = append(checks, control.DoctorCheck{
		ID:      "auth",
		Name:    "登录凭据检查",
		Status:  authStatus,
		Summary: authSummary,
	})

	checks = append(checks, control.DoctorCheck{
		ID:      "proxy",
		Name:    "网络代理",
		Status:  "ok",
		Summary: fmt.Sprintf("自动使用系统网络配置（%s）", proxySummary),
	})

	storageStatus := "ok"
	storageSummary := "本地数据目录可正常读取"
	storageDetail := ""
	if globalErr != "" {
		storageStatus = "error"
		storageSummary = "本地数据读取异常"
		storageDetail = globalErr
	} else {
		var errs []string
		for _, a := range summaries {
			if a.LastError != "" && strings.Contains(a.LastError, "database") {
				errs = append(errs, a.ID+": "+a.LastError)
			}
		}
		if len(errs) > 0 {
			storageStatus = "error"
			storageSummary = "部分账号本地数据库异常"
			storageDetail = strings.Join(errs, "; ")
		}
	}
	checks = append(checks, control.DoctorCheck{
		ID:      "storage",
		Name:    "本地存储",
		Status:  storageStatus,
		Summary: storageSummary,
		Detail:  storageDetail,
	})

	overall := "ok"
	for _, c := range checks {
		if c.Status == "error" {
			overall = "error"
			break
		}
		if c.Status == "warn" {
			overall = "warn"
		}
	}

	return &control.DoctorResponse{
		OK:                     true,
		Overall:                overall,
		Version:                version.Version,
		DataDir:                dataDir,
		ControlSock:            control.SocketPath(dataDir),
		ServiceRunning:         serviceRunning,
		ControlSocketReachable: ipcReachable,
		ProxySummary:           proxySummary,
		Checks:                 checks,
		Accounts:               summaries,
	}
}

func selectAccountEntries(accs *accounts.AccountsFile, accountID string) ([]accounts.AccountEntry, error) {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return accs.Accounts, nil
	}
	if err := accounts.ValidateAccountID(accountID); err != nil {
		return nil, err
	}
	entry, _, ok := accs.FindByID(accountID)
	if !ok {
		return nil, fmt.Errorf("%w: %s", accounts.ErrAccountNotFound, accountID)
	}
	return []accounts.AccountEntry{entry}, nil
}

func verifyCookiesUpstream(ctx context.Context, cookies map[string]string) (*douyin.UserProfile, error) {
	creds := &auth.Credentials{Cookies: cookies}
	apiBase, imapiBase := resolveAPIBaseURLs()
	client := newOneShotDouyinClient(apiBase, imapiBase, creds.CookieHeader())
	prof, err := client.ProfileSelf(ctx)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(prof.UID) == "" {
		return nil, douyin.ErrAuthExpired
	}
	return prof, nil
}

func bindAccountOnStore(ctx context.Context, st *store.Store, uid string, ap store.AccountProfile) error {
	_, err := st.BindAccount(ctx, uid, ap)
	if errors.Is(err, store.ErrAccountMismatch) {
		return auth.ErrAccountMismatch
	}
	return err
}

func (s *AccountSupervisor) bindAccountProfile(ctx context.Context, accountID string, rt *accountRuntime, prof *douyin.UserProfile) error {
	if prof == nil || strings.TrimSpace(prof.UID) == "" {
		return nil
	}
	ap := store.AccountProfile{
		SecUID:   prof.SecUID,
		UniqueID: prof.UniqueID,
		Nickname: prof.Nickname,
	}
	if rt != nil && rt.store != nil {
		return bindAccountOnStore(ctx, rt.store, prof.UID, ap)
	}

	// Online mode: serialize with any active startup/handoff by reusing the startup or
	// promoted runtime *store.Store instead of racing on a second SQLite handle.
	reuseOnlineStore := func() (done bool, err error) {
		if s.offline {
			return false, nil
		}
		for {
			s.mu.Lock()
			var liveRT *accountRuntime
			var sh *startingHandle
			if accSt := s.accounts[accountID]; accSt != nil {
				liveRT = accSt.runtime
				sh = accSt.starting
			}
			s.mu.Unlock()

			if liveRT != nil && liveRT.store != nil {
				return true, bindAccountOnStore(ctx, liveRT.store, prof.UID, ap)
			}
			if sh == nil {
				return false, nil
			}
			if sh.dbReady != nil {
				select {
				case <-sh.dbReady:
				case <-ctx.Done():
					return true, ctx.Err()
				}
			}
			sh.storeMu.Lock()
			if sh.store != nil {
				err := bindAccountOnStore(ctx, sh.store, prof.UID, ap)
				sh.storeMu.Unlock()
				return true, err
			}
			sh.storeMu.Unlock()

			// Startup is handing off to runtime or exiting after failure; wait cleanly for sh.done
			// before re-checking runtimeOf(accountID) or falling through to account.lock.
			select {
			case <-sh.done:
			case <-ctx.Done():
				return true, ctx.Err()
			}
		}
	}

	if done, err := reuseOnlineStore(); done {
		return err
	}

	// Stopped or offline account: acquire per-account account.lock (respecting ctx.Done())
	// BEFORE opening SQLite so we never race another process or concurrent startup.
	var accLock *auth.FileLock
	for {
		l, lerr := s.layout.AcquireAccountLock(accountID)
		if lerr == nil {
			accLock = l
			break
		}
		if !errors.Is(lerr, auth.ErrAccountLockHeld) {
			return lerr
		}
		if done, err := reuseOnlineStore(); done {
			return err
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	defer accLock.Close()

	dbPath, err := s.layout.DBPath(accountID)
	if err != nil {
		return err
	}
	st, err := store.OpenContext(ctx, dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	return bindAccountOnStore(ctx, st, prof.UID, ap)
}

func computeAccountStorageStats(ctx context.Context, layout accounts.Layout, entry accounts.AccountEntry, st *store.Store) (control.AccountStorageStats, error) {
	var dbStats store.DBStats
	if st != nil {
		s, err := st.Stats(ctx)
		if err != nil {
			return control.AccountStorageStats{}, err
		}
		dbStats = s
	}
	mediaDir, _ := layout.MediaDir(entry.ID)
	mediaBytes, mediaFiles := measureMediaDirFresh(mediaDir)
	if mediaBytes == 0 && dbStats.MediaCacheBytes > 0 {
		mediaBytes = dbStats.MediaCacheBytes
	}
	dbStats.MediaCacheBytes = mediaBytes
	dbBytes := dbStats.SizeBytes
	if dbBytes == 0 {
		if dbPath, err := layout.DBPath(entry.ID); err == nil {
			for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
				if fi, err := os.Stat(p); err == nil {
					dbBytes += fi.Size()
				}
			}
		}
	}
	return control.AccountStorageStats{
		AccountID:       entry.ID,
		DisplayName:     entry.DisplayName(),
		DBBytes:         dbBytes,
		MediaCacheBytes: mediaBytes,
		MediaFileCount:  mediaFiles,
		TotalBytes:      dbBytes + mediaBytes,
		DBStats:         dbStats,
	}, nil
}

func cleanAccountMediaTarget(ctx context.Context, layout accounts.Layout, accountID string, st *store.Store) (control.AccountStorageCleanResult, error) {
	if st != nil {
		if err := st.ProbeWritable(ctx); err != nil {
			return control.AccountStorageCleanResult{}, fmt.Errorf("database locked or not writable before media cleanup: %w", err)
		}
	}

	mediaDir, err := layout.MediaDir(accountID)
	if err != nil {
		return control.AccountStorageCleanResult{}, err
	}
	entries, readErr := os.ReadDir(mediaDir)
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return control.AccountStorageCleanResult{}, fmt.Errorf("read media dir: %w", readErr)
	}

	removedPaths := make(map[string]bool)
	var (
		filesRemoved   int64
		bytesFreed     int64
		firstRemoveErr error
	)
	for _, ent := range entries {
		full := filepath.Join(mediaDir, ent.Name())
		var size int64
		isFile := false
		if fi, err := ent.Info(); err == nil && !fi.IsDir() {
			size = fi.Size()
			isFile = true
		}
		if err := os.RemoveAll(full); err != nil {
			if firstRemoveErr == nil {
				firstRemoveErr = fmt.Errorf("remove media cache %q: %w", ent.Name(), err)
			}
			continue
		}
		removedPaths[full] = true
		removedPaths[filepath.Clean(full)] = true
		if isFile {
			bytesFreed += size
			filesRemoved++
		}
	}

	if st != nil {
		if _, err := st.ClearCachedMediaAssetsByPaths(ctx, removedPaths); err != nil {
			invalidateMediaDirCache(mediaDir)
			return control.AccountStorageCleanResult{}, fmt.Errorf("reset cached media records: %w", err)
		}
	}
	invalidateMediaDirCache(mediaDir)
	if firstRemoveErr != nil {
		return control.AccountStorageCleanResult{}, firstRemoveErr
	}
	return control.AccountStorageCleanResult{
		AccountID:    accountID,
		FilesRemoved: filesRemoved,
		BytesFreed:   bytesFreed,
	}, nil
}

func safeErrorText(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, douyin.ErrAuthExpired):
		return "auth_expired: 登录状态已失效"
	case errors.Is(err, auth.ErrNotConfigured):
		return "unconfigured: 未配置登录凭据"
	case errors.Is(err, auth.ErrAccountMismatch), errors.Is(err, store.ErrAccountMismatch):
		return "account_uid_mismatch: 凭据与账号不一致"
	case errors.Is(err, douyin.ErrDegraded):
		return "unavailable: 上游接口暂时不可用"
	default:
		return err.Error()
	}
}
