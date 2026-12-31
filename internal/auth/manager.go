package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/fsutil"
)

// BoundUIDValidator validates candidate credentials against upstream/bound_uid rules and returns the verified UID.
// Implementations MUST be read-only with respect to local account_meta binding so aborted/failed saves
// never leave dirty bindings behind.
// Return ErrAccountMismatch (or wrap it) if the credential belongs to a different Douyin account.
type BoundUIDValidator func(ctx context.Context, creds *Credentials) (uid string, err error)

// BoundUIDCommitter persists bound account metadata strictly inside the locked commit phase
// (after daemon.lock / credentials.lock are held and before credentials.json is written).
type BoundUIDCommitter func(ctx context.Context, uid string) error

// Option configures a Manager.
type Option func(*Manager)

// WithValidator configures the read-only bound_uid / liveness validator invoked at the single load/save boundary.
func WithValidator(v BoundUIDValidator) Option {
	return func(m *Manager) { m.validator = v }
}

// WithCommitter configures the commit hook invoked while holding both credentials.lock and (offline) daemon.lock.
func WithCommitter(c BoundUIDCommitter) Option {
	return func(m *Manager) { m.committer = c }
}

// WithDebounce configures the debounce interval for flushing absorbed Set-Cookie updates to disk.
func WithDebounce(d time.Duration) Option {
	return func(m *Manager) {
		if d > 0 {
			m.debounce = d
		}
	}
}

// WithClock overrides the clock used for timestamps (for deterministic tests).
func WithClock(fn func() time.Time) Option {
	return func(m *Manager) {
		if fn != nil {
			m.now = fn
		}
	}
}

// Manager provides the single load and write entrypoint for Douyin credentials and owns the thread-safe CookieJar.
// Lock hierarchy (strictly enforced to prevent deadlocks): credentials.lock -> m.mu -> jar.mu.
type Manager struct {
	dataDir   string
	validator BoundUIDValidator
	committer BoundUIDCommitter
	debounce  time.Duration
	now       func() time.Time

	closed  atomic.Bool
	flushMu sync.Mutex
	flushWg sync.WaitGroup

	mu      sync.RWMutex
	epoch   uint64
	current *Credentials
	jar     *CookieJar
}

// NewManager creates a credentials Manager rooted at dataDir.
func NewManager(dataDir string, opts ...Option) *Manager {
	m := &Manager{
		dataDir:  dataDir,
		debounce: 2 * time.Second,
		now:      func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	m.jar = newCookieJar(m)
	return m
}

// DataDir returns the manager's data directory.
func (m *Manager) DataDir() string { return m.dataDir }

// CredentialsPath returns the path to credentials.json.
func (m *Manager) CredentialsPath() string {
	return filepath.Join(m.dataDir, CredentialsFileName)
}

// Current returns a deep copy of the currently loaded credentials (or nil if none).
func (m *Manager) Current() *Credentials {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.current.Clone()
}

// Jar returns the thread-safe http.CookieJar backed by this Manager.
func (m *Manager) Jar() http.CookieJar {
	return m.jar
}

// Close stops any pending debounce timers, prevents future debounced flushes,
// and waits for any already-running debounced FlushPending callback to finish.
func (m *Manager) Close() error {
	m.flushMu.Lock()
	m.closed.Store(true)
	m.flushMu.Unlock()
	m.jar.stopTimer()
	m.flushWg.Wait()
	return nil
}

// EffectiveSessionID returns the live sessionid currently active in the CookieJar
// (including absorbed Set-Cookie updates not yet flushed to disk), falling back to
// Current().Cookies["sessionid"] if the jar has none.
func (m *Manager) EffectiveSessionID() string {
	if m == nil {
		return ""
	}
	if m.jar != nil {
		if sess := m.jar.sessionID(); sess != "" {
			return sess
		}
	}
	if c := m.Current(); c != nil {
		return strings.TrimSpace(c.Cookies["sessionid"])
	}
	return ""
}

func (m *Manager) runDebouncedFlush() {
	m.flushMu.Lock()
	if m.closed.Load() {
		m.flushMu.Unlock()
		return
	}
	m.flushWg.Add(1)
	m.flushMu.Unlock()
	defer m.flushWg.Done()

	_, _ = m.FlushPending(context.Background())
}

// RemoveCredentialsLocked deletes credentials.json inside accountDir while holding
// credentials.lock so deletion is strictly serialized against any in-flight write-back.
// Missing account directories or missing credentials.json are ignored.
// Does NOT chmod accountDir so read-only directory errors fail closed.
func RemoveCredentialsLocked(ctx context.Context, accountDir string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := os.Stat(accountDir); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("auth: stat account dir: %w", err)
	}
	lockPath := filepath.Join(accountDir, CredentialsLockName)
	f, err := openLockFile(lockPath)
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

	credPath := filepath.Join(accountDir, CredentialsFileName)
	if err := os.Remove(credPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("auth: remove credentials file: %w", err)
	}
	return nil
}

// ReloadFromDisk refreshes in-memory credentials and CookieJar from credentials.json under
// credentials.lock without performing upstream network validation. If credentials.json does
// not exist, in-memory credentials are cleared and ErrNotConfigured is returned.
func (m *Manager) ReloadFromDisk(ctx context.Context) (*Credentials, error) {
	var loaded *Credentials
	err := WithCredentialsLockContext(ctx, m.dataDir, func() error {
		disk, rerr := readCredentialsFile(m.CredentialsPath())
		if errors.Is(rerr, ErrNotConfigured) {
			m.mu.Lock()
			m.epoch++
			m.current = nil
			m.jar.syncFromCredentials(m.epoch, nil)
			m.mu.Unlock()
			return ErrNotConfigured
		}
		if rerr != nil {
			return rerr
		}
		if !disk.HasSessionID() {
			return ErrMissingSessionID
		}
		if sg, err := ParseSIDGuard(disk.Cookies["sid_guard"]); err == nil {
			disk.SIDGuard = sg
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.current != nil && m.current.BoundUID != "" && disk.BoundUID != "" && m.current.BoundUID != disk.BoundUID {
			return ErrAccountMismatch
		}
		m.epoch++
		m.current = disk.Clone()
		m.jar.syncFromCredentials(m.epoch, disk)
		loaded = disk.Clone()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return loaded, nil
}

func (m *Manager) currentEpoch() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.epoch
}

// Load is the single credential load entrypoint. It reads credentials.json under credentials.lock
// (tightening permissions to 0600), runs bound_uid validation if configured, and publishes into
// memory/Jar. If disk advances concurrently during validation, Load retries up to 3 times against
// the latest snapshot and returns ErrConcurrentModification if contention persists.
func (m *Manager) Load(ctx context.Context) (*Credentials, error) {
	const maxLoadAttempts = 3
	for range maxLoadAttempts {
		startEpoch := m.currentEpoch()

		var disk *Credentials
		err := WithCredentialsLockContext(ctx, m.dataDir, func() error {
			var rerr error
			disk, rerr = readCredentialsFile(m.CredentialsPath())
			return rerr
		})
		if err != nil {
			return nil, err
		}
		if !disk.HasSessionID() {
			return nil, ErrMissingSessionID
		}
		if sg, err := ParseSIDGuard(disk.Cookies["sid_guard"]); err == nil {
			disk.SIDGuard = sg
		}
		if m.validator != nil {
			uid, err := m.validator(ctx, disk.Clone())
			if err != nil {
				// M4: Before failing on a stale snapshot's validation error, check if disk
				// generation has already advanced (e.g. concurrent UpdateAccount/AddAccount).
				if ctx.Err() == nil {
					var diskAdvanced bool
					_ = WithCredentialsLockContext(ctx, m.dataDir, func() error {
						diskNow, rerr := readCredentialsFile(m.CredentialsPath())
						if rerr == nil && diskNow.Generation != disk.Generation {
							diskAdvanced = true
						}
						return nil
					})
					if diskAdvanced {
						continue
					}
				}
				return nil, err
			}
			if disk.BoundUID != "" && uid != "" && disk.BoundUID != uid {
				return nil, ErrAccountMismatch
			}
			if disk.BoundUID == "" && uid != "" {
				disk.BoundUID = uid
			}
		}

		var published *Credentials
		var needRetry bool
		err = WithCredentialsLockContext(ctx, m.dataDir, func() error {
			diskNow, rerr := readCredentialsFile(m.CredentialsPath())
			if rerr != nil {
				return rerr
			}
			if diskNow.Generation != disk.Generation {
				needRetry = true
				return nil
			}
			if m.committer != nil && disk.BoundUID != "" {
				if cerr := m.committer(ctx, disk.BoundUID); cerr != nil {
					return cerr
				}
			}
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.epoch != startEpoch {
				// A concurrent Clear/Save/Load already advanced state; never resurrect cleared state.
				if m.current == nil {
					return ErrNotConfigured
				}
				if m.current.Generation == diskNow.Generation {
					published = m.current.Clone()
					return nil
				}
				needRetry = true
				return nil
			}
			m.epoch++
			m.current = disk.Clone()
			m.jar.syncFromCredentials(m.epoch, disk)
			published = disk.Clone()
			return nil
		})
		if err != nil {
			return nil, err
		}
		if needRetry {
			continue
		}
		return published, nil
	}
	return nil, ErrConcurrentModification
}

// SavePrepared atomically writes pre-validated cookies to credentials.json (0600) under credentials.lock,
// runs afterWrite (e.g. accounts.json + DB bind), and rolls back credentials.json if afterWrite returns an error.
// On success, updates the in-memory credentials and CookieJar atomically inside credentials.lock.
func (m *Manager) SavePrepared(ctx context.Context, cookies map[string]string, boundUID string, afterWrite func(*Credentials) error) (*Credentials, error) {
	if len(cookies) == 0 || strings.TrimSpace(cookies["sessionid"]) == "" {
		return nil, ErrMissingSessionID
	}
	copied := make(map[string]string, len(cookies))
	maps.Copy(copied, cookies)
	candidate := &Credentials{
		Cookies:   copied,
		UpdatedAt: m.now(),
	}
	if sg, err := ParseSIDGuard(copied["sid_guard"]); err == nil {
		candidate.SIDGuard = sg
	}

	var saved *Credentials
	err := WithCredentialsLockContext(ctx, m.dataDir, func() error {
		prevRaw, hadPrev, disk, rerr := readCredentialsSnapshot(m.CredentialsPath())
		if rerr != nil && !errors.Is(rerr, ErrNotConfigured) {
			return rerr
		}
		var nextGen uint64 = 1
		effectiveUID := strings.TrimSpace(boundUID)
		if disk != nil {
			nextGen = disk.Generation + 1
			if disk.BoundUID != "" && effectiveUID != "" && disk.BoundUID != effectiveUID {
				return ErrAccountMismatch
			}
			if effectiveUID == "" {
				effectiveUID = disk.BoundUID
			}
		}
		candidate.Generation = nextGen
		candidate.BoundUID = effectiveUID
		candidate.UpdatedAt = m.now()

		if err := writeCredentialsAtomic(m.CredentialsPath(), candidate); err != nil {
			return err
		}
		if afterWrite != nil {
			if cerr := afterWrite(candidate.Clone()); cerr != nil {
				rollbackCredentialsFile(m.CredentialsPath(), prevRaw, hadPrev)
				return cerr
			}
		}
		saved = candidate.Clone()
		m.mu.Lock()
		m.epoch++
		m.current = saved.Clone()
		m.jar.syncFromCredentials(m.epoch, saved)
		m.mu.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}

// InspectCredentialsReadOnly reads credentials.json in strict read-only mode without creating lock files
// or changing permissions, so offline diagnostics work cleanly inside 0500 read-only directories.
func InspectCredentialsReadOnly(path string) (*Credentials, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotConfigured
		}
		return nil, errors.New("auth: read credentials file failed")
	}
	var creds Credentials
	if err := json.Unmarshal(data, &creds); err != nil {
		return nil, fmt.Errorf("auth: corrupt credentials file: %w", ErrInvalidInput)
	}
	if creds.Cookies == nil {
		creds.Cookies = make(map[string]string)
	}
	if sg, err := ParseSIDGuard(creds.Cookies["sid_guard"]); err == nil {
		creds.SIDGuard = sg
	}
	return &creds, nil
}

// Clear removes credentials.json under credentials.lock and atomically clears in-memory state & CookieJar.
func (m *Manager) Clear(ctx context.Context) error {
	return WithCredentialsLockContext(ctx, m.dataDir, func() error {
		if err := os.Remove(m.CredentialsPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("auth: remove credentials file: %w", err)
		}
		m.mu.Lock()
		m.epoch++
		m.current = nil
		m.jar.syncFromCredentials(m.epoch, nil)
		m.mu.Unlock()
		return nil
	})
}

// FlushPending flushes any pending Set-Cookie updates absorbed by CookieJar to disk.
// While holding credentials.lock, it compares the disk generation with the snapshot generation:
// if mismatched, pending updates are discarded and credentials are reloaded via the single Load entrypoint.
// Returns reloaded=true when a conflict triggered a reload.
func (m *Manager) FlushPending(ctx context.Context) (bool, error) {
	startEpoch := m.currentEpoch()
	pendingUpdates, snapshotGen, dirty := m.jar.takePending()
	if !dirty {
		return false, nil
	}

	var conflict bool
	err := WithCredentialsLockContext(ctx, m.dataDir, func() error {
		disk, rerr := readCredentialsFile(m.CredentialsPath())
		if errors.Is(rerr, ErrNotConfigured) {
			conflict = true
			return nil
		}
		if rerr != nil {
			return rerr
		}
		if disk.Generation != snapshotGen {
			conflict = true
			return nil
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.epoch != startEpoch {
			conflict = true
			return nil
		}
		merged := disk.Clone()
		for k, v := range pendingUpdates {
			if v == "" {
				if k != "sessionid" {
					delete(merged.Cookies, k)
				}
			} else {
				merged.Cookies[k] = v
			}
		}
		if sg, err := ParseSIDGuard(merged.Cookies["sid_guard"]); err == nil {
			merged.SIDGuard = sg
		}
		merged.Generation = disk.Generation + 1
		merged.UpdatedAt = m.now()
		if err := writeCredentialsAtomic(m.CredentialsPath(), merged); err != nil {
			return err
		}
		m.epoch++
		m.current = merged.Clone()
		m.jar.syncFromCredentials(m.epoch, merged)
		return nil
	})
	if err != nil {
		return false, err
	}
	if conflict {
		if _, lerr := m.Load(ctx); lerr != nil && !errors.Is(lerr, ErrNotConfigured) {
			return false, lerr
		} else if errors.Is(lerr, ErrNotConfigured) {
			// Only clear memory if still at startEpoch (do not clobber a newer Save).
			m.mu.Lock()
			if m.epoch == startEpoch {
				m.epoch++
				m.current = nil
				m.jar.syncFromCredentials(m.epoch, nil)
			}
			m.mu.Unlock()
		}
		return true, nil
	}
	return false, nil
}

func readCredentialsFile(path string) (*Credentials, error) {
	st, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotConfigured
		}
		return nil, errors.New("auth: stat credentials file failed")
	}
	if st.Mode().Perm() != 0o600 {
		if err := os.Chmod(path, 0o600); err != nil {
			return nil, errors.New("auth: tighten credentials file permissions to 0600 failed")
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotConfigured
		}
		return nil, errors.New("auth: read credentials file failed")
	}
	var creds Credentials
	if err := json.Unmarshal(data, &creds); err != nil {
		return nil, fmt.Errorf("auth: corrupt credentials file: %w", ErrInvalidInput)
	}
	if creds.Cookies == nil {
		creds.Cookies = make(map[string]string)
	}
	return &creds, nil
}

func readCredentialsSnapshot(path string) (raw []byte, existed bool, creds *Credentials, err error) {
	data, rerr := os.ReadFile(path)
	if rerr != nil {
		if errors.Is(rerr, os.ErrNotExist) {
			return nil, false, nil, ErrNotConfigured
		}
		return nil, false, nil, errors.New("auth: read credentials file failed")
	}
	parsed, perr := readCredentialsFile(path)
	if perr != nil {
		return data, true, nil, perr
	}
	return data, true, parsed, nil
}

func rollbackCredentialsFile(path string, prevRaw []byte, hadPrev bool) {
	if !hadPrev {
		_ = os.Remove(path)
		return
	}
	_ = writeRawAtomic(path, prevRaw)
}

func writeCredentialsAtomic(path string, creds *Credentials) error {
	payload, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return fmt.Errorf("auth: marshal credentials: %w", err)
	}
	payload = append(payload, '\n')
	return writeRawAtomic(path, payload)
}

func writeRawAtomic(path string, payload []byte) error {
	if err := fsutil.WriteFileAtomic(path, payload, 0o600, ".credentials-*.tmp", true); err != nil {
		return fmt.Errorf("auth: %w", err)
	}
	return nil
}

// CookieJar is a thread-safe http.CookieJar scoped strictly to douyin.com that absorbs
// Set-Cookie updates and triggers generation-checked debounced flushes.
type CookieJar struct {
	mgr *Manager

	mu         sync.RWMutex
	epoch      uint64
	generation uint64
	cookies    map[string]string
	pending    map[string]string
	dirty      bool
	flushTimer *time.Timer
}

func newCookieJar(mgr *Manager) *CookieJar {
	return &CookieJar{
		mgr:     mgr,
		cookies: make(map[string]string),
		pending: make(map[string]string),
	}
}

// SnapshotJar returns a per-request http.CookieJar pinned to the current monotonic (epoch, generation).
// Any Set-Cookie received after the Manager clears or advances to a newer credential snapshot is
// discarded before entering the shared CookieJar or disk, even if disk generation resets to 1 after Clear.
func (j *CookieJar) SnapshotJar() http.CookieJar {
	j.mu.RLock()
	epoch := j.epoch
	gen := j.generation
	snap := make(map[string]string, len(j.cookies))
	maps.Copy(snap, j.cookies)
	j.mu.RUnlock()
	return &scopedCookieJar{
		parent:  j,
		epoch:   epoch,
		gen:     gen,
		cookies: snap,
	}
}

type scopedCookieJar struct {
	parent  *CookieJar
	epoch   uint64
	gen     uint64
	mu      sync.RWMutex
	cookies map[string]string
}

func (s *scopedCookieJar) Cookies(u *url.URL) []*http.Cookie {
	if u == nil || !IsDouyinDomain(u.Hostname()) {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sortedHTTPCookies(s.cookies)
}

func (s *scopedCookieJar) SetCookies(u *url.URL, cookies []*http.Cookie) {
	if s.gen == 0 || s.epoch == 0 || u == nil || !IsDouyinDomain(u.Hostname()) || len(cookies) == 0 {
		return
	}
	if s.parent.SetCookiesForSnapshot(s.epoch, s.gen, u, cookies) {
		s.mu.Lock()
		for _, c := range cookies {
			if c == nil || c.Name == "" {
				continue
			}
			if c.Domain != "" && !IsDouyinDomain(c.Domain) {
				continue
			}
			name := strings.TrimSpace(c.Name)
			val := strings.TrimSpace(c.Value)
			if c.MaxAge < 0 {
				if name != "sessionid" {
					delete(s.cookies, name)
				}
			} else if val != "" {
				s.cookies[name] = val
			}
		}
		s.mu.Unlock()
	}
}

func (j *CookieJar) syncFromCredentials(epoch uint64, creds *Credentials) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.flushTimer != nil {
		j.flushTimer.Stop()
		j.flushTimer = nil
	}
	j.epoch = epoch
	j.cookies = make(map[string]string)
	j.pending = make(map[string]string)
	j.dirty = false
	if creds == nil {
		j.generation = 0
		return
	}
	j.generation = creds.Generation
	maps.Copy(j.cookies, creds.Cookies)
}

func (j *CookieJar) stopTimer() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.flushTimer != nil {
		j.flushTimer.Stop()
		j.flushTimer = nil
	}
}

func (j *CookieJar) takePending() (map[string]string, uint64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.flushTimer != nil {
		j.flushTimer.Stop()
		j.flushTimer = nil
	}
	if !j.dirty || len(j.pending) == 0 {
		return nil, j.generation, false
	}
	updates := make(map[string]string, len(j.pending))
	maps.Copy(updates, j.pending)
	gen := j.generation
	j.pending = make(map[string]string)
	j.dirty = false
	return updates, gen, true
}

// SetCookies absorbs Set-Cookie responses from douyin.com hosts for the current generation.
func (j *CookieJar) SetCookies(u *url.URL, cookies []*http.Cookie) {
	j.applySetCookies(0, 0, false, false, u, cookies)
}

// SetCookiesForSnapshot absorbs Set-Cookie responses ONLY if both monotonic epoch and generation match.
// Returns true if accepted, false if dropped as stale.
func (j *CookieJar) SetCookiesForSnapshot(expectedEpoch, expectedGen uint64, u *url.URL, cookies []*http.Cookie) bool {
	return j.applySetCookies(expectedEpoch, expectedGen, true, true, u, cookies)
}

func (j *CookieJar) applySetCookies(expectedEpoch, expectedGen uint64, checkEpoch, checkGen bool, u *url.URL, cookies []*http.Cookie) bool {
	if u == nil || !IsDouyinDomain(u.Hostname()) || len(cookies) == 0 {
		return false
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.generation == 0 {
		return false
	}
	if checkEpoch && j.epoch != expectedEpoch {
		return false
	}
	if checkGen && j.generation != expectedGen {
		return false
	}
	changed := false
	for _, c := range cookies {
		if c == nil || c.Name == "" {
			continue
		}
		if c.Domain != "" && !IsDouyinDomain(c.Domain) {
			continue
		}
		name := strings.TrimSpace(c.Name)
		val := strings.TrimSpace(c.Value)
		if c.MaxAge < 0 {
			if name == "sessionid" {
				continue
			}
			if _, ok := j.cookies[name]; ok {
				delete(j.cookies, name)
				j.pending[name] = ""
				changed = true
			}
			continue
		}
		if val == "" {
			continue
		}
		if j.cookies[name] != val {
			j.cookies[name] = val
			j.pending[name] = val
			changed = true
		}
	}
	if !changed {
		return true
	}
	j.dirty = true
	if j.mgr.closed.Load() {
		return true
	}
	debounce := j.mgr.debounce
	if j.flushTimer != nil {
		j.flushTimer.Stop()
	}
	j.flushTimer = time.AfterFunc(debounce, func() {
		j.mgr.runDebouncedFlush()
	})
	return true
}

func (j *CookieJar) sessionID() string {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return strings.TrimSpace(j.cookies["sessionid"])
}

// Cookies returns stored cookies only for douyin.com and its subdomains.
func (j *CookieJar) Cookies(u *url.URL) []*http.Cookie {
	if u == nil || !IsDouyinDomain(u.Hostname()) {
		return nil
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	return sortedHTTPCookies(j.cookies)
}

func sortedHTTPCookies(m map[string]string) []*http.Cookie {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*http.Cookie, 0, len(keys))
	for _, k := range keys {
		out = append(out, &http.Cookie{Name: k, Value: m[k]})
	}
	return out
}
