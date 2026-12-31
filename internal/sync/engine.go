package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"strconv"
	"strings"
	stdsync "sync"
	"sync/atomic"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

var (
	diagURLRe          = regexp.MustCompile(`(?i)(?:https?|wss?)://[^\s"'<>()]+`)
	diagCookieHeaderRe = regexp.MustCompile(`(?i)\bCookie\s*:\s*[^\r\n]+`)
	diagAuthHeaderRe   = regexp.MustCompile(`(?i)\bAuthorization\s*:\s*[^\r\n,;]+`)
	diagSecretRe       = regexp.MustCompile(`(?i)\b(sessionid|sid_tt|sid_guard|uid_tt|cookie|authorization|token|skey|x-signature|signature|sig|a_bogus|mstoken|access_key)\s*[:=]\s*(?:"[^"]*"|'[^']*'|[^\s,;)"'&]+)`)
)

func sanitizeDiagnosticError(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	s = diagURLRe.ReplaceAllString(s, "<redacted-url>")
	s = diagCookieHeaderRe.ReplaceAllString(s, "Cookie: <redacted>")
	s = diagAuthHeaderRe.ReplaceAllString(s, "Authorization: <redacted>")
	s = diagSecretRe.ReplaceAllString(s, "<redacted>")
	s = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s)
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}

var inboxes = []uint64{0, 2}

type backoffState struct {
	delay  time.Duration
	nextAt time.Time
}

func (b *backoffState) allow(now time.Time) bool {
	return b.nextAt.IsZero() || !now.Before(b.nextAt)
}

func (b *backoffState) bump(initial, maxDelay time.Duration) {
	if b.delay <= 0 {
		b.delay = initial
	} else {
		b.delay = min(b.delay*2, maxDelay)
	}
}

func (b *backoffState) recordFailure(now time.Time, initial, maxDelay time.Duration) {
	b.bump(initial, maxDelay)
	b.nextAt = now.Add(b.delay)
}

func (b *backoffState) recordSuccess(now time.Time, nextInterval time.Duration) {
	b.delay = 0
	if nextInterval > 0 {
		b.nextAt = now.Add(nextInterval)
	} else {
		b.nextAt = time.Time{}
	}
}

func (b *backoffState) reset() {
	b.delay = 0
	b.nextAt = time.Time{}
}

type pageBatch struct {
	msgs           []store.Message
	pendingFPs     []committedFPItem
	evictFPs       []string
	secUIDs        map[string]struct{}
	maxTS          int64
	maxID          string
	minTS          int64
	minCreatedAtUS int64
}

type cachedTicket struct {
	ticket string
	epoch  uint64
}

type pendingHeadCatchUp struct {
	pageBatch
	nextCursor      uint64
	startDirtyEpoch uint64 // M1: detect newer cmd=200 dirty signals arriving during multi-round catch-up
	suppressCreated bool   // M4: carry long-outage suppression across multi-round catch-up
}

// Engine coordinates dual-source Douyin synchronization (cmd=200 signal wakeups + cmd=301
// authoritative timeline + N4 proactive sweep + C1 targeted recall + M10 event isolation + R3 error recovery).
type Engine struct {
	cfg Config

	mu                    stdsync.Mutex
	authState             string
	lastError             string
	lastSyncAt            time.Time
	outageRecovering      bool // M4: stays true across retries/multi-round catch-up until recovery completes
	outagePollDone        bool
	outageSweepDone       bool
	pollBO                backoffState
	sweepBO               backoffState
	metaBO                backoffState // Opus A1: independent exponential backoff for cmd=610 / im/user/info
	spotlightBO           backoffState // Opus A1: independent exponential backoff for SpotlightRelations
	lastSpotlightAt       time.Time
	selfID                string
	selfProfile           *douyin.UserProfile
	selfPublished         bool
	seededLastSyncAt      bool
	label                 string
	identityEpoch         uint64
	verifiedIdentityEpoch uint64
	verifiedSessionID     string
	emojiReg              *EmojiRegistry
	emojiNextAt           time.Time
	emojiRefreshing       bool
	emojiWg               stdsync.WaitGroup

	wsConnected     atomic.Bool
	frontierCancel  context.CancelFunc
	frontierRunning bool
	frontierSelfUID string
	frontierEpoch   uint64
	frontierWg      stdsync.WaitGroup

	pushMu            stdsync.Mutex
	pushConvSeq       map[string]uint64
	pushSeqCounter    uint64
	pushNeedsFullPoll bool
	pushWakeCh        chan struct{}
	pushWorkerActive  atomic.Bool
	pushWg            stdsync.WaitGroup

	ticketMu    stdsync.Mutex
	convTickets map[string]cachedTicket

	convMu          stdsync.Mutex
	convLocks       map[string]chan struct{}
	pendingCatchUps map[string]*pendingHeadCatchUp
	dirtyEpoch      map[string]uint64

	fpMu            stdsync.Mutex
	committedFPs    map[string]map[string][32]byte
	fpCount         int
	normalizedCount atomic.Int64

	wakeCh chan struct{}
}

// NewEngine creates a configured Sync Engine.
func NewEngine(cfg Config) *Engine {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.WSFallbackPollInterval <= 0 {
		cfg.WSFallbackPollInterval = DefaultWSFallbackPollInterval
	}
	if cfg.PollInterval < MinPollInterval && cfg.Now == nil {
		// Enforce MinPollInterval lower bound in production; unit tests with custom clocks/intervals can run faster.
		cfg.PollInterval = MinPollInterval
	}
	if cfg.ActiveWindow <= 0 {
		cfg.ActiveWindow = DefaultActiveWindow
	}
	if cfg.ActiveSweepInterval <= 0 {
		cfg.ActiveSweepInterval = DefaultActiveSweepInterval
	}
	if cfg.IdleSweepInterval <= 0 {
		cfg.IdleSweepInterval = DefaultIdleSweepInterval
	}
	if cfg.GroupMetaRefreshInterval <= 0 {
		cfg.GroupMetaRefreshInterval = DefaultGroupMetaRefreshInterval
	}
	if cfg.EmojiRefreshInterval <= 0 {
		cfg.EmojiRefreshInterval = DefaultEmojiRefreshInterval
	}
	if cfg.OutageThreshold <= 0 {
		cfg.OutageThreshold = DefaultOutageThreshold
	}
	if cfg.AuthProbeInterval <= 0 {
		cfg.AuthProbeInterval = DefaultAuthProbeInterval
	}
	if cfg.DegradedInitialBackoff <= 0 {
		cfg.DegradedInitialBackoff = DefaultDegradedInitialBackoff
	}
	if cfg.DegradedMaxBackoff <= 0 {
		cfg.DegradedMaxBackoff = DefaultDegradedMaxBackoff
	}
	if cfg.HeadCatchUpMaxPages <= 0 {
		cfg.HeadCatchUpMaxPages = DefaultHeadCatchUpMaxPages
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}

	initialState := StateUnconfigured
	if cfg.Auth != nil && cfg.Auth.Current() != nil && cfg.Auth.Current().HasSessionID() {
		initialState = StateReady
	}

	emojiReg := cfg.EmojiRegistry
	if emojiReg == nil {
		emojiReg = NewEmojiRegistry(cfg.Store)
	}

	return &Engine{
		cfg:             cfg,
		authState:       initialState,
		label:           strings.TrimSpace(cfg.Label),
		emojiReg:        emojiReg,
		pushConvSeq:     make(map[string]uint64),
		pushWakeCh:      make(chan struct{}, 1),
		convTickets:     make(map[string]cachedTicket),
		convLocks:       make(map[string]chan struct{}),
		pendingCatchUps: make(map[string]*pendingHeadCatchUp),
		dirtyEpoch:      make(map[string]uint64),
		committedFPs:    make(map[string]map[string][32]byte),
		wakeCh:          make(chan struct{}, 1),
	}
}

// SetLabel updates the optional account label used for channel display names.
func (e *Engine) SetLabel(label string) {
	e.mu.Lock()
	e.label = strings.TrimSpace(label)
	e.mu.Unlock()
}

// lockConv acquires the per-conversation semaphore while respecting ctx cancellation/deadline (M8).
func (e *Engine) lockConv(ctx context.Context, convID string) (func(), error) {
	e.convMu.Lock()
	sem, ok := e.convLocks[convID]
	if !ok {
		sem = make(chan struct{}, 1)
		e.convLocks[convID] = sem
	}
	e.convMu.Unlock()

	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *Engine) resetAllBackoffsLocked() {
	e.pollBO.reset()
	e.sweepBO.reset()
	e.metaBO.reset()
	e.spotlightBO.reset()
}

func (e *Engine) clearIdentityLocked(bumpEpoch bool) {
	e.selfID = ""
	e.selfProfile = nil
	e.verifiedSessionID = ""
	if bumpEpoch {
		e.identityEpoch++
	}
}

// NotifyCredentialsChanged signals the run loop to immediately re-evaluate credentials and resume sync.
// Always invalidates cached self identity so the next sync cycle re-verifies account ownership via ProfileSelf (M1).
func (e *Engine) NotifyCredentialsChanged() {
	e.mu.Lock()
	e.clearIdentityLocked(true)
	if e.cfg.Auth == nil || e.cfg.Auth.Current() == nil || !e.cfg.Auth.Current().HasSessionID() {
		e.authState = StateUnconfigured
		e.lastError = ""
		e.resetAllBackoffsLocked()
	} else if e.authState == StateUnconfigured || e.authState == StateAuthExpired || e.authState == StateDegraded {
		e.authState = StateReady
		e.lastError = ""
		e.resetAllBackoffsLocked()
	} else {
		e.metaBO.reset()
		e.spotlightBO.reset()
	}
	e.clearConvTicketsLocked()
	e.mu.Unlock()
	e.ResetMessageFingerprintCache()
	if fc, ok := e.cfg.Client.(FrontierClient); ok {
		fc.ResetFrontier()
	}

	select {
	case e.wakeCh <- struct{}{}:
	default:
	}
	select {
	case e.pushWakeCh <- struct{}{}:
	default:
	}
}

// ResetPublishedSelf forces channel.updated(selfID) to be emitted again (e.g. after reconnect).
func (e *Engine) ResetPublishedSelf() {
	e.mu.Lock()
	e.selfPublished = false
	e.mu.Unlock()
}

// IsBootstrapped reports whether both cmd=200 inbox cursors have completed initial bootstrap.
func (e *Engine) IsBootstrapped(ctx context.Context) bool {
	ok, err := e.inboxesInitialized(ctx)
	return err == nil && ok
}

// PollBackoff returns the current cmd=200 fast-path backoff duration.
func (e *Engine) PollBackoff() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pollBO.delay
}

// SweepBackoff returns the current cmd=301 N4 sweep backoff duration.
func (e *Engine) SweepBackoff() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sweepBO.delay
}

// Run drives the periodic fast-path poll, N4 sweep, R3 decoupled degraded backoff, 30-minute auth_expired low-freq probe,
// Frontier WebSocket real-time push wakeup, and non-blocking 24h official inline emoji catalog refresh.
func (e *Engine) Run(ctx context.Context) error {
	pushCtx, pushCancel := context.WithCancel(ctx)
	e.pushWorkerActive.Store(true)
	e.pushWg.Add(1)
	go func() {
		defer e.pushWg.Done()
		defer e.pushWorkerActive.Store(false)
		e.runPushWorker(pushCtx)
	}()
	defer func() {
		pushCancel()
		e.pushWg.Wait()
	}()
	defer e.stopFrontier()
	defer e.emojiWg.Wait()
	e.maybeTriggerEmojiRefresh(ctx, e.cfg.Now())
	for {
		delay := e.stepLoop(ctx)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-e.wakeCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (e *Engine) effectivePollInterval() time.Duration {
	if e.wsConnected.Load() && e.cfg.WSFallbackPollInterval > e.cfg.PollInterval {
		return e.cfg.WSFallbackPollInterval
	}
	return e.cfg.PollInterval
}

func (e *Engine) enqueuePushConv(convID string) {
	convID = strings.TrimSpace(convID)
	e.pushMu.Lock()
	if convID != "" {
		if _, exists := e.pushConvSeq[convID]; exists || len(e.pushConvSeq) < 256 {
			e.pushSeqCounter++
			e.pushConvSeq[convID] = e.pushSeqCounter
		} else {
			e.pushNeedsFullPoll = true
		}
	} else {
		e.pushNeedsFullPoll = true
	}
	needFull := e.pushNeedsFullPoll
	e.pushMu.Unlock()

	if convID != "" {
		select {
		case e.pushWakeCh <- struct{}{}:
		default:
		}
	}
	if needFull || !e.pushWorkerActive.Load() {
		select {
		case e.wakeCh <- struct{}{}:
		default:
		}
	}
}

func (e *Engine) consumePushFullPoll() bool {
	e.pushMu.Lock()
	defer e.pushMu.Unlock()
	full := e.pushNeedsFullPoll
	e.pushNeedsFullPoll = false
	return full
}

func (e *Engine) runPushWorker(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		waitDelay := e.processQueuedPushConvs(ctx)
		if waitDelay > 0 {
			timer := time.NewTimer(waitDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-e.pushWakeCh:
				timer.Stop()
			case <-timer.C:
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-e.pushWakeCh:
		}
	}
}

// processQueuedPushConvs drains queued known-conversation Frontier pushes via cmd=301 without
// dropping unprocessed conversations on backoff or transient error (M13).
// Returns >0 when waiting on sweepBO backoff before retrying preserved conversations.
func (e *Engine) processQueuedPushConvs(ctx context.Context) time.Duration {
	type queuedConv struct {
		id  string
		seq uint64
	}
	e.pushMu.Lock()
	if len(e.pushConvSeq) == 0 {
		e.pushMu.Unlock()
		return 0
	}
	items := make([]queuedConv, 0, len(e.pushConvSeq))
	for cid, seq := range e.pushConvSeq {
		items = append(items, queuedConv{id: cid, seq: seq})
	}
	e.pushMu.Unlock()

	if !e.hasCredentials() || e.currentState() == StateAuthExpired {
		return 0
	}

	now := e.cfg.Now()
	e.mu.Lock()
	if e.sweepBO.delay > 0 && now.Before(e.sweepBO.nextAt) {
		wait := e.sweepBO.nextAt.Sub(now)
		e.mu.Unlock()
		return wait
	}
	e.mu.Unlock()

	attemptedRecalls := make(map[string]struct{})
	for _, item := range items {
		if ctx.Err() != nil {
			return 0
		}
		conv, err := e.cfg.Store.GetConversation(ctx, item.id)
		if err != nil || conv == nil || conv.ShortID <= 0 {
			e.pushMu.Lock()
			if e.pushConvSeq[item.id] == item.seq {
				delete(e.pushConvSeq, item.id)
			}
			e.pushNeedsFullPoll = true
			e.pushMu.Unlock()
			select {
			case e.wakeCh <- struct{}{}:
			default:
			}
			continue
		}

		emitCreated := !e.shouldSuppressCreated(ctx)
		if _, err := e.catchUpConversationHead(ctx, *conv, emitCreated, true, false, attemptedRecalls); err != nil {
			e.handlePathError(ctx, "sweep", err)
			if e.currentState() == StateAuthExpired {
				return 0
			}
			e.mu.Lock()
			wait := e.sweepBO.delay
			if wait > 0 {
				e.sweepBO.nextAt = e.cfg.Now().Add(wait)
			}
			e.mu.Unlock()
			return wait
		}

		e.pushMu.Lock()
		if e.pushConvSeq[item.id] == item.seq {
			delete(e.pushConvSeq, item.id)
		}
		e.pushMu.Unlock()

		e.mu.Lock()
		if e.sweepBO.delay > 0 {
			e.sweepBO.delay = 0
			if e.pollBO.delay == 0 && e.authState == StateDegraded {
				e.authState = StateReady
				e.lastError = ""
			}
		}
		e.mu.Unlock()
	}

	e.pushMu.Lock()
	hasMore := len(e.pushConvSeq) > 0
	e.pushMu.Unlock()
	if hasMore {
		select {
		case e.pushWakeCh <- struct{}{}:
		default:
		}
	}
	return 0
}

func (e *Engine) ensureFrontierRunning(runCtx context.Context) {
	fc, ok := e.cfg.Client.(FrontierClient)
	if !ok || !fc.FrontierEnabled() {
		return
	}
	selfUID := e.currentSelfUID(runCtx)
	if selfUID == "" {
		return
	}

	e.mu.Lock()
	epoch := e.identityEpoch
	if e.frontierRunning && e.frontierSelfUID == selfUID && e.frontierEpoch == epoch {
		e.mu.Unlock()
		return
	}
	prevCancel := e.frontierCancel
	e.frontierCancel = nil
	e.frontierRunning = false
	e.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
		fc.ResetFrontier()
		e.frontierWg.Wait()
	}

	if runCtx.Err() != nil {
		return
	}

	fCtx, fCancel := context.WithCancel(runCtx)
	e.mu.Lock()
	if e.frontierRunning {
		e.mu.Unlock()
		fCancel()
		return
	}
	e.frontierCancel = fCancel
	e.frontierRunning = true
	e.frontierSelfUID = selfUID
	e.frontierEpoch = epoch
	e.mu.Unlock()

	e.frontierWg.Add(1)
	go func() {
		defer e.frontierWg.Done()
		defer func() {
			e.wsConnected.Store(false)
			e.mu.Lock()
			if e.frontierRunning && e.frontierSelfUID == selfUID && e.frontierEpoch == epoch {
				e.frontierRunning = false
				e.frontierCancel = nil
			}
			e.mu.Unlock()
		}()
		fc.RunFrontier(fCtx, selfUID, e.enqueuePushConv, func(connected bool) {
			prev := e.wsConnected.Swap(connected)
			if prev && !connected {
				// Reverted from WS connected -> disconnected: immediately clamp poll timer to fast interval.
				now := e.cfg.Now()
				fastNext := now.Add(e.cfg.PollInterval)
				e.mu.Lock()
				if e.pollBO.delay == 0 && e.pollBO.nextAt.After(fastNext) {
					e.pollBO.nextAt = fastNext
				}
				e.mu.Unlock()
				select {
				case e.wakeCh <- struct{}{}:
				default:
				}
			}
		})
	}()
}

func (e *Engine) stopFrontier() {
	e.mu.Lock()
	cancel := e.frontierCancel
	e.frontierCancel = nil
	e.frontierRunning = false
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if fc, ok := e.cfg.Client.(FrontierClient); ok {
		fc.ResetFrontier()
	}
	e.frontierWg.Wait()
	e.wsConnected.Store(false)
}

func (e *Engine) currentIdentityEpoch() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.identityEpoch
}

func (e *Engine) setConvTicket(convID, ticket string, expectedEpoch uint64) {
	convID = strings.TrimSpace(convID)
	ticket = strings.TrimSpace(ticket)
	if convID == "" || ticket == "" {
		return
	}
	// Lock order: e.mu -> e.ticketMu (matches NotifyCredentialsChanged) so in-flight
	// cmd=610 responses from a prior epoch can NEVER populate the new epoch's cache (R2-P1).
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.identityEpoch != expectedEpoch {
		return
	}
	e.ticketMu.Lock()
	if e.convTickets == nil {
		e.convTickets = make(map[string]cachedTicket)
	}
	e.convTickets[convID] = cachedTicket{ticket: ticket, epoch: expectedEpoch}
	e.ticketMu.Unlock()
}

func (e *Engine) getConvTicket(convID string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	epoch := e.identityEpoch
	e.ticketMu.Lock()
	defer e.ticketMu.Unlock()
	entry, ok := e.convTickets[strings.TrimSpace(convID)]
	if !ok || entry.epoch != epoch {
		return ""
	}
	return entry.ticket
}

func (e *Engine) clearConvTicketsLocked() {
	e.ticketMu.Lock()
	clear(e.convTickets)
	e.ticketMu.Unlock()
}

func (e *Engine) stepLoop(ctx context.Context) time.Duration {
	if !e.hasCredentials() {
		e.stopFrontier()
		e.setState(StateUnconfigured, "")
		return e.cfg.PollInterval
	}

	e.mu.Lock()
	state := e.authState
	e.mu.Unlock()

	if state == StateAuthExpired {
		e.stopFrontier()
		// R3: Stop high-frequency polling; keep low-frequency 30m liveness probe.
		if _, err := e.ensureIdentity(ctx, true); err != nil {
			e.handlePathError(ctx, "poll", err)
			if e.currentState() == StateAuthExpired {
				return e.cfg.AuthProbeInterval
			}
			return e.PollBackoff()
		}
		// Recovered from auth_expired!
		e.clearAllDegraded()
	}

	now := e.cfg.Now()
	e.maybeTriggerEmojiRefresh(ctx, now)
	// M4: Compute and latch long-outage recovery across multi-round catch-ups and transient retries.
	cycleLongOutage := e.isLongOutage(ctx)
	e.mu.Lock()
	if cycleLongOutage && !e.outageRecovering {
		e.outageRecovering = true
		e.outagePollDone = false
		e.outageSweepDone = false
	} else if e.outageRecovering {
		cycleLongOutage = true
	}
	pollDue := e.pollBO.allow(now)
	sweepDue := e.sweepBO.allow(now)
	pollBackedOff := e.pollBO.delay > 0
	e.mu.Unlock()

	// Process Frontier pushes synchronously only when Run's dedicated push worker isn't active;
	// preserve pushNeedsFullPoll across pollBO backoff so it executes as soon as backoff expires (M13).
	if !e.pushWorkerActive.Load() {
		_ = e.processQueuedPushConvs(ctx)
		if e.currentState() == StateAuthExpired {
			return e.cfg.AuthProbeInterval
		}
	}
	if !pollBackedOff && e.consumePushFullPoll() {
		pollDue = true
	}

	var pollRanOK, sweepRanOK bool
	pollInterval := e.effectivePollInterval()

	// M3: Run cmd=200 fast-path independently; transient cmd=200 failure MUST NOT block due N4 cmd=301 sweep.
	if pollDue {
		if _, err := e.pollOnceInternal(ctx, cycleLongOutage, false); err != nil {
			if e.currentState() == StateAuthExpired {
				return e.cfg.AuthProbeInterval
			}
			e.mu.Lock()
			e.pollBO.nextAt = now.Add(e.pollBO.delay)
			e.mu.Unlock()
		} else {
			pollRanOK = true
			e.ensureFrontierRunning(ctx)
			pollInterval = e.effectivePollInterval()
			e.mu.Lock()
			e.pollBO.recordSuccess(now, pollInterval)
			if e.outageRecovering {
				e.outagePollDone = true
			}
			e.mu.Unlock()
		}
	} else {
		e.ensureFrontierRunning(ctx)
	}

	// M3: Run N4 cmd=301 proactive sweep independently with its own exponential backoff.
	if e.currentState() != StateAuthExpired && sweepDue {
		if _, err := e.sweepOnceInternal(ctx, cycleLongOutage, false); err != nil {
			if e.currentState() == StateAuthExpired {
				return e.cfg.AuthProbeInterval
			}
			e.mu.Lock()
			e.sweepBO.nextAt = now.Add(e.sweepBO.delay)
			e.mu.Unlock()
		} else {
			sweepRanOK = true
			pollInterval = e.effectivePollInterval()
			e.mu.Lock()
			e.sweepBO.recordSuccess(now, pollInterval)
			if e.outageRecovering {
				e.outageSweepDone = true
			}
			e.mu.Unlock()
		}
	}

	if e.currentState() == StateAuthExpired {
		e.stopFrontier()
		return e.cfg.AuthProbeInterval
	}

	// M4: Only clear outageRecovering and advance lastSyncAt once BOTH poll and sweep actually
	// ran & succeeded during this outage recovery (not merely skipped due to backoff) and no
	// remaining head_dirty/pending catch-ups exist.
	noPending := !e.hasPendingRecovery(ctx)
	pollInterval = e.effectivePollInterval()

	e.mu.Lock()
	if e.outageRecovering {
		if e.outagePollDone && e.outageSweepDone && e.pollBO.delay == 0 && e.sweepBO.delay == 0 && noPending {
			e.outageRecovering = false
			e.outagePollDone = false
			e.outageSweepDone = false
			e.lastSyncAt = now
			e.seededLastSyncAt = true
		}
	} else if pollRanOK || sweepRanOK {
		e.lastSyncAt = now
		e.seededLastSyncAt = true
	}
	if e.pollBO.delay == 0 && e.sweepBO.delay == 0 && e.authState != StateAuthExpired {
		e.authState = StateReady
		e.lastError = ""
	}
	nextDelay := pollInterval
	for _, t := range []time.Time{e.pollBO.nextAt, e.sweepBO.nextAt} {
		if !t.IsZero() {
			d := max(t.Sub(now), 0)
			if d < nextDelay {
				nextDelay = d
			}
		}
	}
	e.mu.Unlock()

	if nextDelay <= 0 {
		return pollInterval
	}
	return nextDelay
}

func (e *Engine) hasPendingRecovery(ctx context.Context) bool {
	e.convMu.Lock()
	hasPending := len(e.pendingCatchUps) > 0
	e.convMu.Unlock()
	if hasPending {
		return true
	}
	if dirty, err := e.cfg.Store.ListDirtyConversations(ctx); err == nil && len(dirty) > 0 {
		return true
	}
	return false
}

// Status returns a safe, redacted diagnostic snapshot of auth, sync, and cursor state.
func (e *Engine) Status(ctx context.Context) StatusSnapshot {
	e.mu.Lock()
	snap := StatusSnapshot{
		AuthState:     e.authState,
		LastError:     e.lastError,
		DegradedDelay: max(e.pollBO.delay, e.sweepBO.delay),
	}
	if !e.lastSyncAt.IsZero() {
		snap.LastSyncAt = e.lastSyncAt.UTC().Format(time.RFC3339)
	}
	if e.selfProfile != nil {
		snap.BoundUID = e.selfProfile.UID
		snap.SecUID = e.selfProfile.SecUID
		snap.Nickname = e.selfProfile.Nickname
		snap.UniqueID = e.selfProfile.UniqueID
	}
	e.mu.Unlock()

	if e.cfg.Auth != nil {
		if creds := e.cfg.Auth.Current(); creds != nil && creds.HasSessionID() {
			if snap.BoundUID == "" {
				snap.BoundUID = creds.BoundUID
			}
			if creds.SIDGuard != nil && !creds.SIDGuard.ExpiresAt.IsZero() {
				snap.ExpiresAt = creds.SIDGuard.ExpiresAt.UTC().Format(time.RFC3339)
				rem := creds.SIDGuard.RemainingDays(e.cfg.Now())
				snap.RemainingDays = &rem
			}
		} else {
			snap.AuthState = StateUnconfigured
			snap.LastError = ""
		}
	}

	if e.cfg.Store != nil {
		if meta, err := e.cfg.Store.GetAccountMeta(ctx); err == nil && meta != nil {
			if snap.BoundUID == "" {
				snap.BoundUID = meta.BoundUID
			}
			if snap.SecUID == "" {
				snap.SecUID = meta.SecUID
			}
			if snap.Nickname == "" {
				snap.Nickname = meta.Nickname
			}
			if snap.UniqueID == "" {
				snap.UniqueID = meta.UniqueID
			}
		}
		if cursors, err := e.cfg.Store.ListSyncCursors(ctx); err == nil && len(cursors) > 0 {
			snap.InboxCursors = make(map[string]int64, len(cursors))
			for _, c := range cursors {
				snap.InboxCursors[strconv.Itoa(c.Inbox)] = c.Cursor
			}
		}
	}

	return snap
}

// SyncNow triggers an immediate cmd=200 + dirty cmd=301 synchronization cycle.
func (e *Engine) SyncNow(ctx context.Context) (SyncResult, error) {
	if !e.hasCredentials() {
		e.setState(StateUnconfigured, "")
		return SyncResult{}, auth.ErrNotConfigured
	}
	return e.PollOnce(ctx)
}

// PollOnce runs either initial Bootstrap (if inbox cursors are not yet initialized) or one
// fast-path cmd=200 poll + cmd=301 head catch-up + C1 targeted recall cycle.
func (e *Engine) PollOnce(ctx context.Context) (SyncResult, error) {
	longOutage := e.isLongOutage(ctx)
	e.mu.Lock()
	if longOutage {
		e.outageRecovering = true
	} else if e.outageRecovering {
		longOutage = true
	}
	e.mu.Unlock()
	return e.pollOnceInternal(ctx, longOutage, true)
}

func (e *Engine) pollOnceInternal(ctx context.Context, longOutage, updateSyncTimestamp bool) (SyncResult, error) {
	if !e.hasCredentials() {
		e.setState(StateUnconfigured, "")
		return SyncResult{}, auth.ErrNotConfigured
	}

	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "poll", err)
		return SyncResult{}, err
	}

	initialized, err := e.inboxesInitialized(ctx)
	if err != nil {
		return SyncResult{}, err
	}
	if !initialized {
		res, err := e.runBootstrap(ctx)
		if err != nil {
			e.handlePathError(ctx, "poll", err)
			return res, err
		}
		if updateSyncTimestamp {
			e.markPathSucceeded("poll")
		}
		return res, nil
	}

	var totalRes SyncResult
	var discoveredConvs []douyin.ConversationInfoReq
	secUIDSet := make(map[string]struct{})
	seenConv := make(map[string]struct{})
	cursorAdvanced := false
	inboxDirtyCount := 0

	for _, inbox := range inboxes {
		cursor := uint64(1)
		if sc, err := e.cfg.Store.GetSyncCursor(ctx, int(inbox)); err == nil && sc.Cursor > 0 {
			cursor = uint64(sc.Cursor)
		}

		for page := 0; page < 100; page++ {
			if _, err := e.ensureIdentity(ctx, false); err != nil {
				e.handlePathError(ctx, "poll", err)
				return totalRes, err
			}
			prevCursor := cursor
			resp, err := e.cfg.Client.GetByUser(ctx, inbox, cursor, douyin.DefaultPageLimit)
			if err != nil {
				e.handlePathError(ctx, "poll", err)
				return totalRes, err
			}
			totalRes.PagesFetched++

			nextCursor := resp.NextCursor
			if nextCursor == 0 {
				nextCursor = cursor
			}
			if resp.NextCursor > prevCursor {
				cursorAdvanced = true
			}

			disc, dirty, recalls, rawSigs, reqs, secs := e.extractInboxSignals(inbox, resp.Signals)
			inboxDirtyCount += len(dirty)
			for _, r := range reqs {
				if _, ok := seenConv[r.ConvID]; !ok {
					seenConv[r.ConvID] = struct{}{}
					discoveredConvs = append(discoveredConvs, r)
				}
			}
			for _, s := range secs {
				secUIDSet[s] = struct{}{}
			}

			if err := e.cfg.Store.ApplyInboxBatch(ctx, int(inbox), int64(nextCursor), disc, dirty, recalls, rawSigs); err != nil {
				return totalRes, err
			}
			// M1: Advance per-conversation dirtyEpoch so any in-flight multi-round catch-up
			// knows a newer signal arrived after its round-1 head snapshot.
			if len(dirty) > 0 || len(recalls) > 0 {
				e.convMu.Lock()
				for _, cid := range dirty {
					if cid != "" {
						e.dirtyEpoch[cid]++
					}
				}
				for _, sig := range recalls {
					if sig.ConvID != "" {
						e.dirtyEpoch[sig.ConvID]++
					}
				}
				e.convMu.Unlock()
			}

			if !resp.HasMore || resp.NextCursor == 0 || resp.NextCursor == cursor {
				break
			}
			cursor = resp.NextCursor
		}
	}

	// M5 + Opus A1 + M4: Recover any persisted conversations whose cmd=610/contact metadata is incomplete (meta_synced_at == 0),
	// guarded by independent metadata exponential backoff so persistent metadata errors never spin every poll tick.
	// Only reset metaBackoff when real metadata work actually ran and succeeded (and no stale 24h groups are pending).
	now := e.cfg.Now()
	if !e.isMetaBackedOff(now) {
		attempted, metaErr := e.recoverAndEnrichMetaAndUsers(ctx, discoveredConvs, secUIDSet)
		if metaErr != nil {
			if errors.Is(metaErr, douyin.ErrAuthExpired) || errors.Is(metaErr, auth.ErrAccountMismatch) {
				e.handlePathError(ctx, "poll", metaErr)
				return totalRes, metaErr
			}
			e.recordMetaFailure(now)
			// Non-auth metadata failure: keep meta_synced_at=0 for next backed-off retry and proceed with cmd=301 catch-up.
		} else if attempted && !e.hasStaleGroupsDue(ctx, now) {
			e.resetMetaBackoff()
		}
	}

	// M2: Track recall signals already anchor-attempted in this PollOnce so drainRemainingRecalls
	// never retries the exact same missed anchor twice within the same poll cycle.
	attemptedRecalls := make(map[string]struct{})

	// Catch up all head_dirty=1 conversations (including crash-recovered ones).
	dirtyConvs, err := e.cfg.Store.ListDirtyConversations(ctx)
	if err != nil {
		return totalRes, err
	}
	dirtyHandled := make(map[string]struct{}, len(dirtyConvs))
	for _, conv := range dirtyConvs {
		dirtyHandled[conv.ConvID] = struct{}{}
		// M4: Online normal/short-outage polls emit message.created even for previously empty conversations.
		emitCreated := !longOutage
		cRes, err := e.catchUpConversationHead(ctx, conv, emitCreated, true, false, attemptedRecalls)
		if err != nil {
			e.handlePathError(ctx, "poll", err)
			return totalRes, err
		}
		totalRes.ConversationsSynced++
		totalRes.MessagesInserted += cRes.MessagesInserted
		totalRes.MessagesUpdated += cRes.MessagesUpdated
		totalRes.PagesFetched += cRes.PagesFetched
	}

	// Near-realtime speedup: when any inbox cursor advanced without yielding dirty signals (bootstrapped,
	// not in long-outage recovery), run a bounded fast check of top 10 recently active conversations
	// (within ActiveWindow, ordered by last_message_time DESC, skipping any swept < 3s ago).
	if cursorAdvanced && inboxDirtyCount == 0 && len(dirtyConvs) == 0 && !longOutage {
		convs, cerr := e.cfg.Store.ListAllConversations(ctx)
		if cerr != nil {
			return totalRes, cerr
		}
		checked := 0
		for _, conv := range convs {
			if checked >= FastCheckMaxConversations {
				break
			}
			if _, already := dirtyHandled[conv.ConvID]; already {
				continue
			}
			if conv.LastMessageTime <= 0 || now.Sub(time.UnixMilli(conv.LastMessageTime)) > e.cfg.ActiveWindow {
				continue
			}
			if conv.LastSweptAt > 0 && now.Sub(time.UnixMilli(conv.LastSweptAt)) < FastCheckMinSweepInterval {
				continue
			}
			cRes, cerr := e.catchUpConversationHead(ctx, conv, true, true, false, attemptedRecalls)
			if cerr != nil {
				e.handlePathError(ctx, "poll", cerr)
				return totalRes, cerr
			}
			totalRes.ConversationsSynced += cRes.ConversationsSynced
			totalRes.MessagesInserted += cRes.MessagesInserted
			totalRes.MessagesUpdated += cRes.MessagesUpdated
			totalRes.PagesFetched += cRes.PagesFetched
			checked++
		}
	}

	// Drain any remaining pending recall signals for conversations not marked dirty (skipping ones already tried this round).
	if err := e.drainRemainingRecalls(ctx, true, attemptedRecalls); err != nil {
		e.handlePathError(ctx, "poll", err)
		return totalRes, err
	}

	seq, _ := e.cfg.Store.GetDirectorySeq(ctx)
	totalRes.DirectorySeq = seq
	if updateSyncTimestamp {
		if !e.hasPendingRecovery(ctx) {
			e.markPathSucceeded("poll")
		}
	}
	return totalRes, nil
}

// SweepOnce performs one N4 proactive fallback sweep over conversations due for a cmd=301 check.
func (e *Engine) SweepOnce(ctx context.Context) (SyncResult, error) {
	longOutage := e.isLongOutage(ctx)
	e.mu.Lock()
	if longOutage {
		e.outageRecovering = true
	} else if e.outageRecovering {
		longOutage = true
	}
	e.mu.Unlock()
	return e.sweepOnceInternal(ctx, longOutage, true)
}

func (e *Engine) sweepOnceInternal(ctx context.Context, longOutage, updateSyncTimestamp bool) (SyncResult, error) {
	if !e.hasCredentials() {
		return SyncResult{}, auth.ErrNotConfigured
	}
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "sweep", err)
		return SyncResult{}, err
	}

	now := e.cfg.Now()
	nowMS := now.UnixMilli()
	bootstrapped := e.IsBootstrapped(ctx)

	convs, err := e.cfg.Store.ListAllConversations(ctx)
	if err != nil {
		return SyncResult{}, err
	}

	// M5 + Opus A1 + M4: Best-effort heal unsynced (meta_synced_at==0) and 24h-stale group metadata under shared
	// cmd=610 backoff; never reset backoff on an empty no-op pass!
	if !e.isMetaBackedOff(now) {
		attemptedUnsynced, metaErr := e.recoverAndEnrichMetaAndUsers(ctx, nil, nil)
		if metaErr != nil {
			if errors.Is(metaErr, douyin.ErrAuthExpired) || errors.Is(metaErr, auth.ErrAccountMismatch) {
				e.handlePathError(ctx, "sweep", metaErr)
				return SyncResult{}, metaErr
			}
			e.recordMetaFailure(now)
		} else {
			// Re-read convs only if unsynced recovery ran so we don't re-fetch newly healed convs.
			if attemptedUnsynced {
				if refreshed, rerr := e.cfg.Store.ListAllConversations(ctx); rerr == nil {
					convs = refreshed
				}
			}
			var staleGroupReqs []douyin.ConversationInfoReq
			for _, conv := range convs {
				if conv.ConvType == 2 && conv.MetaSyncedAt > 0 && now.Sub(time.UnixMilli(conv.MetaSyncedAt)) >= e.cfg.GroupMetaRefreshInterval {
					staleGroupReqs = append(staleGroupReqs, douyin.ConversationInfoReq{
						ConvID:   conv.ConvID,
						ShortID:  uint64(conv.ShortID),
						ConvType: uint64(conv.ConvType),
					})
				}
			}
			if len(staleGroupReqs) > 0 {
				if staleErr := e.fetchAndStoreMetaAndUsers(ctx, staleGroupReqs, nil); staleErr != nil {
					if errors.Is(staleErr, douyin.ErrAuthExpired) || errors.Is(staleErr, auth.ErrAccountMismatch) {
						e.handlePathError(ctx, "sweep", staleErr)
						return SyncResult{}, staleErr
					}
					e.recordMetaFailure(now)
				} else {
					e.resetMetaBackoff()
				}
			} else if attemptedUnsynced {
				e.resetMetaBackoff()
			}
		}
	}

	// Spotlight contacts refresh runs under its own independent exponential backoff so unrelated cmd=610 passes
	// never wipe out Spotlight backoff (and vice versa).
	if bootstrapped && !e.isSpotlightBackedOff(now) && e.isSpotlightDue(now) {
		if spotErr := e.enrichSpotlightRelations(ctx, now); spotErr != nil {
			if errors.Is(spotErr, douyin.ErrAuthExpired) || errors.Is(spotErr, auth.ErrAccountMismatch) {
				e.handlePathError(ctx, "sweep", spotErr)
				return SyncResult{}, spotErr
			}
			e.recordSpotlightFailure(now)
		} else {
			e.resetSpotlightBackoff()
		}
	}

	attemptedRecalls := make(map[string]struct{})
	var totalRes SyncResult
	for _, conv := range convs {
		interval := e.cfg.IdleSweepInterval
		if conv.LastMessageTime > 0 && now.Sub(time.UnixMilli(conv.LastMessageTime)) <= e.cfg.ActiveWindow {
			interval = e.cfg.ActiveSweepInterval
		}
		if conv.LastSweptAt > 0 && now.Sub(time.UnixMilli(conv.LastSweptAt)) < interval {
			continue
		}

		// M4: Suppress message.created during long-outage recovery OR before initial Bootstrap completes.
		emitCreated := !longOutage && bootstrapped
		cRes, err := e.catchUpConversationHead(ctx, conv, emitCreated, true, !bootstrapped, attemptedRecalls)
		if err != nil {
			e.handlePathError(ctx, "sweep", err)
			return totalRes, err
		}
		_ = e.cfg.Store.UpdateLastSweptAt(ctx, conv.ConvID, nowMS)
		totalRes.ConversationsSynced++
		totalRes.MessagesInserted += cRes.MessagesInserted
		totalRes.MessagesUpdated += cRes.MessagesUpdated
		totalRes.PagesFetched += cRes.PagesFetched
	}

	seq, _ := e.cfg.Store.GetDirectorySeq(ctx)
	totalRes.DirectorySeq = seq
	if updateSyncTimestamp && totalRes.ConversationsSynced > 0 && !e.hasPendingRecovery(ctx) {
		e.markPathSucceeded("sweep")
	}
	return totalRes, nil
}

// SyncConversation explicitly refreshes metadata (optional) and/or backfills up to maxPages of older messages.
func (e *Engine) SyncConversation(ctx context.Context, convID string, maxPages int, refreshMeta bool) (SyncResult, error) {
	if !e.hasCredentials() {
		return SyncResult{}, auth.ErrNotConfigured
	}
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "poll", err)
		return SyncResult{}, err
	}
	conv, err := e.cfg.Store.GetConversation(ctx, convID)
	if err != nil {
		return SyncResult{}, err
	}
	if refreshMeta {
		reqs := []douyin.ConversationInfoReq{{
			ConvID:   conv.ConvID,
			ShortID:  uint64(conv.ShortID),
			ConvType: uint64(conv.ConvType),
		}}
		if err := e.fetchAndStoreMetaAndUsers(ctx, reqs, nil); err != nil {
			e.handlePathError(ctx, "poll", err)
			return SyncResult{}, err
		}
	}
	if maxPages <= 0 {
		maxPages = 5
	}
	if maxPages > 50 {
		maxPages = 50
	}
	return e.BackfillConversation(ctx, convID, maxPages)
}

// BackfillConversation pulls up to maxPages of older messages via cmd=301 extending the continuous
// coverage window backwards. Per M10, historical backfill NEVER emits message.created.
func (e *Engine) BackfillConversation(ctx context.Context, convID string, maxPages int) (SyncResult, error) {
	if !e.hasCredentials() {
		return SyncResult{}, auth.ErrNotConfigured
	}
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "sweep", err)
		return SyncResult{}, err
	}
	if maxPages <= 0 {
		maxPages = 1
	}

	// M8: Respect ctx deadline/cancellation while waiting for per-conversation lock.
	unlock, err := e.lockConv(ctx, convID)
	if err != nil {
		return SyncResult{}, err
	}
	defer unlock()

	conv, err := e.cfg.Store.GetConversation(ctx, convID)
	if err != nil {
		return SyncResult{}, err
	}
	if conv.HistoryExhausted {
		seq, _ := e.cfg.Store.GetDirectorySeq(ctx)
		return SyncResult{HistoryExhausted: true, DirectorySeq: seq}, nil
	}

	var res SyncResult
	cursor := uint64(conv.OldestCoveredCursor)
	if conv.HeadCoveredTimeMS == 0 {
		cursor = 0 // Latest anchor to establish head window first.
	}

	secUIDs := make(map[string]struct{})
	for page := 0; page < maxPages; page++ {
		if _, err := e.ensureIdentity(ctx, false); err != nil {
			e.handlePathError(ctx, "sweep", err)
			return res, err
		}
		resp, err := e.cfg.Client.GetByConversation(ctx, conv.ConvID, uint64(conv.ShortID), cursor, douyin.DefaultPageLimit)
		if err != nil {
			e.handlePathError(ctx, "sweep", err)
			return res, err
		}
		res.PagesFetched++

		batch := pageBatch{
			msgs:       make([]store.Message, 0, len(resp.Messages)),
			pendingFPs: make([]committedFPItem, 0, len(resp.Messages)),
			secUIDs:    secUIDs,
		}
		e.mergePage(ctx, conv.ConvID, resp.Messages, &batch, nil, nil)

		exhausted := !resp.HasMore
		if resp.HasMore && (len(resp.Messages) == 0 || resp.NextCursor == 0 || (cursor != 0 && resp.NextCursor >= cursor)) {
			return res, fmt.Errorf("%w: cmd=301 backfill cursor stalled for %s", douyin.ErrDegraded, conv.ConvID)
		}
		oldestCursor := int64(resp.NextCursor)
		if oldestCursor == 0 && batch.minCreatedAtUS > 0 {
			oldestCursor = batch.minCreatedAtUS - 1
		}

		cov := store.CoverageUpdate{
			HistoryExhausted: &exhausted,
		}
		if conv.HeadCoveredTimeMS == 0 && batch.maxTS > 0 {
			cov.UpdateHead = true
			cov.HeadCoveredTimeMS = batch.maxTS
			cov.HeadCoveredServerID = batch.maxID
			cov.ClearHeadDirty = true
		}
		if batch.minTS > 0 {
			cov.UpdateOldest = true
			cov.OldestCoveredTimeMS = batch.minTS
			cov.OldestCoveredCursor = oldestCursor
		}

		upRes, err := e.cfg.Store.UpsertConversationMessages(ctx, conv.ConvID, batch.msgs, cov)
		if err != nil {
			return res, err
		}
		e.recordCommittedFingerprints(conv.ConvID, batch.pendingFPs, batch.evictFPs)
		res.MessagesInserted += len(upRes.InsertedVisible)
		res.MessagesUpdated += upRes.UpdatedCount
		res.HistoryExhausted = exhausted

		if updatedConv, err := e.cfg.Store.GetConversation(ctx, conv.ConvID); err == nil {
			conv = updatedConv
		}

		if exhausted || resp.NextCursor == 0 || resp.NextCursor == cursor {
			break
		}
		cursor = resp.NextCursor
	}

	res.ConversationsSynced = 1
	if err := e.enrichMissingUsersOnly(ctx, secUIDs); errors.Is(err, auth.ErrAccountMismatch) {
		e.handlePathError(ctx, "sweep", err)
		return res, err
	}
	seq, _ := e.cfg.Store.GetDirectorySeq(ctx)
	res.DirectorySeq = seq
	return res, nil
}

// RefreshMessageMedia re-fetches the containing message via cmd=301 using exact created_at_us as anchor
// to obtain a fresh CDN URL & skey after HTTP 403/410 (SPEC §3.7 R2).
func (e *Engine) RefreshMessageMedia(ctx context.Context, convID, msgServerID, sourceKey string) (string, string, error) {
	if !e.hasCredentials() {
		return "", "", douyin.ErrAuthExpired
	}
	if e.currentState() == StateAuthExpired {
		return "", "", douyin.ErrAuthExpired
	}
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "sweep", err)
		return "", "", err
	}
	conv, err := e.cfg.Store.GetConversation(ctx, convID)
	if err != nil {
		return "", "", err
	}
	msg, err := e.cfg.Store.GetMessageAny(ctx, msgServerID)
	if err != nil {
		return "", "", err
	}
	var anchor uint64
	if msg.CreatedAtUS > 0 {
		anchor = uint64(msg.CreatedAtUS) + 1
	}
	resp, err := e.cfg.Client.GetByConversation(ctx, conv.ConvID, uint64(conv.ShortID), anchor, douyin.DefaultPageLimit)
	if err != nil {
		e.handlePathError(ctx, "sweep", err)
		return "", "", err
	}
	selfUID := e.currentSelfUID(ctx)
	for _, raw := range resp.Messages {
		if raw.ServerID != msgServerID {
			continue
		}
		// R2-M8: Normalize purely in memory WITHOUT mutating media_assets.origin_url/skey in SQLite
		// so media.Service persists the winning URL & key ONLY AFTER download and decryption succeed.
		nm := douyin.NormalizeMessageWithSelf(raw, selfUID, func(string) string { return "" })
		for _, ea := range nm.MediaAssets {
			if (sourceKey != "" && ea.SourceKey == sourceKey) || (sourceKey == "" && ea.OriginURL != "") {
				return media.NormalizeCDNURL(ea.OriginURL), strings.TrimSpace(ea.SKey), nil
			}
		}
		if len(nm.MediaAssets) > 0 && nm.MediaAssets[0].OriginURL != "" {
			return media.NormalizeCDNURL(nm.MediaAssets[0].OriginURL), strings.TrimSpace(nm.MediaAssets[0].SKey), nil
		}
	}
	return "", "", store.ErrNotFound
}

// ResolveFileURL fetches a fresh signed download URL for an IM file message via im/file/meta,
// guarded by ensureIdentity.
func (e *Engine) ResolveFileURL(ctx context.Context, convID, msgServerID, tosKey string) (string, error) {
	if !e.hasCredentials() || e.currentState() == StateAuthExpired {
		return "", douyin.ErrAuthExpired
	}
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "sweep", err)
		return "", err
	}
	conv, err := e.cfg.Store.GetConversation(ctx, convID)
	if err != nil {
		return "", err
	}
	urls, err := e.cfg.Client.ResolveFileMeta(ctx, conv.ShortID, msgServerID, tosKey)
	if err != nil {
		return "", e.confirmNonCoreAuthExpired(ctx, err)
	}
	for _, u := range urls {
		if norm := media.NormalizeCDNURL(strings.TrimSpace(u)); norm != "" {
			return norm, nil
		}
	}
	return "", store.ErrNotFound
}

// ResignImageURL re-signs an expired or URL-less image TOS URI into a fresh HD signed CDN URL
// via privacy/batch_build_image, guarded by ensureIdentity.
func (e *Engine) ResignImageURL(ctx context.Context, tosKey string) (string, error) {
	tosKey = strings.TrimSpace(tosKey)
	if tosKey == "" {
		return "", store.ErrNotFound
	}
	if !e.hasCredentials() || e.currentState() == StateAuthExpired {
		return "", douyin.ErrAuthExpired
	}
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "sweep", err)
		return "", err
	}
	res, err := e.cfg.Client.BatchBuildImage(ctx, []string{tosKey})
	if err != nil {
		return "", e.confirmNonCoreAuthExpired(ctx, err)
	}
	for _, u := range res[tosKey] {
		if norm := media.NormalizeCDNURL(strings.TrimSpace(u)); norm != "" {
			return norm, nil
		}
	}
	return "", store.ErrNotFound
}

// EnsureUserBySecUID fetches a missing user via im/user/info when online and persists it.
func (e *Engine) EnsureUserBySecUID(ctx context.Context, uid, secUID string) (*store.User, error) {
	if u, err := e.cfg.Store.GetUser(ctx, uid); err == nil {
		return u, nil
	}
	if secUID == "" || !e.hasCredentials() || e.currentState() == StateAuthExpired {
		return nil, store.ErrNotFound
	}
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		e.handlePathError(ctx, "poll", err)
		return nil, err
	}
	profiles, err := e.cfg.Client.BatchUserInfo(ctx, []string{secUID})
	if err != nil {
		e.handlePathError(ctx, "poll", err)
		return nil, err
	}
	if len(profiles) == 0 {
		return nil, store.ErrNotFound
	}
	users := make([]store.User, 0, len(profiles))
	for _, p := range profiles {
		if p.UID == "" {
			continue
		}
		avatarID := e.ensureAvatarAsset(ctx, "user_avatar", p.AvatarURL)
		users = append(users, store.User{
			UID:          p.UID,
			SecUID:       p.SecUID,
			UniqueID:     p.UniqueID,
			Nickname:     p.Nickname,
			AvatarFileID: avatarID,
		})
	}
	if len(users) > 0 {
		seq, changed, err := e.cfg.Store.UpsertUsers(ctx, users)
		if err != nil {
			return nil, err
		}
		if changed && e.cfg.Emitter != nil {
			_ = e.ensureSelfPublished(ctx)
			_ = e.cfg.Emitter.EmitDirectoryChanged(ctx, seq, users, nil)
		}
	}
	return e.cfg.Store.GetUser(ctx, uid)
}

func (e *Engine) runBootstrap(ctx context.Context) (SyncResult, error) {
	const taskID = "douyin-bootstrap"
	e.reportTask(taskID, "Douyin initial sync", "running", 0, 0, "conversations", "Scanning inbox conversations")

	var totalRes SyncResult
	var discoveredReqs []douyin.ConversationInfoReq
	seenConv := make(map[string]struct{})
	secUIDSet := make(map[string]struct{})

	for _, inbox := range inboxes {
		cursor := uint64(1)
		if sc, err := e.cfg.Store.GetSyncCursor(ctx, int(inbox)); err == nil {
			if sc.Initialized {
				continue
			}
			if sc.Cursor > 0 {
				cursor = uint64(sc.Cursor)
			}
		}
		for page := 0; page < 200; page++ {
			if _, err := e.ensureIdentity(ctx, false); err != nil {
				e.reportTask(taskID, "Douyin initial sync", "failed", 0, 0, "conversations", "Identity verification failed")
				return totalRes, err
			}
			resp, err := e.cfg.Client.GetByUser(ctx, inbox, cursor, douyin.DefaultPageLimit)
			if err != nil {
				e.reportTask(taskID, "Douyin initial sync", "failed", 0, 0, "conversations", "Inbox scan failed")
				return totalRes, err
			}
			totalRes.PagesFetched++

			nextCursor := resp.NextCursor
			if nextCursor == 0 {
				nextCursor = cursor
			}

			disc, dirty, recalls, rawSigs, reqs, secs := e.extractInboxSignals(inbox, resp.Signals)
			for _, r := range reqs {
				if _, ok := seenConv[r.ConvID]; !ok {
					seenConv[r.ConvID] = struct{}{}
					discoveredReqs = append(discoveredReqs, r)
				}
			}
			for _, s := range secs {
				secUIDSet[s] = struct{}{}
			}

			if err := e.cfg.Store.ApplyInboxBatch(ctx, int(inbox), int64(nextCursor), disc, dirty, recalls, rawSigs); err != nil {
				e.reportTask(taskID, "Douyin initial sync", "failed", 0, 0, "conversations", "Failed to store inbox batch")
				return totalRes, err
			}

			if !resp.HasMore || resp.NextCursor == 0 || resp.NextCursor == cursor {
				break
			}
			cursor = resp.NextCursor
		}
	}

	// Enrich conversation metadata (cmd=610) & contacts (im/user/info), including any previously unsynced conversations (M5).
	if _, err := e.recoverAndEnrichMetaAndUsers(ctx, discoveredReqs, secUIDSet); err != nil {
		e.reportTask(taskID, "Douyin initial sync", "failed", 0, 0, "conversations", "Metadata enrichment failed")
		return totalRes, err
	}

	// Best-effort spotlight contact enrichment during Bootstrap; non-auth failures MUST NOT block Bootstrap
	// and instead record spotlight backoff (Opus A1 / M4).
	now := e.cfg.Now()
	if spotErr := e.enrichSpotlightRelations(ctx, now); spotErr != nil {
		if errors.Is(spotErr, douyin.ErrAuthExpired) || errors.Is(spotErr, auth.ErrAccountMismatch) {
			e.reportTask(taskID, "Douyin initial sync", "failed", 0, 0, "conversations", "Authentication expired")
			return totalRes, spotErr
		}
		e.recordSpotlightFailure(now)
	} else {
		e.resetSpotlightBackoff()
	}

	// Establish page-1 continuous head window via cmd=301 for all head_dirty=1 conversations.
	// M10 & M4: Bootstrap NEVER emits message.created (and only marks inboxes initialized after ALL steps succeed!).
	dirtyConvs, err := e.cfg.Store.ListDirtyConversations(ctx)
	if err != nil {
		e.reportTask(taskID, "Douyin initial sync", "failed", 0, 0, "conversations", "Failed to list dirty conversations")
		return totalRes, err
	}
	totalCount := float64(len(dirtyConvs))
	attemptedRecalls := make(map[string]struct{})
	for i, conv := range dirtyConvs {
		e.reportTask(taskID, "Douyin initial sync", "running", float64(i), totalCount, "conversations", fmt.Sprintf("Syncing conversation %d/%d", i+1, len(dirtyConvs)))
		cRes, err := e.catchUpConversationHead(ctx, conv, false, false, true, attemptedRecalls)
		if err != nil {
			e.reportTask(taskID, "Douyin initial sync", "failed", float64(i), totalCount, "conversations", "Conversation sync failed")
			return totalRes, err
		}
		totalRes.ConversationsSynced++
		totalRes.MessagesInserted += cRes.MessagesInserted
		totalRes.MessagesUpdated += cRes.MessagesUpdated
		totalRes.PagesFetched += cRes.PagesFetched
	}

	// M4: Only mark inboxes initialized once cmd=200 + cmd=610 + initial cmd=301 all succeeded,
	// so any retry of a failed bootstrap stays in bootstrap mode and never emits historical message.created.
	for _, inbox := range inboxes {
		if err := e.cfg.Store.MarkInboxInitialized(ctx, int(inbox)); err != nil {
			e.reportTask(taskID, "Douyin initial sync", "failed", totalCount, totalCount, "conversations", "Failed to mark inbox initialized")
			return totalRes, err
		}
	}

	seq, _ := e.cfg.Store.GetDirectorySeq(ctx)
	totalRes.DirectorySeq = seq
	e.reportTask(taskID, "Douyin initial sync", "succeeded", totalCount, totalCount, "conversations", "Initial sync complete")
	return totalRes, nil
}

// catchUpConversationHead fetches cmd=301 from latest backward until meeting the old head
// (or 1 page for initial bootstrap head window), merges ALL fetched pages in full (C1), updates
// coverage and clears head_dirty=0 ONLY once seamlessly connected to the old window (M1) and no
// newer cmd=200 signal arrived while catching up, processes C1 pending recalls using ONLY freshly
// fetched IDs from this call (M2), and emits message.created / message.updated respecting M10/M4.
func (e *Engine) catchUpConversationHead(ctx context.Context, conv store.Conversation, emitCreated, emitUpdated, isBootstrap bool, attemptedRecalls map[string]struct{}) (SyncResult, error) {
	unlock, err := e.lockConv(ctx, conv.ConvID)
	if err != nil {
		return SyncResult{}, err
	}
	defer unlock()

	// Re-read fresh conversation state under lock.
	freshConv, err := e.cfg.Store.GetConversation(ctx, conv.ConvID)
	if err != nil {
		return SyncResult{}, err
	}
	conv = *freshConv

	oldHeadTime := conv.HeadCoveredTimeMS
	oldHeadID := conv.HeadCoveredServerID
	oldLastSweptAt := conv.LastSweptAt
	isInitialHead := oldHeadTime == 0

	// M1: Resume any multi-round catch-up in progress rather than advancing head_covered_* prematurely.
	e.convMu.Lock()
	state := e.pendingCatchUps[conv.ConvID]
	currentEpoch := e.dirtyEpoch[conv.ConvID]
	e.convMu.Unlock()

	var cursor uint64
	if state != nil && !isInitialHead {
		cursor = state.nextCursor
		if !emitCreated {
			state.suppressCreated = true
		}
	} else {
		state = &pendingHeadCatchUp{
			pageBatch:       pageBatch{secUIDs: make(map[string]struct{})},
			startDirtyEpoch: currentEpoch,
			suppressCreated: !emitCreated,
		}
		cursor = 0
	}

	// M2: Track ONLY message IDs fetched from cmd=301 during THIS invocation (strictly after ApplyInboxBatch),
	// so earlier buffered pages can NEVER falsely acknowledge a recall signal that arrived in a later round!
	currentRoundFetchedIDs := make(map[string]struct{})

	var (
		pagesFetched int
		exhausted    bool
		connected    bool
		nextCursor   uint64 = cursor
	)

	maxPages := e.cfg.HeadCatchUpMaxPages
	if isInitialHead && isBootstrap {
		maxPages = 1 // SPEC: bootstrap pulls page 1 (50 msgs) to establish initial head window.
	}

	for page := 0; page < maxPages; page++ {
		if _, err := e.ensureIdentity(ctx, false); err != nil {
			return SyncResult{PagesFetched: pagesFetched}, err
		}
		resp, err := e.cfg.Client.GetByConversation(ctx, conv.ConvID, uint64(conv.ShortID), cursor, douyin.DefaultPageLimit)
		if err != nil {
			return SyncResult{PagesFetched: pagesFetched}, err
		}
		pagesFetched++
		nextCursor = resp.NextCursor

		pageHitOldHead := false
		e.mergePage(ctx, conv.ConvID, resp.Messages, &state.pageBatch, currentRoundFetchedIDs, func(tsMS int64, serverID string) {
			if !isInitialHead && msgPosAtOrBefore(tsMS, serverID, oldHeadTime, oldHeadID) {
				pageHitOldHead = true
			}
		})

		// M1: Distinguish genuine end-of-history (!HasMore) from stalled/empty pages with HasMore=true!
		// Check stalled/empty page BEFORE isInitialHead so initial window establishment also rejects stalled empty pages.
		if !resp.HasMore {
			exhausted = true
			connected = true
			break
		}
		if len(resp.Messages) == 0 || resp.NextCursor == 0 || (cursor != 0 && resp.NextCursor >= cursor) {
			return SyncResult{PagesFetched: pagesFetched}, fmt.Errorf("%w: cmd=301 stalled or empty page with hasMore=true for %s", douyin.ErrDegraded, conv.ConvID)
		}
		if isInitialHead || pageHitOldHead {
			connected = true
			break
		}
		cursor = resp.NextCursor
	}

	// M1: If maxPages hit before connecting to old head, retain uncommitted state in memory
	// and DO NOT advance head_covered_* or clear head_dirty! Next poll continues seamlessly.
	if !connected {
		state.nextCursor = nextCursor
		e.convMu.Lock()
		e.pendingCatchUps[conv.ConvID] = state
		e.convMu.Unlock()
		return SyncResult{PagesFetched: pagesFetched}, nil
	}

	// Connected seamlessly -> clear pending catch-up state and check if a newer dirty signal arrived mid-catch-up (M1).
	e.convMu.Lock()
	delete(e.pendingCatchUps, conv.ConvID)
	newerDirtyArrived := e.dirtyEpoch[conv.ConvID] > state.startDirtyEpoch
	e.convMu.Unlock()

	cov := store.CoverageUpdate{
		ClearHeadDirty: !newerDirtyArrived, // M1: preserve head_dirty=1 if a newer cmd=200 signal arrived!
		LastSweptAt:    e.cfg.Now().UnixMilli(),
	}
	if state.maxTS > 0 {
		cov.UpdateHead = true
		cov.HeadCoveredTimeMS = state.maxTS
		cov.HeadCoveredServerID = state.maxID
	}
	if (isInitialHead || conv.OldestCoveredTimeMS == 0) && state.minTS > 0 {
		oc := int64(nextCursor)
		if oc == 0 && state.minCreatedAtUS > 0 {
			oc = state.minCreatedAtUS - 1
		}
		cov.UpdateOldest = true
		cov.OldestCoveredTimeMS = state.minTS
		cov.OldestCoveredCursor = oc
	}
	if exhausted {
		tr := true
		cov.HistoryExhausted = &tr
	}

	upRes, err := e.cfg.Store.UpsertConversationMessages(ctx, conv.ConvID, state.msgs, cov)
	if err != nil {
		return SyncResult{PagesFetched: pagesFetched}, err
	}
	e.recordCommittedFingerprints(conv.ConvID, state.pendingFPs, state.evictFPs)

	// Enrich any new sender sec_uids we don't have in users table yet.
	if err := e.enrichMissingUsersOnly(ctx, state.secUIDs); errors.Is(err, auth.ErrAccountMismatch) {
		return SyncResult{PagesFetched: pagesFetched}, err
	}

	// Emit message.created & message.updated for full-page merge results.
	// M4: Honor state.suppressCreated carried across multi-round long-outage catch-ups.
	// F1: For first-time window establishment while online (oldHeadTime == 0), only emit visible messages
	// at or after the watermark (last_swept_at - 2m if an empty window existed, else prevLastSyncAt - 2m)
	// so historical messages in newly discovered cold conversations never trigger message.created.
	effectiveEmitCreated := emitCreated && !state.suppressCreated
	if e.cfg.Emitter != nil {
		if effectiveEmitCreated && len(upRes.InsertedVisible) > 0 {
			const clockSkewToleranceMS = int64(2 * time.Minute / time.Millisecond)
			var initialWatermarkMS int64
			if oldHeadTime == 0 {
				baseMS := oldLastSweptAt
				if baseMS <= 0 {
					baseMS = e.prevLastSyncMS(ctx)
				}
				initialWatermarkMS = max(baseMS-clockSkewToleranceMS, 0)
			}
			toEmit := make([]store.Message, 0, len(upRes.InsertedVisible))
			for _, m := range upRes.InsertedVisible {
				if oldHeadTime == 0 {
					if m.TimestampMS >= initialWatermarkMS {
						toEmit = append(toEmit, m)
					}
					continue
				}
				if msgPosAfter(m.TimestampMS, m.ServerID, oldHeadTime, oldHeadID) {
					toEmit = append(toEmit, m)
				}
			}
			if len(toEmit) > 0 {
				if err := e.ensureSelfPublished(ctx); err == nil {
					_ = e.cfg.Emitter.EmitMessagesCreated(ctx, toEmit)
				}
			}
		}
		if emitUpdated {
			var updated []store.Message
			if len(upRes.RecalledVisible) > 0 {
				updated = append(updated, upRes.RecalledVisible...)
			}
			if len(upRes.UpdatedVisible) > 0 {
				updated = append(updated, upRes.UpdatedVisible...)
			}
			if len(updated) > 0 {
				if err := e.ensureSelfPublished(ctx); err == nil {
					_ = e.cfg.Emitter.EmitMessagesUpdated(ctx, updated)
				}
			}
		}
	}

	// C1 / M2 targeted recall handling for this conversation using ONLY currentRoundFetchedIDs!
	recallPages, recallUpdated, err := e.processPendingRecalls(ctx, conv, currentRoundFetchedIDs, emitUpdated, attemptedRecalls)
	if err != nil {
		return SyncResult{
			PagesFetched:     pagesFetched + recallPages,
			MessagesInserted: len(upRes.InsertedVisible),
			MessagesUpdated:  upRes.UpdatedCount + recallUpdated,
		}, err
	}

	return SyncResult{
		ConversationsSynced: 1,
		PagesFetched:        pagesFetched + recallPages,
		MessagesInserted:    len(upRes.InsertedVisible),
		MessagesUpdated:     upRes.UpdatedCount + recallUpdated,
		HistoryExhausted:    exhausted,
	}, nil
}

// processPendingRecalls implements SPEC §3.4 C1 & M2 targeted recall refresh:
//   - If target was fetched in the CURRENT round (after ApplyInboxBatch), mark processed directly.
//   - If target is not in local DB, mark processed directly (future backfill gets latest state).
//   - If target was already anchor-attempted in this poll round and missed, skip until next round.
//   - Otherwise issue ONE cmd=301 anchored at exact created_at_us (limit 50); ONLY mark processed when
//     the returned page actually contained target_server_id!
func (e *Engine) processPendingRecalls(ctx context.Context, conv store.Conversation, freshFetchedIDs map[string]struct{}, emitUpdated bool, attemptedRecalls map[string]struct{}) (int, int, error) {
	pending, err := e.cfg.Store.PendingRecallTargets(ctx, conv.ConvID)
	if err != nil {
		return 0, 0, err
	}
	var pages, updated int
	for _, sig := range pending {
		if _, alreadyFetched := freshFetchedIDs[sig.TargetServerID]; alreadyFetched {
			_ = e.cfg.Store.MarkRecallProcessed(ctx, sig.ServerID)
			continue
		}
		if attemptedRecalls != nil {
			if _, tried := attemptedRecalls[sig.ServerID]; tried {
				continue
			}
		}
		localMsg, err := e.cfg.Store.GetMessageAny(ctx, sig.TargetServerID)
		if errors.Is(err, store.ErrNotFound) {
			_ = e.cfg.Store.MarkRecallProcessed(ctx, sig.ServerID)
			continue
		}
		if err != nil {
			return pages, updated, err
		}

		if attemptedRecalls != nil {
			attemptedRecalls[sig.ServerID] = struct{}{}
		}

		// M2 / Final-gate: Use created_at_us + 1 and full page size (50) so dense same-ms bursts include the target
		// under BOTH `< cursor` and `<= cursor` upstream semantics.
		var anchor uint64
		if localMsg.CreatedAtUS > 0 {
			anchor = uint64(localMsg.CreatedAtUS) + 1
		}
		if _, err := e.ensureIdentity(ctx, false); err != nil {
			return pages, updated, err
		}
		resp, err := e.cfg.Client.GetByConversation(ctx, conv.ConvID, uint64(conv.ShortID), anchor, douyin.DefaultPageLimit)
		if err != nil {
			return pages, updated, err
		}
		pages++

		targetReturned := false
		batch := pageBatch{
			msgs:       make([]store.Message, 0, len(resp.Messages)),
			pendingFPs: make([]committedFPItem, 0, len(resp.Messages)),
		}
		e.mergePage(ctx, conv.ConvID, resp.Messages, &batch, freshFetchedIDs, func(_ int64, serverID string) {
			if serverID == sig.TargetServerID {
				targetReturned = true
			}
		})
		if len(batch.msgs) > 0 {
			upRes, err := e.cfg.Store.UpsertConversationMessages(ctx, conv.ConvID, batch.msgs, store.CoverageUpdate{})
			if err != nil {
				return pages, updated, err
			}
			e.recordCommittedFingerprints(conv.ConvID, batch.pendingFPs, batch.evictFPs)
			updated += upRes.UpdatedCount
			if emitUpdated && e.cfg.Emitter != nil {
				var updated []store.Message
				if len(upRes.RecalledVisible) > 0 {
					updated = append(updated, upRes.RecalledVisible...)
				}
				if len(upRes.UpdatedVisible) > 0 {
					updated = append(updated, upRes.UpdatedVisible...)
				}
				if len(updated) > 0 {
					if err := e.ensureSelfPublished(ctx); err == nil {
						_ = e.cfg.Emitter.EmitMessagesUpdated(ctx, updated)
					}
				}
			}
		}
		// M2: Only mark recall signal processed when the target message was actually returned and merged!
		if targetReturned {
			if err := e.cfg.Store.MarkRecallProcessed(ctx, sig.ServerID); err != nil {
				return pages, updated, err
			}
		}
	}
	return pages, updated, nil
}

func (e *Engine) drainRemainingRecalls(ctx context.Context, emitUpdated bool, attemptedRecalls map[string]struct{}) error {
	pending, err := e.cfg.Store.PendingRecallTargets(ctx, "")
	if err != nil || len(pending) == 0 {
		return err
	}
	byConv := make(map[string]struct{})
	for _, sig := range pending {
		if sig.ConvID == "" {
			continue
		}
		// M2: Skip conversations with an uncommitted multi-round catch-up buffer so targets still in memory
		// are never mistaken for missing in SQLite and prematurely marked processed=1.
		e.convMu.Lock()
		_, catchingUp := e.pendingCatchUps[sig.ConvID]
		e.convMu.Unlock()
		if catchingUp {
			continue
		}
		if attemptedRecalls != nil {
			if _, tried := attemptedRecalls[sig.ServerID]; tried {
				continue
			}
		}
		byConv[sig.ConvID] = struct{}{}
	}
	for convID := range byConv {
		conv, err := e.cfg.Store.GetConversation(ctx, convID)
		if err != nil {
			continue
		}
		if _, _, err := e.processPendingRecalls(ctx, *conv, make(map[string]struct{}), emitUpdated, attemptedRecalls); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) extractInboxSignals(inbox uint64, signals []douyin.RawMessage) (
	discovered []store.DiscoveredConversation,
	dirty []string,
	recalls []store.InboxSignal,
	rawSigs []store.InboxSignal,
	reqs []douyin.ConversationInfoReq,
	secUIDs []string,
) {
	e.mu.Lock()
	selfUID := e.selfID
	e.mu.Unlock()

	nowMS := e.cfg.Now().UnixMilli()
	seenConv := make(map[string]struct{})
	seenSec := make(map[string]struct{})

	for _, sig := range signals {
		if sig.SenderSecUID != "" {
			if _, ok := seenSec[sig.SenderSecUID]; !ok {
				seenSec[sig.SenderSecUID] = struct{}{}
				secUIDs = append(secUIDs, sig.SenderSecUID)
			}
		}
		if sig.ConvID != "" {
			if _, ok := seenConv[sig.ConvID]; !ok {
				seenConv[sig.ConvID] = struct{}{}
				peerUID := derivePeerUID(sig.ConvID, sig.ConvType, sig.SenderUID, selfUID)
				discovered = append(discovered, store.DiscoveredConversation{
					ConvID:   sig.ConvID,
					ShortID:  int64(sig.ShortID),
					ConvType: int(sig.ConvType),
					PeerUID:  peerUID,
				})
				dirty = append(dirty, sig.ConvID)
				reqs = append(reqs, douyin.ConversationInfoReq{
					ConvID:   sig.ConvID,
					ShortID:  sig.ShortID,
					ConvType: sig.ConvType,
				})
			}
		}

		targetID := sig.TargetServerID
		if targetID == "" && sig.Ext != nil {
			targetID = douyin.ExtractRecallTargetID(sig.Ext)
		}
		if targetID != "" {
			recalls = append(recalls, store.InboxSignal{
				ServerID:       sig.ServerID,
				Inbox:          int(inbox),
				ConvID:         sig.ConvID,
				TypeCode:       int(sig.TypeCode),
				TargetServerID: targetID,
				Processed:      false,
				RawJSON:        sig.RawContent,
				ReceivedAt:     nowMS,
			})
		} else if sig.TypeCode == 50001 || sig.TypeCode == 50002 {
			rawSigs = append(rawSigs, store.InboxSignal{
				ServerID:   sig.ServerID,
				Inbox:      int(inbox),
				ConvID:     sig.ConvID,
				TypeCode:   int(sig.TypeCode),
				Processed:  true,
				RawJSON:    sig.RawContent,
				ReceivedAt: nowMS,
			})
		}
	}
	return discovered, dirty, recalls, rawSigs, reqs, secUIDs
}

// recoverAndEnrichMetaAndUsers (M5/M4) unions newly discovered convs with all persisted conversations
// whose meta_synced_at == 0, ensuring a failed/timed-out bootstrap cmd=610 or im/user/info heals automatically.
// Returns attempted=false when there is nothing to fetch so callers never reset metadata backoff on empty passes.
func (e *Engine) recoverAndEnrichMetaAndUsers(ctx context.Context, convReqs []douyin.ConversationInfoReq, secUIDSet map[string]struct{}) (bool, error) {
	reqMap := make(map[string]douyin.ConversationInfoReq)
	for _, r := range convReqs {
		c, err := e.cfg.Store.GetConversation(ctx, r.ConvID)
		if err != nil || c.MetaSyncedAt == 0 {
			reqMap[r.ConvID] = r
		}
	}
	if unsynced, err := e.cfg.Store.ListUnsyncedMetaConversations(ctx); err == nil {
		for _, c := range unsynced {
			if _, ok := reqMap[c.ConvID]; !ok {
				reqMap[c.ConvID] = douyin.ConversationInfoReq{
					ConvID:   c.ConvID,
					ShortID:  uint64(c.ShortID),
					ConvType: uint64(c.ConvType),
				}
			}
		}
	}
	missingReqs := make([]douyin.ConversationInfoReq, 0, len(reqMap))
	for _, r := range reqMap {
		missingReqs = append(missingReqs, r)
	}

	missingSec := make(map[string]struct{})
	for sec := range secUIDSet {
		if sec == "" {
			continue
		}
		if _, err := e.cfg.Store.GetUserBySecUID(ctx, sec); errors.Is(err, store.ErrNotFound) {
			missingSec[sec] = struct{}{}
		}
	}
	if len(missingReqs) == 0 && len(missingSec) == 0 {
		return false, nil
	}
	return true, e.fetchAndStoreMetaAndUsers(ctx, missingReqs, missingSec)
}

func (e *Engine) enrichMissingUsersOnly(ctx context.Context, secUIDSet map[string]struct{}) error {
	missingSec := make(map[string]struct{})
	for sec := range secUIDSet {
		if sec == "" {
			continue
		}
		if _, err := e.cfg.Store.GetUserBySecUID(ctx, sec); errors.Is(err, store.ErrNotFound) {
			missingSec[sec] = struct{}{}
		}
	}
	if len(missingSec) == 0 {
		return nil
	}
	return e.fetchAndStoreMetaAndUsers(ctx, nil, missingSec)
}

func (e *Engine) fetchAndStoreMetaAndUsers(ctx context.Context, convReqs []douyin.ConversationInfoReq, secUIDSet map[string]struct{}) error {
	allSecUIDs := make(map[string]struct{})
	maps.Copy(allSecUIDs, secUIDSet)

	e.mu.Lock()
	selfUID := e.selfID
	e.mu.Unlock()

	nowMS := e.cfg.Now().UnixMilli()
	type epochedConvInfo struct {
		info  douyin.ConversationInfo
		epoch uint64
	}
	var (
		allInfos      []douyin.ConversationInfo
		ticketInfos   []epochedConvInfo
		firstErr      error
		succeededReqs = make(map[string]struct{}, len(convReqs))
	)

	// M5: Batch cmd=610 in chunks of DefaultBatchSize (20); if a multi-item batch fails with a non-auth error,
	// fall back to per-conversation calls so one failing conversation never starves healthy ones.
	for start := 0; start < len(convReqs); start += douyin.DefaultBatchSize {
		end := min(start+douyin.DefaultBatchSize, len(convReqs))
		batch := convReqs[start:end]
		if _, err := e.ensureIdentity(ctx, false); err != nil {
			return err
		}
		batchEpoch := e.currentIdentityEpoch()
		infos, err := e.cfg.Client.GetConversationInfoList(ctx, batch)
		if err != nil {
			if errors.Is(err, douyin.ErrAuthExpired) || errors.Is(err, auth.ErrAccountMismatch) {
				return err
			}
			if len(batch) == 1 {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			for _, single := range batch {
				if _, err := e.ensureIdentity(ctx, false); err != nil {
					return err
				}
				singleEpoch := e.currentIdentityEpoch()
				sInfos, sErr := e.cfg.Client.GetConversationInfoList(ctx, []douyin.ConversationInfoReq{single})
				if sErr != nil {
					if errors.Is(sErr, douyin.ErrAuthExpired) || errors.Is(sErr, auth.ErrAccountMismatch) {
						return sErr
					}
					if firstErr == nil {
						firstErr = sErr
					}
					continue
				}
				succeededReqs[single.ConvID] = struct{}{}
				allInfos = append(allInfos, sInfos...)
				for _, si := range sInfos {
					if si.Ticket != "" {
						ticketInfos = append(ticketInfos, epochedConvInfo{info: si, epoch: singleEpoch})
					}
				}
			}
			continue
		}
		for _, r := range batch {
			succeededReqs[r.ConvID] = struct{}{}
		}
		allInfos = append(allInfos, infos...)
		for _, bi := range infos {
			if bi.Ticket != "" {
				ticketInfos = append(ticketInfos, epochedConvInfo{info: bi, epoch: batchEpoch})
			}
		}
	}

	for _, ti := range ticketInfos {
		e.setConvTicket(ti.info.ConvID, ti.info.Ticket, ti.epoch)
	}
	for _, info := range allInfos {
		for _, p := range info.Participants {
			if p.SecUID != "" {
				allSecUIDs[p.SecUID] = struct{}{}
			}
		}
	}

	// M5: Fetch missing user profiles via im/user/info BEFORE deciding meta_synced_at,
	// so a temporary im/user/info failure keeps meta_synced_at=0 and retries cleanly on the next round!
	secList := make([]string, 0, len(allSecUIDs))
	for sec := range allSecUIDs {
		if sec == "" {
			continue
		}
		if _, err := e.cfg.Store.GetUserBySecUID(ctx, sec); errors.Is(err, store.ErrNotFound) {
			secList = append(secList, sec)
		}
	}

	var (
		updatedUsers []store.User
		dirChanged   bool
		latestSeq    int64
		userFetchErr error
	)
	if len(secList) > 0 {
		if _, err := e.ensureIdentity(ctx, false); err != nil {
			return err
		}
		profiles, err := e.cfg.Client.BatchUserInfo(ctx, secList)
		if err != nil {
			if errors.Is(err, douyin.ErrAuthExpired) || errors.Is(err, auth.ErrAccountMismatch) {
				return err
			}
			userFetchErr = err
			if firstErr == nil {
				firstErr = err
			}
		} else {
			for _, p := range profiles {
				if p.UID == "" {
					continue
				}
				avatarID := e.ensureAvatarAsset(ctx, "user_avatar", p.AvatarURL)
				updatedUsers = append(updatedUsers, store.User{
					UID:          p.UID,
					SecUID:       p.SecUID,
					UniqueID:     p.UniqueID,
					Nickname:     p.Nickname,
					AvatarFileID: avatarID,
					UpdatedAt:    nowMS,
				})
			}
			if len(updatedUsers) > 0 {
				seq, changed, err := e.cfg.Store.UpsertUsers(ctx, updatedUsers)
				if err != nil {
					return err
				}
				latestSeq = seq
				if changed {
					dirChanged = true
				}
			}
		}
	}

	// Persist conversation metadata; only mark meta_synced_at = nowMS when BatchUserInfo succeeded (M5).
	var updatedGroupIDs []string
	seenGroupID := make(map[string]struct{})
	returnedIDs := make(map[string]struct{}, len(allInfos))
	if len(allInfos) > 0 {
		convs := make([]store.Conversation, 0, len(allInfos))
		for _, info := range allInfos {
			returnedIDs[info.ConvID] = struct{}{}
			participants := make([]string, 0, len(info.Participants))
			allMembersResolved := userFetchErr == nil
			for _, p := range info.Participants {
				if p.UID != "" {
					participants = append(participants, p.UID)
				}
			}
			peerUID := derivePeerUID(info.ConvID, info.ConvType, "", selfUID)
			if peerUID == "" && info.ConvType == 1 {
				for _, uid := range participants {
					if uid != "" && uid != selfUID {
						peerUID = uid
						break
					}
				}
			}
			avatarID := e.ensureAvatarAsset(ctx, "conv_avatar", info.CoreInfo.Icon)
			metaSyncedAt := int64(0)
			if allMembersResolved {
				metaSyncedAt = nowMS
			}
			sc := store.Conversation{
				ConvID:          info.ConvID,
				ShortID:         int64(info.ShortID),
				ConvType:        int(info.ConvType),
				PeerUID:         peerUID,
				Name:            info.CoreInfo.Name,
				AvatarFileID:    avatarID,
				OwnerUID:        info.CoreInfo.OwnerUID,
				ParticipantUIDs: participants,
				MemberCount:     info.MemberCount,
				MembersPartial:  info.MembersPartial,
				MetaSyncedAt:    metaSyncedAt,
				UpdatedAt:       nowMS,
			}
			convs = append(convs, sc)
		}
		seq, changed, err := e.cfg.Store.UpsertConversationMeta(ctx, convs)
		if err != nil {
			return err
		}
		latestSeq = seq
		if changed {
			dirChanged = true
			for _, sc := range convs {
				if sc.ConvType == 2 {
					if _, dup := seenGroupID[sc.ConvID]; !dup {
						seenGroupID[sc.ConvID] = struct{}{}
						updatedGroupIDs = append(updatedGroupIDs, sc.ConvID)
					}
				}
			}
		}
	}

	// Record meta_synced_at for any conversation whose cmd=610 HTTP 200 request succeeded
	// but was omitted from the upstream response, preventing a 15-second retry spin loop.
	for cid := range succeededReqs {
		if _, ok := returnedIDs[cid]; ok || cid == "" {
			continue
		}
		_ = e.cfg.Store.UpdateConversationMetaSyncedAt(ctx, cid, nowMS)
	}

	// M6: Re-read authoritative merged group snapshots from store (post R-c member protection)
	// so sync.delta always matches sync.pull at the same directory_seq!
	var updatedGroups []store.Conversation
	for _, gid := range updatedGroupIDs {
		if merged, err := e.cfg.Store.GetConversation(ctx, gid); err == nil && merged != nil && merged.ConvType == 2 {
			updatedGroups = append(updatedGroups, *merged)
		}
	}

	if dirChanged && e.cfg.Emitter != nil {
		if err := e.ensureSelfPublished(ctx); err == nil {
			_ = e.cfg.Emitter.EmitDirectoryChanged(ctx, latestSeq, updatedUsers, updatedGroups)
		}
	}
	return firstErr
}

func (e *Engine) mergePage(
	ctx context.Context,
	convID string,
	raws []douyin.RawMessage,
	dst *pageBatch,
	fetchedIDs map[string]struct{},
	onMsg func(tsMS int64, serverID string),
) {
	selfUID := e.currentSelfUID(ctx)
	for _, raw := range raws {
		if raw.SenderSecUID != "" && dst.secUIDs != nil {
			dst.secUIDs[raw.SenderSecUID] = struct{}{}
		}
		serverID := strings.TrimSpace(raw.ServerID)
		tsMS := raw.TimestampMS
		createdUS := int64(raw.CreatedAtUS)
		if serverID != "" && fetchedIDs != nil {
			fetchedIDs[serverID] = struct{}{}
		}
		if dst.maxTS == 0 || tsMS > dst.maxTS || (tsMS == dst.maxTS && serverID > dst.maxID) {
			dst.maxTS = tsMS
			dst.maxID = serverID
		}
		if tsMS > 0 && (dst.minTS == 0 || tsMS < dst.minTS) {
			dst.minTS = tsMS
		}
		if createdUS > 0 && (dst.minCreatedAtUS == 0 || createdUS < dst.minCreatedAtUS) {
			dst.minCreatedAtUS = createdUS
		}
		if onMsg != nil {
			onMsg(tsMS, serverID)
		}
		if serverID != "" {
			fp := rawMessageFingerprint(raw, selfUID)
			if e.hasCommittedFingerprint(convID, serverID, fp) {
				continue
			}
			sm, _, mediaOK := e.normalizeToStoreMessage(ctx, raw)
			dst.msgs = append(dst.msgs, sm)
			if mediaOK {
				dst.pendingFPs = append(dst.pendingFPs, committedFPItem{serverID: serverID, fp: fp})
			} else {
				dst.evictFPs = append(dst.evictFPs, serverID)
			}
		} else {
			sm, _, _ := e.normalizeToStoreMessage(ctx, raw)
			dst.msgs = append(dst.msgs, sm)
		}
	}
}

func (e *Engine) identityRotated(startEpoch uint64, startSessionID string) bool {
	sessionChanged := e.cfg.Auth != nil && e.cfg.Auth.EffectiveSessionID() != startSessionID
	e.mu.Lock()
	rotated := e.identityEpoch != startEpoch || sessionChanged
	if rotated {
		e.clearIdentityLocked(false)
	}
	e.mu.Unlock()
	return rotated
}

func (e *Engine) ensureIdentity(ctx context.Context, forceRefresh bool) (*douyin.UserProfile, error) {
	const maxVerifyAttempts = 5
	for attempt := 0; attempt < maxVerifyAttempts; attempt++ {
		var curSessionID string
		if e.cfg.Auth != nil {
			curSessionID = e.cfg.Auth.EffectiveSessionID()
		}

		e.mu.Lock()
		existing := e.selfProfile
		published := e.selfPublished
		startEpoch := e.identityEpoch
		needRefresh := forceRefresh || attempt > 0 || e.selfID == "" || e.verifiedIdentityEpoch < startEpoch ||
			(e.cfg.Auth != nil && curSessionID != e.verifiedSessionID)
		e.mu.Unlock()

		if existing != nil && !needRefresh {
			if !published {
				_ = e.ensureSelfPublished(ctx)
			}
			return existing, nil
		}

		profile, err := e.cfg.Client.ProfileSelf(ctx)
		if err != nil {
			return nil, err
		}

		// M5 & M1 & Opus v3 #3: Never accept a stale verification if credentials/sessionid rotated while in-flight.
		if e.identityRotated(startEpoch, curSessionID) {
			if attempt < maxVerifyAttempts-1 {
				continue
			}
			return nil, fmt.Errorf("%w: sessionid rotated repeatedly during identity verification", douyin.ErrDegraded)
		}

		avatarID := e.ensureAvatarAsset(ctx, "user_avatar", profile.AvatarURL)
		if _, err := e.cfg.Store.BindAccount(ctx, profile.UID, store.AccountProfile{
			SecUID:       profile.SecUID,
			UniqueID:     profile.UniqueID,
			Nickname:     profile.Nickname,
			AvatarFileID: avatarID,
		}); err != nil {
			if errors.Is(err, store.ErrAccountMismatch) {
				e.mu.Lock()
				e.clearIdentityLocked(true)
				e.mu.Unlock()
				return nil, fmt.Errorf("%w: %w", auth.ErrAccountMismatch, err)
			}
			return nil, err
		}
		_, _, _ = e.cfg.Store.UpsertUsers(ctx, []store.User{{
			UID:          profile.UID,
			SecUID:       profile.SecUID,
			UniqueID:     profile.UniqueID,
			Nickname:     profile.Nickname,
			AvatarFileID: avatarID,
		}})

		postSessionChanged := e.cfg.Auth != nil && e.cfg.Auth.EffectiveSessionID() != curSessionID
		e.mu.Lock()
		if e.identityEpoch != startEpoch || postSessionChanged {
			e.clearIdentityLocked(false)
			e.mu.Unlock()
			if attempt < maxVerifyAttempts-1 {
				continue
			}
			return nil, fmt.Errorf("%w: sessionid rotated repeatedly during identity verification", douyin.ErrDegraded)
		}
		e.selfID = profile.UID
		cp := *profile
		e.selfProfile = &cp
		if startEpoch > e.verifiedIdentityEpoch {
			e.verifiedIdentityEpoch = startEpoch
		}
		e.verifiedSessionID = curSessionID
		e.mu.Unlock()

		if e.cfg.OnIdentityBound != nil {
			e.cfg.OnIdentityBound(cp)
		}

		// M10 hard constraint: emit channel.updated with selfID BEFORE any message/directory event!
		_ = e.ensureSelfPublished(ctx)
		return profile, nil
	}
	return nil, fmt.Errorf("%w: identity verification exhausted retry limit", douyin.ErrDegraded)
}

func (e *Engine) ensureSelfPublished(ctx context.Context) error {
	e.mu.Lock()
	if e.selfPublished || e.selfID == "" {
		e.mu.Unlock()
		return nil
	}
	profile := e.selfProfile
	selfID := e.selfID
	e.mu.Unlock()

	if e.cfg.Emitter == nil {
		e.mu.Lock()
		e.selfPublished = true
		e.mu.Unlock()
		return nil
	}

	info := e.buildChannelInfo(ctx, selfID, profile)
	if err := e.cfg.Emitter.EmitChannelUpdated(ctx, info); err != nil {
		return err
	}
	e.mu.Lock()
	e.selfPublished = true
	e.mu.Unlock()
	return nil
}

func (e *Engine) buildChannelInfo(ctx context.Context, selfID string, profile *douyin.UserProfile) model.ChannelInfo {
	snap := e.Status(ctx)
	e.mu.Lock()
	label := e.label
	e.mu.Unlock()

	info := model.ChannelInfo{
		Icon: e.cfg.ChannelIcon,
	}
	if selfID != "" {
		s := selfID
		info.SelfID = &s
	}
	var nickname string
	if profile != nil {
		nickname = strings.TrimSpace(profile.Nickname)
		if profile.AvatarURL != "" {
			if fileID := e.ensureAvatarAsset(ctx, "user_avatar", profile.AvatarURL); fileID != "" {
				av := "media://" + fileID + ".jpg"
				info.AvatarURL = &av
			}
		}
	}
	displayName := "抖音"
	if l := strings.TrimSpace(label); l != "" {
		displayName = l
	} else if nickname != "" {
		displayName = nickname
	}
	info.DisplayName = &displayName
	payloadMap := map[string]any{
		"authState": snap.AuthState,
	}
	if snap.ExpiresAt != "" {
		payloadMap["expiresAt"] = snap.ExpiresAt
	}
	if snap.RemainingDays != nil {
		payloadMap["remainingDays"] = *snap.RemainingDays
	}
	if snap.LastSyncAt != "" {
		payloadMap["lastSyncAt"] = snap.LastSyncAt
	}
	if raw, err := json.Marshal(payloadMap); err == nil {
		info.Payload = raw
	}
	return info
}

func (e *Engine) handlePathError(ctx context.Context, path string, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	if !e.hasCredentials() {
		e.setState(StateUnconfigured, "")
		return
	}
	if errors.Is(err, auth.ErrAccountMismatch) || errors.Is(err, store.ErrAccountMismatch) {
		e.mu.Lock()
		e.clearIdentityLocked(true)
		e.mu.Unlock()
		prev := e.setState(StateAuthExpired, "account_uid_mismatch: 登录凭据对应的抖音账号与目标账号不一致。")
		if prev != StateAuthExpired && e.cfg.Emitter != nil {
			_ = e.cfg.Emitter.EmitChannelUpdated(ctx, e.buildChannelInfo(ctx, "", nil))
		}
		return
	}
	if errors.Is(err, douyin.ErrAuthExpired) {
		prev := e.setState(StateAuthExpired, "Douyin session expired; please re-import Cookie.")
		if prev != StateAuthExpired && e.cfg.Emitter != nil {
			e.mu.Lock()
			selfID := e.selfID
			profile := e.selfProfile
			e.mu.Unlock()
			_ = e.cfg.Emitter.EmitChannelUpdated(ctx, e.buildChannelInfo(ctx, selfID, profile))
		}
		return
	}

	msg := err.Error()
	if errors.Is(err, douyin.ErrDegraded) {
		msg = "Upstream temporarily degraded; retrying with backoff."
		slog.Warn("douyin sync degraded", "path", path, "err", sanitizeDiagnosticError(err))
	}

	e.mu.Lock()
	if e.authState != StateAuthExpired && e.authState != StateUnconfigured {
		e.authState = StateDegraded
		e.lastError = msg
		if path == "sweep" {
			e.sweepBO.bump(e.cfg.DegradedInitialBackoff, e.cfg.DegradedMaxBackoff)
		} else {
			e.pollBO.bump(e.cfg.DegradedInitialBackoff, e.cfg.DegradedMaxBackoff)
		}
	}
	e.mu.Unlock()
}

func (e *Engine) markPathSucceeded(path string) {
	now := e.cfg.Now()
	e.mu.Lock()
	if path == "sweep" {
		e.sweepBO.delay = 0
	} else {
		e.pollBO.delay = 0
	}
	if e.pollBO.delay == 0 && e.sweepBO.delay == 0 {
		e.authState = StateReady
		e.lastError = ""
	}
	e.outageRecovering = false
	e.lastSyncAt = now
	e.seededLastSyncAt = true
	e.mu.Unlock()
}

func (e *Engine) clearAllDegraded() {
	e.mu.Lock()
	e.authState = StateReady
	e.lastError = ""
	e.resetAllBackoffsLocked()
	e.mu.Unlock()
	select {
	case e.pushWakeCh <- struct{}{}:
	default:
	}
}

func (e *Engine) setState(state, errMsg string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	prev := e.authState
	e.authState = state
	e.lastError = errMsg
	if state == StateReady || state == StateUnconfigured {
		e.resetAllBackoffsLocked()
	}
	return prev
}

func (e *Engine) currentState() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.authState
}

func (e *Engine) hasCredentials() bool {
	if e.cfg.Auth == nil {
		return true
	}
	return e.cfg.Auth.Current().HasSessionID()
}

func (e *Engine) inboxesInitialized(ctx context.Context) (bool, error) {
	for _, inbox := range inboxes {
		sc, err := e.cfg.Store.GetSyncCursor(ctx, int(inbox))
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !sc.Initialized {
			return false, nil
		}
	}
	return true, nil
}

func (e *Engine) prevLastSyncMS(ctx context.Context) int64 {
	e.mu.Lock()
	last := e.lastSyncAt
	e.mu.Unlock()

	if last.IsZero() && e.cfg.Store != nil {
		if t, err := e.cfg.Store.LatestSyncCursorTime(ctx); err == nil && !t.IsZero() {
			last = t
		}
	}
	if last.IsZero() {
		last = e.cfg.Now()
	}
	return last.UnixMilli()
}

func (e *Engine) shouldSuppressCreated(ctx context.Context) bool {
	e.mu.Lock()
	recovering := e.outageRecovering
	e.mu.Unlock()
	if recovering {
		return true
	}
	return e.isLongOutage(ctx)
}

func (e *Engine) isLongOutage(ctx context.Context) bool {
	now := e.cfg.Now()
	e.mu.Lock()
	last := e.lastSyncAt
	seeded := e.seededLastSyncAt
	e.mu.Unlock()

	if last.IsZero() && !seeded && e.cfg.Store != nil {
		if t, err := e.cfg.Store.LatestSyncCursorTime(ctx); err == nil && !t.IsZero() {
			e.mu.Lock()
			if e.lastSyncAt.IsZero() {
				e.lastSyncAt = t
				last = t
			}
			e.seededLastSyncAt = true
			e.mu.Unlock()
		}
	}
	if last.IsZero() || now.Before(last) {
		return false
	}
	return now.Sub(last) > e.cfg.OutageThreshold
}

func (e *Engine) reportTask(taskID, title, state string, current, total float64, unit, message string) {
	if e.cfg.OnTaskProgress != nil {
		e.cfg.OnTaskProgress(taskID, title, state, current, total, unit, message)
	}
}
