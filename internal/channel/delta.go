package channel

import (
	"context"
	"sync"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"
)

// DefaultDeltaBackoff implements SPEC §3.4 N2 conflict retry backoff: 500ms -> 5s -> 30s -> 60s.
var DefaultDeltaBackoff = []time.Duration{
	500 * time.Millisecond,
	5 * time.Second,
	30 * time.Second,
	60 * time.Second,
}

// DeltaReporter submits sync.delta events to morning (satisfied by *morningchannel.Service).
type DeltaReporter interface {
	ReportSyncDelta(ctx context.Context, delta model.SyncDelta) (model.SyncStatus, error)
}

// DeltaManager enforces SPEC §3.4 N2 single-flight sync.delta reporting and conflict backoff recovery:
//   - M8: NotifyChange dispatches asynchronously on the service lifecycle context so slow delta
//     round-trips never block message.list/sync.now callers or eat into the 8s backfill budget.
//   - On normal delta conflict, switches once to fullSyncRequired=true.
//   - When fullSyncRequired itself receives conflict, keeps at most ONE pending confirmation in flight
//     and retries on 500ms -> 5s -> 30s -> 60s backoff without starving message.created events.
//   - M7: An ack for sentSeq only clears recovery when sentSeq >= pendingSeq so newer versions are never lost.
type DeltaManager struct {
	reporter DeltaReporter
	schedule []time.Duration

	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	mu         sync.Mutex
	closed     bool
	inFlight   bool
	inRecovery bool
	pendingSeq int64
	retryStep  int
	retryTimer *time.Timer
	wg         sync.WaitGroup
}

// NewDeltaManager creates a single-flight N2 DeltaManager bound to its own service lifecycle context.
func NewDeltaManager(reporter DeltaReporter, schedule []time.Duration) *DeltaManager {
	if len(schedule) == 0 {
		schedule = DefaultDeltaBackoff
	}
	cp := make([]time.Duration, len(schedule))
	copy(cp, schedule)
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	return &DeltaManager{
		reporter:   reporter,
		schedule:   cp,
		lifeCtx:    lifeCtx,
		lifeCancel: lifeCancel,
	}
}

// Close cancels the lifecycle context, stops any pending backoff retry timer, and waits for in-flight calls.
func (d *DeltaManager) Close() {
	d.mu.Lock()
	d.closed = true
	if d.retryTimer != nil {
		if d.retryTimer.Stop() {
			d.wg.Done()
		}
		d.retryTimer = nil
	}
	d.mu.Unlock()
	d.lifeCancel()
	d.wg.Wait()
}

// OnConnected sends the initial {seq: currentSeq, fullSyncRequired: true} upon connection readiness.
func (d *DeltaManager) OnConnected(_ context.Context, currentSeq int64) {
	if currentSeq < 1 {
		currentSeq = 1
	}
	d.enterFullSyncRecovery(currentSeq, true)
}

// NotifyChange asynchronously submits an incremental sync.delta or coalesces it into an active
// single-flight send/recovery without blocking the caller (M7, M8).
func (d *DeltaManager) NotifyChange(_ context.Context, delta model.SyncDelta) {
	if d.reporter == nil {
		return
	}
	if delta.Seq < 1 {
		delta.Seq = 1
	}
	if delta.FullSyncRequired {
		d.enterFullSyncRecovery(delta.Seq, false)
		return
	}

	d.mu.Lock()
	if d.closed || d.lifeCtx.Err() != nil {
		d.mu.Unlock()
		return
	}
	if delta.Seq > d.pendingSeq {
		d.pendingSeq = delta.Seq
	}
	if d.inRecovery || d.inFlight {
		// Single-flight deduplication: coalesce into pendingSeq; active sender/recovery will pick it up.
		d.mu.Unlock()
		return
	}
	d.inFlight = true
	d.wg.Add(1)
	d.mu.Unlock()

	go d.sendNormalDelta(delta)
}

func (d *DeltaManager) sendNormalDelta(delta model.SyncDelta) {
	defer d.wg.Done()

	if d.lifeCtx.Err() != nil {
		d.mu.Lock()
		d.inFlight = false
		d.mu.Unlock()
		return
	}

	status, err := d.reporter.ReportSyncDelta(d.lifeCtx, delta)

	d.mu.Lock()
	d.inFlight = false
	if d.closed || d.lifeCtx.Err() != nil {
		d.mu.Unlock()
		return
	}

	switch {
	case err != nil || status == model.SyncConflict:
		// Transition directly into single-flight fullSyncRequired recovery.
		if delta.Seq > d.pendingSeq {
			d.pendingSeq = delta.Seq
		}
		if d.inRecovery {
			d.mu.Unlock()
			return
		}
		d.inRecovery = true
		d.retryStep = 0
		d.wg.Add(1)
		d.mu.Unlock()
		go d.attemptFullSync()
		return
	case status == model.SyncAccepted || status == model.SyncDuplicate || status == model.SyncRejected:
		// M7: If a newer seq arrived while this normal delta was in flight, ensure it is confirmed too.
		if d.pendingSeq > delta.Seq && !d.inRecovery {
			d.inRecovery = true
			d.retryStep = 0
			d.wg.Add(1)
			d.mu.Unlock()
			go d.attemptFullSync()
			return
		}
		d.mu.Unlock()
		return
	default:
		d.mu.Unlock()
	}
}

func (d *DeltaManager) enterFullSyncRecovery(seq int64, resetBackoff bool) {
	if d.reporter == nil {
		return
	}
	d.mu.Lock()
	if d.closed || d.lifeCtx.Err() != nil {
		d.mu.Unlock()
		return
	}
	if seq > d.pendingSeq {
		d.pendingSeq = seq
	}
	if d.inRecovery {
		if resetBackoff {
			d.retryStep = 0
		}
		d.mu.Unlock()
		return
	}
	d.inRecovery = true
	d.retryStep = 0
	d.wg.Add(1)
	d.mu.Unlock()

	go d.attemptFullSync()
}

func (d *DeltaManager) attemptFullSync() {
	defer d.wg.Done()

	if d.lifeCtx.Err() != nil {
		d.mu.Lock()
		d.inRecovery = false
		d.mu.Unlock()
		return
	}

	d.mu.Lock()
	if d.closed {
		d.inRecovery = false
		d.mu.Unlock()
		return
	}
	sentSeq := d.pendingSeq
	if sentSeq < 1 {
		sentSeq = 1
	}
	d.mu.Unlock()

	status, err := d.reporter.ReportSyncDelta(d.lifeCtx, model.SyncDelta{
		Seq:              sentSeq,
		FullSyncRequired: true,
	})

	d.mu.Lock()
	if d.closed || d.lifeCtx.Err() != nil {
		d.inRecovery = false
		d.mu.Unlock()
		return
	}

	if err == nil && (status == model.SyncAccepted || status == model.SyncDuplicate || status == model.SyncRejected) {
		// M7: Only clear recovery when the acknowledged seq covers all updates observed up to now.
		if d.pendingSeq <= sentSeq {
			d.inRecovery = false
			d.retryStep = 0
			if d.retryTimer != nil {
				if d.retryTimer.Stop() {
					d.wg.Done()
				}
				d.retryTimer = nil
			}
			d.mu.Unlock()
			return
		}
		// A newer directory version arrived while sentSeq was in flight; immediately confirm the newer version.
		d.retryStep = 0
		d.wg.Add(1)
		d.mu.Unlock()
		go d.attemptFullSync()
		return
	}

	// Still conflict or transient error -> schedule ONE backoff retry on the service lifecycle context.
	step := d.retryStep
	if step >= len(d.schedule) {
		step = len(d.schedule) - 1
	} else {
		d.retryStep++
	}
	delay := d.schedule[step]
	d.wg.Add(1)
	d.retryTimer = time.AfterFunc(delay, func() {
		d.attemptFullSync()
	})
	d.mu.Unlock()
}
