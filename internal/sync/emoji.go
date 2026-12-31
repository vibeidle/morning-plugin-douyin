package sync

import (
	"context"
	"strings"
	stdsync "sync"
	"time"

	"github.com/vibeidle/morning/pkg/mediaref"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

// EmojiRegistry maintains a thread-safe in-memory mapping from official Douyin
// inline emoji display names (e.g. "[捂脸]") to deterministic media:// references
// backed by pending media_assets rows (lazy-downloaded on first GET /files/* request).
type EmojiRegistry struct {
	mu     stdsync.RWMutex
	store  *store.Store
	byName map[string]string
}

// NewEmojiRegistry creates an EmojiRegistry backed by st, preloading any previously
// registered emoji assets from SQLite so offline restarts resolve immediately.
func NewEmojiRegistry(st *store.Store) *EmojiRegistry {
	r := &EmojiRegistry{
		store:  st,
		byName: make(map[string]string),
	}
	if st != nil {
		if existing, err := st.ListMediaAssetsByKind(context.Background(), "emoji"); err == nil {
			for _, ma := range existing {
				name := strings.TrimSpace(ma.TOSKey)
				if name == "" || ma.FileID == "" {
					continue
				}
				ext := strings.TrimSpace(ma.Ext)
				if ext == "" {
					ext = "png"
				}
				ref := mediaref.Reference{FileID: ma.FileID, Ext: ext}.String()
				r.byName[name] = ref
			}
		}
	}
	return r
}

// Register idempotently persists/reuses media_assets rows for each emoji item
// (source_key = "emoji:" + uri, kind = "emoji", ext = "png") without performing
// any upfront media downloads, and updates the in-memory lookup map.
func (r *EmojiRegistry) Register(ctx context.Context, items []douyin.EmojiItem) (int, error) {
	if r == nil || len(items) == 0 {
		return 0, nil
	}
	updated := make(map[string]string, len(items))
	for _, it := range items {
		name := strings.TrimSpace(it.DisplayName)
		uri := strings.TrimSpace(it.URI)
		rawURL := media.NormalizeCDNURL(strings.TrimSpace(it.URL))
		if name == "" || uri == "" || rawURL == "" {
			continue
		}
		if r.store == nil {
			continue
		}
		ma, err := r.store.EnsureMediaAsset(ctx, store.MediaAsset{
			SourceKey: "emoji:" + uri,
			Kind:      "emoji",
			OriginURL: rawURL,
			TOSKey:    name,
			Ext:       "png",
		})
		if err != nil {
			return len(updated), err
		}
		// Keep OriginURL fresh for uncached emoji assets if CDN URL rotated.
		if ma.Status != "cached" && ma.OriginURL != rawURL {
			_ = r.store.UpdateMediaAssetStatus(ctx, ma.FileID, store.MediaAssetUpdate{
				OriginURL: rawURL,
				TOSKey:    name,
			})
		}
		ref := mediaref.Reference{FileID: ma.FileID, Ext: "png"}.String()
		updated[name] = ref
	}

	if len(updated) > 0 {
		r.mu.Lock()
		for k, v := range updated {
			r.byName[k] = v
		}
		r.mu.Unlock()
	}
	return len(updated), nil
}

// Lookup returns the media:// reference for an official Douyin inline emoji display name (e.g. "[捂脸]").
func (r *EmojiRegistry) Lookup(displayName string) (string, bool) {
	if r == nil || displayName == "" {
		return "", false
	}
	r.mu.RLock()
	ref, ok := r.byName[displayName]
	r.mu.RUnlock()
	return ref, ok
}

// Len returns the number of registered emoji display names.
func (r *EmojiRegistry) Len() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	n := len(r.byName)
	r.mu.RUnlock()
	return n
}

// EmojiRegistry exposes the Engine's thread-safe official inline emoji registry.
func (e *Engine) EmojiRegistry() *EmojiRegistry {
	if e == nil {
		return nil
	}
	return e.emojiReg
}

// RefreshEmojis fetches the official Douyin inline emoji catalog and registers
// deterministic media_assets rows without downloading PNGs upfront.
// Failure NEVER blocks sync or marks the engine degraded/auth_expired.
func (e *Engine) RefreshEmojis(ctx context.Context) (int, error) {
	if e == nil || e.cfg.Client == nil || e.emojiReg == nil {
		return 0, nil
	}
	items, err := e.cfg.Client.EmojiList(ctx)
	if err != nil {
		return 0, err
	}
	return e.emojiReg.Register(ctx, items)
}

func (e *Engine) maybeTriggerEmojiRefresh(ctx context.Context, now time.Time) {
	if e == nil || e.cfg.Client == nil || e.emojiReg == nil {
		return
	}
	e.mu.Lock()
	if e.emojiRefreshing || (!e.emojiNextAt.IsZero() && now.Before(e.emojiNextAt)) {
		e.mu.Unlock()
		return
	}
	e.emojiRefreshing = true
	refreshInterval := e.cfg.EmojiRefreshInterval
	e.mu.Unlock()

	e.emojiWg.Add(1)
	go func() {
		defer e.emojiWg.Done()
		refreshCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()

		_, err := e.RefreshEmojis(refreshCtx)
		doneAt := e.cfg.Now()

		e.mu.Lock()
		e.emojiRefreshing = false
		if err == nil {
			e.emojiNextAt = doneAt.Add(refreshInterval)
		} else {
			retryAfter := min(time.Hour, refreshInterval)
			if retryAfter <= 0 {
				retryAfter = time.Hour
			}
			e.emojiNextAt = doneAt.Add(retryAfter)
		}
		e.mu.Unlock()
	}()
}
