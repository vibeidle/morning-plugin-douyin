package media

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/fsutil"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

var (
	ErrNotFound     = store.ErrNotFound
	ErrExpired      = errors.New("media: asset expired")
	ErrSSRFBlocked  = errors.New("media: blocked by anti-SSRF policy")
	ErrBodyTooLarge = errors.New("media: upstream response exceeds size limit")
	ErrWaitTimeout  = errors.New("media: timed out waiting for background media fetch")
	ErrAuthRequired = errors.New("media: auth required to refresh expired media URL")
)

const (
	StatusPending = "pending"
	StatusCached  = "cached"
	StatusFailed  = "failed"
	StatusExpired = "expired"

	DefaultClientWaitTimeout   = 45 * time.Second
	DefaultAvatarCoverMaxBytes = 512 << 20 // 512 MiB
	defaultImageFetchTimeout   = 30 * time.Second
	defaultVideoFetchTimeout   = 5 * time.Minute
	defaultMediaUA             = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

// AssetRecord aliases store.MediaAsset so storage and media share a single record type without adapters.
type AssetRecord = store.MediaAsset

// AssetStore persists and retrieves media asset records.
type AssetStore interface {
	GetAsset(ctx context.Context, fileID string) (*AssetRecord, error)
	MarkAssetCached(ctx context.Context, fileID, localPath, mimeType, ext, sha256Hex string, sizeBytes int64) error
	UpdateAssetURL(ctx context.Context, fileID, originURL, skey string) error
	MarkAssetStatus(ctx context.Context, fileID, status string) error
	TouchAsset(ctx context.Context, fileID string, accessedAt time.Time) error
	ListEvictableAssets(ctx context.Context, kinds []string) ([]AssetRecord, error)
	DeleteAssetCache(ctx context.Context, fileID string) error
}

// CachedSizeStore is an optional AssetStore extension that reports total cached bytes
// for kinds via a lightweight aggregate query so eviction avoids loading all rows when below cap.
type CachedSizeStore interface {
	CachedBytesByKinds(ctx context.Context, kinds []string) (int64, error)
}

type messageRawStore interface {
	GetMessageRaw(ctx context.Context, serverID string) (string, error)
}

// URLRefresher refreshes an expired CDN URL (e.g., via cmd=301 re-fetch) on HTTP 403/410.
type URLRefresher func(ctx context.Context, asset *AssetRecord) (newURL string, newSKey string, err error)

// Config configures the media download, decrypt, cache, and HTTP serving Service.
type Config struct {
	MediaDir            string
	Store               AssetStore
	Refresher           URLRefresher
	FileURLResolver     func(ctx context.Context, convID, msgServerID, tosKey string) (string, error)
	ImageResigner       func(ctx context.Context, tosKey string) (string, error)
	InlineFallback      func(ctx context.Context, asset *AssetRecord) ([]byte, error)
	FileExpectedSize    func(ctx context.Context, asset *AssetRecord) (int64, bool)
	ClientWaitTimeout   time.Duration
	AvatarCoverMaxBytes int64
	GlobalMaxBytes      int64
	// Test seams (only for unit tests; production leaves these nil to enforce public IP DNS pinning).
	TestDialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	TestTLSConfig   *tls.Config
	TestResolveIP   func(ctx context.Context, host string) ([]netip.Addr, error)
}

type flight struct {
	done  chan struct{}
	asset *AssetRecord
	err   error
}

// Service manages on-demand AES-GCM decryption, anti-SSRF downloads, decoupled singleflight,
// 0600 local caching, LRU eviction, and GET/HEAD /files/* serving.
type Service struct {
	serviceCtx          context.Context
	mediaDir            string
	store               AssetStore
	refresher           URLRefresher
	fileURLResolver     func(ctx context.Context, convID, msgServerID, tosKey string) (string, error)
	imageResigner       func(ctx context.Context, tosKey string) (string, error)
	inlineFallback      func(ctx context.Context, asset *AssetRecord) ([]byte, error)
	fileExpectedSize    func(ctx context.Context, asset *AssetRecord) (int64, bool)
	clientWaitTimeout   time.Duration
	avatarCoverMaxBytes int64
	globalMaxBytes      int64
	httpClient          *http.Client

	flightsMu sync.Mutex
	flights   map[string]*flight

	evictMu sync.Mutex
}

// NewService creates a media Service bound to serviceCtx for background fetch decoupling.
func NewService(serviceCtx context.Context, cfg Config) *Service {
	if serviceCtx == nil {
		serviceCtx = context.Background()
	}
	waitTimeout := cfg.ClientWaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = DefaultClientWaitTimeout
	}
	avMax := cfg.AvatarCoverMaxBytes
	if avMax <= 0 {
		avMax = DefaultAvatarCoverMaxBytes
	}
	return &Service{
		serviceCtx:          serviceCtx,
		mediaDir:            cfg.MediaDir,
		store:               cfg.Store,
		refresher:           cfg.Refresher,
		fileURLResolver:     cfg.FileURLResolver,
		imageResigner:       cfg.ImageResigner,
		inlineFallback:      cfg.InlineFallback,
		fileExpectedSize:    cfg.FileExpectedSize,
		clientWaitTimeout:   waitTimeout,
		avatarCoverMaxBytes: avMax,
		globalMaxBytes:      cfg.GlobalMaxBytes,
		httpClient:          newSafeHTTPClient(cfg.TestDialContext, cfg.TestTLSConfig, cfg.TestResolveIP),
		flights:             make(map[string]*flight),
	}
}

// EnsureCached downloads, decrypts, and caches asset using singleflight bound to serviceCtx.
// Canceling reqCtx returns early for that caller WITHOUT canceling the shared background fetch.
func (s *Service) EnsureCached(reqCtx context.Context, asset *AssetRecord) (*AssetRecord, error) {
	if asset == nil {
		return nil, ErrNotFound
	}
	if asset.Status == StatusCached && asset.LocalPath != "" {
		if _, err := os.Stat(asset.LocalPath); err == nil {
			return asset, nil
		}
	}

	s.flightsMu.Lock()
	fl, exists := s.flights[asset.FileID]
	if !exists {
		fl = &flight{done: make(chan struct{})}
		s.flights[asset.FileID] = fl
		assetCopy := *asset
		go s.runFlight(fl, &assetCopy)
	}
	s.flightsMu.Unlock()

	timer := time.NewTimer(s.clientWaitTimeout)
	defer timer.Stop()

	select {
	case <-fl.done:
		return fl.asset, fl.err
	case <-reqCtx.Done():
		return nil, reqCtx.Err()
	case <-timer.C:
		return nil, ErrWaitTimeout
	}
}

func (s *Service) runFlight(fl *flight, asset *AssetRecord) {
	defer func() {
		s.flightsMu.Lock()
		delete(s.flights, asset.FileID)
		s.flightsMu.Unlock()
		close(fl.done)
	}()

	timeout := defaultImageFetchTimeout
	if strings.EqualFold(asset.Kind, "video") || strings.EqualFold(asset.Kind, "file") {
		timeout = defaultVideoFetchTimeout
	}
	bgCtx, cancel := context.WithTimeout(s.serviceCtx, timeout)
	defer cancel()

	res, err := s.fetchDecryptAndCache(bgCtx, asset)
	fl.asset = res
	fl.err = err
}

func (s *Service) tryInlineFallback(ctx context.Context, asset *AssetRecord) (*AssetRecord, bool, error) {
	if s.inlineFallback == nil || asset == nil {
		return nil, false, nil
	}
	data, err := s.inlineFallback(ctx, asset)
	if err != nil || len(data) == 0 {
		return nil, false, nil
	}
	mimeType, sniffedExt := SniffMagic(data)
	if !strings.HasPrefix(mimeType, "image/") {
		return nil, false, nil
	}
	ext := sniffedExt
	if ext == "" || ext == "bin" {
		ext = "webp"
	}
	localPath, shaHex, werr := s.writeCacheFileAtomic(asset.FileID, ext, data)
	if werr != nil {
		return nil, true, werr
	}
	if cerr := s.store.MarkAssetCached(ctx, asset.FileID, localPath, mimeType, ext, shaHex, int64(len(data))); cerr != nil {
		return nil, true, cerr
	}
	s.maybeEvict(ctx, asset.Kind, asset.FileID)

	updated := *asset
	updated.LocalPath = localPath
	updated.MIMEType = mimeType
	updated.Ext = ext
	updated.SHA256 = shaHex
	updated.SizeBytes = int64(len(data))
	updated.Status = StatusCached
	updated.LastAccessedAt = time.Now().UnixMilli()
	return &updated, true, nil
}

func (s *Service) resolveFileAssetURL(ctx context.Context, asset *AssetRecord) (string, error) {
	if s.fileURLResolver == nil || asset == nil || asset.ConvID == "" || asset.MsgServerID == "" || asset.TOSKey == "" {
		return "", ErrNotFound
	}
	freshURL, rerr := s.fileURLResolver(ctx, asset.ConvID, asset.MsgServerID, asset.TOSKey)
	if rerr != nil {
		if errors.Is(rerr, douyin.ErrAuthExpired) || errors.Is(rerr, ErrAuthRequired) {
			return "", ErrAuthRequired
		}
		return "", rerr
	}
	freshURL = NormalizeCDNURL(strings.TrimSpace(freshURL))
	if freshURL == "" {
		return "", ErrExpired
	}
	return freshURL, nil
}

func (s *Service) resignImageAssetURL(ctx context.Context, asset *AssetRecord) (string, error) {
	if s.imageResigner == nil || asset == nil || !strings.EqualFold(asset.Kind, "image") || strings.TrimSpace(asset.TOSKey) == "" {
		return "", ErrNotFound
	}
	resignedURL, rerr := s.imageResigner(ctx, asset.TOSKey)
	if rerr != nil {
		if errors.Is(rerr, douyin.ErrAuthExpired) || errors.Is(rerr, ErrAuthRequired) {
			return "", ErrAuthRequired
		}
		return "", rerr
	}
	resignedURL = NormalizeCDNURL(strings.TrimSpace(resignedURL))
	if resignedURL == "" {
		return "", ErrNotFound
	}
	return resignedURL, nil
}

func (s *Service) fetchDecryptAndCache(ctx context.Context, asset *AssetRecord) (*AssetRecord, error) {
	// Re-check store in case another flight just finished before we started.
	if fresh, err := s.store.GetAsset(ctx, asset.FileID); err == nil && fresh.Status == StatusCached && fresh.LocalPath != "" {
		if _, serr := os.Stat(fresh.LocalPath); serr == nil {
			return fresh, nil
		}
	}

	isFile := strings.EqualFold(asset.Kind, "file")
	var (
		raw           []byte
		err           error
		winningURL    string
		candidateSKey = strings.TrimSpace(asset.SKey)
	)

	if isFile {
		if strings.TrimSpace(asset.OriginURL) == "" {
			freshURL, rerr := s.resolveFileAssetURL(ctx, asset)
			if rerr != nil {
				if errors.Is(rerr, ErrAuthRequired) {
					return nil, ErrAuthRequired
				}
				if errors.Is(rerr, ErrNotFound) || errors.Is(rerr, ErrExpired) {
					_ = s.store.MarkAssetStatus(ctx, asset.FileID, StatusExpired)
					return nil, ErrExpired
				}
				return nil, rerr
			}
			raw, err = s.downloadWithCap(ctx, freshURL, asset.Kind)
			if err == nil {
				winningURL = freshURL
			}
		} else {
			raw, err = s.downloadWithCap(ctx, asset.OriginURL, asset.Kind)
			if err != nil && isHTTPStatus(err, http.StatusForbidden, http.StatusGone) && s.fileURLResolver != nil {
				oldURL := NormalizeCDNURL(strings.TrimSpace(asset.OriginURL))
				freshURL, rerr := s.resolveFileAssetURL(ctx, asset)
				if rerr != nil {
					if errors.Is(rerr, ErrAuthRequired) {
						return nil, ErrAuthRequired
					}
					if errors.Is(rerr, ErrNotFound) || errors.Is(rerr, ErrExpired) {
						_ = s.store.MarkAssetStatus(ctx, asset.FileID, StatusExpired)
						return nil, ErrExpired
					}
					return nil, rerr
				}
				if freshURL != "" && freshURL != oldURL {
					raw, err = s.downloadWithCap(ctx, freshURL, asset.Kind)
					if err == nil {
						winningURL = freshURL
					}
				}
			}
		}
		if err != nil && isHTTPStatus(err, http.StatusForbidden, http.StatusGone) {
			_ = s.store.MarkAssetStatus(ctx, asset.FileID, StatusExpired)
			return nil, ErrExpired
		}
		if err != nil {
			return nil, err
		}
	} else {
		// URL-less image assets: try ImageResigner (batch_build_image) for HD original first,
		// then fall back to embedded inline_pic WebP. Only persist winning URL/key AFTER decrypt succeeds (M8).
		if strings.TrimSpace(asset.OriginURL) == "" {
			if strings.EqualFold(asset.Kind, "image") && strings.TrimSpace(asset.TOSKey) != "" && s.imageResigner != nil {
				resignedURL, rerr := s.resignImageAssetURL(ctx, asset)
				if rerr != nil {
					if errors.Is(rerr, ErrAuthRequired) {
						return nil, ErrAuthRequired
					}
					if cached, ok, ferr := s.tryInlineFallback(ctx, asset); ok {
						return cached, ferr
					}
					if errors.Is(rerr, ErrNotFound) || errors.Is(rerr, ErrExpired) {
						_ = s.store.MarkAssetStatus(ctx, asset.FileID, StatusExpired)
						return nil, ErrExpired
					}
					return nil, rerr
				}
				raw, err = s.downloadWithCap(ctx, resignedURL, asset.Kind)
				if err == nil {
					winningURL = resignedURL
				} else {
					if cached, ok, ferr := s.tryInlineFallback(ctx, asset); ok {
						return cached, ferr
					}
					if isHTTPStatus(err, http.StatusForbidden, http.StatusNotFound, http.StatusGone) {
						_ = s.store.MarkAssetStatus(ctx, asset.FileID, StatusExpired)
						return nil, ErrExpired
					}
					return nil, err
				}
			} else {
				if cached, ok, ferr := s.tryInlineFallback(ctx, asset); ok {
					return cached, ferr
				}
				return nil, fmt.Errorf("%w: empty url", ErrSSRFBlocked)
			}
		} else {
			raw, err = s.downloadWithCap(ctx, asset.OriginURL, asset.Kind)
			if err != nil && isHTTPStatus(err, http.StatusForbidden, http.StatusGone) {
				var (
					hadTransientFailure bool
					lastTransientErr    error
					terminalExpiry      = true
				)
				if s.refresher != nil {
					oldURL := NormalizeCDNURL(strings.TrimSpace(asset.OriginURL))
					newURL, newSKey, rerr := s.refresher(ctx, asset)
					if rerr != nil {
						if errors.Is(rerr, douyin.ErrAuthExpired) || errors.Is(rerr, ErrAuthRequired) {
							return nil, ErrAuthRequired
						}
						if !errors.Is(rerr, ErrNotFound) && !errors.Is(rerr, ErrExpired) {
							hadTransientFailure = true
							lastTransientErr = rerr
							terminalExpiry = false
						}
					} else {
						// R2-M8: Preserve rotated key from RefreshMessageMedia across subsequent ImageResigner fallback!
						if trimmedKey := strings.TrimSpace(newSKey); trimmedKey != "" {
							candidateSKey = trimmedKey
						}
						if normNew := NormalizeCDNURL(strings.TrimSpace(newURL)); normNew != "" && normNew != oldURL {
							raw, err = s.downloadWithCap(ctx, normNew, asset.Kind)
							if err == nil {
								winningURL = normNew
								hadTransientFailure = false
								lastTransientErr = nil
							} else if !isHTTPStatus(err, http.StatusForbidden, http.StatusNotFound, http.StatusGone) {
								hadTransientFailure = true
								lastTransientErr = err
								terminalExpiry = false
							}
						}
					}
				}
				if err != nil && strings.EqualFold(asset.Kind, "image") && strings.TrimSpace(asset.TOSKey) != "" && s.imageResigner != nil {
					resignedURL, rerr := s.resignImageAssetURL(ctx, asset)
					if rerr != nil {
						if errors.Is(rerr, ErrAuthRequired) {
							return nil, ErrAuthRequired
						}
						if !errors.Is(rerr, ErrNotFound) && !errors.Is(rerr, ErrExpired) {
							hadTransientFailure = true
							lastTransientErr = rerr
							terminalExpiry = false
						}
					} else if resignedURL != "" {
						raw, err = s.downloadWithCap(ctx, resignedURL, asset.Kind)
						if err == nil {
							winningURL = resignedURL
							hadTransientFailure = false
							lastTransientErr = nil
						} else if !isHTTPStatus(err, http.StatusForbidden, http.StatusNotFound, http.StatusGone) {
							hadTransientFailure = true
							lastTransientErr = err
							terminalExpiry = false
						}
					}
				}
				if err != nil {
					if cached, ok, ferr := s.tryInlineFallback(ctx, asset); ok {
						return cached, ferr
					}
					if hadTransientFailure {
						if lastTransientErr != nil {
							return nil, lastTransientErr
						}
						return nil, err
					}
					if terminalExpiry && isHTTPStatus(err, http.StatusForbidden, http.StatusNotFound, http.StatusGone) {
						_ = s.store.MarkAssetStatus(ctx, asset.FileID, StatusExpired)
						return nil, ErrExpired
					}
					return nil, err
				}
			}
			if err != nil {
				return nil, err
			}
		}
	}

	data := raw
	winningSKey := candidateSKey
	if candidateSKey != "" {
		decryptWith := func(k string) ([]byte, error) {
			if IsAESGCMChunks(raw) {
				return DecryptAESGCMChunks(raw, k)
			}
			if isFile {
				// Live Douyin parity: files uploaded by Douyin Web's chunked uploader use
				// aes256gcm-chunks, while files encrypted via VOD CommitUploadInner Functions:[Encryption]
				// use standard single-block aes256gcm (nonce || ciphertext || tag).
				if plain, err := DecryptAESGCMChunks(raw, k); err == nil {
					return plain, nil
				}
				return DecryptAESGCM(raw, k)
			}
			return DecryptAESGCM(raw, k)
		}
		plain, derr := decryptWith(candidateSKey)
		if derr != nil && asset.SKey != "" && asset.SKey != candidateSKey {
			if fallbackPlain, ferr := decryptWith(asset.SKey); ferr == nil {
				plain = fallbackPlain
				derr = nil
				winningSKey = asset.SKey
			}
		}
		if derr != nil {
			_ = s.store.MarkAssetStatus(ctx, asset.FileID, StatusFailed)
			return nil, derr
		}
		// M7: Verify full decrypted plaintext size against expected data_size before caching.
		if isFile || IsAESGCMChunks(raw) {
			if expected, hasExpected := s.expectedFileSize(ctx, asset); hasExpected && expected > 0 && int64(len(plain)) != expected {
				return nil, fmt.Errorf("media: truncated decrypted file: got %d bytes, expected %d", len(plain), expected)
			}
		}
		data = plain
	}

	// R2-M8: Persist winning URL and winning key together ONLY AFTER download, decryption, and size check succeed.
	if (winningURL != "" && winningURL != asset.OriginURL) || (winningSKey != "" && winningSKey != asset.SKey) {
		if winningURL != "" {
			asset.OriginURL = winningURL
		}
		if winningSKey != "" {
			asset.SKey = winningSKey
		}
		_ = s.store.UpdateAssetURL(ctx, asset.FileID, asset.OriginURL, asset.SKey)
	}

	mimeType, sniffedExt := SniffMagic(data)
	ext := asset.Ext
	if isFile {
		if ext == "" {
			ext = sniffedExt
		}
		if ext == "" {
			ext = "bin"
		}
		if byExt := mimeForExt(ext); byExt != "application/octet-stream" {
			mimeType = byExt
		}
	} else {
		if sniffedExt != "" && sniffedExt != "bin" {
			ext = sniffedExt
		}
		if ext == "" {
			ext = "bin"
		}
	}

	localPath, shaHex, err := s.writeCacheFileAtomic(asset.FileID, ext, data)
	if err != nil {
		return nil, err
	}
	if err := s.store.MarkAssetCached(ctx, asset.FileID, localPath, mimeType, ext, shaHex, int64(len(data))); err != nil {
		return nil, err
	}

	// Evict only avatar/cover by default (512 MiB LRU), never chat media unless GlobalMaxBytes is set.
	s.maybeEvict(ctx, asset.Kind, asset.FileID)

	updated := *asset
	updated.LocalPath = localPath
	updated.MIMEType = mimeType
	updated.Ext = ext
	updated.SHA256 = shaHex
	updated.SizeBytes = int64(len(data))
	updated.Status = StatusCached
	updated.LastAccessedAt = time.Now().UnixMilli()
	return &updated, nil
}

func (s *Service) downloadWithCap(ctx context.Context, rawURL, kind string) ([]byte, error) {
	u, err := url.Parse(strings.TrimSpace(NormalizeCDNURL(rawURL)))
	if err != nil {
		return nil, fmt.Errorf("%w: malformed url", ErrSSRFBlocked)
	}
	if err := ValidateHopURL(u); err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("media: invalid download request")
	}
	req.Header.Set("User-Agent", defaultMediaUA)
	req.Header.Set("Referer", "https://www.douyin.com/")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, ErrSSRFBlocked) {
			return nil, ErrSSRFBlocked
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		// M5: Never return raw *url.Error containing private signed CDN URLs or query parameters.
		return nil, fmt.Errorf("media: upstream download transport error")
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, &httpStatusError{Code: resp.StatusCode}
	}

	capBytes := MaxBodyBytes(kind)
	if resp.ContentLength > capBytes {
		return nil, ErrBodyTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, capBytes+1))
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("media: upstream download read error")
	}
	if int64(len(data)) > capBytes {
		return nil, ErrBodyTooLarge
	}
	return data, nil
}

func (s *Service) writeCacheFileAtomic(fileID, ext string, data []byte) (string, string, error) {
	target := filepath.Join(s.mediaDir, fileID+"."+ext)
	if err := fsutil.WriteFileAtomic(target, data, 0o600, ".media-*.tmp", false); err != nil {
		return "", "", fmt.Errorf("media: %w", err)
	}
	sum := sha256.Sum256(data)
	return target, hex.EncodeToString(sum[:]), nil
}

func (s *Service) expectedFileSize(ctx context.Context, asset *AssetRecord) (int64, bool) {
	if asset == nil {
		return 0, false
	}
	if s.fileExpectedSize != nil {
		if sz, ok := s.fileExpectedSize(ctx, asset); ok {
			return sz, true
		}
	}
	if asset.MsgServerID != "" {
		if mrs, ok := s.store.(messageRawStore); ok {
			if raw, err := mrs.GetMessageRaw(ctx, asset.MsgServerID); err == nil && strings.TrimSpace(raw) != "" {
				var obj map[string]any
				if err := json.Unmarshal([]byte(raw), &obj); err == nil {
					// R2-M7: Match normalize.go:461 semantics — pick the first POSITIVE (> 0) value across
					// data_size then size so data_size=0 + size=2061 enforces 2061 B, while legitimate 0-byte
					// empty files (both 0 or absent) still return 0, true.
					var (
						hasAny bool
						best   int64
					)
					for _, k := range []string{"data_size", "size"} {
						if v, exists := obj[k]; exists && v != nil {
							if sz, ok := parseNonNegInt64(v); ok {
								hasAny = true
								if sz > 0 {
									best = sz
									break
								}
							}
						}
					}
					if hasAny {
						if best > 0 {
							return best, true
						}
						if asset.Status != StatusCached && asset.SizeBytes > 0 {
							return asset.SizeBytes, true
						}
						return 0, true
					}
				}
			}
		}
	}
	if asset.Status != StatusCached && asset.SizeBytes > 0 {
		return asset.SizeBytes, true
	}
	return 0, false
}

func parseNonNegInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		if n < 0 {
			return 0, false
		}
		return int64(n), true
	case int64:
		if n < 0 {
			return 0, false
		}
		return n, true
	case string:
		p, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64)
		if err != nil || p < 0 {
			return 0, false
		}
		return p, true
	default:
		return 0, false
	}
}

// CacheLocalBytes stores already-available plaintext bytes (e.g. newly uploaded outbound image/file)
// directly into the local 0600 media cache, marks the asset cached, and enforces cache budgets (M17).
func (s *Service) CacheLocalBytes(ctx context.Context, fileID, ext, mimeType string, data []byte) error {
	if s == nil || s.store == nil || strings.TrimSpace(fileID) == "" || len(data) == 0 {
		return nil
	}
	var kind string
	if existing, gerr := s.store.GetAsset(ctx, fileID); gerr == nil && existing != nil {
		kind = existing.Kind
	}
	ext = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(ext)), ".")
	sniffedMIME, sniffedExt := SniffMagic(data)
	if ext == "" {
		ext = sniffedExt
	}
	if ext == "" {
		ext = "bin"
	}
	if strings.TrimSpace(mimeType) == "" {
		if byExt := mimeForExt(ext); byExt != "application/octet-stream" {
			mimeType = byExt
		} else {
			mimeType = sniffedMIME
		}
	}
	localPath, shaHex, err := s.writeCacheFileAtomic(fileID, ext, data)
	if err != nil {
		return err
	}
	if err := s.store.MarkAssetCached(ctx, fileID, localPath, mimeType, ext, shaHex, int64(len(data))); err != nil {
		_ = os.Remove(localPath)
		return err
	}
	s.maybeEvict(ctx, kind, fileID)
	return nil
}

// OpenLocalFile opens a media asset by fileID (fetching/decrypting on demand if pending)
// and returns an open file handle plus its MIME type.
func (s *Service) OpenLocalFile(ctx context.Context, fileID string) (*os.File, string, error) {
	if s == nil || s.store == nil || strings.TrimSpace(fileID) == "" {
		return nil, "", ErrNotFound
	}
	asset, err := s.store.GetAsset(ctx, fileID)
	if err != nil {
		return nil, "", err
	}
	cached, err := s.EnsureCached(ctx, asset)
	if err != nil {
		return nil, "", err
	}
	f, err := os.Open(cached.LocalPath)
	if err != nil {
		return nil, "", err
	}
	return f, mimeForAsset(cached), nil
}

func (s *Service) maybeEvict(ctx context.Context, justCachedKind, protectFileID string) {
	s.evictMu.Lock()
	defer s.evictMu.Unlock()

	if justCachedKind == "avatar" || justCachedKind == "cover" {
		s.evictKindsToBudget(ctx, []string{"avatar", "cover"}, s.avatarCoverMaxBytes, protectFileID)
	}
	if s.globalMaxBytes > 0 {
		s.evictKindsToBudget(ctx, nil, s.globalMaxBytes, protectFileID)
	}
}

func (s *Service) evictKindsToBudget(ctx context.Context, kinds []string, budget int64, protectFileID string) {
	if budget <= 0 {
		return
	}
	if cs, ok := s.store.(CachedSizeStore); ok {
		total, err := cs.CachedBytesByKinds(ctx, kinds)
		if err == nil && total <= budget {
			return
		}
	}
	items, err := s.store.ListEvictableAssets(ctx, kinds)
	if err != nil || len(items) == 0 {
		return
	}
	var total int64
	for _, it := range items {
		total += it.SizeBytes
	}
	for _, it := range items {
		if total <= budget {
			break
		}
		if it.FileID == protectFileID {
			continue
		}
		if it.LocalPath != "" {
			_ = os.Remove(it.LocalPath)
		}
		_ = s.store.DeleteAssetCache(ctx, it.FileID)
		total -= it.SizeBytes
	}
}
