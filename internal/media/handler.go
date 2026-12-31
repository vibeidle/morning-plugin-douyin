package media

import (
	"context"
	"errors"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	channelhttp "github.com/vibeidle/morning/pkg/channel/http"
	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/mediaref"
)

// ServeHTTP handles GET and HEAD requests on /files/<fileID>[.ext][/name].
//   - Preserves percent-encoded path segments via r.URL.EscapedPath().
//   - HEAD never triggers upstream downloads and always returns an empty body.
//   - Cached files are served with http.ServeContent (supporting Range 206, 304, 416).
//   - Handler-generated errors use morning's standard JSON error envelope (code/message).
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeErrorJSON(w, r, http.StatusMethodNotAllowed, "common.method_not_allowed", "Method not allowed.", nil)
		return
	}

	rest, ok := strings.CutPrefix(r.URL.EscapedPath(), "/files/")
	if !ok || rest == "" {
		writeErrorJSON(w, r, http.StatusNotFound, "common.not_found", "Media not found.", nil)
		return
	}
	ref, err := mediaref.Parse("media://" + rest)
	if err != nil {
		writeErrorJSON(w, r, http.StatusBadRequest, "common.invalid_argument", "Invalid media reference.", nil)
		return
	}

	asset, err := s.store.GetAsset(r.Context(), ref.FileID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeErrorJSON(w, r, http.StatusNotFound, "common.not_found", "Media not found.", nil)
			return
		}
		writeErrorJSON(w, r, http.StatusInternalServerError, "common.internal", "Media lookup failed.", nil)
		return
	}

	// HEAD must NEVER trigger upstream download.
	if r.Method == http.MethodHead {
		if asset.Status == StatusCached && asset.LocalPath != "" {
			if s.serveLocalFile(w, r, asset) {
				return
			}
		}
		if asset.Status == StatusExpired {
			writeErrorJSON(w, r, http.StatusGone, "media.expired", "Media asset expired.", nil)
			return
		}
		ct := mimeForAsset(asset)
		w.Header().Set("Content-Type", ct)
		w.Header().Set("Accept-Ranges", "bytes")
		w.WriteHeader(http.StatusOK)
		return
	}

	// GET: serve from local cache if already present on disk.
	if asset.Status == StatusCached && asset.LocalPath != "" {
		if s.serveLocalFile(w, r, asset) {
			_ = s.store.TouchAsset(r.Context(), asset.FileID, time.Now().UTC())
			return
		}
	}

	// On-demand decoupled singleflight fetch & decrypt.
	cached, err := s.EnsureCached(r.Context(), asset)
	if err != nil {
		s.writeFetchError(w, r, err)
		return
	}
	if !s.serveLocalFile(w, r, cached) {
		writeErrorJSON(w, r, http.StatusInternalServerError, "common.internal", "Cached file unavailable.", nil)
		return
	}
	_ = s.store.TouchAsset(r.Context(), cached.FileID, time.Now().UTC())
}

// ResolveFiles implements the morning Channel file.resolve contract:
//   - Known assets return empty URL so morning proxies through GET /files/* (never exposing CDN URL or skey).
//   - Invalid refs return model.FileErrorInvalid; unknown assets return model.FileErrorNotFound.
func (s *Service) ResolveFiles(ctx context.Context, req model.FileResolveRequest) model.FileResolveResponse {
	items := make([]model.FileResolveItem, 0, len(req.Refs))
	for _, raw := range req.Refs {
		ref, err := mediaref.Parse(raw)
		if err != nil {
			items = append(items, model.FileResolveItem{
				Ref:   raw,
				Error: model.FileErrorInvalid,
			})
			continue
		}
		_, err = s.store.GetAsset(ctx, ref.FileID)
		if err != nil {
			items = append(items, model.FileResolveItem{
				Ref:   raw,
				Error: model.FileErrorNotFound,
			})
			continue
		}
		items = append(items, model.FileResolveItem{
			Ref: raw,
			URL: "",
		})
	}
	return model.FileResolveResponse{Items: items}
}

func (s *Service) serveLocalFile(w http.ResponseWriter, r *http.Request, asset *AssetRecord) bool {
	f, err := os.Open(asset.LocalPath)
	if err != nil {
		return false
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil || st.IsDir() {
		return false
	}
	w.Header().Set("Content-Type", mimeForAsset(asset))
	w.Header().Set("Cache-Control", "private, max-age=86400")
	http.ServeContent(w, r, filepath.Base(asset.LocalPath), st.ModTime(), f)
	return true
}

func (s *Service) writeFetchError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrAuthRequired):
		writeErrorJSON(w, r, http.StatusServiceUnavailable, "channel.action_required",
			"Douyin credentials expired; please update Cookie in admin settings.",
			map[string]any{"reason": "action_required"})
	case errors.Is(err, ErrWaitTimeout):
		w.Header().Set("Retry-After", "5")
		writeErrorJSON(w, r, http.StatusServiceUnavailable, "common.unavailable",
			"Media fetch still in progress; retry shortly.", nil)
	case errors.Is(err, ErrExpired):
		writeErrorJSON(w, r, http.StatusGone, "media.expired", "Media asset expired.", nil)
	case errors.Is(err, ErrNotFound):
		writeErrorJSON(w, r, http.StatusNotFound, "common.not_found", "Media not found.", nil)
	case errors.Is(err, ErrSSRFBlocked):
		writeErrorJSON(w, r, http.StatusForbidden, "common.permission_denied",
			"Upstream media URL blocked by security policy.", nil)
	case errors.Is(err, ErrBodyTooLarge):
		writeErrorJSON(w, r, http.StatusBadGateway, "common.upstream",
			"Upstream media exceeds size limit.", nil)
	case errors.Is(err, context.Canceled):
		writeErrorJSON(w, r, 499, "common.canceled", "Request canceled.", nil)
	default:
		writeErrorJSON(w, r, http.StatusBadGateway, "common.upstream",
			"Failed to fetch upstream media.", nil)
	}
}

func writeErrorJSON(w http.ResponseWriter, r *http.Request, status int, code, message string, data any) {
	channelhttp.WriteResponse(w, r, status, channelhttp.Response{
		Code:    code,
		Message: message,
		Data:    data,
	})
}

func mimeForAsset(asset *AssetRecord) string {
	if asset != nil && asset.MIMEType != "" {
		return asset.MIMEType
	}
	if asset == nil {
		return "application/octet-stream"
	}
	return mimeForExt(asset.Ext)
}

func mimeForExt(ext string) string {
	ext = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(ext)), ".")
	switch ext {
	case "jpg", "jpeg":
		return "image/jpeg"
	case "png":
		return "image/png"
	case "gif":
		return "image/gif"
	case "webp":
		return "image/webp"
	case "heic":
		return "image/heic"
	case "svg":
		return "image/svg+xml"
	case "mp4":
		return "video/mp4"
	case "mov":
		return "video/quicktime"
	case "mpeg", "mp3":
		return "audio/mpeg"
	case "m4a":
		return "audio/mp4"
	case "wav":
		return "audio/wav"
	case "ogg":
		return "audio/ogg"
	case "txt":
		return "text/plain"
	case "md":
		return "text/markdown"
	case "csv":
		return "text/csv"
	case "json":
		return "application/json"
	case "xml":
		return "application/xml"
	case "html", "htm":
		return "text/html"
	case "pdf":
		return "application/pdf"
	case "zip":
		return "application/zip"
	case "gz", "gzip":
		return "application/gzip"
	case "tar":
		return "application/x-tar"
	case "7z":
		return "application/x-7z-compressed"
	case "rar":
		return "application/vnd.rar"
	case "doc":
		return "application/msword"
	case "docx":
		return "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
	case "xls":
		return "application/vnd.ms-excel"
	case "xlsx":
		return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case "ppt":
		return "application/vnd.ms-powerpoint"
	case "pptx":
		return "application/vnd.openxmlformats-officedocument.presentationml.presentation"
	case "", "bin":
		return "application/octet-stream"
	default:
		if m := mime.TypeByExtension("." + ext); m != "" {
			if base, _, ok := strings.Cut(m, ";"); ok {
				return strings.TrimSpace(base)
			}
			return m
		}
		return "application/octet-stream"
	}
}
