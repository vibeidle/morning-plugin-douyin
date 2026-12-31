package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vibeidle/morning/pkg/id"
)

// MediaAsset represents a row in media_assets and is shared directly with internal/media.
// String and GoString strictly redact SKey and URL query parameters.
type MediaAsset struct {
	FileID         string
	SourceKey      string
	MsgServerID    string
	ConvID         string
	Kind           string
	OriginURL      string
	TOSKey         string
	SKey           string
	MIMEType       string
	Ext            string
	SizeBytes      int64
	SHA256         string
	LocalPath      string
	Status         string
	LastAccessedAt int64
	CreatedAt      int64
}

// String returns a redacted summary with zero secret material (no skey, no signed query params).
func (a *MediaAsset) String() string {
	if a == nil {
		return "MediaAsset<nil>"
	}
	return fmt.Sprintf("MediaAsset{file_id=%q kind=%q status=%q mime=%q size=%d has_skey=%t}",
		a.FileID, a.Kind, a.Status, a.MIMEType, a.SizeBytes, a.SKey != "")
}

// GoString implements fmt.GoStringer so %#v never leaks secrets.
func (a *MediaAsset) GoString() string {
	return a.String()
}

// MediaAssetUpdate specifies fields to update via UpdateMediaAssetStatus.
type MediaAssetUpdate struct {
	Status         string
	LocalPath      string
	MIMEType       string
	Ext            string
	SizeBytes      int64
	SHA256         string
	OriginURL      string
	TOSKey         string
	SKey           string
	LastAccessedAt int64
}

const mediaAssetColumns = `
	file_id, source_key, msg_server_id, conv_id, kind,
	origin_url, tos_key, skey, mime_type, ext,
	size_bytes, sha256, local_path, status, last_accessed_at, created_at
`

// EnsureMediaAsset idempotently returns the stable media asset for asset.SourceKey,
// generating a 26-char Crockford base32 TypeID ("file_...") on first insert.
func (s *Store) EnsureMediaAsset(ctx context.Context, asset MediaAsset) (*MediaAsset, error) {
	asset.SourceKey = strings.TrimSpace(asset.SourceKey)
	asset.Kind = strings.TrimSpace(asset.Kind)
	if asset.SourceKey == "" || asset.Kind == "" {
		return nil, fmt.Errorf("%w: source_key and kind are required", ErrInvalidArgument)
	}
	now := time.Now().UnixMilli()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin ensure media tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := scanMediaAssetRow(tx.QueryRowContext(ctx, `
		SELECT `+mediaAssetColumns+` FROM media_assets WHERE source_key = ?
	`, asset.SourceKey))
	switch {
	case err == nil:
		// Backfill empty source metadata if newly provided, while preserving stable file_id.
		updated := false
		if existing.MsgServerID == "" && asset.MsgServerID != "" {
			existing.MsgServerID = asset.MsgServerID
			updated = true
		}
		if existing.ConvID == "" && asset.ConvID != "" {
			existing.ConvID = asset.ConvID
			updated = true
		}
		if existing.OriginURL == "" && asset.OriginURL != "" {
			existing.OriginURL = asset.OriginURL
			updated = true
		}
		if existing.TOSKey == "" && asset.TOSKey != "" {
			existing.TOSKey = asset.TOSKey
			updated = true
		}
		if existing.SKey == "" && asset.SKey != "" {
			existing.SKey = asset.SKey
			updated = true
		}
		if existing.Ext == "" && asset.Ext != "" {
			existing.Ext = asset.Ext
			updated = true
		}
		if existing.MIMEType == "" && asset.MIMEType != "" {
			existing.MIMEType = asset.MIMEType
			updated = true
		}
		if updated {
			if _, err := tx.ExecContext(ctx, `
				UPDATE media_assets
				SET msg_server_id = ?, conv_id = ?, origin_url = ?, tos_key = ?, skey = ?, ext = ?, mime_type = ?
				WHERE file_id = ?
			`, existing.MsgServerID, existing.ConvID, existing.OriginURL, existing.TOSKey, existing.SKey, existing.Ext, existing.MIMEType, existing.FileID); err != nil {
				return nil, fmt.Errorf("store: backfill media asset %s: %w", existing.FileID, err)
			}
		}
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("store: commit ensure media tx: %w", err)
		}
		return &existing, nil
	case !errors.Is(err, sql.ErrNoRows):
		return nil, fmt.Errorf("store: query media asset by source_key: %w", err)
	}

	fileID := id.NewTypeID("file")
	status := asset.Status
	if status == "" {
		status = "pending"
	}
	createdAt := asset.CreatedAt
	if createdAt <= 0 {
		createdAt = now
	}
	lastAccessedAt := asset.LastAccessedAt
	if lastAccessedAt <= 0 {
		lastAccessedAt = createdAt
	}

	asset.FileID = fileID
	asset.Status = status
	asset.CreatedAt = createdAt
	asset.LastAccessedAt = lastAccessedAt

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO media_assets (
			file_id, source_key, msg_server_id, conv_id, kind,
			origin_url, tos_key, skey, mime_type, ext,
			size_bytes, sha256, local_path, status, last_accessed_at, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		asset.FileID, asset.SourceKey, asset.MsgServerID, asset.ConvID, asset.Kind,
		asset.OriginURL, asset.TOSKey, asset.SKey, asset.MIMEType, asset.Ext,
		asset.SizeBytes, asset.SHA256, asset.LocalPath, asset.Status, asset.LastAccessedAt, asset.CreatedAt,
	); err != nil {
		return nil, fmt.Errorf("store: insert media asset: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit ensure media insert tx: %w", err)
	}
	return &asset, nil
}

// GetMediaAsset fetches a media asset by file_id or returns ErrNotFound.
func (s *Store) GetMediaAsset(ctx context.Context, fileID string) (*MediaAsset, error) {
	a, err := scanMediaAssetRow(s.stmts.getMediaAsset.QueryRowContext(ctx, fileID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get media asset %s: %w", fileID, err)
	}
	return &a, nil
}

// ListMediaAssetsByKind returns all media_assets rows matching kind (regardless of cache status).
func (s *Store) ListMediaAssetsByKind(ctx context.Context, kind string) ([]MediaAsset, error) {
	kind = strings.TrimSpace(kind)
	if kind == "" {
		return nil, fmt.Errorf("%w: kind is required", ErrInvalidArgument)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+mediaAssetColumns+`
		FROM media_assets
		WHERE kind = ?
		ORDER BY created_at ASC, file_id ASC
	`, kind)
	if err != nil {
		return nil, fmt.Errorf("store: list media assets by kind %q: %w", kind, err)
	}
	defer rows.Close()

	out := make([]MediaAsset, 0)
	for rows.Next() {
		a, err := scanMediaAssetRow(rows)
		if err != nil {
			return nil, fmt.Errorf("store: scan media asset by kind: %w", err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate media assets by kind: %w", err)
	}
	return out, nil
}

// UpdateMediaAssetStatus updates status and metadata for fileID.
func (s *Store) UpdateMediaAssetStatus(ctx context.Context, fileID string, update MediaAssetUpdate) error {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return fmt.Errorf("%w: file_id is required", ErrInvalidArgument)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin update media tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	existing, err := scanMediaAssetRow(tx.QueryRowContext(ctx, `
		SELECT `+mediaAssetColumns+` FROM media_assets WHERE file_id = ?
	`, fileID))
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("store: load media asset %s: %w", fileID, err)
	}

	if update.Status != "" {
		existing.Status = update.Status
	}
	if update.LocalPath != "" {
		existing.LocalPath = update.LocalPath
	}
	if update.MIMEType != "" {
		existing.MIMEType = update.MIMEType
	}
	if update.Ext != "" {
		existing.Ext = update.Ext
	}
	if update.SizeBytes > 0 {
		existing.SizeBytes = update.SizeBytes
	}
	if update.SHA256 != "" {
		existing.SHA256 = update.SHA256
	}
	if update.OriginURL != "" {
		existing.OriginURL = update.OriginURL
	}
	if update.TOSKey != "" {
		existing.TOSKey = update.TOSKey
	}
	if update.SKey != "" {
		existing.SKey = update.SKey
	}
	if update.LastAccessedAt > 0 {
		existing.LastAccessedAt = update.LastAccessedAt
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE media_assets
		SET status = ?, local_path = ?, mime_type = ?, ext = ?, size_bytes = ?,
			sha256 = ?, origin_url = ?, tos_key = ?, skey = ?, last_accessed_at = ?
		WHERE file_id = ?
	`,
		existing.Status, existing.LocalPath, existing.MIMEType, existing.Ext, existing.SizeBytes,
		existing.SHA256, existing.OriginURL, existing.TOSKey, existing.SKey, existing.LastAccessedAt,
		fileID,
	); err != nil {
		return fmt.Errorf("store: update media asset %s: %w", fileID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit update media tx: %w", err)
	}
	return nil
}

// TouchMediaAsset updates last_accessed_at for fileID (defaulting to current Unix ms when accessedAt <= 0).
func (s *Store) TouchMediaAsset(ctx context.Context, fileID string, accessedAt int64) error {
	if accessedAt <= 0 {
		accessedAt = time.Now().UnixMilli()
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE media_assets SET last_accessed_at = ? WHERE file_id = ?
	`, accessedAt, fileID)
	if err != nil {
		return fmt.Errorf("store: touch media asset %s: %w", fileID, err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Direct media.AssetStore & media.CachedSizeStore implementation on *Store ---

// GetAsset implements media.AssetStore directly on *Store.
func (s *Store) GetAsset(ctx context.Context, fileID string) (*MediaAsset, error) {
	return s.GetMediaAsset(ctx, fileID)
}

// MarkAssetCached marks fileID cached and synchronously promotes decrypted video/mp4 assets.
func (s *Store) MarkAssetCached(ctx context.Context, fileID, localPath, mimeType, ext, sha256Hex string, sizeBytes int64) error {
	if err := s.UpdateMediaAssetStatus(ctx, fileID, MediaAssetUpdate{
		Status:         "cached",
		LocalPath:      localPath,
		MIMEType:       mimeType,
		Ext:            ext,
		SizeBytes:      sizeBytes,
		SHA256:         sha256Hex,
		LastAccessedAt: time.Now().UnixMilli(),
	}); err != nil {
		return err
	}
	if strings.EqualFold(mimeType, "video/mp4") || strings.EqualFold(ext, "mp4") {
		return s.PromoteMediaAssetToVideo(ctx, fileID)
	}
	return nil
}

// UpdateAssetURL implements media.AssetStore directly on *Store.
func (s *Store) UpdateAssetURL(ctx context.Context, fileID, originURL, skey string) error {
	return s.UpdateMediaAssetStatus(ctx, fileID, MediaAssetUpdate{
		OriginURL: originURL,
		SKey:      skey,
	})
}

// MarkAssetStatus implements media.AssetStore directly on *Store.
func (s *Store) MarkAssetStatus(ctx context.Context, fileID, status string) error {
	return s.UpdateMediaAssetStatus(ctx, fileID, MediaAssetUpdate{
		Status: status,
	})
}

// TouchAsset implements media.AssetStore directly on *Store.
func (s *Store) TouchAsset(ctx context.Context, fileID string, accessedAt time.Time) error {
	return s.TouchMediaAsset(ctx, fileID, accessedAt.UnixMilli())
}

// CachedBytesByKinds implements media.CachedSizeStore directly on *Store.
func (s *Store) CachedBytesByKinds(ctx context.Context, kinds []string) (int64, error) {
	return s.CachedMediaBytesByKinds(ctx, kinds)
}

// ListEvictableAssets implements media.AssetStore directly on *Store.
func (s *Store) ListEvictableAssets(ctx context.Context, kinds []string) ([]MediaAsset, error) {
	return s.ListCachedMediaByKinds(ctx, kinds)
}

// DeleteAssetCache implements media.AssetStore directly on *Store.
func (s *Store) DeleteAssetCache(ctx context.Context, fileID string) error {
	return s.ClearMediaAssetCache(ctx, fileID)
}

func scanMediaAssetRow(sc rowScanner) (MediaAsset, error) {
	var a MediaAsset
	err := sc.Scan(
		&a.FileID, &a.SourceKey, &a.MsgServerID, &a.ConvID, &a.Kind,
		&a.OriginURL, &a.TOSKey, &a.SKey, &a.MIMEType, &a.Ext,
		&a.SizeBytes, &a.SHA256, &a.LocalPath, &a.Status, &a.LastAccessedAt, &a.CreatedAt,
	)
	if err != nil {
		return MediaAsset{}, err
	}
	return a, nil
}
