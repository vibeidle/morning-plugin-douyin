package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"
)

// DBStats summarizes persisted entity counts and storage footprints for diagnostics.
type DBStats struct {
	SizeBytes       int64 `json:"sizeBytes"`
	Conversations   int64 `json:"conversations"`
	Messages        int64 `json:"messages"`
	Users           int64 `json:"users"`
	MediaAssets     int64 `json:"mediaAssets"`
	MediaCacheBytes int64 `json:"mediaCacheBytes"`
}

// Stats returns entity counts and disk usage metrics for doctor and account.health.
// Counts are read in O(1) from the transaction-maintained store_stats table (both writable and OpenReadOnly).
func (s *Store) Stats(ctx context.Context) (DBStats, error) {
	var st DBStats
	if err := s.stmts.stats.QueryRowContext(ctx).Scan(
		&st.Conversations, &st.Messages, &st.Users, &st.MediaAssets, &st.MediaCacheBytes,
	); err != nil {
		return st, fmt.Errorf("store: query stats: %w", err)
	}
	st.SizeBytes = s.measureDBFileBytes()
	return st, nil
}

func (s *Store) measureDBFileBytes() int64 {
	if s.path == "" || s.path == ":memory:" {
		return 0
	}
	var total int64
	for _, p := range []string{s.path, s.path + "-wal", s.path + "-shm"} {
		if fi, err := os.Stat(p); err == nil {
			total += fi.Size()
		}
	}
	return total
}

// ListAllConversations returns all conversations ordered by last_message_time DESC, conv_id ASC.
func (s *Store) ListAllConversations(ctx context.Context) ([]Conversation, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+conversationColumns+`
		FROM conversations
		ORDER BY last_message_time DESC, conv_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: list all conversations: %w", err)
	}
	defer rows.Close()

	out := make([]Conversation, 0)
	for rows.Next() {
		c, err := scanConversationRow(rows)
		if err != nil {
			return nil, fmt.Errorf("store: scan conversation: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate conversations: %w", err)
	}
	return out, nil
}

// ListSyncCursors returns all sync_cursors rows ordered by inbox ASC.
func (s *Store) ListSyncCursors(ctx context.Context) ([]SyncCursor, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT inbox, cursor, initialized, updated_at
		FROM sync_cursors
		ORDER BY inbox ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: list sync_cursors: %w", err)
	}
	defer rows.Close()

	out := make([]SyncCursor, 0)
	for rows.Next() {
		var (
			c    SyncCursor
			init int
		)
		if err := rows.Scan(&c.Inbox, &c.Cursor, &init, &c.UpdatedAt); err != nil {
			return nil, fmt.Errorf("store: scan sync_cursor: %w", err)
		}
		c.Initialized = init != 0
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate sync_cursors: %w", err)
	}
	return out, nil
}

// GetUserBySecUID fetches a user by sec_uid or returns ErrNotFound.
func (s *Store) GetUserBySecUID(ctx context.Context, secUID string) (*User, error) {
	secUID = strings.TrimSpace(secUID)
	if secUID == "" {
		return nil, ErrNotFound
	}
	var u User
	err := s.db.QueryRowContext(ctx, `
		SELECT uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at
		FROM users WHERE sec_uid = ? LIMIT 1
	`, secUID).Scan(&u.UID, &u.SecUID, &u.UniqueID, &u.Nickname, &u.AvatarFileID, &u.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get user by sec_uid: %w", err)
	}
	return &u, nil
}

// CachedMediaBytesByKinds returns the total cached size_bytes for media assets matching kinds
// (or all cached media assets when kinds is empty) without loading row payloads into memory.
func (s *Store) CachedMediaBytesByKinds(ctx context.Context, kinds []string) (int64, error) {
	var total int64
	var err error
	if len(kinds) == 0 {
		err = s.db.QueryRowContext(ctx, `
			SELECT COALESCE(SUM(size_bytes), 0)
			FROM media_assets
			WHERE status = 'cached'
		`).Scan(&total)
	} else {
		placeholders := make([]string, len(kinds))
		args := make([]any, len(kinds))
		for i, k := range kinds {
			placeholders[i] = "?"
			args[i] = k
		}
		err = s.db.QueryRowContext(ctx, `
			SELECT COALESCE(SUM(size_bytes), 0)
			FROM media_assets
			WHERE status = 'cached' AND kind IN (`+strings.Join(placeholders, ",")+`)
		`, args...).Scan(&total)
	}
	if err != nil {
		return 0, fmt.Errorf("store: sum cached media bytes: %w", err)
	}
	return total, nil
}

// ListCachedMediaByKinds returns all cached media assets matching kinds (or all kinds when empty)
// ordered oldest-accessed first for LRU eviction.
func (s *Store) ListCachedMediaByKinds(ctx context.Context, kinds []string) ([]MediaAsset, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if len(kinds) == 0 {
		rows, err = s.db.QueryContext(ctx, `
			SELECT `+mediaAssetColumns+`
			FROM media_assets
			WHERE status = 'cached'
			ORDER BY last_accessed_at ASC, created_at ASC, file_id ASC
		`)
	} else {
		placeholders := make([]string, len(kinds))
		args := make([]any, len(kinds))
		for i, k := range kinds {
			placeholders[i] = "?"
			args[i] = k
		}
		rows, err = s.db.QueryContext(ctx, `
			SELECT `+mediaAssetColumns+`
			FROM media_assets
			WHERE status = 'cached' AND kind IN (`+strings.Join(placeholders, ",")+`)
			ORDER BY last_accessed_at ASC, created_at ASC, file_id ASC
		`, args...)
	}
	if err != nil {
		return nil, fmt.Errorf("store: list cached media: %w", err)
	}
	defer rows.Close()

	out := make([]MediaAsset, 0)
	for rows.Next() {
		a, err := scanMediaAssetRow(rows)
		if err != nil {
			return nil, fmt.Errorf("store: scan cached media: %w", err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate cached media: %w", err)
	}
	return out, nil
}

// ClearMediaAssetCache resets local cache metadata for an evicted asset while keeping its stable file_id.
func (s *Store) ClearMediaAssetCache(ctx context.Context, fileID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE media_assets
		SET status = 'pending', local_path = '', size_bytes = 0, sha256 = ''
		WHERE file_id = ?
	`, fileID)
	if err != nil {
		return fmt.Errorf("store: clear media asset cache %s: %w", fileID, err)
	}
	return nil
}

// PromoteMediaAssetToVideo updates a decrypted image asset whose bytes sniffed as video/mp4
// to kind='video' and synchronously updates the owning message's msg_type and media_json.
func (s *Store) PromoteMediaAssetToVideo(ctx context.Context, fileID string) error {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin promote media tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	asset, err := scanMediaAssetRow(tx.QueryRowContext(ctx, `
		SELECT `+mediaAssetColumns+` FROM media_assets WHERE file_id = ?
	`, fileID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("store: load media asset for promotion: %w", err)
	}
	if strings.EqualFold(asset.Kind, "file") {
		return nil
	}

	if asset.Kind != "video" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE media_assets SET kind = 'video', mime_type = 'video/mp4', ext = 'mp4' WHERE file_id = ?
		`, fileID); err != nil {
			return fmt.Errorf("store: promote media_assets kind: %w", err)
		}
	}

	if asset.MsgServerID != "" {
		msg, err := scanMessageTx(ctx, tx, asset.MsgServerID)
		if err == nil {
			var mediaItems []model.Media
			_ = json.Unmarshal([]byte(msg.MediaJSON), &mediaItems)
			changed := false
			for i := range mediaItems {
				if strings.Contains(mediaItems[i].URL, fileID) {
					mediaItems[i].Type = model.MediaTypeVideo
					mediaItems[i].MIMEType = "video/mp4"
					mediaItems[i].URL = "media://" + fileID + ".mp4"
					changed = true
				}
			}
			newMsgType := msg.MsgType
			if newMsgType == model.MessageTypeImage {
				newMsgType = model.MessageTypeVideo
				changed = true
			}
			if changed {
				updatedMediaJSON, merr := json.Marshal(mediaItems)
				if merr == nil {
					if _, err := tx.ExecContext(ctx, `
						UPDATE messages SET msg_type = ?, media_json = ? WHERE server_id = ?
					`, newMsgType, string(updatedMediaJSON), msg.ServerID); err != nil {
						return fmt.Errorf("store: update message type for mp4 promotion: %w", err)
					}
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit promote media tx: %w", err)
	}
	return nil
}

// LatestSyncCursorTime returns the most recent updated_at (Unix ms) across sync_cursors, or 0 if none.
func (s *Store) LatestSyncCursorTime(ctx context.Context) (time.Time, error) {
	var maxMS sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(updated_at) FROM sync_cursors WHERE initialized = 1`).Scan(&maxMS); err != nil {
		return time.Time{}, fmt.Errorf("store: query latest sync cursor time: %w", err)
	}
	if !maxMS.Valid || maxMS.Int64 <= 0 {
		return time.Time{}, nil
	}
	return time.UnixMilli(maxMS.Int64).UTC(), nil
}

// UpsertMediaAssetMetadata updates source metadata (kind, origin_url, tos_key, skey, ext, msg_server_id, conv_id)
// for an existing media_assets row identified by file_id, while preserving cached video/mp4 promotion (M9).
func (s *Store) UpsertMediaAssetMetadata(ctx context.Context, asset MediaAsset) error {
	asset.FileID = strings.TrimSpace(asset.FileID)
	if asset.FileID == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE media_assets
		SET kind = CASE
				WHEN status = 'cached' AND (mime_type = 'video/mp4' OR kind = 'video') THEN kind
				WHEN ? != '' THEN ?
				ELSE kind
			END,
			msg_server_id = CASE WHEN ? != '' THEN ? ELSE msg_server_id END,
			conv_id = CASE WHEN ? != '' THEN ? ELSE conv_id END,
			origin_url = CASE WHEN ? != '' THEN ? ELSE origin_url END,
			tos_key = CASE WHEN ? != '' THEN ? ELSE tos_key END,
			skey = CASE WHEN ? != '' THEN ? ELSE skey END,
			ext = CASE
				WHEN status = 'cached' AND (mime_type = 'video/mp4' OR ext = 'mp4') THEN ext
				WHEN ? != '' THEN ?
				ELSE ext
			END,
			size_bytes = CASE
				WHEN status = 'cached' THEN size_bytes
				WHEN ? > 0 THEN ?
				ELSE size_bytes
			END
		WHERE file_id = ?
	`,
		asset.Kind, asset.Kind,
		asset.MsgServerID, asset.MsgServerID,
		asset.ConvID, asset.ConvID,
		asset.OriginURL, asset.OriginURL,
		asset.TOSKey, asset.TOSKey,
		asset.SKey, asset.SKey,
		asset.Ext, asset.Ext,
		asset.SizeBytes, asset.SizeBytes,
		asset.FileID,
	)
	if err != nil {
		return fmt.Errorf("store: upsert media asset metadata %s: %w", asset.FileID, err)
	}
	return nil
}

// UpdateConversationMetaSyncedAt records the timestamp (Unix ms) of the last successful cmd=610
// metadata attempt for convID without modifying existing metadata fields or directory_seq.
func (s *Store) UpdateConversationMetaSyncedAt(ctx context.Context, convID string, tsMS int64) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE conversations SET meta_synced_at = ? WHERE conv_id = ?
	`, tsMS, convID)
	if err != nil {
		return fmt.Errorf("store: update meta_synced_at for %s: %w", convID, err)
	}
	return nil
}

// ListUnsyncedMetaConversations returns conversations whose cmd=610 metadata has not yet been synced (meta_synced_at == 0).
func (s *Store) ListUnsyncedMetaConversations(ctx context.Context) ([]Conversation, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+conversationColumns+`
		FROM conversations
		WHERE meta_synced_at = 0
		ORDER BY last_message_time DESC, conv_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: list unsynced meta conversations: %w", err)
	}
	defer rows.Close()

	out := make([]Conversation, 0)
	for rows.Next() {
		c, err := scanConversationRow(rows)
		if err != nil {
			return nil, fmt.Errorf("store: scan unsynced meta conversation: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate unsynced meta conversations: %w", err)
	}
	return out, nil
}

// ProbeWritable verifies the database can acquire a write lock immediately without mutating data.
func (s *Store) ProbeWritable(ctx context.Context) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("store: acquire conn for write probe: %w", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return fmt.Errorf("store: write lock probe failed: %w", err)
	}
	_, _ = conn.ExecContext(ctx, `ROLLBACK`)
	return nil
}

// ClearCachedMediaAssetsByPaths resets ONLY media_assets rows whose local_path was removed
// (present in removedPaths) or no longer exists on disk, preserving cached associations for
// any files that failed to delete so offline media serving remains intact.
func (s *Store) ClearCachedMediaAssetsByPaths(ctx context.Context, removedPaths map[string]bool) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: begin selective media cache reset tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT file_id, local_path
		FROM media_assets
		WHERE status = 'cached' OR local_path != ''
	`)
	if err != nil {
		return 0, fmt.Errorf("store: list cached media assets for reset: %w", err)
	}

	type candidate struct {
		fileID    string
		localPath string
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.fileID, &c.localPath); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("store: scan cached media asset: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("store: iterate cached media assets: %w", err)
	}
	_ = rows.Close()

	var resetCount int64
	for _, c := range candidates {
		shouldReset := false
		p := strings.TrimSpace(c.localPath)
		if p == "" {
			shouldReset = true
		} else {
			cleanP := filepath.Clean(p)
			if removedPaths[p] || removedPaths[cleanP] {
				shouldReset = true
			} else if _, statErr := os.Stat(cleanP); errors.Is(statErr, os.ErrNotExist) {
				shouldReset = true
			}
		}
		if !shouldReset {
			continue
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE media_assets
			SET status = 'pending', local_path = '', size_bytes = 0, sha256 = ''
			WHERE file_id = ?
		`, c.fileID); err != nil {
			return 0, fmt.Errorf("store: reset media asset %s: %w", c.fileID, err)
		}
		resetCount++
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store: commit selective media cache reset tx: %w", err)
	}
	return resetCount, nil
}

// FindSecUIDByUID looks up a previously observed sec_uid for uid from messages.
func (s *Store) FindSecUIDByUID(ctx context.Context, uid string) (string, error) {
	var secUID string
	err := s.stmts.findSecUID.QueryRowContext(ctx, uid).Scan(&secUID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("store: find sec_uid for %s: %w", uid, err)
	}
	return secUID, nil
}
