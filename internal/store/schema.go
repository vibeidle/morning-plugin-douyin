package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

// CurrentSchemaVersion is the SQLite PRAGMA user_version for the single v1 schema.
const CurrentSchemaVersion = 1

const (
	sqliteFileMagic      = "SQLite format 3\x00"
	sqliteHeaderMinBytes = 100
	sqliteWALHeaderBytes = 32
	sqliteWALFrameHdrLen = 24
	sqliteWALMagicLE     = 0x377f0682
	sqliteWALMagicBE     = 0x377f0683
	sqliteWALFormatVer   = 3007000
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS account_meta (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	bound_uid TEXT NOT NULL,
	sec_uid TEXT NOT NULL DEFAULT '',
	unique_id TEXT NOT NULL DEFAULT '',
	nickname TEXT NOT NULL DEFAULT '',
	avatar_file_id TEXT NOT NULL DEFAULT '',
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS directory_meta (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	directory_seq INTEGER NOT NULL DEFAULT 1,
	updated_at INTEGER NOT NULL DEFAULT 0
);

INSERT OR IGNORE INTO directory_meta (id, directory_seq, updated_at) VALUES (1, 1, 0);

CREATE TABLE IF NOT EXISTS sync_cursors (
	inbox INTEGER PRIMARY KEY,
	cursor INTEGER NOT NULL DEFAULT 1,
	initialized INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS conversations (
	conv_id TEXT PRIMARY KEY,
	short_id INTEGER NOT NULL,
	conv_type INTEGER NOT NULL,
	peer_uid TEXT NOT NULL DEFAULT '',
	name TEXT NOT NULL DEFAULT '',
	avatar_file_id TEXT NOT NULL DEFAULT '',
	owner_uid TEXT NOT NULL DEFAULT '',
	participant_uids TEXT NOT NULL DEFAULT '[]',
	member_count INTEGER NOT NULL DEFAULT 0,
	members_partial INTEGER NOT NULL DEFAULT 0,
	unread_count INTEGER NOT NULL DEFAULT 0,
	last_message_id TEXT NOT NULL DEFAULT '',
	last_message_time INTEGER NOT NULL DEFAULT 0,
	last_message_preview TEXT NOT NULL DEFAULT '',
	head_dirty INTEGER NOT NULL DEFAULT 1,
	head_covered_server_id TEXT NOT NULL DEFAULT '',
	head_covered_time_ms INTEGER NOT NULL DEFAULT 0,
	oldest_covered_cursor INTEGER NOT NULL DEFAULT 0,
	oldest_covered_time_ms INTEGER NOT NULL DEFAULT 0,
	history_exhausted INTEGER NOT NULL DEFAULT 0,
	last_swept_at INTEGER NOT NULL DEFAULT 0,
	meta_synced_at INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_conversations_order ON conversations(last_message_time DESC, conv_id ASC);
CREATE INDEX IF NOT EXISTS idx_conversations_peer ON conversations(peer_uid);
CREATE INDEX IF NOT EXISTS idx_conversations_dirty ON conversations(head_dirty, last_message_time DESC);

CREATE TABLE IF NOT EXISTS users (
	uid TEXT PRIMARY KEY,
	sec_uid TEXT NOT NULL DEFAULT '',
	unique_id TEXT NOT NULL DEFAULT '',
	nickname TEXT NOT NULL DEFAULT '',
	avatar_file_id TEXT NOT NULL DEFAULT '',
	updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_users_sec_uid ON users(sec_uid);

CREATE TABLE IF NOT EXISTS inbox_signals (
	server_id TEXT PRIMARY KEY,
	inbox INTEGER NOT NULL,
	conv_id TEXT NOT NULL DEFAULT '',
	type_code INTEGER NOT NULL DEFAULT 0,
	target_server_id TEXT NOT NULL DEFAULT '',
	processed INTEGER NOT NULL DEFAULT 0,
	raw_json TEXT NOT NULL DEFAULT '',
	received_at INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_inbox_signals_pending ON inbox_signals(processed, conv_id);

CREATE TABLE IF NOT EXISTS media_assets (
	file_id TEXT PRIMARY KEY,
	source_key TEXT NOT NULL UNIQUE,
	msg_server_id TEXT NOT NULL DEFAULT '',
	conv_id TEXT NOT NULL DEFAULT '',
	kind TEXT NOT NULL,
	origin_url TEXT NOT NULL DEFAULT '',
	tos_key TEXT NOT NULL DEFAULT '',
	skey TEXT NOT NULL DEFAULT '',
	mime_type TEXT NOT NULL DEFAULT '',
	ext TEXT NOT NULL DEFAULT '',
	size_bytes INTEGER NOT NULL DEFAULT 0,
	sha256 TEXT NOT NULL DEFAULT '',
	local_path TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'pending',
	last_accessed_at INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_media_assets_cached_kind_size ON media_assets(kind, size_bytes) WHERE status = 'cached';

CREATE TABLE IF NOT EXISTS messages (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	server_id TEXT NOT NULL UNIQUE,
	conv_id TEXT NOT NULL,
	sender_uid TEXT NOT NULL DEFAULT '',
	sender_sec_uid TEXT NOT NULL DEFAULT '',
	created_at_us INTEGER NOT NULL DEFAULT 0,
	timestamp_ms INTEGER NOT NULL DEFAULT 0,
	version_ms INTEGER NOT NULL DEFAULT 0,
	msg_type TEXT NOT NULL,
	awe_type INTEGER NOT NULL DEFAULT 0,
	visible INTEGER NOT NULL DEFAULT 1,
	content TEXT NOT NULL DEFAULT '',
	text_bytes INTEGER NOT NULL DEFAULT 0,
	is_recalled INTEGER NOT NULL DEFAULT 0,
	reply_to_id TEXT NOT NULL DEFAULT '',
	media_json TEXT NOT NULL DEFAULT '[]',
	submessages_json TEXT NOT NULL DEFAULT '',
	payload_json TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_messages_conv_visible_time ON messages(conv_id, visible, timestamp_ms DESC, server_id DESC);
CREATE INDEX IF NOT EXISTS idx_messages_visible_ts ON messages(timestamp_ms DESC, server_id DESC) WHERE visible = 1;
CREATE INDEX IF NOT EXISTS idx_messages_sender_sec_uid ON messages(sender_uid, timestamp_ms DESC) WHERE sender_sec_uid != '';

CREATE TABLE IF NOT EXISTS message_raw (
	msg_id INTEGER PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
	raw_json TEXT NOT NULL DEFAULT ''
);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(content, content='', contentless_delete=1, tokenize='trigram');

CREATE VIRTUAL TABLE IF NOT EXISTS messages_bigrams_fts USING fts5(grams, content='', contentless_delete=1, detail=none, tokenize='ascii');

CREATE TABLE IF NOT EXISTS store_stats (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	conversations INTEGER NOT NULL DEFAULT 0,
	visible_messages INTEGER NOT NULL DEFAULT 0,
	total_messages INTEGER NOT NULL DEFAULT 0,
	users INTEGER NOT NULL DEFAULT 0,
	media_assets INTEGER NOT NULL DEFAULT 0,
	cached_media_bytes INTEGER NOT NULL DEFAULT 0,
	cached_media_files INTEGER NOT NULL DEFAULT 0
);

INSERT OR IGNORE INTO store_stats (id) VALUES (1);

CREATE TRIGGER IF NOT EXISTS trg_stats_conv_ins AFTER INSERT ON conversations BEGIN
	UPDATE store_stats SET conversations = conversations + 1 WHERE id = 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_stats_conv_del AFTER DELETE ON conversations BEGIN
	UPDATE store_stats SET conversations = conversations - 1 WHERE id = 1;
END;

CREATE TRIGGER IF NOT EXISTS trg_stats_user_ins AFTER INSERT ON users BEGIN
	UPDATE store_stats SET users = users + 1 WHERE id = 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_stats_user_del AFTER DELETE ON users BEGIN
	UPDATE store_stats SET users = users - 1 WHERE id = 1;
END;

CREATE TRIGGER IF NOT EXISTS trg_stats_msg_ins AFTER INSERT ON messages BEGIN
	UPDATE store_stats SET
		total_messages = total_messages + 1,
		visible_messages = visible_messages + CASE WHEN NEW.visible = 1 THEN 1 ELSE 0 END
	WHERE id = 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_stats_msg_del AFTER DELETE ON messages BEGIN
	UPDATE store_stats SET
		total_messages = total_messages - 1,
		visible_messages = visible_messages - CASE WHEN OLD.visible = 1 THEN 1 ELSE 0 END
	WHERE id = 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_msg_del_fts AFTER DELETE ON messages
WHEN OLD.visible = 1 BEGIN
	DELETE FROM messages_fts WHERE rowid = OLD.id;
	DELETE FROM messages_bigrams_fts WHERE rowid = OLD.id;
END;
CREATE TRIGGER IF NOT EXISTS trg_stats_msg_upd_vis AFTER UPDATE OF visible ON messages
WHEN OLD.visible != NEW.visible BEGIN
	UPDATE store_stats SET
		visible_messages = visible_messages
			+ CASE WHEN NEW.visible = 1 THEN 1 ELSE 0 END
			- CASE WHEN OLD.visible = 1 THEN 1 ELSE 0 END
	WHERE id = 1;
END;

CREATE TRIGGER IF NOT EXISTS trg_stats_media_ins AFTER INSERT ON media_assets BEGIN
	UPDATE store_stats SET
		media_assets = media_assets + 1,
		cached_media_files = cached_media_files + CASE WHEN NEW.status = 'cached' THEN 1 ELSE 0 END,
		cached_media_bytes = cached_media_bytes + CASE WHEN NEW.status = 'cached' THEN NEW.size_bytes ELSE 0 END
	WHERE id = 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_stats_media_del AFTER DELETE ON media_assets BEGIN
	UPDATE store_stats SET
		media_assets = media_assets - 1,
		cached_media_files = cached_media_files - CASE WHEN OLD.status = 'cached' THEN 1 ELSE 0 END,
		cached_media_bytes = cached_media_bytes - CASE WHEN OLD.status = 'cached' THEN OLD.size_bytes ELSE 0 END
	WHERE id = 1;
END;
CREATE TRIGGER IF NOT EXISTS trg_stats_media_upd AFTER UPDATE OF status, size_bytes ON media_assets
WHEN OLD.status != NEW.status OR OLD.size_bytes != NEW.size_bytes BEGIN
	UPDATE store_stats SET
		cached_media_files = cached_media_files
			+ CASE WHEN NEW.status = 'cached' THEN 1 ELSE 0 END
			- CASE WHEN OLD.status = 'cached' THEN 1 ELSE 0 END,
		cached_media_bytes = cached_media_bytes
			+ CASE WHEN NEW.status = 'cached' THEN NEW.size_bytes ELSE 0 END
			- CASE WHEN OLD.status = 'cached' THEN OLD.size_bytes ELSE 0 END
	WHERE id = 1;
END;
`

func checkSchemaVersionReadable(ver int) error {
	if ver > CurrentSchemaVersion {
		return fmt.Errorf("%w (found v%d, max supported v%d): upgrade douyin-engine or restore backup",
			ErrSchemaTooNew, ver, CurrentSchemaVersion)
	}
	return nil
}

func readUserVersion(ctx context.Context, db *sql.DB) (int, error) {
	var ver int
	if err := db.QueryRowContext(ctx, `PRAGMA user_version;`).Scan(&ver); err != nil {
		return 0, fmt.Errorf("store: read user_version: %w", err)
	}
	return ver, nil
}

// initSchema initializes the v1 schema atomically on a brand-new database, ensures idempotent
// schema objects on an existing v1 database, and fails closed on newer or incompatible schemas.
func initSchema(ctx context.Context, db *sql.DB) error {
	ver, err := readUserVersion(ctx, db)
	if err != nil {
		return err
	}
	if err := checkSchemaVersionReadable(ver); err != nil {
		return err
	}
	if ver == CurrentSchemaVersion {
		if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
			return fmt.Errorf("store: ensure v1 schema: %w", err)
		}
		return nil
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("store: acquire schema init conn: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE;`); err != nil {
		return fmt.Errorf("store: begin immediate schema init tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK;`)
		}
	}()

	if err := conn.QueryRowContext(ctx, `PRAGMA user_version;`).Scan(&ver); err != nil {
		return fmt.Errorf("store: re-read user_version in schema init tx: %w", err)
	}
	if err := checkSchemaVersionReadable(ver); err != nil {
		return err
	}
	if ver == CurrentSchemaVersion {
		if _, err := conn.ExecContext(ctx, schemaSQL); err != nil {
			return fmt.Errorf("store: ensure v1 schema: %w", err)
		}
		if _, err := conn.ExecContext(ctx, `COMMIT;`); err != nil {
			return fmt.Errorf("store: commit schema ensure tx: %w", err)
		}
		committed = true
		return nil
	}

	var hasMsgCnt int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='messages'`).Scan(&hasMsgCnt); err != nil {
		return fmt.Errorf("store: check messages table in schema init tx: %w", err)
	}
	if hasMsgCnt > 0 {
		return fmt.Errorf("store: incompatible unversioned database schema (user_version=0 with existing messages table)")
	}

	if _, err := conn.ExecContext(ctx, schemaSQL); err != nil {
		return fmt.Errorf("store: initialize v1 schema: %w", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d;", CurrentSchemaVersion)); err != nil {
		return fmt.Errorf("store: set user_version=%d: %w", CurrentSchemaVersion, err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT;`); err != nil {
		return fmt.Errorf("store: commit schema init tx: %w", err)
	}
	committed = true
	return nil
}

// inspectDiskSchemaVersion reads PRAGMA user_version directly from the 100-byte SQLite header
// and any committed page-1 frames in an uncheckpointed -wal sidecar without opening SQLite,
// modifying permissions, or creating -shm sidecars.
func inspectDiskSchemaVersion(absPath string) (int, bool, error) {
	if absPath == "" || absPath == ":memory:" {
		return 0, false, nil
	}
	f, err := os.Open(absPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, err
	}
	var hdr [sqliteHeaderMinBytes]byte
	_, rerr := io.ReadFull(f, hdr[:])
	_ = f.Close()
	if rerr != nil {
		return 0, false, nil
	}
	if string(hdr[0:len(sqliteFileMagic)]) != sqliteFileMagic {
		return 0, false, nil
	}
	ver := int(int32(binary.BigEndian.Uint32(hdr[60:64])))
	if walVer, ok := readWALCommittedPage1Version(absPath + "-wal"); ok {
		ver = walVer
	}
	return ver, true, nil
}

func walChecksum(data []byte, s0, s1 uint32, bigEndian bool) (uint32, uint32) {
	for i := 0; i+8 <= len(data); i += 8 {
		var x0, x1 uint32
		if bigEndian {
			x0 = binary.BigEndian.Uint32(data[i : i+4])
			x1 = binary.BigEndian.Uint32(data[i+4 : i+8])
		} else {
			x0 = binary.LittleEndian.Uint32(data[i : i+4])
			x1 = binary.LittleEndian.Uint32(data[i+4 : i+8])
		}
		s0 += x0 + s1
		s1 += x1 + s0
	}
	return s0, s1
}

func readWALCommittedPage1Version(walPath string) (int, bool) {
	f, err := os.Open(walPath)
	if err != nil {
		return 0, false
	}
	defer f.Close()

	var hdr [sqliteWALHeaderBytes]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return 0, false
	}

	magic := binary.BigEndian.Uint32(hdr[0:4])
	var bigEndian bool
	switch magic {
	case sqliteWALMagicLE:
		bigEndian = false
	case sqliteWALMagicBE:
		bigEndian = true
	default:
		return 0, false
	}
	if binary.BigEndian.Uint32(hdr[4:8]) != sqliteWALFormatVer {
		return 0, false
	}
	pageSize := binary.BigEndian.Uint32(hdr[8:12])
	if pageSize < 512 || pageSize > 65536 || (pageSize&(pageSize-1)) != 0 {
		return 0, false
	}

	s0, s1 := walChecksum(hdr[0:24], 0, 0, bigEndian)
	if s0 != binary.BigEndian.Uint32(hdr[24:28]) || s1 != binary.BigEndian.Uint32(hdr[28:32]) {
		return 0, false
	}
	salts := hdr[16:24]

	var frameHdr [sqliteWALFrameHdrLen]byte
	pageBuf := make([]byte, pageSize)

	var (
		committedVer int
		hasCommitted bool
		pendingVer   int
		hasPending   bool
	)

	for {
		if _, err := io.ReadFull(f, frameHdr[:]); err != nil {
			break
		}
		if _, err := io.ReadFull(f, pageBuf); err != nil {
			break
		}
		if !bytes.Equal(frameHdr[8:16], salts) {
			break
		}
		s0, s1 = walChecksum(frameHdr[0:8], s0, s1, bigEndian)
		s0, s1 = walChecksum(pageBuf, s0, s1, bigEndian)
		if s0 != binary.BigEndian.Uint32(frameHdr[16:20]) || s1 != binary.BigEndian.Uint32(frameHdr[20:24]) {
			break
		}

		pgno := binary.BigEndian.Uint32(frameHdr[0:4])
		dbSize := binary.BigEndian.Uint32(frameHdr[4:8])
		if pgno == 1 && len(pageBuf) >= sqliteHeaderMinBytes && string(pageBuf[0:len(sqliteFileMagic)]) == sqliteFileMagic {
			pendingVer = int(int32(binary.BigEndian.Uint32(pageBuf[60:64])))
			hasPending = true
		}
		if dbSize > 0 && hasPending {
			committedVer = pendingVer
			hasCommitted = true
			hasPending = false
		}
	}

	return committedVer, hasCommitted
}
