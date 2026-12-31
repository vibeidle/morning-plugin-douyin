package store

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// SyncCursor represents a row in sync_cursors.
type SyncCursor struct {
	Inbox       int
	Cursor      int64
	Initialized bool
	UpdatedAt   int64
}

// DiscoveredConversation represents minimal session identity learned from cmd=200 inbox records.
type DiscoveredConversation struct {
	ConvID   string
	ShortID  int64
	ConvType int
	PeerUID  string
}

// InboxSignal represents a row in inbox_signals (raw cmd=200 signals and C1 pending recall targets).
type InboxSignal struct {
	ServerID       string
	Inbox          int
	ConvID         string
	TypeCode       int
	TargetServerID string
	Processed      bool
	RawJSON        string
	ReceivedAt     int64
}

// Message represents a row in the authoritative messages timeline table (written only by cmd=301).
// RawJSON is persisted in the cold message_raw side table and populated only by GetMessageAny/GetMessageRaw.
type Message struct {
	ServerID        string
	ConvID          string
	SenderUID       string
	SenderSecUID    string
	CreatedAtUS     int64
	TimestampMS     int64
	VersionMS       int64
	MsgType         string
	AweType         int
	Visible         bool
	Content         string
	TextBytes       int64
	IsRecalled      bool
	ReplyToID       string
	MediaJSON       string
	SubmessagesJSON string
	PayloadJSON     string
	RawJSON         string
}

// CoverageUpdate carries continuous coverage interval and sweep updates committed with UpsertConversationMessages.
type CoverageUpdate struct {
	HeadCoveredServerID string
	HeadCoveredTimeMS   int64
	UpdateHead          bool

	OldestCoveredCursor int64
	OldestCoveredTimeMS int64
	UpdateOldest        bool

	HistoryExhausted *bool
	ClearHeadDirty   bool
	LastSweptAt      int64
}

// UpsertMessagesResult reports visible newly inserted, newly recalled, and updated messages for event emission.
type UpsertMessagesResult struct {
	InsertedVisible []Message
	RecalledVisible []Message
	UpdatedVisible  []Message
	UpdatedCount    int
}

const messageColumns = `
	server_id, conv_id, sender_uid, sender_sec_uid,
	created_at_us, timestamp_ms, version_ms, msg_type, awe_type, visible,
	content, text_bytes, is_recalled, reply_to_id,
	media_json, submessages_json, payload_json
`

const prefixedMessageColumns = `
	m.server_id, m.conv_id, m.sender_uid, m.sender_sec_uid,
	m.created_at_us, m.timestamp_ms, m.version_ms, m.msg_type, m.awe_type, m.visible,
	m.content, m.text_bytes, m.is_recalled, m.reply_to_id,
	m.media_json, m.submessages_json, m.payload_json
`

// ApplyInboxBatch atomically updates sync_cursors, upserts discovered conversations, marks dirtyConvIDs head_dirty=1,
// and records pending recall targets and raw signals into inbox_signals without ever writing to messages.
func (s *Store) ApplyInboxBatch(
	ctx context.Context,
	inbox int,
	nextCursor int64,
	discoveredConvs []DiscoveredConversation,
	dirtyConvIDs []string,
	pendingRecalls []InboxSignal,
	rawSignals []InboxSignal,
) error {
	now := time.Now().UnixMilli()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin inbox batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO sync_cursors (inbox, cursor, initialized, updated_at)
		VALUES (?, ?, 0, ?)
		ON CONFLICT(inbox) DO UPDATE SET
			cursor = excluded.cursor,
			updated_at = excluded.updated_at
	`, inbox, nextCursor, now); err != nil {
		return fmt.Errorf("store: upsert sync_cursor inbox=%d: %w", inbox, err)
	}

	directoryChanged := false
	for _, c := range discoveredConvs {
		convID := strings.TrimSpace(c.ConvID)
		if convID == "" {
			continue
		}
		var (
			existingConvType int
			existingShortID  int64
		)
		err := tx.QueryRowContext(ctx, `SELECT conv_type, short_id FROM conversations WHERE conv_id = ?`, convID).Scan(&existingConvType, &existingShortID)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO conversations (conv_id, short_id, conv_type, peer_uid, head_dirty, updated_at)
				VALUES (?, ?, ?, ?, 1, ?)
			`, convID, c.ShortID, c.ConvType, c.PeerUID, now); err != nil {
				return fmt.Errorf("store: insert discovered conv %s: %w", convID, err)
			}
			if c.ConvType == 2 {
				directoryChanged = true
			}
		case err != nil:
			return fmt.Errorf("store: query discovered conv %s: %w", convID, err)
		default:
			effectiveConvType := existingConvType
			if c.ConvType != 0 {
				effectiveConvType = c.ConvType
			}
			effectiveShortID := existingShortID
			if c.ShortID != 0 {
				effectiveShortID = c.ShortID
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE conversations
				SET short_id = ?,
					conv_type = ?,
					peer_uid = CASE WHEN ? != '' THEN ? ELSE peer_uid END,
					updated_at = ?
				WHERE conv_id = ?
			`, effectiveShortID, effectiveConvType, c.PeerUID, c.PeerUID, now, convID); err != nil {
				return fmt.Errorf("store: update discovered conv %s: %w", convID, err)
			}
			if (existingConvType == 2) != (effectiveConvType == 2) ||
				(effectiveConvType == 2 && effectiveShortID != existingShortID) {
				directoryChanged = true
			}
		}
	}
	if directoryChanged {
		if _, err := bumpDirectorySeqIfChanged(ctx, tx, true, now); err != nil {
			return err
		}
	}

	dirtySet := make(map[string]struct{}, len(dirtyConvIDs)+len(pendingRecalls))
	for _, cid := range dirtyConvIDs {
		cid = strings.TrimSpace(cid)
		if cid != "" {
			dirtySet[cid] = struct{}{}
		}
	}
	for _, sig := range pendingRecalls {
		cid := strings.TrimSpace(sig.ConvID)
		if cid != "" {
			dirtySet[cid] = struct{}{}
		}
	}
	for cid := range dirtySet {
		if _, err := tx.ExecContext(ctx, `
			UPDATE conversations
			SET head_dirty = 1, updated_at = ?
			WHERE conv_id = ?
		`, now, cid); err != nil {
			return fmt.Errorf("store: mark head_dirty %s: %w", cid, err)
		}
	}

	for _, sig := range pendingRecalls {
		serverID := strings.TrimSpace(sig.ServerID)
		if serverID == "" {
			continue
		}
		sigInbox := sig.Inbox
		if sigInbox == 0 {
			sigInbox = inbox
		}
		receivedAt := sig.ReceivedAt
		if receivedAt <= 0 {
			receivedAt = now
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO inbox_signals (server_id, inbox, conv_id, type_code, target_server_id, processed, raw_json, received_at)
			VALUES (?, ?, ?, ?, ?, 0, ?, ?)
			ON CONFLICT(server_id) DO UPDATE SET
				conv_id = CASE WHEN excluded.conv_id != '' THEN excluded.conv_id ELSE inbox_signals.conv_id END,
				target_server_id = CASE WHEN excluded.target_server_id != '' THEN excluded.target_server_id ELSE inbox_signals.target_server_id END,
				processed = CASE
					WHEN excluded.target_server_id != '' AND (inbox_signals.target_server_id = '' OR inbox_signals.target_server_id != excluded.target_server_id) THEN 0
					ELSE inbox_signals.processed
				END,
				raw_json = CASE WHEN excluded.raw_json != '' THEN excluded.raw_json ELSE inbox_signals.raw_json END
		`, serverID, sigInbox, sig.ConvID, sig.TypeCode, sig.TargetServerID, sig.RawJSON, receivedAt); err != nil {
			return fmt.Errorf("store: upsert pending recall %s: %w", serverID, err)
		}
	}

	for _, sig := range rawSignals {
		serverID := strings.TrimSpace(sig.ServerID)
		if serverID == "" {
			continue
		}
		sigInbox := sig.Inbox
		if sigInbox == 0 {
			sigInbox = inbox
		}
		receivedAt := sig.ReceivedAt
		if receivedAt <= 0 {
			receivedAt = now
		}
		processed := 1
		if sig.TargetServerID != "" && !sig.Processed {
			processed = 0
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO inbox_signals (server_id, inbox, conv_id, type_code, target_server_id, processed, raw_json, received_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`, serverID, sigInbox, sig.ConvID, sig.TypeCode, sig.TargetServerID, processed, sig.RawJSON, receivedAt); err != nil {
			return fmt.Errorf("store: insert raw signal %s: %w", serverID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit inbox batch tx: %w", err)
	}
	return nil
}

// MarkInboxInitialized marks an inbox cursor as initialized.
func (s *Store) MarkInboxInitialized(ctx context.Context, inbox int) error {
	now := time.Now().UnixMilli()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sync_cursors (inbox, cursor, initialized, updated_at)
		VALUES (?, 1, 1, ?)
		ON CONFLICT(inbox) DO UPDATE SET
			initialized = 1,
			updated_at = excluded.updated_at
	`, inbox, now)
	if err != nil {
		return fmt.Errorf("store: mark inbox %d initialized: %w", inbox, err)
	}
	return nil
}

// GetSyncCursor returns the cursor row for inbox or ErrNotFound.
func (s *Store) GetSyncCursor(ctx context.Context, inbox int) (*SyncCursor, error) {
	var (
		c    SyncCursor
		init int
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT inbox, cursor, initialized, updated_at
		FROM sync_cursors WHERE inbox = ?
	`, inbox).Scan(&c.Inbox, &c.Cursor, &init, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get sync_cursor %d: %w", inbox, err)
	}
	c.Initialized = init != 0
	return &c, nil
}

// ListDirtyConversations returns conversations with head_dirty=1 ordered by last_message_time DESC, conv_id ASC.
func (s *Store) ListDirtyConversations(ctx context.Context) ([]Conversation, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+conversationColumns+`
		FROM conversations
		WHERE head_dirty = 1
		ORDER BY last_message_time DESC, conv_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: list dirty conversations: %w", err)
	}
	defer rows.Close()

	out := make([]Conversation, 0)
	for rows.Next() {
		c, err := scanConversationRow(rows)
		if err != nil {
			return nil, fmt.Errorf("store: scan dirty conversation: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate dirty conversations: %w", err)
	}
	return out, nil
}

// UpdateLastSweptAt updates last_swept_at for a conversation.
func (s *Store) UpdateLastSweptAt(ctx context.Context, convID string, sweptAt int64) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE conversations SET last_swept_at = ?, updated_at = ? WHERE conv_id = ?
	`, sweptAt, time.Now().UnixMilli(), convID)
	if err != nil {
		return fmt.Errorf("store: update last_swept_at: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// UpsertConversationMessages merges a full cmd=301 page into messages, message_raw, messages_fts, and
// messages_bigrams_fts (visible=1 only), updating continuous coverage bounds, head_dirty, and last_message_*
// in a single transaction.
func (s *Store) UpsertConversationMessages(
	ctx context.Context,
	convID string,
	msgs []Message,
	coverage CoverageUpdate,
) (*UpsertMessagesResult, error) {
	convID = strings.TrimSpace(convID)
	if convID == "" {
		return nil, fmt.Errorf("%w: conv_id is required", ErrInvalidArgument)
	}
	now := time.Now().UnixMilli()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin upsert messages tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	conv, err := scanConversationTx(ctx, tx, convID)
	if err != nil {
		return nil, err
	}

	result := &UpsertMessagesResult{
		InsertedVisible: make([]Message, 0),
		RecalledVisible: make([]Message, 0),
	}

	var (
		stmtLookup    *sql.Stmt
		stmtInsert    *sql.Stmt
		stmtUpdate    *sql.Stmt
		stmtUpsertRaw *sql.Stmt
		stmtDeleteRaw *sql.Stmt
		stmtInsFTS    *sql.Stmt
		stmtDelFTS    *sql.Stmt
		stmtInsBigram *sql.Stmt
		stmtDelBigram *sql.Stmt
	)
	defer func() {
		for _, st := range []*sql.Stmt{
			stmtLookup, stmtInsert, stmtUpdate, stmtUpsertRaw, stmtDeleteRaw,
			stmtInsFTS, stmtDelFTS, stmtInsBigram, stmtDelBigram,
		} {
			if st != nil {
				_ = st.Close()
			}
		}
	}()

	getStmt := func(slot **sql.Stmt, q string) (*sql.Stmt, error) {
		if *slot == nil {
			st, perr := tx.PrepareContext(ctx, q)
			if perr != nil {
				return nil, perr
			}
			*slot = st
		}
		return *slot, nil
	}

	indexVisible := func(msgID int64, content string) error {
		ftsSt, perr := getStmt(&stmtInsFTS, `INSERT INTO messages_fts (rowid, content) VALUES (?, ?)`)
		if perr != nil {
			return perr
		}
		if _, perr := ftsSt.ExecContext(ctx, msgID, content); perr != nil {
			return perr
		}
		if gramsHex := encodeBigramsHex(content); gramsHex != "" {
			bgSt, perr := getStmt(&stmtInsBigram, `INSERT INTO messages_bigrams_fts (rowid, grams) VALUES (?, ?)`)
			if perr != nil {
				return perr
			}
			if _, perr := bgSt.ExecContext(ctx, msgID, gramsHex); perr != nil {
				return perr
			}
		}
		return nil
	}

	unindexVisible := func(msgID int64) error {
		ftsSt, perr := getStmt(&stmtDelFTS, `DELETE FROM messages_fts WHERE rowid = ?`)
		if perr != nil {
			return perr
		}
		if _, perr := ftsSt.ExecContext(ctx, msgID); perr != nil {
			return perr
		}
		bgSt, perr := getStmt(&stmtDelBigram, `DELETE FROM messages_bigrams_fts WHERE rowid = ?`)
		if perr != nil {
			return perr
		}
		if _, perr := bgSt.ExecContext(ctx, msgID); perr != nil {
			return perr
		}
		return nil
	}

	upsertRaw := func(msgID int64, rawJSON string) error {
		if rawJSON != "" {
			st, perr := getStmt(&stmtUpsertRaw, `
				INSERT INTO message_raw (msg_id, raw_json) VALUES (?, ?)
				ON CONFLICT(msg_id) DO UPDATE SET raw_json = excluded.raw_json
			`)
			if perr != nil {
				return perr
			}
			_, perr = st.ExecContext(ctx, msgID, rawJSON)
			return perr
		}
		st, perr := getStmt(&stmtDeleteRaw, `DELETE FROM message_raw WHERE msg_id = ?`)
		if perr != nil {
			return perr
		}
		_, perr = st.ExecContext(ctx, msgID)
		return perr
	}

	for _, m := range msgs {
		m.ServerID = strings.TrimSpace(m.ServerID)
		if m.ServerID == "" {
			return nil, fmt.Errorf("%w: message server_id is required", ErrInvalidArgument)
		}
		if m.ConvID == "" {
			m.ConvID = convID
		} else if m.ConvID != convID {
			return nil, fmt.Errorf("%w: message conv_id %q does not match %q", ErrInvalidArgument, m.ConvID, convID)
		}
		if m.MediaJSON == "" {
			m.MediaJSON = "[]"
		}
		if m.MsgType == "text" && m.TextBytes == 0 && m.Content != "" {
			m.TextBytes = int64(len(m.Content))
		}

		lookupSt, err := getStmt(&stmtLookup, `
			SELECT m.id, `+prefixedMessageColumns+`, COALESCE(r.raw_json, '')
			FROM messages m
			LEFT JOIN message_raw r ON r.msg_id = m.id
			WHERE m.server_id = ?
		`)
		if err != nil {
			return nil, fmt.Errorf("store: prepare lookup message: %w", err)
		}
		existingID, existing, err := scanMessageWithIDRaw(lookupSt.QueryRowContext(ctx, m.ServerID))
		switch {
		case errors.Is(err, sql.ErrNoRows):
			insSt, err := getStmt(&stmtInsert, `
				INSERT INTO messages (
					server_id, conv_id, sender_uid, sender_sec_uid,
					created_at_us, timestamp_ms, version_ms, msg_type, awe_type, visible,
					content, text_bytes, is_recalled, reply_to_id,
					media_json, submessages_json, payload_json
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`)
			if err != nil {
				return nil, fmt.Errorf("store: prepare insert message: %w", err)
			}
			res, err := insSt.ExecContext(ctx,
				m.ServerID, m.ConvID, m.SenderUID, m.SenderSecUID,
				m.CreatedAtUS, m.TimestampMS, m.VersionMS, m.MsgType, m.AweType, boolToInt(m.Visible),
				m.Content, m.TextBytes, boolToInt(m.IsRecalled), m.ReplyToID,
				m.MediaJSON, m.SubmessagesJSON, m.PayloadJSON,
			)
			if err != nil {
				return nil, fmt.Errorf("store: insert message %s: %w", m.ServerID, err)
			}
			msgID, err := res.LastInsertId()
			if err != nil {
				return nil, fmt.Errorf("store: last_insert_id message %s: %w", m.ServerID, err)
			}
			if m.RawJSON != "" {
				if err := upsertRaw(msgID, m.RawJSON); err != nil {
					return nil, fmt.Errorf("store: insert message_raw %s: %w", m.ServerID, err)
				}
			}
			if m.Visible {
				if err := indexVisible(msgID, m.Content); err != nil {
					return nil, fmt.Errorf("store: index message %s: %w", m.ServerID, err)
				}
				result.InsertedVisible = append(result.InsertedVisible, m)
			}
		case err != nil:
			return nil, fmt.Errorf("store: scan message %s: %w", m.ServerID, err)
		default:
			canOverwrite := m.VersionMS > existing.VersionMS ||
				(m.IsRecalled && !existing.IsRecalled) ||
				m.VersionMS == existing.VersionMS
			if !canOverwrite {
				continue
			}

			hotChanged := m.VersionMS > existing.VersionMS ||
				(m.IsRecalled && !existing.IsRecalled) ||
				m.Visible != existing.Visible ||
				m.CreatedAtUS != existing.CreatedAtUS ||
				m.TimestampMS != existing.TimestampMS ||
				m.Content != existing.Content ||
				m.MsgType != existing.MsgType ||
				m.AweType != existing.AweType ||
				m.TextBytes != existing.TextBytes ||
				m.MediaJSON != existing.MediaJSON ||
				m.SubmessagesJSON != existing.SubmessagesJSON ||
				m.PayloadJSON != existing.PayloadJSON ||
				m.ReplyToID != existing.ReplyToID ||
				m.SenderUID != existing.SenderUID ||
				m.SenderSecUID != existing.SenderSecUID
			rawChanged := m.RawJSON != existing.RawJSON

			if hotChanged {
				updSt, err := getStmt(&stmtUpdate, `
					UPDATE messages
					SET sender_uid = ?, sender_sec_uid = ?, created_at_us = ?, timestamp_ms = ?,
						version_ms = ?, msg_type = ?, awe_type = ?, visible = ?,
						content = ?, text_bytes = ?, is_recalled = ?, reply_to_id = ?,
						media_json = ?, submessages_json = ?, payload_json = ?
					WHERE id = ?
				`)
				if err != nil {
					return nil, fmt.Errorf("store: prepare update message: %w", err)
				}
				if _, err := updSt.ExecContext(ctx,
					m.SenderUID, m.SenderSecUID, m.CreatedAtUS, m.TimestampMS,
					m.VersionMS, m.MsgType, m.AweType, boolToInt(m.Visible),
					m.Content, m.TextBytes, boolToInt(m.IsRecalled), m.ReplyToID,
					m.MediaJSON, m.SubmessagesJSON, m.PayloadJSON,
					existingID,
				); err != nil {
					return nil, fmt.Errorf("store: update message %s: %w", m.ServerID, err)
				}
				ftsStale := m.Content != existing.Content || m.Visible != existing.Visible
				if ftsStale && existing.Visible {
					if err := unindexVisible(existingID); err != nil {
						return nil, fmt.Errorf("store: delete old search index %s: %w", m.ServerID, err)
					}
				}
				if ftsStale && m.Visible {
					if err := indexVisible(existingID, m.Content); err != nil {
						return nil, fmt.Errorf("store: reinsert search index %s: %w", m.ServerID, err)
					}
				}
			}
			if rawChanged {
				if err := upsertRaw(existingID, m.RawJSON); err != nil {
					return nil, fmt.Errorf("store: update message_raw %s: %w", m.ServerID, err)
				}
			}
			if hotChanged || rawChanged {
				result.UpdatedCount++
				if m.Visible && !existing.IsRecalled && m.IsRecalled {
					result.RecalledVisible = append(result.RecalledVisible, m)
				} else if m.Visible && existing.Visible && (m.Content != existing.Content ||
					m.MsgType != existing.MsgType ||
					m.MediaJSON != existing.MediaJSON ||
					m.SubmessagesJSON != existing.SubmessagesJSON ||
					m.PayloadJSON != existing.PayloadJSON ||
					m.ReplyToID != existing.ReplyToID) {
					result.UpdatedVisible = append(result.UpdatedVisible, m)
				}
			}
		}
	}

	// Update continuous coverage interval monotonically.
	headServerID := conv.HeadCoveredServerID
	headTimeMS := conv.HeadCoveredTimeMS
	if coverage.UpdateHead {
		if headTimeMS == 0 ||
			coverage.HeadCoveredTimeMS > headTimeMS ||
			(coverage.HeadCoveredTimeMS == headTimeMS && coverage.HeadCoveredServerID > headServerID) {
			headServerID = coverage.HeadCoveredServerID
			headTimeMS = coverage.HeadCoveredTimeMS
		}
	}

	oldestCursor := conv.OldestCoveredCursor
	oldestTimeMS := conv.OldestCoveredTimeMS
	if coverage.UpdateOldest {
		if oldestTimeMS == 0 ||
			(coverage.OldestCoveredTimeMS > 0 && coverage.OldestCoveredTimeMS < oldestTimeMS) ||
			(coverage.OldestCoveredTimeMS == oldestTimeMS && coverage.OldestCoveredCursor > 0 && (oldestCursor == 0 || coverage.OldestCoveredCursor < oldestCursor)) {
			oldestCursor = coverage.OldestCoveredCursor
			oldestTimeMS = coverage.OldestCoveredTimeMS
		}
	}

	exhausted := conv.HistoryExhausted
	if coverage.HistoryExhausted != nil {
		exhausted = *coverage.HistoryExhausted
	}
	headDirty := conv.HeadDirty
	if coverage.ClearHeadDirty {
		headDirty = false
	}
	lastSweptAt := conv.LastSweptAt
	if coverage.LastSweptAt > 0 {
		lastSweptAt = coverage.LastSweptAt
	}

	// Refresh last_message_* strictly from the latest visible=1 message; clear when none remain visible.
	var lastMsgID, lastMsgPreview string
	var lastMsgTime int64
	err = tx.QueryRowContext(ctx, `
		SELECT server_id, timestamp_ms, content
		FROM messages
		WHERE conv_id = ? AND visible = 1
		ORDER BY timestamp_ms DESC, server_id DESC
		LIMIT 1
	`, convID).Scan(&lastMsgID, &lastMsgTime, &lastMsgPreview)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: query latest visible message: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE conversations
		SET head_dirty = ?, head_covered_server_id = ?, head_covered_time_ms = ?,
			oldest_covered_cursor = ?, oldest_covered_time_ms = ?, history_exhausted = ?,
			last_swept_at = ?, last_message_id = ?, last_message_time = ?, last_message_preview = ?,
			updated_at = ?
		WHERE conv_id = ?
	`,
		boolToInt(headDirty), headServerID, headTimeMS,
		oldestCursor, oldestTimeMS, boolToInt(exhausted),
		lastSweptAt, lastMsgID, lastMsgTime, lastMsgPreview,
		now, convID,
	); err != nil {
		return nil, fmt.Errorf("store: update conversation coverage %s: %w", convID, err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit upsert messages tx: %w", err)
	}

	sortMessagesAsc(result.InsertedVisible)
	sortMessagesAsc(result.RecalledVisible)
	return result, nil
}

// InsertProvisionalSentMessage inserts a local echo for a newly sent cmd=100 message using INSERT OR IGNORE
// with version_ms=0 so it is immediately readable, never overwrites an already-synced authoritative cmd=301 row,
// is cleanly upgraded by a subsequent cmd=301 merge without duplicating message.created, and NEVER advances
// continuous coverage bounds (head_covered_*, oldest_covered_*, last_swept_at, head_dirty).
func (s *Store) InsertProvisionalSentMessage(ctx context.Context, m Message) error {
	m.ConvID = strings.TrimSpace(m.ConvID)
	m.ServerID = strings.TrimSpace(m.ServerID)
	if m.ConvID == "" {
		return fmt.Errorf("%w: conv_id is required", ErrInvalidArgument)
	}
	if m.ServerID == "" {
		return fmt.Errorf("%w: message server_id is required", ErrInvalidArgument)
	}
	if m.MediaJSON == "" {
		m.MediaJSON = "[]"
	}
	if m.MsgType == "text" && m.TextBytes == 0 && m.Content != "" {
		m.TextBytes = int64(len(m.Content))
	}
	// M2: Provisional echoes always store version_ms=0 so authoritative cmd=301 always takes over cleanly.
	m.VersionMS = 0

	now := time.Now().UnixMilli()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin provisional send tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := scanConversationTx(ctx, tx, m.ConvID); err != nil {
		return err
	}

	res, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO messages (
			server_id, conv_id, sender_uid, sender_sec_uid,
			created_at_us, timestamp_ms, version_ms, msg_type, awe_type, visible,
			content, text_bytes, is_recalled, reply_to_id,
			media_json, submessages_json, payload_json
		) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		m.ServerID, m.ConvID, m.SenderUID, m.SenderSecUID,
		m.CreatedAtUS, m.TimestampMS, m.MsgType, m.AweType, boolToInt(m.Visible),
		m.Content, m.TextBytes, boolToInt(m.IsRecalled), m.ReplyToID,
		m.MediaJSON, m.SubmessagesJSON, m.PayloadJSON,
	)
	if err != nil {
		return fmt.Errorf("store: insert provisional message %s: %w", m.ServerID, err)
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		// Authoritative cmd=301 row already persisted this server_id -> keep it untouched!
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("store: commit noop provisional send tx: %w", err)
		}
		return nil
	}
	msgID, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("store: last_insert_id provisional message %s: %w", m.ServerID, err)
	}
	if m.RawJSON != "" {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO message_raw (msg_id, raw_json) VALUES (?, ?)
		`, msgID, m.RawJSON); err != nil {
			return fmt.Errorf("store: insert provisional message_raw %s: %w", m.ServerID, err)
		}
	}

	if m.Visible {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO messages_fts (rowid, content) VALUES (?, ?)
		`, msgID, m.Content); err != nil {
			return fmt.Errorf("store: insert provisional messages_fts %s: %w", m.ServerID, err)
		}
		if gramsHex := encodeBigramsHex(m.Content); gramsHex != "" {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO messages_bigrams_fts (rowid, grams) VALUES (?, ?)
			`, msgID, gramsHex); err != nil {
				return fmt.Errorf("store: insert provisional messages_bigrams_fts %s: %w", m.ServerID, err)
			}
		}
	}

	var lastMsgID, lastMsgPreview string
	var lastMsgTime int64
	err = tx.QueryRowContext(ctx, `
		SELECT server_id, timestamp_ms, content
		FROM messages
		WHERE conv_id = ? AND visible = 1
		ORDER BY timestamp_ms DESC, server_id DESC
		LIMIT 1
	`, m.ConvID).Scan(&lastMsgID, &lastMsgTime, &lastMsgPreview)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("store: query latest visible message after provisional insert: %w", err)
	}

	// M1: Update ONLY last_message_* preview fields; NEVER advance head_covered_*, oldest_covered_*, last_swept_at, or head_dirty!
	if _, err := tx.ExecContext(ctx, `
		UPDATE conversations
		SET last_message_id = ?, last_message_time = ?, last_message_preview = ?, updated_at = ?
		WHERE conv_id = ?
	`, lastMsgID, lastMsgTime, lastMsgPreview, now, m.ConvID); err != nil {
		return fmt.Errorf("store: update conversation preview after provisional insert %s: %w", m.ConvID, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit provisional send tx: %w", err)
	}
	return nil
}

// PendingRecallTargets lists unprocessed recall signals (optionally filtered by convID).
func (s *Store) PendingRecallTargets(ctx context.Context, convID string) ([]InboxSignal, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if convID != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT server_id, inbox, conv_id, type_code, target_server_id, processed, raw_json, received_at
			FROM inbox_signals
			WHERE processed = 0 AND target_server_id != '' AND conv_id = ?
			ORDER BY received_at ASC, server_id ASC
		`, convID)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT server_id, inbox, conv_id, type_code, target_server_id, processed, raw_json, received_at
			FROM inbox_signals
			WHERE processed = 0 AND target_server_id != ''
			ORDER BY received_at ASC, server_id ASC
		`)
	}
	if err != nil {
		return nil, fmt.Errorf("store: query pending recall targets: %w", err)
	}
	defer rows.Close()

	out := make([]InboxSignal, 0)
	for rows.Next() {
		var (
			sig  InboxSignal
			proc int
		)
		if err := rows.Scan(
			&sig.ServerID, &sig.Inbox, &sig.ConvID, &sig.TypeCode,
			&sig.TargetServerID, &proc, &sig.RawJSON, &sig.ReceivedAt,
		); err != nil {
			return nil, fmt.Errorf("store: scan pending recall target: %w", err)
		}
		sig.Processed = proc != 0
		out = append(out, sig)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate pending recall targets: %w", err)
	}
	return out, nil
}

// MarkRecallProcessed marks a pending recall signal processed by either its signal server_id or target_server_id.
func (s *Store) MarkRecallProcessed(ctx context.Context, serverID string) error {
	serverID = strings.TrimSpace(serverID)
	if serverID == "" {
		return fmt.Errorf("%w: server_id is required", ErrInvalidArgument)
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE inbox_signals
		SET processed = 1
		WHERE server_id = ? OR target_server_id = ?
	`, serverID, serverID); err != nil {
		return fmt.Errorf("store: mark recall processed %s: %w", serverID, err)
	}
	return nil
}

// GetMessage returns a visible message in convID by serverID (hot columns only, without message_raw) or ErrNotFound.
func (s *Store) GetMessage(ctx context.Context, convID, serverID string) (*Message, error) {
	m, err := scanMessageRow(s.stmts.getMsg.QueryRowContext(ctx, convID, serverID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get message %s/%s: %w", convID, serverID, err)
	}
	return &m, nil
}

// GetMessageAny returns a message by serverID regardless of visibility, joined with message_raw
// (for C1 recall anchor lookup and inline_pic fallback).
func (s *Store) GetMessageAny(ctx context.Context, serverID string) (*Message, error) {
	m, err := scanMessageRowWithRaw(s.stmts.getMsgAny.QueryRowContext(ctx, serverID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get message any %s: %w", serverID, err)
	}
	return &m, nil
}

// GetMessageRaw returns the raw_json payload from message_raw for serverID or ErrNotFound.
func (s *Store) GetMessageRaw(ctx context.Context, serverID string) (string, error) {
	var raw string
	err := s.stmts.getMsgRaw.QueryRowContext(ctx, serverID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("store: get message raw %s: %w", serverID, err)
	}
	return raw, nil
}

func scanMessageRow(sc rowScanner) (Message, error) {
	var (
		m          Message
		visible    int
		isRecalled int
	)
	err := sc.Scan(
		&m.ServerID, &m.ConvID, &m.SenderUID, &m.SenderSecUID,
		&m.CreatedAtUS, &m.TimestampMS, &m.VersionMS, &m.MsgType, &m.AweType, &visible,
		&m.Content, &m.TextBytes, &isRecalled, &m.ReplyToID,
		&m.MediaJSON, &m.SubmessagesJSON, &m.PayloadJSON,
	)
	if err != nil {
		return Message{}, err
	}
	m.Visible = visible != 0
	m.IsRecalled = isRecalled != 0
	return m, nil
}

func scanMessageRowWithRaw(sc rowScanner) (Message, error) {
	var (
		m          Message
		visible    int
		isRecalled int
	)
	err := sc.Scan(
		&m.ServerID, &m.ConvID, &m.SenderUID, &m.SenderSecUID,
		&m.CreatedAtUS, &m.TimestampMS, &m.VersionMS, &m.MsgType, &m.AweType, &visible,
		&m.Content, &m.TextBytes, &isRecalled, &m.ReplyToID,
		&m.MediaJSON, &m.SubmessagesJSON, &m.PayloadJSON,
		&m.RawJSON,
	)
	if err != nil {
		return Message{}, err
	}
	m.Visible = visible != 0
	m.IsRecalled = isRecalled != 0
	return m, nil
}

func scanMessageWithIDRaw(sc rowScanner) (int64, Message, error) {
	var (
		id         int64
		m          Message
		visible    int
		isRecalled int
	)
	err := sc.Scan(
		&id,
		&m.ServerID, &m.ConvID, &m.SenderUID, &m.SenderSecUID,
		&m.CreatedAtUS, &m.TimestampMS, &m.VersionMS, &m.MsgType, &m.AweType, &visible,
		&m.Content, &m.TextBytes, &isRecalled, &m.ReplyToID,
		&m.MediaJSON, &m.SubmessagesJSON, &m.PayloadJSON,
		&m.RawJSON,
	)
	if err != nil {
		return 0, Message{}, err
	}
	m.Visible = visible != 0
	m.IsRecalled = isRecalled != 0
	return id, m, nil
}

func scanMessageTx(ctx context.Context, tx *sql.Tx, serverID string) (Message, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+messageColumns+` FROM messages WHERE server_id = ?`, serverID)
	m, err := scanMessageRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Message{}, ErrNotFound
	}
	if err != nil {
		return Message{}, fmt.Errorf("store: scan message %s: %w", serverID, err)
	}
	return m, nil
}

func sortMessagesAsc(msgs []Message) {
	slices.SortFunc(msgs, func(a, b Message) int {
		if c := cmp.Compare(a.TimestampMS, b.TimestampMS); c != 0 {
			return c
		}
		return cmp.Compare(a.ServerID, b.ServerID)
	})
}
