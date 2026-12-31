package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// User represents a row in the users table.
type User struct {
	UID          string
	SecUID       string
	UniqueID     string
	Nickname     string
	AvatarFileID string
	UpdatedAt    int64
}

// Conversation represents a row in the conversations table.
type Conversation struct {
	ConvID              string
	ShortID             int64
	ConvType            int // 1=dm, 2=group, 3=other
	PeerUID             string
	Name                string
	AvatarFileID        string
	OwnerUID            string
	ParticipantUIDs     []string
	MemberCount         int
	MembersPartial      bool
	UnreadCount         int
	LastMessageID       string
	LastMessageTime     int64
	LastMessagePreview  string
	HeadDirty           bool
	HeadCoveredServerID string
	HeadCoveredTimeMS   int64
	OldestCoveredCursor int64
	OldestCoveredTimeMS int64
	HistoryExhausted    bool
	LastSweptAt         int64
	MetaSyncedAt        int64
	UpdatedAt           int64
	// PeerUser is populated by ListSessions via LEFT JOIN users (when PeerUserLoaded is true)
	// to avoid N+1 GetUser queries when formatting session lists.
	PeerUser       *User
	PeerUserLoaded bool
}

// DirectorySnapshot is a point-in-time consistent read of directory_seq, contacts, and groups.
type DirectorySnapshot struct {
	Seq      int64
	Contacts []User
	Groups   []Conversation
}

// UpsertUsers inserts or updates users and atomically increments directory_seq iff visible directory fields changed.
func (s *Store) UpsertUsers(ctx context.Context, users []User) (int64, bool, error) {
	now := time.Now().UnixMilli()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, fmt.Errorf("store: begin upsert users tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	changed := false
	for _, u := range users {
		u.UID = strings.TrimSpace(u.UID)
		if u.UID == "" {
			return 0, false, fmt.Errorf("%w: user uid is required", ErrInvalidArgument)
		}
		updatedAt := u.UpdatedAt
		if updatedAt <= 0 {
			updatedAt = now
		}

		var existing User
		err := tx.QueryRowContext(ctx, `
			SELECT uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at
			FROM users WHERE uid = ?
		`, u.UID).Scan(
			&existing.UID,
			&existing.SecUID,
			&existing.UniqueID,
			&existing.Nickname,
			&existing.AvatarFileID,
			&existing.UpdatedAt,
		)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO users (uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at)
				VALUES (?, ?, ?, ?, ?, ?)
			`, u.UID, u.SecUID, u.UniqueID, u.Nickname, u.AvatarFileID, updatedAt); err != nil {
				return 0, false, fmt.Errorf("store: insert user %s: %w", u.UID, err)
			}
			changed = true
		case err != nil:
			return 0, false, fmt.Errorf("store: query user %s: %w", u.UID, err)
		default:
			if existing.SecUID != u.SecUID ||
				existing.UniqueID != u.UniqueID ||
				existing.Nickname != u.Nickname ||
				existing.AvatarFileID != u.AvatarFileID {
				changed = true
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE users
				SET sec_uid = ?, unique_id = ?, nickname = ?, avatar_file_id = ?, updated_at = ?
				WHERE uid = ?
			`, u.SecUID, u.UniqueID, u.Nickname, u.AvatarFileID, updatedAt, u.UID); err != nil {
				return 0, false, fmt.Errorf("store: update user %s: %w", u.UID, err)
			}
		}
	}

	seq, err := bumpDirectorySeqIfChanged(ctx, tx, changed, now)
	if err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, fmt.Errorf("store: commit upsert users tx: %w", err)
	}
	return seq, changed, nil
}

// UpsertConversationMeta inserts or updates conversation metadata, enforcing R-c large-group member protection
// and atomically incrementing directory_seq iff visible group directory fields changed.
func (s *Store) UpsertConversationMeta(ctx context.Context, convs []Conversation) (int64, bool, error) {
	now := time.Now().UnixMilli()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, fmt.Errorf("store: begin upsert conv meta tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	directoryChanged := false
	for _, c := range convs {
		c.ConvID = strings.TrimSpace(c.ConvID)
		if c.ConvID == "" {
			return 0, false, fmt.Errorf("%w: conv_id is required", ErrInvalidArgument)
		}
		updatedAt := c.UpdatedAt
		if updatedAt <= 0 {
			updatedAt = now
		}
		normParticipants, participantsJSON := normalizeParticipantUIDs(c.ParticipantUIDs)

		existing, err := scanConversationTx(ctx, tx, c.ConvID)
		switch {
		case errors.Is(err, ErrNotFound):
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO conversations (
					conv_id, short_id, conv_type, peer_uid, name, avatar_file_id, owner_uid,
					participant_uids, member_count, members_partial, unread_count,
					last_message_id, last_message_time, last_message_preview,
					head_dirty, meta_synced_at, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
			`,
				c.ConvID, c.ShortID, c.ConvType, c.PeerUID, c.Name, c.AvatarFileID, c.OwnerUID,
				participantsJSON, c.MemberCount, boolToInt(c.MembersPartial), c.UnreadCount,
				c.LastMessageID, c.LastMessageTime, c.LastMessagePreview,
				c.MetaSyncedAt, updatedAt,
			); err != nil {
				return 0, false, fmt.Errorf("store: insert conversation %s: %w", c.ConvID, err)
			}
			if c.ConvType == 2 {
				directoryChanged = true
			}
		case err != nil:
			return 0, false, err
		default:
			shortID := c.ShortID
			if shortID == 0 {
				shortID = existing.ShortID
			}
			convType := c.ConvType
			if convType == 0 {
				convType = existing.ConvType
			}
			peerUID := c.PeerUID
			if peerUID == "" {
				peerUID = existing.PeerUID
			}
			finalParticipants := normParticipants
			finalParticipantsJSON := participantsJSON
			finalMembersPartial := c.MembersPartial

			// R-c: if we already have a complete member snapshot (members_partial=0 with non-empty members),
			// never overwrite it with a truncated partial list (members_partial=1).
			existingHasFullMembers := !existing.MembersPartial && len(existing.ParticipantUIDs) > 0
			if existingHasFullMembers && c.MembersPartial {
				finalParticipants, finalParticipantsJSON = normalizeParticipantUIDs(existing.ParticipantUIDs)
				finalMembersPartial = false
			}

			memberCount := c.MemberCount
			if memberCount == 0 && len(finalParticipants) > 0 {
				memberCount = len(finalParticipants)
			}

			_, existingParticipantsJSON := normalizeParticipantUIDs(existing.ParticipantUIDs)
			if existing.ConvType == 2 && convType != 2 {
				directoryChanged = true
			} else if convType == 2 {
				if existing.ConvType != 2 ||
					existing.Name != c.Name ||
					existing.AvatarFileID != c.AvatarFileID ||
					existing.OwnerUID != c.OwnerUID ||
					existingParticipantsJSON != finalParticipantsJSON ||
					existing.MembersPartial != finalMembersPartial ||
					existing.MemberCount != memberCount ||
					existing.ShortID != shortID {
					directoryChanged = true
				}
			}

			metaSyncedAt := c.MetaSyncedAt
			if metaSyncedAt == 0 {
				metaSyncedAt = existing.MetaSyncedAt
			}

			if _, err := tx.ExecContext(ctx, `
				UPDATE conversations
				SET short_id = ?, conv_type = ?, peer_uid = ?, name = ?, avatar_file_id = ?, owner_uid = ?,
					participant_uids = ?, member_count = ?, members_partial = ?, unread_count = ?,
					meta_synced_at = ?, updated_at = ?
				WHERE conv_id = ?
			`,
				shortID, convType, peerUID, c.Name, c.AvatarFileID, c.OwnerUID,
				finalParticipantsJSON, memberCount, boolToInt(finalMembersPartial), c.UnreadCount,
				metaSyncedAt, updatedAt, c.ConvID,
			); err != nil {
				return 0, false, fmt.Errorf("store: update conversation %s: %w", c.ConvID, err)
			}
		}
	}

	seq, err := bumpDirectorySeqIfChanged(ctx, tx, directoryChanged, now)
	if err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, fmt.Errorf("store: commit upsert conv meta tx: %w", err)
	}
	return seq, directoryChanged, nil
}

// ReadDirectorySnapshot reads directory_seq, all contacts, and all groups in a single read-only transaction.
func (s *Store) ReadDirectorySnapshot(ctx context.Context) (*DirectorySnapshot, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("store: begin directory snapshot tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var seq int64
	if err := tx.QueryRowContext(ctx, `SELECT directory_seq FROM directory_meta WHERE id = 1`).Scan(&seq); err != nil {
		return nil, fmt.Errorf("store: read directory_seq: %w", err)
	}

	contacts := make([]User, 0)
	uRows, err := tx.QueryContext(ctx, `
		SELECT uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at
		FROM users
		ORDER BY uid ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: query snapshot users: %w", err)
	}
	defer uRows.Close()
	for uRows.Next() {
		var u User
		if err := uRows.Scan(&u.UID, &u.SecUID, &u.UniqueID, &u.Nickname, &u.AvatarFileID, &u.UpdatedAt); err != nil {
			return nil, fmt.Errorf("store: scan snapshot user: %w", err)
		}
		contacts = append(contacts, u)
	}
	if err := uRows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate snapshot users: %w", err)
	}

	groups := make([]Conversation, 0)
	gRows, err := tx.QueryContext(ctx, `
		SELECT `+conversationColumns+`
		FROM conversations
		WHERE conv_type = 2
		ORDER BY conv_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: query snapshot groups: %w", err)
	}
	defer gRows.Close()
	for gRows.Next() {
		c, err := scanConversationRow(gRows)
		if err != nil {
			return nil, fmt.Errorf("store: scan snapshot group: %w", err)
		}
		groups = append(groups, c)
	}
	if err := gRows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate snapshot groups: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit directory snapshot tx: %w", err)
	}
	return &DirectorySnapshot{
		Seq:      seq,
		Contacts: contacts,
		Groups:   groups,
	}, nil
}

// GetUser returns a user by UID or ErrNotFound.
func (s *Store) GetUser(ctx context.Context, uid string) (*User, error) {
	var u User
	err := s.stmts.getUser.QueryRowContext(ctx, uid).Scan(&u.UID, &u.SecUID, &u.UniqueID, &u.Nickname, &u.AvatarFileID, &u.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get user %s: %w", uid, err)
	}
	return &u, nil
}

// GetConversation returns a conversation by conv_id or ErrNotFound.
func (s *Store) GetConversation(ctx context.Context, convID string) (*Conversation, error) {
	c, err := scanConversationRow(s.stmts.getConv.QueryRowContext(ctx, convID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get conversation %s: %w", convID, err)
	}
	return &c, nil
}

const conversationColumns = `
	conv_id, short_id, conv_type, peer_uid, name, avatar_file_id, owner_uid,
	participant_uids, member_count, members_partial, unread_count,
	last_message_id, last_message_time, last_message_preview,
	head_dirty, head_covered_server_id, head_covered_time_ms,
	oldest_covered_cursor, oldest_covered_time_ms, history_exhausted,
	last_swept_at, meta_synced_at, updated_at
`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanConversationRow(sc rowScanner) (Conversation, error) {
	var (
		c               Conversation
		participantsRaw string
		membersPartial  int
		headDirty       int
		exhausted       int
	)
	err := sc.Scan(
		&c.ConvID, &c.ShortID, &c.ConvType, &c.PeerUID, &c.Name, &c.AvatarFileID, &c.OwnerUID,
		&participantsRaw, &c.MemberCount, &membersPartial, &c.UnreadCount,
		&c.LastMessageID, &c.LastMessageTime, &c.LastMessagePreview,
		&headDirty, &c.HeadCoveredServerID, &c.HeadCoveredTimeMS,
		&c.OldestCoveredCursor, &c.OldestCoveredTimeMS, &exhausted,
		&c.LastSweptAt, &c.MetaSyncedAt, &c.UpdatedAt,
	)
	if err != nil {
		return Conversation{}, err
	}
	c.ParticipantUIDs = parseParticipantUIDs(participantsRaw)
	c.MembersPartial = membersPartial != 0
	c.HeadDirty = headDirty != 0
	c.HistoryExhausted = exhausted != 0
	return c, nil
}

func scanConversationTx(ctx context.Context, tx *sql.Tx, convID string) (Conversation, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+conversationColumns+` FROM conversations WHERE conv_id = ?`, convID)
	c, err := scanConversationRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Conversation{}, ErrNotFound
	}
	if err != nil {
		return Conversation{}, fmt.Errorf("store: scan conversation %s: %w", convID, err)
	}
	return c, nil
}

func bumpDirectorySeqIfChanged(ctx context.Context, tx *sql.Tx, changed bool, now int64) (int64, error) {
	if changed {
		if _, err := tx.ExecContext(ctx, `
			UPDATE directory_meta
			SET directory_seq = directory_seq + 1, updated_at = ?
			WHERE id = 1
		`, now); err != nil {
			return 0, fmt.Errorf("store: increment directory_seq: %w", err)
		}
	}
	var seq int64
	if err := tx.QueryRowContext(ctx, `SELECT directory_seq FROM directory_meta WHERE id = 1`).Scan(&seq); err != nil {
		return 0, fmt.Errorf("store: read directory_seq: %w", err)
	}
	return seq, nil
}

func normalizeParticipantUIDs(uids []string) ([]string, string) {
	if len(uids) == 0 {
		return []string{}, "[]"
	}
	seen := make(map[string]struct{}, len(uids))
	out := make([]string, 0, len(uids))
	for _, u := range uids {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		if _, ok := seen[u]; ok {
			continue
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}
	slices.Sort(out)
	raw, _ := json.Marshal(out)
	return out, string(raw)
}

func parseParticipantUIDs(raw string) []string {
	if raw == "" || raw == "[]" {
		return []string{}
	}
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return []string{}
	}
	return out
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
