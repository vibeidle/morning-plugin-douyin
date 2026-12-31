package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// SessionFilter represents the declared session.list filter keys.
type SessionFilter struct {
	ContactID string `json:"contactID,omitempty"`
	GroupID   string `json:"groupID,omitempty"`
}

// SessionListQuery defines parameters for ListSessions.
type SessionListQuery struct {
	After     string
	Before    string
	Limit     int
	Filter    SessionFilter
	RawFilter []byte
}

// SessionPage is a bidirectional cursor page of conversations.
type SessionPage struct {
	Items      []Conversation
	Pagination Pagination
	Total      int64
}

const sessionListColumns = `
	c.conv_id, c.short_id, c.conv_type, c.peer_uid, c.name, c.avatar_file_id, c.owner_uid,
	c.participant_uids, c.member_count, c.members_partial, c.unread_count,
	c.last_message_id, c.last_message_time, c.last_message_preview,
	c.head_dirty, c.head_covered_server_id, c.head_covered_time_ms,
	c.oldest_covered_cursor, c.oldest_covered_time_ms, c.history_exhausted,
	c.last_swept_at, c.meta_synced_at, c.updated_at,
	COALESCE(u.uid, ''), COALESCE(u.sec_uid, ''), COALESCE(u.unique_id, ''),
	COALESCE(u.nickname, ''), COALESCE(u.avatar_file_id, ''), COALESCE(u.updated_at, 0)
`

func scanConversationWithPeerRow(sc rowScanner) (Conversation, error) {
	var (
		c               Conversation
		participantsRaw string
		membersPartial  int
		headDirty       int
		exhausted       int
		u               User
	)
	err := sc.Scan(
		&c.ConvID, &c.ShortID, &c.ConvType, &c.PeerUID, &c.Name, &c.AvatarFileID, &c.OwnerUID,
		&participantsRaw, &c.MemberCount, &membersPartial, &c.UnreadCount,
		&c.LastMessageID, &c.LastMessageTime, &c.LastMessagePreview,
		&headDirty, &c.HeadCoveredServerID, &c.HeadCoveredTimeMS,
		&c.OldestCoveredCursor, &c.OldestCoveredTimeMS, &exhausted,
		&c.LastSweptAt, &c.MetaSyncedAt, &c.UpdatedAt,
		&u.UID, &u.SecUID, &u.UniqueID, &u.Nickname, &u.AvatarFileID, &u.UpdatedAt,
	)
	if err != nil {
		return Conversation{}, err
	}
	c.ParticipantUIDs = parseParticipantUIDs(participantsRaw)
	c.MembersPartial = membersPartial != 0
	c.HeadDirty = headDirty != 0
	c.HistoryExhausted = exhausted != 0
	c.PeerUserLoaded = true
	if u.UID != "" {
		c.PeerUser = &u
	}
	return c, nil
}

// ListSessions lists conversations ordered by (last_message_time DESC, conv_id ASC)
// with LEFT JOIN users to eliminate N+1 peer lookups, bidirectional cursor pagination, and filter hash verification.
func (s *Store) ListSessions(ctx context.Context, query SessionListQuery) (SessionPage, error) {
	limit, err := validatePageBounds(query.Limit, query.After, query.Before)
	if err != nil {
		return SessionPage{}, err
	}

	filter, filterHash, err := resolveSessionFilter(query.Filter, query.RawFilter)
	if err != nil {
		return SessionPage{}, err
	}

	var whereParts []string
	var baseArgs []any
	if filter.ContactID != "" {
		whereParts = append(whereParts, "c.peer_uid = ?")
		baseArgs = append(baseArgs, filter.ContactID)
	}
	if filter.GroupID != "" {
		whereParts = append(whereParts, "c.conv_type = 2 AND c.conv_id = ?")
		baseArgs = append(baseArgs, filter.GroupID)
	}
	baseWhere := "1 = 1"
	if len(whereParts) > 0 {
		baseWhere = strings.Join(whereParts, " AND ")
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return SessionPage{}, fmt.Errorf("store: begin list sessions tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var total int64
	if len(whereParts) == 0 {
		var sink1, sink2, sink3, sink4 int64
		txStmt := tx.StmtContext(ctx, s.stmts.stats)
		err := txStmt.QueryRowContext(ctx).Scan(&total, &sink1, &sink2, &sink3, &sink4)
		_ = txStmt.Close()
		if err != nil {
			return SessionPage{}, fmt.Errorf("store: count sessions from stats: %w", err)
		}
	} else {
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM conversations c WHERE "+baseWhere, baseArgs...).Scan(&total); err != nil {
			return SessionPage{}, fmt.Errorf("store: count sessions: %w", err)
		}
	}

	res, err := (pager[Conversation]{
		kind:      "session",
		scope:     filterHash,
		columns:   sessionListColumns,
		from:      "conversations c LEFT JOIN users u ON c.peer_uid != '' AND u.uid = c.peer_uid",
		baseWhere: baseWhere,
		baseArgs:  baseArgs,
		timeCol:   "c.last_message_time",
		idCol:     "c.conv_id",
		timeDesc:  true,
		scan:      scanConversationWithPeerRow,
		keyOf:     func(c Conversation) (int64, string) { return c.LastMessageTime, c.ConvID },
	}).query(ctx, tx, limit, query.After, query.Before)
	if err != nil {
		return SessionPage{}, err
	}

	return SessionPage{
		Items:      res.items,
		Pagination: res.pagination,
		Total:      total,
	}, nil
}

func resolveSessionFilter(filter SessionFilter, rawFilter []byte) (SessionFilter, string, error) {
	if len(rawFilter) > 0 {
		if len(rawFilter) > maxFilterBytes {
			return SessionFilter{}, "", fmt.Errorf("%w: filter exceeds %d bytes", ErrInvalidArgument, maxFilterBytes)
		}
		dec := json.NewDecoder(bytes.NewReader(rawFilter))
		tok, err := dec.Token()
		if err != nil {
			return SessionFilter{}, "", fmt.Errorf("%w: invalid filter JSON", ErrInvalidArgument)
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return SessionFilter{}, "", fmt.Errorf("%w: filter must be a JSON object", ErrInvalidArgument)
		}
		seen := make(map[string]struct{}, 2)
		var parsed SessionFilter
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return SessionFilter{}, "", fmt.Errorf("%w: invalid filter key", ErrInvalidArgument)
			}
			key, ok := kTok.(string)
			if !ok {
				return SessionFilter{}, "", fmt.Errorf("%w: filter key must be string", ErrInvalidArgument)
			}
			if _, dup := seen[key]; dup {
				return SessionFilter{}, "", fmt.Errorf("%w: duplicate filter key %q", ErrInvalidArgument, key)
			}
			seen[key] = struct{}{}

			var rawVal json.RawMessage
			if err := dec.Decode(&rawVal); err != nil {
				return SessionFilter{}, "", fmt.Errorf("%w: invalid filter value", ErrInvalidArgument)
			}
			switch key {
			case "contactID":
				var v string
				if err := json.Unmarshal(rawVal, &v); err != nil || v == "" {
					return SessionFilter{}, "", fmt.Errorf("%w: contactID must be a nonempty string", ErrInvalidArgument)
				}
				parsed.ContactID = v
			case "groupID":
				var v string
				if err := json.Unmarshal(rawVal, &v); err != nil || v == "" {
					return SessionFilter{}, "", fmt.Errorf("%w: groupID must be a nonempty string", ErrInvalidArgument)
				}
				parsed.GroupID = v
			default:
				return SessionFilter{}, "", fmt.Errorf("%w: unsupported session filter key %q", ErrInvalidArgument, key)
			}
		}
		if _, err := dec.Token(); err != nil { // closing '}'
			return SessionFilter{}, "", fmt.Errorf("%w: malformed filter object", ErrInvalidArgument)
		}
		if _, err := dec.Token(); err != io.EOF {
			return SessionFilter{}, "", fmt.Errorf("%w: trailing filter data", ErrInvalidArgument)
		}
		filter = parsed
	}

	// Canonical JSON with sorted keys ("contactID" before "groupID"), matching morning/pkg/channel/model.FilterHash.
	canonical, err := json.Marshal(filter)
	if err != nil {
		return SessionFilter{}, "", fmt.Errorf("store: marshal session filter: %w", err)
	}
	return filter, sha256Hex(canonical), nil
}
