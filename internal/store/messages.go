package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
)

// MessageListQuery defines parameters for ListMessages.
type MessageListQuery struct {
	SessionID string
	StartMS   int64
	EndMS     int64
	After     string
	Before    string
	Limit     int
	Type      string
	SenderID  string
}

// MessagePage is a bidirectional cursor page of visible messages in ascending chronological order.
type MessagePage struct {
	Items              []Message
	Pagination         Pagination
	LocalHasMoreBefore bool
}

// ListMessages queries visible=1 messages in ascending (timestamp_ms ASC, server_id ASC) order
// with N1 continuous coverage boundary calculation.
func (s *Store) ListMessages(ctx context.Context, query MessageListQuery) (MessagePage, error) {
	query.SessionID = strings.TrimSpace(query.SessionID)
	if query.SessionID == "" {
		return MessagePage{}, fmt.Errorf("%w: sessionID is required", ErrInvalidArgument)
	}
	if query.StartMS < 0 || query.EndMS < 0 {
		return MessagePage{}, fmt.Errorf("%w: time bounds cannot be negative", ErrInvalidArgument)
	}
	if query.StartMS > 0 && query.EndMS > 0 && query.StartMS >= query.EndMS {
		return MessagePage{}, fmt.Errorf("%w: start must be before end", ErrInvalidArgument)
	}
	limit, err := validatePageBounds(query.Limit, query.After, query.Before)
	if err != nil {
		return MessagePage{}, err
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return MessagePage{}, fmt.Errorf("store: begin list messages tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	conv, err := scanConversationTx(ctx, tx, query.SessionID)
	if err != nil {
		return MessagePage{}, err
	}

	whereParts := []string{"conv_id = ?", "visible = 1"}
	baseArgs := []any{query.SessionID}
	if query.StartMS > 0 {
		whereParts = append(whereParts, "timestamp_ms >= ?")
		baseArgs = append(baseArgs, query.StartMS)
	}
	if query.EndMS > 0 {
		whereParts = append(whereParts, "timestamp_ms < ?")
		baseArgs = append(baseArgs, query.EndMS)
	}
	if query.Type != "" {
		whereParts = append(whereParts, "msg_type = ?")
		baseArgs = append(baseArgs, query.Type)
	}
	if query.SenderID != "" {
		whereParts = append(whereParts, "sender_uid = ?")
		baseArgs = append(baseArgs, query.SenderID)
	}

	// N1 remote boundary condition:
	// remoteCanHaveEarlier = !history_exhausted && (head_covered_time_ms == 0 || startMs == 0 || oldest_covered_time_ms > startMs)
	remoteCanHaveEarlier := !conv.HistoryExhausted &&
		(conv.HeadCoveredTimeMS == 0 || query.StartMS == 0 || conv.OldestCoveredTimeMS > query.StartMS)

	res, err := (pager[Message]{
		kind:                  "message",
		scope:                 messageListScopeHash(query),
		columns:               messageColumns,
		from:                  "messages",
		baseWhere:             strings.Join(whereParts, " AND "),
		baseArgs:              baseArgs,
		timeCol:               "timestamp_ms",
		idCol:                 "server_id",
		scan:                  scanMessageRow,
		keyOf:                 func(m Message) (int64, string) { return m.TimestampMS, m.ServerID },
		remoteHasMoreBefore:   remoteCanHaveEarlier,
		emptyRemoteCursorTime: conv.OldestCoveredTimeMS,
	}).query(ctx, tx, limit, query.After, query.Before)
	if err != nil {
		return MessagePage{}, err
	}

	return MessagePage{
		Items:              res.items,
		Pagination:         res.pagination,
		LocalHasMoreBefore: res.localHasMoreBefore,
	}, nil
}

// NeedsBackfill determines whether cmd=301 backward backfill is required per SPEC §3.4 N1.
// Returns false whenever history_exhausted=1 or (head_covered_time_ms>0 && startMs>0 && oldest_covered_time_ms<=startMs).
// Otherwise returns true if any of the four N1 triggers holds:
//  1. explicit before cursor hits the bottom of local continuous coverage;
//  2. before="END" and localCount < limit;
//  3. explicit start < oldest_covered_time_ms;
//  4. local continuous coverage has not been established yet (head_covered_time_ms == 0).
func NeedsBackfill(conv Conversation, query MessageListQuery, localCount int) bool {
	if conv.HistoryExhausted {
		return false
	}
	if conv.HeadCoveredTimeMS == 0 {
		return true
	}
	if query.StartMS > 0 && conv.OldestCoveredTimeMS <= query.StartMS {
		return false
	}

	limit := query.Limit
	if limit <= 0 {
		limit = defaultPageLimit
	}
	if query.StartMS > 0 && conv.OldestCoveredTimeMS > query.StartMS {
		return true
	}
	if query.Before == "END" && localCount < limit {
		return true
	}
	if query.Before != "" && query.Before != "END" {
		if localCount < limit {
			return true
		}
		scopeHash := messageListScopeHash(query)
		if anchor, err := decodeStoreCursor(query.Before, "message", scopeHash); err == nil {
			if anchor.Time <= conv.OldestCoveredTimeMS {
				return true
			}
		}
	}
	if query.After == "" && query.Before == "" && localCount == 0 {
		return true
	}
	return false
}

func messageListScopeHash(q MessageListQuery) string {
	payload := struct {
		SessionID string `json:"sessionID"`
		StartMS   int64  `json:"startMS,omitempty"`
		EndMS     int64  `json:"endMS,omitempty"`
		Type      string `json:"type,omitempty"`
		SenderID  string `json:"senderID,omitempty"`
	}{
		SessionID: q.SessionID,
		StartMS:   q.StartMS,
		EndMS:     q.EndMS,
		Type:      q.Type,
		SenderID:  q.SenderID,
	}
	raw, _ := json.Marshal(payload)
	return sha256Hex(raw)
}
