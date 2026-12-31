package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxSearchKeywordRunes = 4096
	adaptiveHitThreshold  = 400
)

// MessageSearchQuery defines parameters for literal substring SearchMessages.
type MessageSearchQuery struct {
	Keyword   string
	SessionID string
	SenderID  string
	StartMS   int64
	EndMS     int64
	Type      string
	After     string
	Before    string
	Limit     int
}

// SearchMessages searches visible=1 messages by literal substring using adaptive query planning:
//   - >=3 runes: trigram FTS5 candidate probe (<=400 -> PK IN set; >400 -> time-ordered index scan).
//   - ==2 runes: messages_bigrams_fts candidate probe (0 -> O(log N) miss; <=400 -> PK IN set; >400 -> time-ordered index scan).
//   - ==1 rune (or NUL): time-ordered scan along idx_messages_visible_ts stopping once page limit is met.
func (s *Store) SearchMessages(ctx context.Context, query MessageSearchQuery) (MessagePage, error) {
	runeCount := utf8.RuneCountInString(query.Keyword)
	if runeCount == 0 || runeCount > maxSearchKeywordRunes {
		return MessagePage{}, fmt.Errorf("%w: keyword length must be 1..%d characters", ErrInvalidArgument, maxSearchKeywordRunes)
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

	scope := searchScopeHash(query)
	// Always validate cursor scope/encoding upfront even when an index probe yields 0 hits.
	if query.After != "" {
		if _, err := decodeStoreCursor(query.After, "search", scope); err != nil {
			return MessagePage{}, err
		}
	} else if query.Before != "" && query.Before != "END" {
		if _, err := decodeStoreCursor(query.Before, "search", scope); err != nil {
			return MessagePage{}, err
		}
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return MessagePage{}, fmt.Errorf("store: begin search tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var candidateIDs []int64
	useCandidateIDs := false

	if !strings.ContainsRune(query.Keyword, 0) {
		switch {
		case runeCount >= 3:
			ftsLiteral := `"` + strings.ReplaceAll(query.Keyword, `"`, `""`) + `"`
			ids, err := probeCandidateIDs(ctx, tx, s.stmts.probeFTS, ftsLiteral, adaptiveHitThreshold+1)
			if err != nil {
				return MessagePage{}, err
			}
			if len(ids) == 0 {
				return MessagePage{Items: []Message{}}, nil
			}
			if len(ids) <= adaptiveHitThreshold {
				candidateIDs = ids
				useCandidateIDs = true
			}
		case runeCount == 2:
			gramHex := keywordBigramHex(query.Keyword)
			ids, err := probeCandidateIDs(ctx, tx, s.stmts.probeBigram, gramHex, adaptiveHitThreshold+1)
			if err != nil {
				return MessagePage{}, err
			}
			if len(ids) == 0 {
				return MessagePage{Items: []Message{}}, nil
			}
			if len(ids) <= adaptiveHitThreshold {
				candidateIDs = ids
				useCandidateIDs = true
			}
		}
	}

	baseWhere, baseArgs := buildSearchWhere(query, candidateIDs, useCandidateIDs)
	res, err := (pager[Message]{
		kind:      "search",
		scope:     scope,
		columns:   prefixedMessageColumns,
		from:      "messages m",
		baseWhere: baseWhere,
		baseArgs:  baseArgs,
		timeCol:   "m.timestamp_ms",
		idCol:     "m.server_id",
		scan:      scanMessageRow,
		// Defense-in-depth literal substring check (guards against any tokenization discrepancy).
		keep:  func(m Message) bool { return strings.Contains(m.Content, query.Keyword) },
		keyOf: func(m Message) (int64, string) { return m.TimestampMS, m.ServerID },
	}).query(ctx, tx, limit, query.After, query.Before)
	if err != nil {
		return MessagePage{}, err
	}

	return MessagePage{
		Items:              res.items,
		Pagination:         res.pagination,
		LocalHasMoreBefore: res.pagination.HasMoreBefore,
	}, nil
}

func probeCandidateIDs(ctx context.Context, tx *sql.Tx, stmt *sql.Stmt, key string, maxRows int) ([]int64, error) {
	txStmt := tx.StmtContext(ctx, stmt)
	defer txStmt.Close()
	rows, err := txStmt.QueryContext(ctx, key, maxRows)
	if err != nil {
		return nil, fmt.Errorf("store: probe search candidates: %w", err)
	}
	defer rows.Close()

	ids := make([]int64, 0, 32)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store: scan search candidate id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate search candidates: %w", err)
	}
	return ids, nil
}

func buildSearchWhere(query MessageSearchQuery, candidateIDs []int64, useCandidateIDs bool) (string, []any) {
	whereParts := make([]string, 0, 8)
	args := make([]any, 0, len(candidateIDs)+6)

	if useCandidateIDs {
		var ph strings.Builder
		ph.Grow(len(candidateIDs)*2 + 12)
		ph.WriteString("m.id IN (")
		for i, id := range candidateIDs {
			if i > 0 {
				ph.WriteByte(',')
			}
			ph.WriteByte('?')
			args = append(args, id)
		}
		ph.WriteByte(')')
		whereParts = append(whereParts, ph.String())
	}

	whereParts = append(whereParts, "m.visible = 1", "instr(m.content, ?) > 0")
	args = append(args, query.Keyword)

	if query.SessionID != "" {
		whereParts = append(whereParts, "m.conv_id = ?")
		args = append(args, query.SessionID)
	}
	if query.SenderID != "" {
		whereParts = append(whereParts, "m.sender_uid = ?")
		args = append(args, query.SenderID)
	}
	if query.StartMS > 0 {
		whereParts = append(whereParts, "m.timestamp_ms >= ?")
		args = append(args, query.StartMS)
	}
	if query.EndMS > 0 {
		whereParts = append(whereParts, "m.timestamp_ms < ?")
		args = append(args, query.EndMS)
	}
	if query.Type != "" {
		whereParts = append(whereParts, "m.msg_type = ?")
		args = append(args, query.Type)
	}

	return strings.Join(whereParts, " AND "), args
}

func searchScopeHash(q MessageSearchQuery) string {
	payload := struct {
		Keyword   string `json:"keyword"`
		SessionID string `json:"sessionID,omitempty"`
		SenderID  string `json:"senderID,omitempty"`
		StartMS   int64  `json:"startMS,omitempty"`
		EndMS     int64  `json:"endMS,omitempty"`
		Type      string `json:"type,omitempty"`
	}{
		Keyword:   q.Keyword,
		SessionID: q.SessionID,
		SenderID:  q.SenderID,
		StartMS:   q.StartMS,
		EndMS:     q.EndMS,
		Type:      q.Type,
	}
	raw, _ := json.Marshal(payload)
	return sha256Hex(raw)
}

// encodeBigramsHex returns space-separated deterministic lowercase ASCII hex tokens,
// one per distinct lowercased 2-rune sliding-window bigram of content.
// Pure [0-9a-f] tokens avoid all FTS5 tokenizer edge cases across CJK, emoji, punctuation, and non-BMP runes.
func encodeBigramsHex(content string) string {
	if len(content) < 2 {
		return ""
	}
	var (
		prev    rune
		hasPrev bool
		seen    map[[2]rune]struct{}
		sb      strings.Builder
		utf8Buf [8]byte
		hexBuf  [16]byte
	)
	for _, r := range content {
		lr := unicode.ToLower(r)
		if hasPrev {
			pair := [2]rune{prev, lr}
			if seen == nil {
				seen = make(map[[2]rune]struct{}, 16)
			}
			if _, ok := seen[pair]; !ok {
				seen[pair] = struct{}{}
				if sb.Len() > 0 {
					sb.WriteByte(' ')
				}
				n := utf8.EncodeRune(utf8Buf[:], pair[0])
				n += utf8.EncodeRune(utf8Buf[n:], pair[1])
				hn := hex.Encode(hexBuf[:], utf8Buf[:n])
				sb.Write(hexBuf[:hn])
			}
		}
		prev = lr
		hasPrev = true
	}
	return sb.String()
}

// keywordBigramHex encodes a 2-rune search keyword using the exact same lowercased hex mapping as encodeBigramsHex.
func keywordBigramHex(keyword string) string {
	var (
		buf     [2]rune
		i       int
		utf8Buf [8]byte
		hexBuf  [16]byte
	)
	for _, r := range keyword {
		if i < 2 {
			buf[i] = unicode.ToLower(r)
		}
		i++
	}
	if i != 2 {
		return ""
	}
	n := utf8.EncodeRune(utf8Buf[:], buf[0])
	n += utf8.EncodeRune(utf8Buf[n:], buf[1])
	hn := hex.Encode(hexBuf[:], utf8Buf[:n])
	return string(hexBuf[:hn])
}
