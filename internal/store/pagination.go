package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
)

const (
	defaultPageLimit = 100
	maxPageLimit     = 500
	maxCursorBytes   = 4096
	maxFilterBytes   = 4096
	cursorVersion    = 1
)

// Pagination matches morning's bidirectional cursor pagination contract.
type Pagination struct {
	HasMoreBefore bool   `json:"has_more_before"`
	HasMoreAfter  bool   `json:"has_more_after"`
	BeforeCursor  string `json:"before_cursor,omitempty"`
	AfterCursor   string `json:"after_cursor,omitempty"`
}

type storeCursor struct {
	Version int    `json:"v"`
	Kind    string `json:"k"`
	Scope   string `json:"s"`
	Time    int64  `json:"t"`
	ID      string `json:"i"`
}

func validatePageBounds(limit int, after, before string) (int, error) {
	if limit < 0 || limit > maxPageLimit {
		return 0, fmt.Errorf("%w: limit must be in [0, %d]", ErrInvalidArgument, maxPageLimit)
	}
	if after != "" && before != "" {
		return 0, fmt.Errorf("%w: after and before are mutually exclusive", ErrInvalidArgument)
	}
	if after == "END" {
		return 0, fmt.Errorf("%w: after cannot be END", ErrInvalidArgument)
	}
	if limit == 0 {
		limit = defaultPageLimit
	}
	return limit, nil
}

func encodeStoreCursor(c storeCursor) (string, error) {
	c.Version = cursorVersion
	raw, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("store: marshal cursor: %w", err)
	}
	token := base64.RawURLEncoding.EncodeToString(raw)
	if len(token) > maxCursorBytes {
		return "", fmt.Errorf("%w: cursor exceeds %d bytes", ErrInvalidArgument, maxCursorBytes)
	}
	return token, nil
}

func decodeStoreCursor(token, expectedKind, expectedScope string) (storeCursor, error) {
	if token == "" || len(token) > maxCursorBytes {
		return storeCursor{}, fmt.Errorf("%w: invalid cursor length", ErrInvalidArgument)
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return storeCursor{}, fmt.Errorf("%w: malformed cursor encoding", ErrInvalidArgument)
	}
	var c storeCursor
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return storeCursor{}, fmt.Errorf("%w: malformed cursor payload", ErrInvalidArgument)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return storeCursor{}, fmt.Errorf("%w: trailing cursor data", ErrInvalidArgument)
	}
	if c.Version != cursorVersion || c.Kind != expectedKind || c.Scope != expectedScope {
		return storeCursor{}, fmt.Errorf("%w: cursor scope mismatch", ErrInvalidArgument)
	}
	return c, nil
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// pager encapsulates bidirectional cursor pagination for ordered SQLite tables.
type pager[T any] struct {
	kind                  string
	scope                 string
	columns               string
	from                  string
	baseWhere             string
	baseArgs              []any
	timeCol               string
	idCol                 string
	timeDesc              bool // true for (time DESC, id ASC); false for (time ASC, id ASC)
	scan                  func(rowScanner) (T, error)
	keep                  func(T) bool
	keyOf                 func(T) (int64, string)
	remoteHasMoreBefore   bool
	emptyRemoteCursorTime int64
}

type pageResult[T any] struct {
	items              []T
	pagination         Pagination
	localHasMoreBefore bool
}

func (p pager[T]) orderClause(reverse bool) string {
	if reverse {
		if p.timeDesc {
			return p.timeCol + " ASC, " + p.idCol + " DESC"
		}
		return p.timeCol + " DESC, " + p.idCol + " DESC"
	}
	if p.timeDesc {
		return p.timeCol + " DESC, " + p.idCol + " ASC"
	}
	return p.timeCol + " ASC, " + p.idCol + " ASC"
}

func (p pager[T]) afterPred() string {
	op := ">"
	if p.timeDesc {
		op = "<"
	}
	return "(" + p.timeCol + " " + op + " ? OR (" + p.timeCol + " = ? AND " + p.idCol + " > ?))"
}

func (p pager[T]) beforePred() string {
	op := "<"
	if p.timeDesc {
		op = ">"
	}
	return "(" + p.timeCol + " " + op + " ? OR (" + p.timeCol + " = ? AND " + p.idCol + " < ?))"
}

type sqlQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (p pager[T]) exists(ctx context.Context, q sqlQuerier, pred string, ts int64, id string) (bool, error) {
	args := append(append([]any(nil), p.baseArgs...), ts, ts, id)
	var exists int
	err := q.QueryRowContext(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM `+p.from+`
			WHERE `+p.baseWhere+` AND `+pred+`
		)
	`, args...).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("store: check %s exists: %w", p.kind, err)
	}
	return exists != 0, nil
}

func (p pager[T]) query(ctx context.Context, q sqlQuerier, limit int, after, before string) (pageResult[T], error) {
	var (
		hasAnchor bool
		anchor    storeCursor
		token     string
		err       error
	)
	if after != "" {
		token = after
		anchor, err = decodeStoreCursor(token, p.kind, p.scope)
		if err != nil {
			return pageResult[T]{}, err
		}
		hasAnchor = true
	} else if before != "" && before != "END" {
		token = before
		anchor, err = decodeStoreCursor(token, p.kind, p.scope)
		if err != nil {
			return pageResult[T]{}, err
		}
		hasAnchor = true
	}

	reverse := before != ""
	queryWhere := p.baseWhere
	queryArgs := append([]any(nil), p.baseArgs...)
	switch {
	case after != "":
		queryWhere += " AND " + p.afterPred()
		queryArgs = append(queryArgs, anchor.Time, anchor.Time, anchor.ID)
	case before != "" && before != "END":
		queryWhere += " AND " + p.beforePred()
		queryArgs = append(queryArgs, anchor.Time, anchor.Time, anchor.ID)
	}
	queryArgs = append(queryArgs, limit+1)

	rows, err := q.QueryContext(ctx, `
		SELECT `+p.columns+`
		FROM `+p.from+`
		WHERE `+queryWhere+`
		ORDER BY `+p.orderClause(reverse)+`
		LIMIT ?
	`, queryArgs...)
	if err != nil {
		return pageResult[T]{}, fmt.Errorf("store: query %s page: %w", p.kind, err)
	}
	defer rows.Close()

	items := make([]T, 0, limit+1)
	for rows.Next() {
		item, err := p.scan(rows)
		if err != nil {
			return pageResult[T]{}, fmt.Errorf("store: scan %s: %w", p.kind, err)
		}
		if p.keep != nil && !p.keep(item) {
			continue
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return pageResult[T]{}, fmt.Errorf("store: iterate %s: %w", p.kind, err)
	}

	hasExtra := len(items) > limit
	if hasExtra {
		items = items[:limit]
	}
	if reverse {
		slices.Reverse(items)
	}

	var (
		localHasMoreBefore bool
		localHasMoreAfter  bool
		pag                Pagination
	)
	switch {
	case len(items) > 0:
		firstTS, firstID := p.keyOf(items[0])
		lastTS, lastID := p.keyOf(items[len(items)-1])
		if reverse {
			localHasMoreBefore = hasExtra
			if before != "END" {
				localHasMoreAfter, err = p.exists(ctx, q, p.afterPred(), lastTS, lastID)
				if err != nil {
					return pageResult[T]{}, err
				}
			}
		} else {
			localHasMoreAfter = hasExtra
			if after != "" {
				localHasMoreBefore, err = p.exists(ctx, q, p.beforePred(), firstTS, firstID)
				if err != nil {
					return pageResult[T]{}, err
				}
			}
		}
		pag.HasMoreBefore = localHasMoreBefore || p.remoteHasMoreBefore
		pag.HasMoreAfter = localHasMoreAfter
		if pag.HasMoreBefore {
			pag.BeforeCursor, err = encodeStoreCursor(storeCursor{Kind: p.kind, Scope: p.scope, Time: firstTS, ID: firstID})
			if err != nil {
				return pageResult[T]{}, err
			}
		}
		if pag.HasMoreAfter {
			pag.AfterCursor, err = encodeStoreCursor(storeCursor{Kind: p.kind, Scope: p.scope, Time: lastTS, ID: lastID})
			if err != nil {
				return pageResult[T]{}, err
			}
		}
	case hasAnchor:
		localHasMoreBefore, err = p.exists(ctx, q, p.beforePred(), anchor.Time, anchor.ID)
		if err != nil {
			return pageResult[T]{}, err
		}
		localHasMoreAfter, err = p.exists(ctx, q, p.afterPred(), anchor.Time, anchor.ID)
		if err != nil {
			return pageResult[T]{}, err
		}
		pag.HasMoreBefore = localHasMoreBefore || p.remoteHasMoreBefore
		pag.HasMoreAfter = localHasMoreAfter
		if pag.HasMoreBefore {
			pag.BeforeCursor = token
		}
		if pag.HasMoreAfter {
			pag.AfterCursor = token
		}
	case p.remoteHasMoreBefore:
		pag.HasMoreBefore = true
		pag.BeforeCursor, err = encodeStoreCursor(storeCursor{Kind: p.kind, Scope: p.scope, Time: p.emptyRemoteCursorTime, ID: ""})
		if err != nil {
			return pageResult[T]{}, err
		}
	}

	return pageResult[T]{
		items:              items,
		pagination:         pag,
		localHasMoreBefore: localHasMoreBefore,
	}, nil
}
