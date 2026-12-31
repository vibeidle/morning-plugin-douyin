package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// AccountProfile carries mutable profile fields for the bound Douyin account.
type AccountProfile struct {
	SecUID       string
	UniqueID     string
	Nickname     string
	AvatarFileID string
}

// AccountMeta represents the singleton account_meta(id=1) row.
type AccountMeta struct {
	BoundUID     string
	SecUID       string
	UniqueID     string
	Nickname     string
	AvatarFileID string
	UpdatedAt    int64
}

// BindAccount atomically binds uid on first call, updates mutable profile fields on same uid,
// or returns ErrAccountMismatch if another uid is already bound.
// Uses BEGIN IMMEDIATE so concurrent writers honor busy_timeout and never fail with SQLITE_BUSY_SNAPSHOT.
func (s *Store) BindAccount(ctx context.Context, uid string, profile AccountProfile) (*AccountMeta, error) {
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return nil, fmt.Errorf("%w: uid is required", ErrInvalidArgument)
	}
	now := time.Now().UnixMilli()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: acquire bind conn: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE;`); err != nil {
		return nil, fmt.Errorf("store: begin immediate bind tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK;`)
		}
	}()

	var existing AccountMeta
	err = conn.QueryRowContext(ctx, `
		SELECT bound_uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at
		FROM account_meta
		WHERE id = 1
	`).Scan(
		&existing.BoundUID,
		&existing.SecUID,
		&existing.UniqueID,
		&existing.Nickname,
		&existing.AvatarFileID,
		&existing.UpdatedAt,
	)

	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := conn.ExecContext(ctx, `
			INSERT INTO account_meta (id, bound_uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at)
			VALUES (1, ?, ?, ?, ?, ?, ?)
		`, uid, profile.SecUID, profile.UniqueID, profile.Nickname, profile.AvatarFileID, now); err != nil {
			return nil, fmt.Errorf("store: insert account_meta: %w", err)
		}
		existing = AccountMeta{
			BoundUID:     uid,
			SecUID:       profile.SecUID,
			UniqueID:     profile.UniqueID,
			Nickname:     profile.Nickname,
			AvatarFileID: profile.AvatarFileID,
			UpdatedAt:    now,
		}
	case err != nil:
		return nil, fmt.Errorf("store: query account_meta: %w", err)
	default:
		if existing.BoundUID != uid {
			return nil, fmt.Errorf("%w: bound=%s got=%s", ErrAccountMismatch, existing.BoundUID, uid)
		}
		if profile.SecUID != "" {
			existing.SecUID = profile.SecUID
		}
		if profile.UniqueID != "" {
			existing.UniqueID = profile.UniqueID
		}
		if profile.Nickname != "" {
			existing.Nickname = profile.Nickname
		}
		if profile.AvatarFileID != "" {
			existing.AvatarFileID = profile.AvatarFileID
		}
		existing.UpdatedAt = now
		if _, err := conn.ExecContext(ctx, `
			UPDATE account_meta
			SET sec_uid = ?, unique_id = ?, nickname = ?, avatar_file_id = ?, updated_at = ?
			WHERE id = 1
		`, existing.SecUID, existing.UniqueID, existing.Nickname, existing.AvatarFileID, now); err != nil {
			return nil, fmt.Errorf("store: update account_meta: %w", err)
		}
	}

	if _, err := conn.ExecContext(ctx, `COMMIT;`); err != nil {
		return nil, fmt.Errorf("store: commit bind tx: %w", err)
	}
	committed = true
	return &existing, nil
}

// GetAccountMeta returns the bound account metadata or ErrNotFound if unbound.
func (s *Store) GetAccountMeta(ctx context.Context) (*AccountMeta, error) {
	var meta AccountMeta
	err := s.db.QueryRowContext(ctx, `
		SELECT bound_uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at
		FROM account_meta
		WHERE id = 1
	`).Scan(
		&meta.BoundUID,
		&meta.SecUID,
		&meta.UniqueID,
		&meta.Nickname,
		&meta.AvatarFileID,
		&meta.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get account_meta: %w", err)
	}
	return &meta, nil
}
