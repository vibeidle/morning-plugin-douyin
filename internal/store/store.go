package store

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type preparedStmts struct {
	getConv       *sql.Stmt
	getUser       *sql.Stmt
	getMsg        *sql.Stmt
	getMsgAny     *sql.Stmt
	getMsgRaw     *sql.Stmt
	stats         *sql.Stmt
	getMediaAsset *sql.Stmt
	findSecUID    *sql.Stmt
	getDirSeq     *sql.Stmt
	probeFTS      *sql.Stmt
	probeBigram   *sql.Stmt
}

func (p *preparedStmts) close() {
	for _, st := range []*sql.Stmt{
		p.getConv,
		p.getUser,
		p.getMsg,
		p.getMsgAny,
		p.getMsgRaw,
		p.stats,
		p.getMediaAsset,
		p.findSecUID,
		p.getDirSeq,
		p.probeFTS,
		p.probeBigram,
	} {
		if st != nil {
			_ = st.Close()
		}
	}
}

// Store wraps the pure-Go SQLite database for douyin-engine.
type Store struct {
	db    *sql.DB
	path  string
	stmts preparedStmts
}

// Open opens or creates a SQLite database at path with hardened permissions (dir 0700, file 0600),
// WAL journal mode, foreign keys enabled, busy_timeout, and the v1 schema initialized.
func Open(path string) (*Store, error) {
	return OpenContext(context.Background(), path)
}

// OpenContext opens or creates a SQLite database at path while honoring ctx cancellation during
// WAL/schema initialization so locked databases abort promptly on supervised shutdown (M5).
func OpenContext(ctx context.Context, path string) (*Store, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: empty database path", ErrInvalidArgument)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("store: resolve path: %w", err)
	}
	// Inspect on-disk SQLite header + uncheckpointed WAL BEFORE any chmod, mkdir, or sql.Open so
	// future-version databases fail closed with zero file mutations, zero chmod, and zero -shm creation.
	if ver, found, verr := inspectDiskSchemaVersion(absPath); verr == nil && found {
		if err := checkSchemaVersionReadable(ver); err != nil {
			return nil, err
		}
	}
	dir := filepath.Dir(absPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("store: create data dir: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("store: chmod data dir: %w", err)
	}

	// Pre-create and tighten the main database file to 0600 BEFORE SQLite opens it,
	// so POSIX SQLite inherits 0600 when creating -wal and -shm sidecar files.
	if err := ensureFileMode0600(absPath); err != nil {
		return nil, err
	}

	dsn := buildFileDSN(absPath)
	st, err := openWithDSNContext(ctx, dsn, absPath, true)
	if err != nil {
		return nil, err
	}
	if err := tightenSQLiteFileModes(absPath); err != nil {
		_ = st.Close()
		return nil, err
	}
	return st, nil
}

// OpenReadOnly opens an existing initialized SQLite database in strict read-only mode
// (SQLite URI mode=ro + query_only=ON). It NEVER creates files, NEVER chmods, NEVER enables WAL,
// and NEVER runs schema DDL. Returns ErrNotFound if path does not exist or is a 0-byte empty file.
func OpenReadOnly(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: empty database path", ErrInvalidArgument)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("store: resolve path: %w", err)
	}
	fi, err := os.Stat(absPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("store: stat db file: %w", err)
	}
	if fi.IsDir() || fi.Size() == 0 {
		return nil, ErrNotFound
	}

	// Inspect on-disk SQLite header + uncheckpointed WAL BEFORE sql.Open so future-version DBs
	// fail closed without SQLite ever creating/modifying a -shm sidecar file.
	if ver, found, verr := inspectDiskSchemaVersion(absPath); verr == nil && found {
		if err := checkSchemaVersionReadable(ver); err != nil {
			return nil, err
		}
	}

	u := url.URL{
		Scheme: "file",
		Path:   filepath.ToSlash(absPath),
	}
	q := url.Values{}
	q.Set("mode", "ro")
	// When no non-empty WAL sidecar exists (cleanly closed DB), open with immutable=1 so SQLite
	// never creates -wal/-shm sidecar files and can still read cleanly inside 0500 read-only dirs.
	// When a non-empty -wal sidecar exists, omit immutable=1 so uncheckpointed commits remain visible.
	walInfo, walErr := os.Stat(absPath + "-wal")
	if os.IsNotExist(walErr) || (walErr == nil && walInfo.Size() == 0) {
		q.Set("immutable", "1")
	}
	q.Add("_pragma", "busy_timeout(2000)")
	q.Add("_pragma", "query_only(ON)")
	u.RawQuery = q.Encode()

	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, fmt.Errorf("store: open readonly sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: ping readonly sqlite: %w", err)
	}

	ver, err := readUserVersion(context.Background(), db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := checkSchemaVersionReadable(ver); err != nil {
		_ = db.Close()
		return nil, err
	}
	if ver != CurrentSchemaVersion {
		_ = db.Close()
		return nil, fmt.Errorf("store: unsupported database schema version v%d (expected v%d)", ver, CurrentSchemaVersion)
	}

	st := &Store{
		db:   db,
		path: absPath,
	}
	if err := st.prepareHotStmts(context.Background()); err != nil {
		_ = st.Close()
		return nil, err
	}
	return st, nil
}

func ensureFileMode0600(path string) error {
	if fi, err := os.Stat(path); err == nil {
		if fi.Mode().Perm() == 0o600 {
			return nil
		}
		if err := os.Chmod(path, 0o600); err != nil {
			return fmt.Errorf("store: chmod db file: %w", err)
		}
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("store: precreate db file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("store: close precreated db file: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return fmt.Errorf("store: chmod db file: %w", err)
	}
	return nil
}

func tightenSQLiteFileModes(dbPath string) error {
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if err := os.Chmod(p, 0o600); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("store: chmod %s: %w", filepath.Base(p), err)
		}
	}
	return nil
}

// OpenMemory opens an in-memory SQLite database initialized with the full v1 schema.
func OpenMemory() (*Store, error) {
	return openWithDSNContext(context.Background(), "file::memory:?_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)", ":memory:", false)
}

func buildFileDSN(absPath string) string {
	u := url.URL{
		Scheme: "file",
		Path:   filepath.ToSlash(absPath),
	}
	// Keep DSN pragmas lightweight with a short 100ms busy_timeout so OpenContext can abort
	// promptly on ctx cancellation before raising busy_timeout to 5000ms for runtime operations.
	q := url.Values{}
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "busy_timeout(100)")
	u.RawQuery = q.Encode()
	return u.String()
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database table is locked")
}

func execInitRetry(ctx context.Context, db *sql.DB, query string) error {
	return retryBusy(ctx, func() error {
		_, err := db.ExecContext(ctx, query)
		return err
	})
}

func retryBusy(ctx context.Context, fn func() error) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !isSQLiteBusyErr(err) || time.Now().After(deadline) {
			return err
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func openWithDSNContext(ctx context.Context, dsn, path string, enableWAL bool) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open sqlite: %w", err)
	}
	// Single connection serializes writes cleanly without lock-upgrade SQLITE_BUSY
	// while WAL mode still permits external read-only diagnostics.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("store: ping sqlite: %w", err)
	}

	// Check schema version BEFORE switching journal_mode or writing anything so a future-version DB
	// (user_version > CurrentSchemaVersion) is rejected fail-closed with zero file modification!
	var ver int
	if err := retryBusy(ctx, func() error {
		var rerr error
		ver, rerr = readUserVersion(ctx, db)
		return rerr
	}); err != nil {
		_ = db.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if err := checkSchemaVersionReadable(ver); err != nil {
		_ = db.Close()
		return nil, err
	}

	if enableWAL {
		if err := execInitRetry(ctx, db, "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;"); err != nil {
			_ = db.Close()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("store: enable WAL: %w", err)
		}
	}
	if err := execInitRetry(ctx, db, "PRAGMA foreign_keys=ON;"); err != nil {
		_ = db.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("store: configure pragmas: %w", err)
	}
	if err := retryBusy(ctx, func() error {
		return initSchema(ctx, db)
	}); err != nil {
		_ = db.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if enableWAL {
		if err := execInitRetry(ctx, db, "PRAGMA busy_timeout=5000;"); err != nil {
			_ = db.Close()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("store: set runtime busy_timeout: %w", err)
		}
	}

	st := &Store{
		db:   db,
		path: path,
	}
	if err := st.prepareHotStmts(ctx); err != nil {
		_ = st.Close()
		return nil, err
	}
	return st, nil
}

func (s *Store) prepareHotStmts(ctx context.Context) error {
	specs := []struct {
		dst   **sql.Stmt
		query string
	}{
		{&s.stmts.getConv, `SELECT ` + conversationColumns + ` FROM conversations WHERE conv_id = ?`},
		{&s.stmts.getUser, `SELECT uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at FROM users WHERE uid = ?`},
		{&s.stmts.getMsg, `SELECT ` + messageColumns + ` FROM messages WHERE conv_id = ? AND server_id = ? AND visible = 1`},
		{&s.stmts.getMsgAny, `SELECT ` + prefixedMessageColumns + `, COALESCE(r.raw_json, '') FROM messages m LEFT JOIN message_raw r ON r.msg_id = m.id WHERE m.server_id = ?`},
		{&s.stmts.getMsgRaw, `SELECT COALESCE(r.raw_json, '') FROM messages m LEFT JOIN message_raw r ON r.msg_id = m.id WHERE m.server_id = ?`},
		{&s.stmts.stats, `SELECT conversations, visible_messages, users, media_assets, cached_media_bytes FROM store_stats WHERE id = 1`},
		{&s.stmts.getMediaAsset, `SELECT ` + mediaAssetColumns + ` FROM media_assets WHERE file_id = ?`},
		{&s.stmts.findSecUID, `SELECT sender_sec_uid FROM messages WHERE sender_uid = ? AND sender_sec_uid != '' ORDER BY timestamp_ms DESC LIMIT 1`},
		{&s.stmts.getDirSeq, `SELECT directory_seq FROM directory_meta WHERE id = 1`},
		{&s.stmts.probeFTS, `SELECT rowid FROM messages_fts WHERE content MATCH ? LIMIT ?`},
		{&s.stmts.probeBigram, `SELECT rowid FROM messages_bigrams_fts WHERE messages_bigrams_fts MATCH ? LIMIT ?`},
	}
	for _, sp := range specs {
		stmt, err := s.db.PrepareContext(ctx, sp.query)
		if err != nil {
			s.stmts.close()
			return fmt.Errorf("store: prepare statement: %w", err)
		}
		*sp.dst = stmt
	}
	return nil
}

// Close closes cached prepared statements and the underlying database handle.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.stmts.close()
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

// SchemaVersion returns the SQLite PRAGMA user_version of this store handle.
func (s *Store) SchemaVersion() int {
	if s == nil {
		return 0
	}
	return CurrentSchemaVersion
}

// DB exposes the underlying *sql.DB for low-level inspection in tests or diagnostics.
func (s *Store) DB() *sql.DB {
	if s == nil {
		return nil
	}
	return s.db
}

// GetDirectorySeq returns the current directory sequence number (>= 1).
func (s *Store) GetDirectorySeq(ctx context.Context) (int64, error) {
	var seq int64
	if err := s.stmts.getDirSeq.QueryRowContext(ctx).Scan(&seq); err != nil {
		return 0, fmt.Errorf("store: read directory_seq: %w", err)
	}
	return seq, nil
}
