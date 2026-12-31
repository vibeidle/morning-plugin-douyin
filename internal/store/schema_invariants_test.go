package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"
	_ "modernc.org/sqlite"
)

func TestSchema_ExplainQueryPlanIndexes(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	explain := func(q string, args ...any) string {
		t.Helper()
		rows, err := st.DB().QueryContext(ctx, "EXPLAIN QUERY PLAN "+q, args...)
		if err != nil {
			t.Fatalf("EXPLAIN %q: %v", q, err)
		}
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			lines = append(lines, detail)
		}
		return strings.Join(lines, " | ")
	}

	// 1. Contentless FTS5 delete by integer rowid -> direct rowid seek.
	if plan := explain(`DELETE FROM messages_fts WHERE rowid = ?`, 1); !strings.Contains(plan, "VIRTUAL TABLE INDEX 0:=") {
		t.Fatalf("expected O(log N) rowid FTS delete plan (VIRTUAL TABLE INDEX 0:=), got: %s", plan)
	}

	// 2. Bigram FTS5 lookup -> virtual table index match.
	if plan := explain(`SELECT rowid FROM messages_bigrams_fts WHERE messages_bigrams_fts MATCH ? LIMIT 401`, keywordBigramHex("火锅")); !strings.Contains(plan, "VIRTUAL TABLE INDEX") {
		t.Fatalf("expected VIRTUAL TABLE INDEX on messages_bigrams_fts, got: %s", plan)
	}

	// 3. Common-term time-ordered scan -> idx_messages_visible_ts with ZERO TEMP B-TREE.
	for _, dir := range []string{"DESC", "ASC"} {
		plan := explain(`
			SELECT `+prefixedMessageColumns+`
			FROM messages m
			WHERE m.visible = 1 AND instr(m.content, ?) > 0
			ORDER BY m.timestamp_ms `+dir+`, m.server_id `+dir+`
			LIMIT 51
		`, "常见")
		if !strings.Contains(plan, "idx_messages_visible_ts") || strings.Contains(plan, "TEMP B-TREE") {
			t.Fatalf("expected idx_messages_visible_ts without TEMP B-TREE (%s), got: %s", dir, plan)
		}
	}

	// 4. ListSessions LEFT JOIN users -> index lookup on users PK without TEMP B-TREE.
	sessPlan := explain(`
		SELECT ` + sessionListColumns + `
		FROM conversations c LEFT JOIN users u ON c.peer_uid != '' AND u.uid = c.peer_uid
		WHERE 1 = 1
		ORDER BY c.last_message_time DESC, c.conv_id ASC
		LIMIT 51
	`)
	if !strings.Contains(sessPlan, "SEARCH u USING INDEX") || strings.Contains(sessPlan, "TEMP B-TREE") {
		t.Fatalf("expected indexed LEFT JOIN on users without TEMP B-TREE, got: %s", sessPlan)
	}

	// 5. FindSecUIDByUID -> partial index idx_messages_sender_sec_uid.
	secPlan := explain(`
		SELECT sender_sec_uid FROM messages
		WHERE sender_uid = ? AND sender_sec_uid != ''
		ORDER BY timestamp_ms DESC LIMIT 1
	`, "2002")
	if !strings.Contains(secPlan, "idx_messages_sender_sec_uid") || strings.Contains(secPlan, "TEMP B-TREE") {
		t.Fatalf("expected idx_messages_sender_sec_uid without TEMP B-TREE, got: %s", secPlan)
	}

	// 6. CachedMediaBytesByKinds -> covering partial index idx_media_assets_cached_kind_size.
	mediaPlan := explain(`
		SELECT COALESCE(SUM(size_bytes), 0) FROM media_assets
		WHERE status = 'cached' AND kind IN ('image', 'video')
	`)
	if !strings.Contains(mediaPlan, "idx_media_assets_cached_kind_size") {
		t.Fatalf("expected idx_media_assets_cached_kind_size, got: %s", mediaPlan)
	}
}

func TestSchema_BigramFTSStatsTriggersCascadeAndReadOnlyStmts(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "mutations.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if st.SchemaVersion() != CurrentSchemaVersion {
		t.Fatalf("SchemaVersion=%d want %d", st.SchemaVersion(), CurrentSchemaVersion)
	}

	if _, _, err := st.UpsertUsers(ctx, []User{{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "0:1:1001:2002", ShortID: 1, ConvType: 1, PeerUID: "2002"}}); err != nil {
		t.Fatal(err)
	}

	// Insert visible message with 2-char Chinese + mixed-case ASCII.
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{{
		ServerID:     "m1",
		ConvID:       "0:1:1001:2002",
		SenderUID:    "2002",
		SenderSecUID: "sec_2002",
		TimestampMS:  1000,
		VersionMS:    1000,
		MsgType:      "text",
		Visible:      true,
		Content:      "火锅 Ab 晚餐",
		RawJSON:      `{"text":"火锅 Ab 晚餐"}`,
	}}, CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	if p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "Ab", Limit: 10}); err != nil || len(p.Items) != 1 {
		t.Fatalf("expected exact 2-char 'Ab' match, got len=%d err=%v", len(p.Items), err)
	}
	if p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "ab", Limit: 10}); err != nil || len(p.Items) != 0 {
		t.Fatalf("expected literal case mismatch 'ab' -> 0 hits, got len=%d err=%v", len(p.Items), err)
	}
	if p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "火锅", Limit: 10}); err != nil || len(p.Items) != 1 {
		t.Fatalf("expected 2-char '火锅' hit, got len=%d err=%v", len(p.Items), err)
	}

	// Content-changed update removes old bigrams & FTS terms and indexes new ones.
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{{
		ServerID:     "m1",
		ConvID:       "0:1:1001:2002",
		SenderUID:    "2002",
		SenderSecUID: "sec_2002",
		TimestampMS:  1000,
		VersionMS:    2000,
		MsgType:      "text",
		Visible:      true,
		Content:      "烧烤 Cd 宵夜",
		RawJSON:      `{"text":"烧烤 Cd 宵夜"}`,
	}}, CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}
	if p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "火锅", Limit: 10}); err != nil || len(p.Items) != 0 {
		t.Fatalf("expected old bigram '火锅' removed, got len=%d err=%v", len(p.Items), err)
	}
	if p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "烧烤", Limit: 10}); err != nil || len(p.Items) != 1 {
		t.Fatalf("expected new bigram '烧烤' indexed, got len=%d err=%v", len(p.Items), err)
	}

	// Visibility toggle true -> false -> true updates store_stats & search indexes accurately.
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{{
		ServerID:    "m1",
		ConvID:      "0:1:1001:2002",
		SenderUID:   "2002",
		TimestampMS: 1000,
		VersionMS:   3000,
		MsgType:     "text",
		Visible:     false,
		Content:     "烧烤 Cd 宵夜",
	}}, CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}
	if stats, err := st.Stats(ctx); err != nil || stats.Messages != 0 {
		t.Fatalf("expected visible messages=0 after hiding, got %+v err=%v", stats, err)
	}
	if p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "烧烤", Limit: 10}); err != nil || len(p.Items) != 0 {
		t.Fatalf("expected hidden message excluded from search, got len=%d err=%v", len(p.Items), err)
	}
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{{
		ServerID:     "m1",
		ConvID:       "0:1:1001:2002",
		SenderUID:    "2002",
		SenderSecUID: "sec_2002",
		TimestampMS:  1000,
		VersionMS:    4000,
		MsgType:      "text",
		Visible:      true,
		Content:      "烧烤 Cd 宵夜",
		RawJSON:      `{"text":"restored"}`,
	}}, CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	// Media asset lifecycle updates store_stats triggers accurately.
	asset, err := st.EnsureMediaAsset(ctx, MediaAsset{SourceKey: "src:m1", Kind: "image", MsgServerID: "m1", ConvID: "0:1:1001:2002"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateMediaAssetStatus(ctx, asset.FileID, MediaAssetUpdate{Status: "cached", SizeBytes: 2048, LocalPath: "/tmp/m1.jpg"}); err != nil {
		t.Fatal(err)
	}
	if stats, err := st.Stats(ctx); err != nil || stats.MediaAssets != 1 || stats.MediaCacheBytes != 2048 {
		t.Fatalf("expected MediaAssets=1 MediaCacheBytes=2048, got %+v err=%v", stats, err)
	}
	if err := st.ClearMediaAssetCache(ctx, asset.FileID); err != nil {
		t.Fatal(err)
	}
	if stats, err := st.Stats(ctx); err != nil || stats.MediaAssets != 1 || stats.MediaCacheBytes != 0 {
		t.Fatalf("expected MediaAssets=1 MediaCacheBytes=0 after cache clear, got %+v err=%v", stats, err)
	}

	// Verify OpenReadOnly prepares and serves all hot read statements cleanly.
	ro, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if _, err := ro.GetConversation(ctx, "0:1:1001:2002"); err != nil {
		t.Fatalf("ro.GetConversation: %v", err)
	}
	if _, err := ro.GetUser(ctx, "2002"); err != nil {
		t.Fatalf("ro.GetUser: %v", err)
	}
	if m, err := ro.GetMessage(ctx, "0:1:1001:2002", "m1"); err != nil || m.RawJSON != "" {
		t.Fatalf("ro.GetMessage: %+v err=%v", m, err)
	}
	if m, err := ro.GetMessageAny(ctx, "m1"); err != nil || m.RawJSON != `{"text":"restored"}` {
		t.Fatalf("ro.GetMessageAny: %+v err=%v", m, err)
	}
	if raw, err := ro.GetMessageRaw(ctx, "m1"); err != nil || raw != `{"text":"restored"}` {
		t.Fatalf("ro.GetMessageRaw: %q err=%v", raw, err)
	}
	if _, err := ro.GetMediaAsset(ctx, asset.FileID); err != nil {
		t.Fatalf("ro.GetMediaAsset: %v", err)
	}
	if sec, err := ro.FindSecUIDByUID(ctx, "2002"); err != nil || sec != "sec_2002" {
		t.Fatalf("ro.FindSecUIDByUID: %q err=%v", sec, err)
	}
	if seq, err := ro.GetDirectorySeq(ctx); err != nil || seq < 1 {
		t.Fatalf("ro.GetDirectorySeq: %d err=%v", seq, err)
	}
	if stats, err := ro.Stats(ctx); err != nil || stats.Messages != 1 || stats.Conversations != 1 || stats.Users != 1 {
		t.Fatalf("ro.Stats: %+v err=%v", stats, err)
	}
	_ = ro.Close()

	// Insert a 1-char visible message (no bigram row) to ensure AFTER DELETE trigger + integrity-check stays clean.
	if _, err := st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{{
		ServerID:    "m_short",
		ConvID:      "0:1:1001:2002",
		SenderUID:   "2002",
		TimestampMS: 1001,
		VersionMS:   1001,
		MsgType:     "text",
		Visible:     true,
		Content:     "啊",
	}}, CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	// DELETE FROM messages cascades to message_raw, updates store_stats, and cleans both FTS tables.
	if _, err := st.DB().ExecContext(ctx, `DELETE FROM messages WHERE server_id IN ('m1', 'm_short')`); err != nil {
		t.Fatal(err)
	}
	var rawCnt, bigramCnt, ftsCnt int
	if err := st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM message_raw`).Scan(&rawCnt); err != nil || rawCnt != 0 {
		t.Fatalf("expected ON DELETE CASCADE to clear message_raw, got count=%d err=%v", rawCnt, err)
	}
	if err := st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM messages_bigrams_fts WHERE messages_bigrams_fts MATCH ?`, keywordBigramHex("烧烤")).Scan(&bigramCnt); err != nil || bigramCnt != 0 {
		t.Fatalf("expected AFTER DELETE trigger to clear messages_bigrams_fts, got count=%d err=%v", bigramCnt, err)
	}
	if err := st.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM messages_fts WHERE content MATCH '"烧烤 "'`).Scan(&ftsCnt); err != nil || ftsCnt != 0 {
		t.Fatalf("expected AFTER DELETE trigger to clear messages_fts, got count=%d err=%v", ftsCnt, err)
	}
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO messages_bigrams_fts(messages_bigrams_fts) VALUES('integrity-check')`); err != nil {
		t.Fatalf("messages_bigrams_fts integrity-check failed: %v", err)
	}
	if _, err := st.DB().ExecContext(ctx, `INSERT INTO messages_fts(messages_fts) VALUES('integrity-check')`); err != nil {
		t.Fatalf("messages_fts integrity-check failed: %v", err)
	}
	if stats, err := st.Stats(ctx); err != nil || stats.Messages != 0 {
		t.Fatalf("expected visible messages=0 after DELETE, got %+v err=%v", stats, err)
	}
}

func TestSchema_OpenReadOnly0500DirZeroSidecarsAndIncompatibleSchema(t *testing.T) {
	ctx := context.Background()

	t.Run("0500_dir_zero_sidecars_and_prepared_reads", func(t *testing.T) {
		roDir := filepath.Join(t.TempDir(), "ro")
		if err := os.MkdirAll(roDir, 0o700); err != nil {
			t.Fatal(err)
		}
		dbPath := filepath.Join(roDir, "douyin.db")
		st, err := Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, _, _ = st.UpsertUsers(ctx, []User{{UID: "2002", Nickname: "Alice"}})
		_, _, _ = st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "0:1:1001:2002", ShortID: 1, ConvType: 1, PeerUID: "2002"}})
		_, _ = st.UpsertConversationMessages(ctx, "0:1:1001:2002", []Message{{
			ServerID: "m1", ConvID: "0:1:1001:2002", SenderUID: "2002", TimestampMS: 1000, VersionMS: 1000, MsgType: "text", Visible: true, Content: "火锅真香",
		}}, CoverageUpdate{})
		asset, _ := st.EnsureMediaAsset(ctx, MediaAsset{SourceKey: "img:1", Kind: "image"})
		_ = st.UpdateMediaAssetStatus(ctx, asset.FileID, MediaAssetUpdate{Status: "cached", SizeBytes: 4096, LocalPath: "/tmp/1.jpg"})
		_, _ = st.DB().Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
		_ = st.Close()
		_ = os.Remove(dbPath + "-wal")
		_ = os.Remove(dbPath + "-shm")

		if err := os.Chmod(roDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o700) })

		ro, err := OpenReadOnly(dbPath)
		if err != nil {
			t.Fatalf("OpenReadOnly on 0500 dir failed: %v", err)
		}
		defer ro.Close()

		if ro.SchemaVersion() != CurrentSchemaVersion {
			t.Fatalf("SchemaVersion=%d want %d", ro.SchemaVersion(), CurrentSchemaVersion)
		}
		stats, err := ro.Stats(ctx)
		if err != nil {
			t.Fatalf("ro.Stats: %v", err)
		}
		if stats.Messages != 1 || stats.Conversations != 1 || stats.Users != 1 || stats.MediaAssets != 1 || stats.MediaCacheBytes != 4096 {
			t.Fatalf("unexpected Stats on 0500 dir: %+v", stats)
		}
		if p, err := ro.SearchMessages(ctx, MessageSearchQuery{Keyword: "火锅", Limit: 10}); err != nil || len(p.Items) != 1 {
			t.Fatalf("ro.SearchMessages failed: len=%d err=%v", len(p.Items), err)
		}
		for _, sidecar := range []string{dbPath + "-wal", dbPath + "-shm"} {
			if _, err := os.Stat(sidecar); !os.IsNotExist(err) {
				t.Fatalf("OpenReadOnly created sidecar %s", filepath.Base(sidecar))
			}
		}
	})

	t.Run("unversioned_prerelease_db_fails_closed", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "unversioned.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rawDB.Exec(`CREATE TABLE messages (server_id TEXT PRIMARY KEY);`); err != nil {
			_ = rawDB.Close()
			t.Fatal(err)
		}
		_ = rawDB.Close()

		if st, err := Open(dbPath); err == nil {
			_ = st.Close()
			t.Fatalf("expected Open to reject user_version=0 DB with existing messages table")
		}
		if ro, err := OpenReadOnly(dbPath); err == nil {
			_ = ro.Close()
			t.Fatalf("expected OpenReadOnly to reject user_version=0 DB")
		}
	})
}

func TestSchema_FutureVersionFailClosed(t *testing.T) {
	t.Run("checkpointed_main_db_user_version_99", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "future.db")

		st, err := Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.DB().Exec(`PRAGMA user_version = 99; PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
			_ = st.Close()
			t.Fatal(err)
		}
		_ = st.Close()
		_ = os.Remove(dbPath + "-wal")
		_ = os.Remove(dbPath + "-shm")

		origBytes, err := os.ReadFile(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		origHash := sha256.Sum256(origBytes)

		if opened, err := Open(dbPath); err == nil {
			_ = opened.Close()
			t.Fatalf("expected Open to reject user_version=99")
		} else if !errors.Is(err, ErrSchemaTooNew) || !strings.Contains(err.Error(), "upgrade") {
			t.Fatalf("expected ErrSchemaTooNew with upgrade hint, got: %v", err)
		}

		if openedRO, err := OpenReadOnly(dbPath); err == nil {
			_ = openedRO.Close()
			t.Fatalf("expected OpenReadOnly to reject user_version=99")
		} else if !errors.Is(err, ErrSchemaTooNew) {
			t.Fatalf("expected OpenReadOnly ErrSchemaTooNew, got: %v", err)
		}

		afterBytes, err := os.ReadFile(dbPath)
		if err != nil || sha256.Sum256(afterBytes) != origHash {
			t.Fatalf("future-version database bytes were modified on rejected Open!")
		}
		for _, sidecar := range []string{dbPath + "-wal", dbPath + "-shm"} {
			if _, err := os.Stat(sidecar); !os.IsNotExist(err) {
				t.Fatalf("rejected Open must not create sidecar %s", filepath.Base(sidecar))
			}
		}
	})

	t.Run("uncheckpointed_wal_user_version_99_zero_write_zero_chmod_zero_shm", func(t *testing.T) {
		srcDB := filepath.Join(t.TempDir(), "src.db")
		st, err := Open(srcDB)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.DB().Exec(`PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint = 0; PRAGMA user_version = 99;`); err != nil {
			_ = st.Close()
			t.Fatal(err)
		}
		mainBytes, err := os.ReadFile(srcDB)
		if err != nil {
			_ = st.Close()
			t.Fatal(err)
		}
		walBytes, err := os.ReadFile(srcDB + "-wal")
		if err != nil || len(walBytes) == 0 {
			_ = st.Close()
			t.Fatalf("expected non-empty uncheckpointed -wal file, len=%d err=%v", len(walBytes), err)
		}
		_ = st.Close()

		if len(mainBytes) < sqliteHeaderMinBytes || binary.BigEndian.Uint32(mainBytes[60:64]) != CurrentSchemaVersion {
			t.Fatalf("expected main DB header user_version=%d before WAL replay, got %d",
				CurrentSchemaVersion, binary.BigEndian.Uint32(mainBytes[60:64]))
		}

		crashDir := filepath.Join(t.TempDir(), "future_crash")
		if err := os.MkdirAll(crashDir, 0o750); err != nil {
			t.Fatal(err)
		}
		crashDB := filepath.Join(crashDir, "douyin.db")
		crashWAL := crashDB + "-wal"
		_ = os.WriteFile(crashDB, mainBytes, 0o640)
		_ = os.WriteFile(crashWAL, walBytes, 0o640)
		_ = os.Chmod(crashDB, 0o640)
		_ = os.Chmod(crashWAL, 0o640)
		_ = os.Chmod(crashDir, 0o750)

		mainHashBefore := sha256.Sum256(mainBytes)
		walHashBefore := sha256.Sum256(walBytes)

		assertUnchanged := func(label string) {
			t.Helper()
			entries, err := os.ReadDir(crashDir)
			if err != nil {
				t.Fatalf("%s: ReadDir: %v", label, err)
			}
			var names []string
			for _, e := range entries {
				names = append(names, e.Name())
			}
			if !reflect.DeepEqual(names, []string{"douyin.db", "douyin.db-wal"}) {
				t.Fatalf("%s: directory file set changed! got %v", label, names)
			}
			if runtime.GOOS != "windows" {
				if fi, err := os.Stat(crashDir); err != nil || fi.Mode().Perm() != 0o750 {
					t.Fatalf("%s: dir perm changed! got %04o err=%v", label, fi.Mode().Perm(), err)
				}
				if fi, err := os.Stat(crashDB); err != nil || fi.Mode().Perm() != 0o640 {
					t.Fatalf("%s: db perm changed! got %04o err=%v", label, fi.Mode().Perm(), err)
				}
				if fi, err := os.Stat(crashWAL); err != nil || fi.Mode().Perm() != 0o640 {
					t.Fatalf("%s: wal perm changed! got %04o err=%v", label, fi.Mode().Perm(), err)
				}
			}
			if afterMain, err := os.ReadFile(crashDB); err != nil || sha256.Sum256(afterMain) != mainHashBefore {
				t.Fatalf("%s: main DB bytes modified!", label)
			}
			if afterWAL, err := os.ReadFile(crashWAL); err != nil || sha256.Sum256(afterWAL) != walHashBefore {
				t.Fatalf("%s: -wal bytes modified!", label)
			}
		}

		if openedRO, err := OpenReadOnly(crashDB); err == nil {
			_ = openedRO.Close()
			t.Fatalf("OpenReadOnly must reject uncheckpointed WAL user_version=99")
		} else if !errors.Is(err, ErrSchemaTooNew) {
			t.Fatalf("OpenReadOnly expected ErrSchemaTooNew, got: %v", err)
		}
		assertUnchanged("after OpenReadOnly")

		if openedRW, err := Open(crashDB); err == nil {
			_ = openedRW.Close()
			t.Fatalf("Open must reject uncheckpointed WAL user_version=99")
		} else if !errors.Is(err, ErrSchemaTooNew) {
			t.Fatalf("Open expected ErrSchemaTooNew, got: %v", err)
		}
		assertUnchanged("after Open")
	})
}

func TestSchema_StoreCloseConcurrentReadsNoRace(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "close_race.db")

	for iter := 0; iter < 15; iter++ {
		st, err := Open(dbPath)
		if err != nil {
			t.Fatalf("iter %d Open: %v", iter, err)
		}
		if iter == 0 {
			if _, _, err := st.UpsertUsers(ctx, []User{{UID: "2002", Nickname: "Alice"}}); err != nil {
				_ = st.Close()
				t.Fatal(err)
			}
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				for i := 0; i < 20; i++ {
					if id%2 == 0 {
						_, _ = st.Stats(ctx)
					} else {
						_, _ = st.GetUser(ctx, "2002")
					}
				}
			}(g)
		}
		close(start)
		_ = st.Close()
		wg.Wait()
	}
}

func TestSchema_SearchMessagesSingleSnapshotUnderConcurrentVisibilitySwap(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "search_snapshot.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	convID := "0:1:1001:2002"
	if _, _, err := st.UpsertConversationMeta(ctx, []Conversation{{ConvID: convID, ShortID: 1, ConvType: 1, PeerUID: "2002"}}); err != nil {
		t.Fatal(err)
	}

	makePair := func(ver int64, aVis bool) []Message {
		return []Message{
			{ServerID: "mA", ConvID: convID, SenderUID: "2002", TimestampMS: 1000, VersionMS: ver, MsgType: "text", Visible: aVis, Content: "🍲锅xyz row A"},
			{ServerID: "mB", ConvID: convID, SenderUID: "2002", TimestampMS: 2000, VersionMS: ver, MsgType: "text", Visible: !aVis, Content: "🍲锅xyz row B"},
		}
	}
	if _, err := st.UpsertConversationMessages(ctx, convID, makePair(1, true), CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	writerErr := make(chan error, 1)
	go func() {
		defer close(stop)
		for i := int64(2); i <= 101; i++ {
			if _, err := st.UpsertConversationMessages(ctx, convID, makePair(i, i%2 == 0), CoverageUpdate{}); err != nil {
				writerErr <- err
				return
			}
		}
		writerErr <- nil
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for _, kw := range []string{"🍲锅", "xyz", "🍲锅", "xyz"} {
		wg.Add(1)
		go func(keyword string) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				page, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: keyword, Limit: 10})
				if err != nil {
					errCh <- fmt.Errorf("SearchMessages(%q): %w", keyword, err)
					return
				}
				if len(page.Items) != 1 {
					errCh <- fmt.Errorf("SearchMessages(%q) saw inconsistent snapshot: got %d items (%v), want 1",
						keyword, len(page.Items), msgIDs(page.Items))
					return
				}
			}
		}(kw)
	}

	if err := <-writerErr; err != nil {
		t.Fatalf("writer failed: %v", err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestSchema_AdaptiveSearch400_401PaginationAndLeftJoinParity(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, _, _ = st.UpsertUsers(ctx, []User{{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}})
	_, _, _ = st.UpsertConversationMeta(ctx, []Conversation{
		{ConvID: "0:1:1001:2002", ShortID: 1, ConvType: 1, PeerUID: "2002", LastMessageTime: 2000, HistoryExhausted: true},
		{ConvID: "grp_900", ShortID: 2, ConvType: 2, Name: "TeamChat", LastMessageTime: 3000, HistoryExhausted: true},
	})

	// Seed 400 messages matching "边界词" (exercises PK IN <=400 path) and 401 matching "常见词" (exercises >400 index scan).
	// Rows 398 & 399 are sent by "3003" to exercise exact session+sender filtering on both adaptive branches.
	baseTS := int64(1700000000000)
	batch := make([]Message, 0, 402)
	for i := 0; i < 401; i++ {
		content := fmt.Sprintf("常见词消息 #%03d", i)
		if i < 400 {
			content += " 边界词"
		}
		sender := "2002"
		if i == 398 || i == 399 {
			sender = "3003"
		}
		batch = append(batch, Message{
			ServerID:    fmt.Sprintf("m_%03d", i),
			ConvID:      "grp_900",
			SenderUID:   sender,
			TimestampMS: baseTS + int64(i*10),
			VersionMS:   baseTS + int64(i*10),
			MsgType:     model.MessageTypeText,
			Visible:     true,
			Content:     content,
			RawJSON:     fmt.Sprintf(`{"idx":%d}`, i),
		})
	}
	batch = append(batch, Message{
		ServerID: "m_hidden", ConvID: "grp_900", SenderUID: "2002",
		TimestampMS: baseTS + 99999, VersionMS: baseTS + 99999,
		MsgType: model.MessageTypeSystem, Visible: false, Content: "常见词 边界词 隐藏",
	})
	if _, err := st.UpsertConversationMessages(ctx, "grp_900", batch, CoverageUpdate{}); err != nil {
		t.Fatal(err)
	}

	// Verify ListSessions LEFT JOIN users peer hydration + O(1) Total.
	sp, err := st.ListSessions(ctx, SessionListQuery{Limit: 10})
	if err != nil || sp.Total != 2 || len(sp.Items) != 2 {
		t.Fatalf("ListSessions unexpected: total=%d len=%d err=%v", sp.Total, len(sp.Items), err)
	}
	if !sp.Items[0].PeerUserLoaded || sp.Items[0].PeerUser != nil {
		t.Fatalf("expected group PeerUser=nil, got loaded=%v user=%+v", sp.Items[0].PeerUserLoaded, sp.Items[0].PeerUser)
	}
	if !sp.Items[1].PeerUserLoaded || sp.Items[1].PeerUser == nil || sp.Items[1].PeerUser.Nickname != "Alice" {
		t.Fatalf("expected DM PeerUser Alice via LEFT JOIN, got loaded=%v user=%+v", sp.Items[1].PeerUserLoaded, sp.Items[1].PeerUser)
	}

	// Verify ListMessages never reads message_raw while GetMessageAny/GetMessageRaw do.
	mp, err := st.ListMessages(ctx, MessageListQuery{SessionID: "grp_900", Before: "END", Limit: 5})
	if err != nil || len(mp.Items) != 5 {
		t.Fatalf("ListMessages unexpected: len=%d err=%v", len(mp.Items), err)
	}
	for _, m := range mp.Items {
		if m.RawJSON != "" {
			t.Fatalf("ListMessages must not populate RawJSON, got %q on %s", m.RawJSON, m.ServerID)
		}
	}
	if raw, err := st.GetMessageRaw(ctx, "m_400"); err != nil || raw != `{"idx":400}` {
		t.Fatalf("GetMessageRaw mismatch: %q err=%v", raw, err)
	}

	// Verify exact pagination parity at the 400 (<=400 candidate set) vs 401 (>400 time-ordered scan) boundary
	// for both 2-rune bigram and 3-rune trigram queries.
	verifyPagination := func(kw string, wantLast5, wantPrev5 []string) {
		t.Helper()
		p1, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: kw, Before: "END", Limit: 5})
		if err != nil || !reflect.DeepEqual(msgIDs(p1.Items), wantLast5) || !p1.Pagination.HasMoreBefore || p1.Pagination.HasMoreAfter {
			t.Fatalf("kw=%q END page mismatch: got=%v want=%v pag=%+v err=%v", kw, msgIDs(p1.Items), wantLast5, p1.Pagination, err)
		}
		p2, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: kw, Before: p1.Pagination.BeforeCursor, Limit: 5})
		if err != nil || !reflect.DeepEqual(msgIDs(p2.Items), wantPrev5) || !p2.Pagination.HasMoreBefore || !p2.Pagination.HasMoreAfter {
			t.Fatalf("kw=%q prev page mismatch: got=%v want=%v pag=%+v err=%v", kw, msgIDs(p2.Items), wantPrev5, p2.Pagination, err)
		}
		pBack, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: kw, After: p2.Pagination.AfterCursor, Limit: 5})
		if err != nil || !reflect.DeepEqual(msgIDs(pBack.Items), wantLast5) || !pBack.Pagination.HasMoreBefore || pBack.Pagination.HasMoreAfter {
			t.Fatalf("kw=%q forward back-step mismatch: got=%v want=%v pag=%+v err=%v", kw, msgIDs(pBack.Items), wantLast5, pBack.Pagination, err)
		}
	}

	for _, kw400 := range []string{"边界", "边界词"} {
		verifyPagination(kw400,
			[]string{"m_395", "m_396", "m_397", "m_398", "m_399"},
			[]string{"m_390", "m_391", "m_392", "m_393", "m_394"},
		)
	}
	for _, kw401 := range []string{"常见", "常见词"} {
		verifyPagination(kw401,
			[]string{"m_396", "m_397", "m_398", "m_399", "m_400"},
			[]string{"m_391", "m_392", "m_393", "m_394", "m_395"},
		)
	}

	// Verify exact session+sender filtered IDs on both <=400 and >400 adaptive branches.
	for _, kw := range []string{"边界", "边界词", "常见", "常见词"} {
		filtered, err := st.SearchMessages(ctx, MessageSearchQuery{
			Keyword:   kw,
			SessionID: "grp_900",
			SenderID:  "3003",
			Limit:     10,
		})
		want := []string{"m_398", "m_399"}
		if err != nil || !reflect.DeepEqual(msgIDs(filtered.Items), want) {
			t.Fatalf("filtered kw=%q got=%v want=%v err=%v", kw, msgIDs(filtered.Items), want, err)
		}
	}

	// Verify 2-char and 3-char misses return empty page cleanly.
	for _, miss := range []string{"彗星", "不存在词"} {
		if p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: miss, Limit: 10}); err != nil || len(p.Items) != 0 {
			t.Fatalf("miss kw=%q expected 0 items, got len=%d err=%v", miss, len(p.Items), err)
		}
	}
}
