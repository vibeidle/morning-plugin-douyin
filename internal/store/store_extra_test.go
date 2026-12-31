package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestPersistenceAcrossReopenFTSUpdateOnRecallAndConcurrency(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "douyin.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if _, err := st.BindAccount(ctx, "uid_persist", AccountProfile{Nickname: "PersistUser"}); err != nil {
		t.Fatalf("BindAccount: %v", err)
	}

	// Verify persistence across Close + Reopen after ApplyInboxBatch (cursor committed, head_dirty=1, 0 messages).
	if err := st.ApplyInboxBatch(
		ctx,
		2,
		777,
		[]DiscoveredConversation{{ConvID: "grp_crash", ShortID: 55, ConvType: 2}},
		[]string{"grp_crash"},
		[]InboxSignal{{ServerID: "sig_c1", Inbox: 2, ConvID: "grp_crash", TypeCode: 50002, TargetServerID: "m_old"}},
		nil,
	); err != nil {
		t.Fatalf("ApplyInboxBatch: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and confirm account_meta, sync_cursor, head_dirty, and pending recall survived.
	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()

	acc, err := st2.GetAccountMeta(ctx)
	if err != nil || acc.BoundUID != "uid_persist" || acc.Nickname != "PersistUser" {
		t.Fatalf("expected account_meta persisted after reopen, got (%+v, %v)", acc, err)
	}
	cur, err := st2.GetSyncCursor(ctx, 2)
	if err != nil || cur.Cursor != 777 {
		t.Fatalf("expected sync_cursor=777 after reopen, got (%+v, %v)", cur, err)
	}
	dirty, err := st2.ListDirtyConversations(ctx)
	if err != nil || len(dirty) != 1 || dirty[0].ConvID != "grp_crash" {
		t.Fatalf("expected grp_crash dirty after reopen, got %+v err=%v", dirty, err)
	}
	pending, err := st2.PendingRecallTargets(ctx, "grp_crash")
	if err != nil || len(pending) != 1 || pending[0].TargetServerID != "m_old" {
		t.Fatalf("expected pending recall m_old after reopen, got %+v err=%v", pending, err)
	}

	// Insert visible message with "吃火锅", verify search finds it; then recall it and verify FTS no longer matches old text.
	if _, err := st2.UpsertConversationMessages(ctx, "grp_crash", []Message{
		{
			ServerID:    "m_old",
			ConvID:      "grp_crash",
			SenderUID:   "u1",
			TimestampMS: 1700000100000,
			VersionMS:   1700000100000,
			MsgType:     "text",
			Visible:     true,
			Content:     "晚上吃火锅",
		},
	}, CoverageUpdate{
		HeadCoveredServerID: "m_old",
		HeadCoveredTimeMS:   1700000100000,
		UpdateHead:          true,
		OldestCoveredCursor: 1700000100000000,
		OldestCoveredTimeMS: 1700000100000,
		UpdateOldest:        true,
		ClearHeadDirty:      true,
	}); err != nil {
		t.Fatalf("UpsertConversationMessages initial: %v", err)
	}

	hit1, err := st2.SearchMessages(ctx, MessageSearchQuery{Keyword: "吃火锅"})
	if err != nil || len(hit1.Items) != 1 {
		t.Fatalf("expected 1 search hit before recall, got %d err=%v", len(hit1.Items), err)
	}

	// Recall m_old -> FTS index must be updated cleanly.
	if _, err := st2.UpsertConversationMessages(ctx, "grp_crash", []Message{
		{
			ServerID:    "m_old",
			ConvID:      "grp_crash",
			SenderUID:   "u1",
			TimestampMS: 1700000100000,
			VersionMS:   1700000200000,
			MsgType:     "recall",
			Visible:     true,
			Content:     "撤回了一条消息",
			IsRecalled:  true,
		},
	}, CoverageUpdate{}); err != nil {
		t.Fatalf("UpsertConversationMessages recall: %v", err)
	}
	hitAfterRecall, err := st2.SearchMessages(ctx, MessageSearchQuery{Keyword: "吃火锅"})
	if err != nil || len(hitAfterRecall.Items) != 0 {
		t.Fatalf("expected 0 search hits for recalled old text, got %d err=%v", len(hitAfterRecall.Items), err)
	}
	hitNewText, err := st2.SearchMessages(ctx, MessageSearchQuery{Keyword: "撤回了一条"})
	if err != nil || len(hitNewText.Items) != 1 {
		t.Fatalf("expected 1 search hit for recalled notice text, got %d err=%v", len(hitNewText.Items), err)
	}

	// Mark recall processed by target_server_id as well (supported alongside signal server_id).
	if err := st2.MarkRecallProcessed(ctx, "m_old"); err != nil {
		t.Fatalf("MarkRecallProcessed(target): %v", err)
	}
	pending2, err := st2.PendingRecallTargets(ctx, "grp_crash")
	if err != nil || len(pending2) != 0 {
		t.Fatalf("expected 0 pending recalls after mark by target_server_id, got %+v err=%v", pending2, err)
	}

	// Concurrent read/write stress under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if _, _, err := st2.UpsertUsers(ctx, []User{{UID: fmt.Sprintf("cu_%d", idx), Nickname: fmt.Sprintf("User %d", idx)}}); err != nil {
				errCh <- err
				return
			}
			if _, err := st2.ReadDirectorySnapshot(ctx); err != nil {
				errCh <- err
				return
			}
			if _, err := st2.EnsureMediaAsset(ctx, MediaAsset{SourceKey: fmt.Sprintf("concurrent:k:%d", idx), Kind: "image"}); err != nil {
				errCh <- err
				return
			}
			if _, err := st2.ListSessions(ctx, SessionListQuery{Limit: 10}); err != nil {
				errCh <- err
				return
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent operation failed: %v", e)
	}
}

func TestOpenReadOnly_ZeroSidecarsReadOnlyDirAndWALVisibility(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "db")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(dir, "douyin.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, _, err := st.UpsertConversationMeta(ctx, []Conversation{{
		ConvID:   "0:1:100:200",
		ShortID:  42,
		ConvType: 1,
		Name:     "Peer",
	}}); err != nil {
		t.Fatalf("UpsertConversationMeta: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fiBefore, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	// 1. 0700 dir: OpenReadOnly must NOT create -wal/-shm sidecars and must read exact conversation count & size.
	ro1, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenReadOnly (0700): %v", err)
	}
	stats1, err := ro1.Stats(ctx)
	_ = ro1.Close()
	if err != nil {
		t.Fatalf("Stats (0700): %v", err)
	}
	if stats1.Conversations != 1 || stats1.SizeBytes != fiBefore.Size() {
		t.Fatalf("unexpected 0700 stats: %+v (want convs=1 size=%d)", stats1, fiBefore.Size())
	}
	if _, err := os.Stat(dbPath + "-wal"); !os.IsNotExist(err) {
		t.Fatalf("OpenReadOnly created -wal sidecar")
	}
	if _, err := os.Stat(dbPath + "-shm"); !os.IsNotExist(err) {
		t.Fatalf("OpenReadOnly created -shm sidecar")
	}

	// 2. 0500 read-only dir: OpenReadOnly must STILL read the conversation cleanly.
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o700)

	ro2, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenReadOnly (0500): %v", err)
	}
	stats2, err := ro2.Stats(ctx)
	_ = ro2.Close()
	if err != nil {
		t.Fatalf("Stats (0500): %v", err)
	}
	if stats2.Conversations != 1 || stats2.SizeBytes != fiBefore.Size() {
		t.Fatalf("unexpected 0500 stats: %+v (want convs=1 size=%d)", stats2, fiBefore.Size())
	}

	// 3. Active uncheckpointed WAL commit remains visible via OpenReadOnly.
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	rw, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen rw: %v", err)
	}
	defer rw.Close()
	if _, _, err := rw.UpsertConversationMeta(ctx, []Conversation{{
		ConvID:   "0:1:100:300",
		ShortID:  43,
		ConvType: 1,
		Name:     "Peer2",
	}}); err != nil {
		t.Fatalf("UpsertConversationMeta 2: %v", err)
	}
	ro3, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenReadOnly (live WAL): %v", err)
	}
	stats3, err := ro3.Stats(ctx)
	_ = ro3.Close()
	if err != nil {
		t.Fatalf("Stats (live WAL): %v", err)
	}
	if stats3.Conversations != 2 {
		t.Fatalf("expected OpenReadOnly to observe uncheckpointed WAL row (2 convs), got %+v", stats3)
	}
}
