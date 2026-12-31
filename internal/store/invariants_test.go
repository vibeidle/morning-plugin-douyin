package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func openMemStore(t *testing.T) *Store {
	t.Helper()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestDirectorySeq_GroupEnterExitAndShortIDChange(t *testing.T) {
	ctx := context.Background()
	st := openMemStore(t)

	snap0, err := st.ReadDirectorySnapshot(ctx)
	if err != nil || snap0.Seq != 1 || len(snap0.Groups) != 0 {
		t.Fatalf("initial snapshot = (%+v, %v), want seq=1 groups=0", snap0, err)
	}

	// Discover new group -> bumps directory_seq in same tx.
	if err := st.ApplyInboxBatch(ctx, 2, 10, []DiscoveredConversation{
		{ConvID: "g_enter", ShortID: 501, ConvType: 2},
	}, []string{"g_enter"}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if snap1, err := st.ReadDirectorySnapshot(ctx); err != nil || snap1.Seq != 2 || len(snap1.Groups) != 1 {
		t.Fatalf("expected (seq=2, groups=1), got (seq=%d, groups=%d, err=%v)", snap1.Seq, len(snap1.Groups), err)
	}

	// Duplicate discovery with identical short_id is idempotent.
	if err := st.ApplyInboxBatch(ctx, 2, 11, []DiscoveredConversation{
		{ConvID: "g_enter", ShortID: 501, ConvType: 2},
	}, []string{"g_enter"}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if seq, _ := st.GetDirectorySeq(ctx); seq != 2 {
		t.Fatalf("duplicate discovery must keep seq=2, got %d", seq)
	}

	// Non-zero short_id change via ApplyInboxBatch bumps directory_seq.
	if err := st.ApplyInboxBatch(ctx, 2, 12, []DiscoveredConversation{
		{ConvID: "g_enter", ShortID: 555, ConvType: 2},
	}, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if seq, _ := st.GetDirectorySeq(ctx); seq != 3 {
		t.Fatalf("short_id 501->555 must bump seq to 3, got %d", seq)
	}

	// Group exiting directory (conv_type 2 -> 3) bumps directory_seq and leaves 0 groups.
	seq, changed, err := st.UpsertConversationMeta(ctx, []Conversation{
		{ConvID: "g_enter", ShortID: 555, ConvType: 3, Name: "Archived"},
	})
	if err != nil || !changed || seq != 4 {
		t.Fatalf("group exit = (%d, %v, %v), want (4, true, nil)", seq, changed, err)
	}
	if snap3, err := st.ReadDirectorySnapshot(ctx); err != nil || snap3.Seq != 4 || len(snap3.Groups) != 0 {
		t.Fatalf("expected (seq=4, groups=0), got (seq=%d, groups=%d, err=%v)", snap3.Seq, len(snap3.Groups), err)
	}
}

func TestMessages_LastMessageClearedOrRolledBackWhenHidden(t *testing.T) {
	ctx := context.Background()
	st := openMemStore(t)

	_, _, err := st.UpsertConversationMeta(ctx, []Conversation{
		{ConvID: "c_single", ShortID: 1, ConvType: 1},
		{ConvID: "c_two", ShortID: 2, ConvType: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Single visible message turns hidden -> last_message_* cleared everywhere.
	_, _ = st.UpsertConversationMessages(ctx, "c_single", []Message{
		{ServerID: "s_only", ConvID: "c_single", TimestampMS: 1000, VersionMS: 1000, MsgType: "text", Visible: true, Content: "吃火锅"},
	}, CoverageUpdate{})
	_, _ = st.UpsertConversationMessages(ctx, "c_single", []Message{
		{ServerID: "s_only", ConvID: "c_single", TimestampMS: 1000, VersionMS: 2000, MsgType: "text", Visible: false, Content: "吃火锅"},
	}, CoverageUpdate{})
	cSingle, _ := st.GetConversation(ctx, "c_single")
	if cSingle.LastMessageID != "" || cSingle.LastMessageTime != 0 || cSingle.LastMessagePreview != "" {
		t.Fatalf("expected cleared last_message_*, got (%q, %d, %q)", cSingle.LastMessageID, cSingle.LastMessageTime, cSingle.LastMessagePreview)
	}
	page, _ := st.ListSessions(ctx, SessionListQuery{Limit: 10})
	for _, s := range page.Items {
		if s.ConvID == "c_single" && (s.LastMessageID != "" || s.LastMessageTime != 0 || s.LastMessagePreview != "") {
			t.Fatalf("ListSessions kept stale last_message_*: (%q, %d, %q)", s.LastMessageID, s.LastMessageTime, s.LastMessagePreview)
		}
	}

	// Newer visible message turns hidden -> rolls back to earlier visible message.
	_, _ = st.UpsertConversationMessages(ctx, "c_two", []Message{
		{ServerID: "s_1", ConvID: "c_two", TimestampMS: 1000, VersionMS: 1000, MsgType: "text", Visible: true, Content: "第一条"},
		{ServerID: "s_2", ConvID: "c_two", TimestampMS: 2000, VersionMS: 2000, MsgType: "text", Visible: true, Content: "第二条"},
	}, CoverageUpdate{})
	_, _ = st.UpsertConversationMessages(ctx, "c_two", []Message{
		{ServerID: "s_2", ConvID: "c_two", TimestampMS: 2000, VersionMS: 3000, MsgType: "text", Visible: false, Content: "第二条"},
	}, CoverageUpdate{})
	cTwo, _ := st.GetConversation(ctx, "c_two")
	if cTwo.LastMessageID != "s_1" || cTwo.LastMessageTime != 1000 || cTwo.LastMessagePreview != "第一条" {
		t.Fatalf("rollback failed: got (%q, %d, %q)", cTwo.LastMessageID, cTwo.LastMessageTime, cTwo.LastMessagePreview)
	}
}

func TestRecallSignals_RawSignalUpgradedAndProcessedIdempotent(t *testing.T) {
	ctx := context.Background()
	st := openMemStore(t)

	if err := st.ApplyInboxBatch(ctx, 2, 100,
		[]DiscoveredConversation{{ConvID: "g_c1", ShortID: 1, ConvType: 2}},
		[]string{"g_c1"}, nil,
		[]InboxSignal{{ServerID: "sig_50002", Inbox: 2, ConvID: "g_c1", TypeCode: 50002, RawJSON: `{}`}},
	); err != nil {
		t.Fatal(err)
	}
	if err := st.ApplyInboxBatch(ctx, 2, 101,
		nil, []string{"g_c1"},
		[]InboxSignal{{ServerID: "sig_50002", Inbox: 2, ConvID: "g_c1", TypeCode: 50002, TargetServerID: "m00", RawJSON: `{"target":"m00"}`}},
		nil,
	); err != nil {
		t.Fatal(err)
	}
	pending, err := st.PendingRecallTargets(ctx, "g_c1")
	if err != nil || len(pending) != 1 || pending[0].ServerID != "sig_50002" || pending[0].TargetServerID != "m00" || pending[0].Processed {
		t.Fatalf("expected upgraded pending recall, got %+v err=%v", pending, err)
	}
	if err := st.MarkRecallProcessed(ctx, "sig_50002"); err != nil {
		t.Fatal(err)
	}
	if err := st.ApplyInboxBatch(ctx, 2, 102, nil, nil,
		[]InboxSignal{{ServerID: "sig_50002", Inbox: 2, ConvID: "g_c1", TypeCode: 50002, TargetServerID: "m00"}}, nil,
	); err != nil {
		t.Fatal(err)
	}
	if pending2, err := st.PendingRecallTargets(ctx, "g_c1"); err != nil || len(pending2) != 0 {
		t.Fatalf("processed recall must remain processed on duplicate signal, got %+v err=%v", pending2, err)
	}
}

func TestPagination_UnanchoredFilteredEmptyPageNeedsBackfill(t *testing.T) {
	ctx := context.Background()
	st := openMemStore(t)

	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	threeDaysAgo, yesterday := now.Add(-72*time.Hour), now.Add(-24*time.Hour)
	_, _, _ = st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "g_filt", ShortID: 7, ConvType: 2}})
	exhaustedFalse := false
	_, _ = st.UpsertConversationMessages(ctx, "g_filt", []Message{
		{ServerID: "b1", ConvID: "g_filt", SenderUID: "bob", TimestampMS: threeDaysAgo.UnixMilli(), MsgType: "text", Visible: true, Content: "hi"},
		{ServerID: "b2", ConvID: "g_filt", SenderUID: "bob", TimestampMS: threeDaysAgo.Add(time.Hour).UnixMilli(), MsgType: "text", Visible: true, Content: "there"},
	}, CoverageUpdate{
		HeadCoveredServerID: "b2", HeadCoveredTimeMS: now.UnixMilli(), UpdateHead: true,
		OldestCoveredCursor: threeDaysAgo.UnixMicro(), OldestCoveredTimeMS: threeDaysAgo.UnixMilli(), UpdateOldest: true,
		HistoryExhausted: &exhaustedFalse, ClearHeadDirty: true,
	})
	conv, _ := st.GetConversation(ctx, "g_filt")

	q := MessageListQuery{SessionID: "g_filt", Type: "text", SenderID: "alice"}
	page, err := st.ListMessages(ctx, q)
	if err != nil || len(page.Items) != 0 || !page.Pagination.HasMoreBefore || !NeedsBackfill(*conv, q, len(page.Items)) {
		t.Fatalf("unanchored filtered empty page must need backfill: page=%+v needs=%v err=%v", page, NeedsBackfill(*conv, q, len(page.Items)), err)
	}

	qCovered := MessageListQuery{SessionID: "g_filt", StartMS: yesterday.UnixMilli(), Before: "END", Limit: 20}
	pageCovered, err := st.ListMessages(ctx, qCovered)
	if err != nil || len(pageCovered.Items) != 0 || pageCovered.Pagination.HasMoreBefore || NeedsBackfill(*conv, qCovered, len(pageCovered.Items)) {
		t.Fatalf("covered-start END empty window regressed: pag=%+v needs=%v err=%v", pageCovered.Pagination, NeedsBackfill(*conv, qCovered, len(pageCovered.Items)), err)
	}
}

func TestPermissions_SidecarWALAndSHM0600(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "douyin.db")

	checkPerms := func(stage string) {
		t.Helper()
		for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
			info, err := os.Stat(p)
			if err != nil {
				t.Fatalf("%s stat %s: %v", stage, p, err)
			}
			if perm := info.Mode().Perm(); perm != 0o600 {
				t.Fatalf("%s %s perm=%04o want 0600", stage, filepath.Base(p), perm)
			}
		}
	}

	st, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "c_wal", ShortID: 1, ConvType: 1, Name: "WAL"}}); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	checkPerms("initial")
	_ = st.Close()

	st2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if _, _, err := st2.UpsertUsers(ctx, []User{{UID: "u_wal", Nickname: "WAL"}}); err != nil {
		t.Fatal(err)
	}
	checkPerms("reopen")
}

func TestEstimate_AlignedEndFutureStartAndDSTBoundaries(t *testing.T) {
	ctx := context.Background()

	t.Run("aligned_end_and_future_start", func(t *testing.T) {
		st := openMemStore(t)
		now := time.Date(2026, 6, 13, 10, 0, 0, 0, time.UTC)
		msgTime := time.Date(2026, 6, 11, 10, 30, 0, 0, time.UTC)
		_, _, _ = st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "c_m6", ShortID: 1, ConvType: 1}})
		exh := true
		_, _ = st.UpsertConversationMessages(ctx, "c_m6", []Message{
			{ServerID: "m1", ConvID: "c_m6", TimestampMS: msgTime.UnixMilli(), MsgType: "text", Visible: true, Content: "hello"},
		}, CoverageUpdate{HistoryExhausted: &exh})

		for _, q := range []EstimateQuery{
			{SessionID: "c_m6", End: "2026-06-11T10:10:00Z", G: "hour", Now: now, Location: time.UTC},
			{SessionID: "c_m6", Start: "2026-06-11T10:00:00Z", End: "2026-06-11T10:10:00Z", G: "hour", Now: now, Location: time.UTC},
			{SessionID: "c_m6", End: "2026-06-11T09:00:00Z", G: "day", Now: now, Location: time.UTC},
		} {
			est, err := st.EstimateMessages(ctx, q)
			if err != nil || est.Total.Messages != 1 {
				t.Fatalf("Estimate(%+v) = total %d err=%v, want 1", q, est.Total.Messages, err)
			}
		}
		if _, err := st.EstimateMessages(ctx, EstimateQuery{
			SessionID: "c_m6", Start: "2026-06-14", G: "hour", Now: now, Location: time.UTC,
		}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("future start expected ErrInvalidArgument, got %v", err)
		}
	})

	t.Run("dst_fallback_and_8784h_limit", func(t *testing.T) {
		la, err := time.LoadLocation("America/Los_Angeles")
		if err != nil {
			t.Fatal(err)
		}
		st := openMemStore(t)
		tPDT, _ := time.Parse(time.RFC3339, "2026-11-01T01:30:00-07:00")
		tPST, _ := time.Parse(time.RFC3339, "2026-11-01T01:30:00-08:00")
		now, _ := time.Parse(time.RFC3339, "2026-11-02T10:00:00-08:00")
		_, _, _ = st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "c_dst", ShortID: 1, ConvType: 1}})
		exh := true
		_, _ = st.UpsertConversationMessages(ctx, "c_dst", []Message{
			{ServerID: "dst1", ConvID: "c_dst", TimestampMS: tPDT.UnixMilli(), MsgType: "text", Visible: true, Content: "first"},
			{ServerID: "dst2", ConvID: "c_dst", TimestampMS: tPST.UnixMilli(), MsgType: "text", Visible: true, Content: "second"},
		}, CoverageUpdate{HistoryExhausted: &exh})

		estBoth, err := st.EstimateMessages(ctx, EstimateQuery{
			SessionID: "c_dst", Start: "2026-11-01T00:00:00-07:00", End: "2026-11-01T03:00:00-08:00", G: "hour", Now: now, Location: la,
		})
		if err != nil || len(estBoth.Items) != 2 || estBoth.Items[0].Messages != 1 || estBoth.Items[1].Messages != 1 ||
			estBoth.Items[0].Start.Format(time.RFC3339) != "2026-11-01T01:00:00-07:00" ||
			estBoth.Items[1].Start.Format(time.RFC3339) != "2026-11-01T01:00:00-08:00" {
			t.Fatalf("DST fallback split failed: %+v err=%v", estBoth, err)
		}
		estSecond, err := st.EstimateMessages(ctx, EstimateQuery{
			SessionID: "c_dst", Start: "2026-11-01T01:00:00-08:00", End: "2026-11-01T02:00:00-08:00", G: "hour", Now: now, Location: la,
		})
		if err != nil || estSecond.Total.Messages != 1 || len(estSecond.Items) != 1 {
			t.Fatalf("second DST hour failed: %+v err=%v", estSecond, err)
		}

		// 8785h rejected, exact 8784h across DST succeeds.
		t20PDT, _ := time.Parse(time.RFC3339, "2020-11-01T01:15:00-07:00")
		t20PST, _ := time.Parse(time.RFC3339, "2020-11-01T01:15:00-08:00")
		now21, _ := time.Parse(time.RFC3339, "2021-04-01T10:00:00-07:00")
		_, _, _ = st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "c_span", ShortID: 2, ConvType: 1}})
		_, _ = st.UpsertConversationMessages(ctx, "c_span", []Message{
			{ServerID: "sp1", ConvID: "c_span", TimestampMS: t20PDT.UnixMilli(), MsgType: "text", Visible: true, Content: "a"},
			{ServerID: "sp2", ConvID: "c_span", TimestampMS: t20PST.UnixMilli(), MsgType: "text", Visible: true, Content: "b"},
		}, CoverageUpdate{HistoryExhausted: &exh})
		if _, err := st.EstimateMessages(ctx, EstimateQuery{
			SessionID: "c_span", Start: "2020-03-10T00:00:00-07:00", End: "2021-03-11T00:00:00-08:00", G: "hour", Now: now21, Location: la,
		}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("8785h span must fail with ErrInvalidArgument, got %v", err)
		}
		estOK, err := st.EstimateMessages(ctx, EstimateQuery{
			SessionID: "c_span", Start: "2020-03-10T00:00:00-07:00", End: "2021-03-10T23:00:00-08:00", G: "hour", Now: now21, Location: la,
		})
		if err != nil || estOK.Total.Messages != 2 || len(estOK.Items) != 2 {
			t.Fatalf("8784h span failed: %+v err=%v", estOK, err)
		}
	})

	t.Run("lord_howe_half_hour_dst_no_overlap_or_underflow", func(t *testing.T) {
		lh, err := time.LoadLocation("Australia/Lord_Howe")
		if err != nil {
			t.Fatal(err)
		}
		st := openMemStore(t)
		t1, _ := time.Parse(time.RFC3339, "2026-04-05T01:45:00+11:00")
		t2, _ := time.Parse(time.RFC3339, "2026-04-05T01:45:00+10:30")
		now, _ := time.Parse(time.RFC3339, "2026-04-06T10:00:00+10:30")
		_, _, _ = st.UpsertConversationMeta(ctx, []Conversation{{ConvID: "c_lh", ShortID: 1, ConvType: 1}})
		exh := true
		_, _ = st.UpsertConversationMessages(ctx, "c_lh", []Message{
			{ServerID: "lh1", ConvID: "c_lh", TimestampMS: t1.UnixMilli(), MsgType: "text", Visible: true, Content: "before"},
			{ServerID: "lh2", ConvID: "c_lh", TimestampMS: t2.UnixMilli(), MsgType: "text", Visible: true, Content: "after"},
		}, CoverageUpdate{HistoryExhausted: &exh})

		for _, tc := range []struct {
			start       string
			wantMsgs    int64
			wantBuckets int
		}{
			{"2026-04-05T00:00:00+11:00", 2, 2},
			{"2026-04-05T01:45:00+10:30", 2, 1},
		} {
			est, err := st.EstimateMessages(ctx, EstimateQuery{
				SessionID: "c_lh", Start: tc.start, End: "2026-04-05T03:00:00+10:30", G: "hour", Now: now, Location: lh,
			})
			if err != nil || est.Total.Messages != tc.wantMsgs || len(est.Items) != tc.wantBuckets {
				t.Fatalf("Lord Howe(%s) = total:%d buckets:%d err=%v, want total:%d buckets:%d",
					tc.start, est.Total.Messages, len(est.Items), err, tc.wantMsgs, tc.wantBuckets)
			}
			for i, item := range est.Items {
				if item.Start.Before(est.Start) || item.End.After(est.End) || !item.Start.Before(item.End) {
					t.Fatalf("bucket[%d] outside window: %+v", i, item)
				}
				if i > 0 && est.Items[i-1].End.After(item.Start) {
					t.Fatalf("overlapping buckets: %+v vs %+v", est.Items[i-1], item)
				}
			}
		}
	})
}

func TestIndexing_ConditionalFTSStatsAndExplainPlans(t *testing.T) {
	ctx := context.Background()

	t.Run("conditional_fts_update", func(t *testing.T) {
		st := openMemStore(t)
		convID := "0:1:100:200"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []DiscoveredConversation{{ConvID: convID, ShortID: 1, ConvType: 1, PeerUID: "200"}}, nil, nil, nil)
		orig := Message{
			ServerID: "msg-1", ConvID: convID, SenderUID: "200", TimestampMS: 1000, VersionMS: 1000,
			MsgType: "image", Visible: true, Content: "唯一检索关键词alpha",
			MediaJSON: `[{"type":"image","url":"media://file_1.jpg"}]`, RawJSON: `{"url":"https://cdn.example/a.jpg?sig=v1"}`,
		}
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{orig}, CoverageUpdate{})
		totalChanges := func() int64 {
			var tc int64
			if err := st.DB().QueryRowContext(ctx, `SELECT total_changes()`).Scan(&tc); err != nil {
				t.Fatal(err)
			}
			return tc
		}

		// Raw-only update skips FTS rewrite.
		before := totalChanges()
		rotated := orig
		rotated.RawJSON = `{"url":"https://cdn.example/a.jpg?sig=v2"}`
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{rotated}, CoverageUpdate{})
		if delta := totalChanges() - before; delta != 2 {
			t.Fatalf("raw-only update delta=%d want 2", delta)
		}
		if page, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "关键词alpha", Limit: 10}); err != nil || len(page.Items) != 1 {
			t.Fatalf("expected FTS hit after raw update, got len=%d err=%v", len(page.Items), err)
		}

		// Content update rewrites FTS.
		before = totalChanges()
		edited := rotated
		edited.VersionMS, edited.Content = 2000, "替换后新关键词beta"
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{edited}, CoverageUpdate{})
		if delta := totalChanges() - before; delta <= 2 {
			t.Fatalf("content update expected delta > 2, got %d", delta)
		}
		if page, _ := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "关键词alpha", Limit: 10}); len(page.Items) != 0 {
			t.Fatalf("old keyword still matched")
		}
		if page, _ := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "关键词beta", Limit: 10}); len(page.Items) != 1 {
			t.Fatalf("new keyword did not match")
		}

		// Visibility false removes from FTS; invisible->invisible skips FTS; false->true reinserts.
		hidden := edited
		hidden.VersionMS, hidden.Visible = 3000, false
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{hidden}, CoverageUpdate{})
		if page, _ := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "关键词beta", Limit: 10}); len(page.Items) != 0 {
			t.Fatalf("hidden message matched")
		}
		before = totalChanges()
		hidden2 := hidden
		hidden2.VersionMS, hidden2.Content = 4000, "隐藏消息新内容"
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{hidden2}, CoverageUpdate{})
		if delta := totalChanges() - before; delta != 2 {
			t.Fatalf("invisible->invisible update delta=%d want 2", delta)
		}
		restored := hidden2
		restored.VersionMS, restored.Visible = 5000, true
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{restored}, CoverageUpdate{})
		if page, _ := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "隐藏消息新内容", Limit: 10}); len(page.Items) != 1 {
			t.Fatalf("restored visible message did not match")
		}
	})

	t.Run("stats_cache_external_writer_and_readonly_0500", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "stats.db")
		st, err := Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		convID := "0:1:100:200"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []DiscoveredConversation{{ConvID: convID, ShortID: 1, ConvType: 1, PeerUID: "200"}}, nil, nil, nil)
		if s, err := st.Stats(ctx); err != nil || s.Conversations != 1 || s.Messages != 0 {
			t.Fatalf("initial stats=%+v err=%v", s, err)
		}
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{{ServerID: "m1", ConvID: convID, TimestampMS: 1000, VersionMS: 1000, MsgType: "text", Visible: true, Content: "hi"}}, CoverageUpdate{})
		if s, _ := st.Stats(ctx); s.Messages != 1 {
			t.Fatalf("after insert Messages=%d want 1", s.Messages)
		}
		_, _ = st.UpsertConversationMessages(ctx, convID, []Message{{ServerID: "m1", ConvID: convID, TimestampMS: 1000, VersionMS: 2000, MsgType: "text", Visible: false, Content: "hi"}}, CoverageUpdate{})
		if s, _ := st.Stats(ctx); s.Messages != 0 {
			t.Fatalf("after hide Messages=%d want 0", s.Messages)
		}
		st.DB().SetMaxIdleConns(0)
		st.DB().SetMaxIdleConns(1)
		if s, _ := st.Stats(ctx); s.Messages != 0 {
			t.Fatalf("after conn replacement Messages=%d want 0", s.Messages)
		}

		st2, err := Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = st2.UpsertConversationMessages(ctx, convID, []Message{{ServerID: "m2", ConvID: convID, TimestampMS: 2000, VersionMS: 2000, MsgType: "text", Visible: true, Content: "ext"}}, CoverageUpdate{})
		if s, _ := st.Stats(ctx); s.Messages != 1 {
			_ = st2.Close()
			t.Fatalf("external writer Messages=%d want 1", s.Messages)
		}
		_ = st2.Close()
		_ = st.Close()
		_ = os.Remove(dbPath + "-wal")
		_ = os.Remove(dbPath + "-shm")

		if runtime.GOOS != "windows" {
			if err := os.Chmod(dir, 0o500); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = os.Chmod(dir, 0o700) }()
		}
		ro, err := OpenReadOnly(dbPath)
		if err != nil {
			t.Fatalf("OpenReadOnly 0500: %v", err)
		}
		defer ro.Close()
		if s, err := ro.Stats(ctx); err != nil || s.Conversations != 1 || s.Messages != 1 {
			t.Fatalf("RO stats=%+v err=%v", s, err)
		}
		for _, sidecar := range []string{dbPath + "-wal", dbPath + "-shm"} {
			if _, err := os.Stat(sidecar); !os.IsNotExist(err) {
				t.Fatalf("OpenReadOnly created %s", sidecar)
			}
		}
	})

	t.Run("explain_query_plans_and_cached_media_sum", func(t *testing.T) {
		st := openMemStore(t)
		explain := func(q string, args ...any) string {
			rows, err := st.DB().QueryContext(ctx, "EXPLAIN QUERY PLAN "+q, args...)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var lines []string
			for rows.Next() {
				var a, b, c int
				var d string
				_ = rows.Scan(&a, &b, &c, &d)
				lines = append(lines, d)
			}
			return strings.Join(lines, " | ")
		}

		for _, tc := range []struct {
			name, q, wantIdx string
			noTemp           bool
			args             []any
		}{
			{"visible_ts_desc", `SELECT ` + prefixedMessageColumns + ` FROM messages m WHERE m.visible = 1 AND m.content LIKE ? ESCAPE '\' AND instr(m.content, ?) > 0 ORDER BY m.timestamp_ms DESC, m.server_id DESC LIMIT 21`, "idx_messages_visible_ts", true, []any{"%测试%", "测试"}},
			{"visible_ts_asc", `SELECT ` + prefixedMessageColumns + ` FROM messages m WHERE m.visible = 1 AND m.content LIKE ? ESCAPE '\' AND instr(m.content, ?) > 0 ORDER BY m.timestamp_ms ASC, m.server_id ASC LIMIT 21`, "idx_messages_visible_ts", true, []any{"%测试%", "测试"}},
			{"sender_sec_uid", `SELECT sender_sec_uid FROM messages WHERE sender_uid = ? AND sender_sec_uid != '' ORDER BY timestamp_ms DESC LIMIT 1`, "idx_messages_sender_sec_uid", true, []any{"2001"}},
			{"media_cached_sum", `SELECT COALESCE(SUM(size_bytes), 0) FROM media_assets WHERE status = 'cached' AND kind IN (?, ?)`, "idx_media_assets_cached_kind_size", false, []any{"avatar", "cover"}},
		} {
			plan := explain(tc.q, tc.args...)
			if !strings.Contains(plan, tc.wantIdx) || (tc.noTemp && strings.Contains(plan, "TEMP B-TREE")) {
				t.Fatalf("%s plan=%q want idx %q (noTemp=%v)", tc.name, plan, tc.wantIdx, tc.noTemp)
			}
		}

		for _, tc := range []struct {
			key, kind, status string
			size              int64
		}{
			{"k1", "avatar", "cached", 100}, {"k2", "cover", "cached", 250},
			{"k3", "image", "cached", 900}, {"k4", "avatar", "pending", 5000},
		} {
			a, _ := st.EnsureMediaAsset(ctx, MediaAsset{SourceKey: tc.key, Kind: tc.kind})
			_ = st.UpdateMediaAssetStatus(ctx, a.FileID, MediaAssetUpdate{Status: tc.status, SizeBytes: tc.size})
		}
		if got, err := st.CachedMediaBytesByKinds(ctx, []string{"avatar", "cover"}); err != nil || got != 350 {
			t.Fatalf("avatar+cover sum=%d err=%v want 350", got, err)
		}
		if got, err := st.CachedMediaBytesByKinds(ctx, nil); err != nil || got != 1250 {
			t.Fatalf("all cached sum=%d err=%v want 1250", got, err)
		}
	})
}

func BenchmarkWave1_P5_EvictionPrecheck_20k(b *testing.B) {
	ctx := context.Background()
	st, err := Open(filepath.Join(b.TempDir(), "media20k.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()

	tx, _ := st.DB().BeginTx(ctx, nil)
	stmt, _ := tx.PrepareContext(ctx, `INSERT INTO media_assets (file_id, source_key, kind, origin_url, ext, size_bytes, local_path, status, last_accessed_at, created_at) VALUES (?, ?, 'avatar', 'https://p3-sign.douyinpic.com/avatar.jpg', 'jpg', 8192, '/tmp/av.jpg', 'cached', ?, ?)`)
	for i := 0; i < 20000; i++ {
		id := "av_" + strconv.Itoa(i)
		_, _ = stmt.ExecContext(ctx, id, "src:"+id, int64(1700000000000+i), int64(1700000000000+i))
	}
	_ = stmt.Close()
	_ = tx.Commit()

	kinds := []string{"avatar", "cover"}
	b.Run("ListCachedMediaByKinds_20k", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if items, err := st.ListCachedMediaByKinds(ctx, kinds); err != nil || len(items) != 20000 {
				b.Fatalf("len=%d err=%v", len(items), err)
			}
		}
	})
	b.Run("CachedMediaBytesByKinds_20k", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if total, err := st.CachedMediaBytesByKinds(ctx, kinds); err != nil || total != 20000*8192 {
				b.Fatalf("total=%d err=%v", total, err)
			}
		}
	})
}
