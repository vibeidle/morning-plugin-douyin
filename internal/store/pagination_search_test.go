package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestListSessionsOrderingFilteringAndCursorValidation(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	// Seed 4 conversations with deterministic times (including a timestamp tie to verify conv_id ASC).
	convs := []Conversation{
		{ConvID: "dm_b", ShortID: 1, ConvType: 1, PeerUID: "u_b", Name: "B", LastMessageTime: 2000},
		{ConvID: "dm_a", ShortID: 2, ConvType: 1, PeerUID: "u_a", Name: "A", LastMessageTime: 2000},
		{ConvID: "grp_1", ShortID: 3, ConvType: 2, Name: "Group 1", LastMessageTime: 3000},
		{ConvID: "dm_c", ShortID: 4, ConvType: 1, PeerUID: "u_c", Name: "C", LastMessageTime: 1000},
	}
	if _, _, err := st.UpsertConversationMeta(ctx, convs); err != nil {
		t.Fatalf("seed convs: %v", err)
	}

	// Verify stable order: grp_1(3000), dm_a(2000), dm_b(2000), dm_c(1000).
	p1, err := st.ListSessions(ctx, SessionListQuery{Limit: 2})
	if err != nil {
		t.Fatalf("ListSessions page 1: %v", err)
	}
	if p1.Total != 4 || len(p1.Items) != 2 || p1.Items[0].ConvID != "grp_1" || p1.Items[1].ConvID != "dm_a" {
		t.Fatalf("unexpected page 1: total=%d items=%v", p1.Total, convIDs(p1.Items))
	}
	if p1.Pagination.HasMoreBefore || p1.Pagination.BeforeCursor != "" {
		t.Fatalf("page 1 must not have before cursor: %+v", p1.Pagination)
	}
	if !p1.Pagination.HasMoreAfter || p1.Pagination.AfterCursor == "" {
		t.Fatalf("page 1 must have after cursor: %+v", p1.Pagination)
	}

	// Page 2 via after_cursor.
	p2, err := st.ListSessions(ctx, SessionListQuery{After: p1.Pagination.AfterCursor, Limit: 2})
	if err != nil {
		t.Fatalf("ListSessions page 2: %v", err)
	}
	if len(p2.Items) != 2 || p2.Items[0].ConvID != "dm_b" || p2.Items[1].ConvID != "dm_c" {
		t.Fatalf("unexpected page 2: %v", convIDs(p2.Items))
	}
	if !p2.Pagination.HasMoreBefore || p2.Pagination.BeforeCursor == "" {
		t.Fatalf("page 2 must have before cursor: %+v", p2.Pagination)
	}
	if p2.Pagination.HasMoreAfter || p2.Pagination.AfterCursor != "" {
		t.Fatalf("page 2 must not have after cursor: %+v", p2.Pagination)
	}

	// Walk back using before_cursor -> should return page 1 items in canonical order.
	pBack, err := st.ListSessions(ctx, SessionListQuery{Before: p2.Pagination.BeforeCursor, Limit: 2})
	if err != nil {
		t.Fatalf("ListSessions before: %v", err)
	}
	if len(pBack.Items) != 2 || pBack.Items[0].ConvID != "grp_1" || pBack.Items[1].ConvID != "dm_a" {
		t.Fatalf("unexpected before page: %v", convIDs(pBack.Items))
	}
	if pBack.Pagination.HasMoreBefore || pBack.Pagination.BeforeCursor != "" || !pBack.Pagination.HasMoreAfter || pBack.Pagination.AfterCursor == "" {
		t.Fatalf("unexpected before pagination: %+v", pBack.Pagination)
	}

	// before="END" returns last 2 items in canonical order.
	pEnd, err := st.ListSessions(ctx, SessionListQuery{Before: "END", Limit: 2})
	if err != nil {
		t.Fatalf("ListSessions before=END: %v", err)
	}
	if len(pEnd.Items) != 2 || pEnd.Items[0].ConvID != "dm_b" || pEnd.Items[1].ConvID != "dm_c" {
		t.Fatalf("unexpected before=END page: %v", convIDs(pEnd.Items))
	}
	if !pEnd.Pagination.HasMoreBefore || pEnd.Pagination.HasMoreAfter || pEnd.Pagination.AfterCursor != "" {
		t.Fatalf("unexpected before=END pagination: %+v", pEnd.Pagination)
	}

	// Filter by contactID (peer_uid) and groupID (conv_type=2).
	byContact, err := st.ListSessions(ctx, SessionListQuery{Filter: SessionFilter{ContactID: "u_a"}})
	if err != nil || len(byContact.Items) != 1 || byContact.Items[0].ConvID != "dm_a" {
		t.Fatalf("filter contactID=u_a failed: items=%v err=%v", convIDs(byContact.Items), err)
	}
	byGroup, err := st.ListSessions(ctx, SessionListQuery{Filter: SessionFilter{GroupID: "grp_1"}})
	if err != nil || len(byGroup.Items) != 1 || byGroup.Items[0].ConvID != "grp_1" {
		t.Fatalf("filter groupID=grp_1 failed: items=%v err=%v", convIDs(byGroup.Items), err)
	}
	// groupID matching a DM conv_id must return empty (must be conv_type=2).
	dmAsGroup, err := st.ListSessions(ctx, SessionListQuery{Filter: SessionFilter{GroupID: "dm_a"}})
	if err != nil || len(dmAsGroup.Items) != 0 {
		t.Fatalf("groupID filter must only match conv_type=2, got %v err=%v", convIDs(dmAsGroup.Items), err)
	}

	// Tampered / cross-filter cursor checks -> ErrInvalidArgument.
	invalidQueries := []SessionListQuery{
		{After: p1.Pagination.AfterCursor, Filter: SessionFilter{ContactID: "u_a"}, Limit: 2},
		{After: "a", Before: "b", Limit: 1},
		{After: "END", Limit: 1},
		{After: "not-a-valid-cursor", Limit: 1},
		{Limit: -1},
		{Limit: 501},
		{RawFilter: []byte(`[]`)},
	}
	for i, q := range invalidQueries {
		if _, err := st.ListSessions(ctx, q); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid query #%d expected ErrInvalidArgument, got %v", i, err)
		}
	}
}

func TestListMessagesN1BoundaryEmptyWindowAndNeedsBackfill(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	threeDaysAgo := now.Add(-72 * time.Hour)
	twoDaysAgo := now.Add(-48 * time.Hour)
	yesterday := now.Add(-24 * time.Hour)
	sevenDaysAgo := now.Add(-7 * 24 * time.Hour)

	if _, _, err := st.UpsertConversationMeta(ctx, []Conversation{
		{ConvID: "conv_n1", ShortID: 10, ConvType: 2, Name: "N1 Group"},
	}); err != nil {
		t.Fatalf("seed conv: %v", err)
	}

	// Insert 20 visible messages between 3 days ago and 2 days ago (+ 1 invisible message today).
	msgs := make([]Message, 0, 21)
	for i := range 20 {
		ts := threeDaysAgo.Add(time.Duration(i) * time.Hour)
		msgs = append(msgs, Message{
			ServerID:    fmt.Sprintf("m_%02d", i),
			ConvID:      "conv_n1",
			SenderUID:   fmt.Sprintf("u_%d", i%2),
			CreatedAtUS: ts.UnixMicro(),
			TimestampMS: ts.UnixMilli(),
			VersionMS:   ts.UnixMilli(),
			MsgType:     "text",
			Visible:     true,
			Content:     fmt.Sprintf("msg %d", i),
		})
	}
	msgs = append(msgs, Message{
		ServerID:    "m_invis_today",
		ConvID:      "conv_n1",
		SenderUID:   "u_0",
		CreatedAtUS: now.UnixMicro(),
		TimestampMS: now.UnixMilli(),
		MsgType:     "system",
		Visible:     false,
		Content:     "invisible",
	})

	exhaustedFalse := false
	if _, err := st.UpsertConversationMessages(ctx, "conv_n1", msgs, CoverageUpdate{
		HeadCoveredServerID: "m_19",
		HeadCoveredTimeMS:   now.UnixMilli(),
		UpdateHead:          true,
		OldestCoveredCursor: threeDaysAgo.UnixMicro(),
		OldestCoveredTimeMS: threeDaysAgo.UnixMilli(),
		UpdateOldest:        true,
		HistoryExhausted:    &exhaustedFalse,
		ClearHeadDirty:      true,
	}); err != nil {
		t.Fatalf("UpsertConversationMessages: %v", err)
	}

	conv, err := st.GetConversation(ctx, "conv_n1")
	if err != nil {
		t.Fatalf("GetConversation: %v", err)
	}

	// N1 Case ①: start=yesterday, before="END" -> empty window within covered range (oldest 3d ago <= yesterday).
	// MUST return Items=[], HasMoreBefore=false, BeforeCursor="", and NeedsBackfill=false!
	emptyWinQ := MessageListQuery{
		SessionID: "conv_n1",
		StartMS:   yesterday.UnixMilli(),
		Before:    "END",
		Limit:     20,
	}
	emptyWin, err := st.ListMessages(ctx, emptyWinQ)
	if err != nil {
		t.Fatalf("ListMessages empty window: %v", err)
	}
	if len(emptyWin.Items) != 0 {
		t.Fatalf("expected 0 visible items in yesterday..now window, got %d", len(emptyWin.Items))
	}
	if emptyWin.Pagination.HasMoreBefore || emptyWin.Pagination.BeforeCursor != "" {
		t.Fatalf("N1 violation: empty window with oldest<=start must return has_more_before=false & no cursor, got %+v", emptyWin.Pagination)
	}
	if NeedsBackfill(*conv, emptyWinQ, len(emptyWin.Items)) {
		t.Fatalf("N1 violation: NeedsBackfill must be false when oldest_covered_time_ms <= startMs")
	}

	// N1 Case ②: before="END", limit=20, no start -> returns 20 messages in ASC order,
	// HasMoreBefore=true (since history_exhausted=0 && start=0), valid BeforeCursor, NeedsBackfill=false (20==limit).
	fullPageQ := MessageListQuery{SessionID: "conv_n1", Before: "END", Limit: 20}
	fullPage, err := st.ListMessages(ctx, fullPageQ)
	if err != nil {
		t.Fatalf("ListMessages full page: %v", err)
	}
	if len(fullPage.Items) != 20 || fullPage.Items[0].ServerID != "m_00" || fullPage.Items[19].ServerID != "m_19" {
		t.Fatalf("expected 20 ascending items m_00..m_19, got len=%d first=%v last=%v",
			len(fullPage.Items), fullPage.Items[0].ServerID, fullPage.Items[len(fullPage.Items)-1].ServerID)
	}
	if !fullPage.Pagination.HasMoreBefore || fullPage.Pagination.BeforeCursor == "" {
		t.Fatalf("expected has_more_before=true & cursor when history_exhausted=0, got %+v", fullPage.Pagination)
	}
	if fullPage.Pagination.HasMoreAfter || fullPage.Pagination.AfterCursor != "" {
		t.Fatalf("before=END must have has_more_after=false, got %+v", fullPage.Pagination)
	}
	if NeedsBackfill(*conv, fullPageQ, len(fullPage.Items)) {
		t.Fatalf("NeedsBackfill should be false when before=END already satisfied limit=20")
	}

	// Verify all 4 NeedsBackfill conditions:
	// Condition ①: explicit before cursor hitting bottom (localCount < limit).
	cond1Q := MessageListQuery{SessionID: "conv_n1", Before: fullPage.Pagination.BeforeCursor, Limit: 20}
	if !NeedsBackfill(*conv, cond1Q, 0) {
		t.Fatalf("Condition 1 (explicit before hitting bottom) must return NeedsBackfill=true")
	}
	// Condition ②: before="END" with localCount < limit.
	cond2Q := MessageListQuery{SessionID: "conv_n1", Before: "END", Limit: 50}
	if !NeedsBackfill(*conv, cond2Q, 20) {
		t.Fatalf("Condition 2 (before=END & localCount < limit) must return NeedsBackfill=true")
	}
	// Condition ③: explicit start < oldest_covered_time_ms.
	cond3Q := MessageListQuery{SessionID: "conv_n1", StartMS: sevenDaysAgo.UnixMilli(), Before: "END", Limit: 20}
	if !NeedsBackfill(*conv, cond3Q, 20) {
		t.Fatalf("Condition 3 (start < oldest_covered_time_ms) must return NeedsBackfill=true")
	}
	// Condition ④: head_covered_time_ms == 0.
	uncoveredConv := Conversation{ConvID: "conv_new", HistoryExhausted: false, HeadCoveredTimeMS: 0}
	if !NeedsBackfill(uncoveredConv, MessageListQuery{SessionID: "conv_new", StartMS: yesterday.UnixMilli(), Before: "END", Limit: 20}, 0) {
		t.Fatalf("Condition 4 (head_covered_time_ms == 0) must return NeedsBackfill=true")
	}

	// Verify filtering by senderID + time range [threeDaysAgo, twoDaysAgo) + cursor scope mismatch rejection.
	filtered, err := st.ListMessages(ctx, MessageListQuery{
		SessionID: "conv_n1",
		SenderID:  "u_0",
		StartMS:   threeDaysAgo.UnixMilli(),
		EndMS:     twoDaysAgo.UnixMilli(),
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("ListMessages filtered: %v", err)
	}
	if len(filtered.Items) != 5 || !filtered.Pagination.HasMoreAfter || filtered.Pagination.AfterCursor == "" {
		t.Fatalf("unexpected filtered page: len=%d pagination=%+v", len(filtered.Items), filtered.Pagination)
	}
	if _, err := st.ListMessages(ctx, MessageListQuery{
		SessionID: "conv_n1",
		SenderID:  "u_1", // different sender than cursor scope!
		After:     filtered.Pagination.AfterCursor,
		Limit:     5,
	}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument on mismatched message cursor scope, got %v", err)
	}

	// Mark history_exhausted = true -> has_more_before at oldest local msg becomes false and NeedsBackfill becomes false.
	exhaustedTrue := true
	if _, err := st.UpsertConversationMessages(ctx, "conv_n1", nil, CoverageUpdate{HistoryExhausted: &exhaustedTrue}); err != nil {
		t.Fatalf("mark exhausted: %v", err)
	}
	convExh, _ := st.GetConversation(ctx, "conv_n1")
	pExh, err := st.ListMessages(ctx, fullPageQ)
	if err != nil {
		t.Fatalf("ListMessages exhausted: %v", err)
	}
	if pExh.Pagination.HasMoreBefore || pExh.Pagination.BeforeCursor != "" {
		t.Fatalf("expected has_more_before=false when history_exhausted=true, got %+v", pExh.Pagination)
	}
	if NeedsBackfill(*convExh, cond1Q, 0) || NeedsBackfill(*convExh, cond2Q, 20) || NeedsBackfill(*convExh, cond3Q, 20) {
		t.Fatalf("NeedsBackfill must always be false when history_exhausted=true")
	}
}

func TestSearchMessagesLiteralCJKAndSpecialChars(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	if _, _, err := st.UpsertConversationMeta(ctx, []Conversation{
		{ConvID: "c1", ShortID: 1, ConvType: 1},
		{ConvID: "c2", ShortID: 2, ConvType: 2},
	}); err != nil {
		t.Fatalf("seed convs: %v", err)
	}

	if _, err := st.UpsertConversationMessages(ctx, "c1", []Message{
		{ServerID: "s1", ConvID: "c1", SenderUID: "u1", TimestampMS: 1000, MsgType: "text", Visible: true, Content: "今晚去吃火锅吧"},
		{ServerID: "s2", ConvID: "c1", SenderUID: "u2", TimestampMS: 2000, MsgType: "text", Visible: true, Content: `he said "hello" to me`},
		{ServerID: "s3", ConvID: "c1", SenderUID: "u1", TimestampMS: 3000, MsgType: "text", Visible: true, Content: "discount 50% off a%b"},
		{ServerID: "s4", ConvID: "c1", SenderUID: "u1", TimestampMS: 4000, MsgType: "text", Visible: true, Content: "normal axb without wildcard"},
		{ServerID: "s5", ConvID: "c1", SenderUID: "u1", TimestampMS: 5000, MsgType: "text", Visible: true, Content: "snake_case a_b token"},
		{ServerID: "s6", ConvID: "c1", SenderUID: "u1", TimestampMS: 6000, MsgType: "text", Visible: true, Content: "star expr foo*bar and eat*"},
		{ServerID: "s7", ConvID: "c1", SenderUID: "u1", TimestampMS: 7000, MsgType: "text", Visible: true, Content: "eating lunch now"},
		{ServerID: "s8_invis", ConvID: "c1", SenderUID: "u1", TimestampMS: 8000, MsgType: "system", Visible: false, Content: "吃火锅 a%b foo*bar"},
	}, CoverageUpdate{}); err != nil {
		t.Fatalf("seed c1 msgs: %v", err)
	}

	if _, err := st.UpsertConversationMessages(ctx, "c2", []Message{
		{ServerID: "s9", ConvID: "c2", SenderUID: "u3", TimestampMS: 9000, MsgType: "text", Visible: true, Content: "火锅真香"},
	}, CoverageUpdate{}); err != nil {
		t.Fatalf("seed c2 msgs: %v", err)
	}

	cases := []struct {
		name    string
		keyword string
		wantIDs []string
	}{
		{name: "1-char CJK", keyword: "吃", wantIDs: []string{"s1"}},
		{name: "2-char CJK 火锅", keyword: "火锅", wantIDs: []string{"s1", "s9"}},
		{name: "3-char CJK 吃火锅", keyword: "吃火锅", wantIDs: []string{"s1"}},
		{name: "single quote char \"", keyword: `"`, wantIDs: []string{"s2"}},
		{name: "quoted 3+ word \"hello\"", keyword: `"hello"`, wantIDs: []string{"s2"}},
		{name: "single % literal", keyword: "%", wantIDs: []string{"s3"}},
		{name: "3-char a%b literal (must not match axb)", keyword: "a%b", wantIDs: []string{"s3"}},
		{name: "single _ literal", keyword: "_", wantIDs: []string{"s5"}},
		{name: "3-char a_b literal (must not match axb)", keyword: "a_b", wantIDs: []string{"s5"}},
		{name: "single * literal", keyword: "*", wantIDs: []string{"s6"}},
		{name: "4-char eat* literal (must not prefix-match eating)", keyword: "eat*", wantIDs: []string{"s6"}},
		{name: "7-char foo*bar literal", keyword: "foo*bar", wantIDs: []string{"s6"}},
		{name: "FTS boolean OR must not break syntax", keyword: "foo OR bar", wantIDs: []string{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			page, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: tc.keyword, Limit: 50})
			if err != nil {
				t.Fatalf("SearchMessages(%q): %v", tc.keyword, err)
			}
			got := msgIDs(page.Items)
			if len(got) != len(tc.wantIDs) {
				t.Fatalf("SearchMessages(%q) got IDs %v, want %v", tc.keyword, got, tc.wantIDs)
			}
			for i := range got {
				if got[i] != tc.wantIDs[i] {
					t.Fatalf("SearchMessages(%q) got IDs %v, want %v", tc.keyword, got, tc.wantIDs)
				}
			}
		})
	}

	// Verify session filter + pagination on search results ("火锅" matches s1 in c1, s9 in c2).
	p1, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "火锅", Limit: 1})
	if err != nil || len(p1.Items) != 1 || p1.Items[0].ServerID != "s1" || !p1.Pagination.HasMoreAfter || p1.Pagination.HasMoreBefore {
		t.Fatalf("search page 1 unexpected: items=%v pag=%+v err=%v", msgIDs(p1.Items), p1.Pagination, err)
	}
	p2, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "火锅", After: p1.Pagination.AfterCursor, Limit: 1})
	if err != nil || len(p2.Items) != 1 || p2.Items[0].ServerID != "s9" || p2.Pagination.HasMoreAfter || !p2.Pagination.HasMoreBefore {
		t.Fatalf("search page 2 unexpected: items=%v pag=%+v err=%v", msgIDs(p2.Items), p2.Pagination, err)
	}
	// Scope mismatch on search cursor -> ErrInvalidArgument.
	if _, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "吃火锅", After: p1.Pagination.AfterCursor, Limit: 1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument on mismatched search cursor keyword, got %v", err)
	}
	// Empty keyword -> ErrInvalidArgument.
	if _, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: ""}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument on empty keyword, got %v", err)
	}
}

func convIDs(items []Conversation) []string {
	out := make([]string, len(items))
	for i, c := range items {
		out[i] = c.ConvID
	}
	return out
}

func msgIDs(items []Message) []string {
	out := make([]string, len(items))
	for i, m := range items {
		out[i] = m.ServerID
	}
	return out
}
