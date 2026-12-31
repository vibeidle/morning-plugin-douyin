package store

import (
	"context"
	"reflect"
	"testing"
)

func TestDirectoryVersionAtomicIncrementSnapshotAndLargeGroupProtection(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	// Empty snapshot must have Seq == 1 and be identical across consecutive reads.
	snap1, err := st.ReadDirectorySnapshot(ctx)
	if err != nil {
		t.Fatalf("ReadDirectorySnapshot 1: %v", err)
	}
	if snap1.Seq != 1 || len(snap1.Contacts) != 0 || len(snap1.Groups) != 0 {
		t.Fatalf("unexpected empty snapshot: %+v", snap1)
	}
	snap2, err := st.ReadDirectorySnapshot(ctx)
	if err != nil {
		t.Fatalf("ReadDirectorySnapshot 2: %v", err)
	}
	if !reflect.DeepEqual(snap1, snap2) {
		t.Fatalf("consecutive empty snapshots differ:\n%#v\n%#v", snap1, snap2)
	}

	// Insert users -> seq 1 -> 2.
	seq, changed, err := st.UpsertUsers(ctx, []User{
		{UID: "u2", SecUID: "sec2", Nickname: "Bob", UpdatedAt: 100},
		{UID: "u1", SecUID: "sec1", Nickname: "Alice", UpdatedAt: 100},
	})
	if err != nil || !changed || seq != 2 {
		t.Fatalf("UpsertUsers initial = (%d, %v, %v), want (2, true, nil)", seq, changed, err)
	}

	// Re-upsert identical users with only UpdatedAt changed -> no seq bump.
	seq, changed, err = st.UpsertUsers(ctx, []User{
		{UID: "u1", SecUID: "sec1", Nickname: "Alice", UpdatedAt: 999},
		{UID: "u2", SecUID: "sec2", Nickname: "Bob", UpdatedAt: 999},
	})
	if err != nil || changed || seq != 2 {
		t.Fatalf("UpsertUsers unchanged = (%d, %v, %v), want (2, false, nil)", seq, changed, err)
	}

	// Update visible nickname -> seq 2 -> 3.
	seq, changed, err = st.UpsertUsers(ctx, []User{
		{UID: "u1", SecUID: "sec1", Nickname: "Alice Renamed"},
	})
	if err != nil || !changed || seq != 3 {
		t.Fatalf("UpsertUsers rename = (%d, %v, %v), want (3, true, nil)", seq, changed, err)
	}

	// Upsert DM conversation -> should NOT bump directory_seq (directory tracks contacts + groups).
	seq, changed, err = st.UpsertConversationMeta(ctx, []Conversation{
		{ConvID: "0:1:a:u1", ShortID: 101, ConvType: 1, PeerUID: "u1", Name: "Alice"},
	})
	if err != nil || changed || seq != 3 {
		t.Fatalf("UpsertConversationMeta DM = (%d, %v, %v), want (3, false, nil)", seq, changed, err)
	}

	// Upsert complete group -> seq 3 -> 4.
	seq, changed, err = st.UpsertConversationMeta(ctx, []Conversation{
		{
			ConvID:          "group_full",
			ShortID:         201,
			ConvType:        2,
			Name:            "Lunch Crew",
			OwnerUID:        "u1",
			ParticipantUIDs: []string{"u3", "u1", "u2"},
			MemberCount:     3,
			MembersPartial:  false,
			MetaSyncedAt:    1000,
		},
	})
	if err != nil || !changed || seq != 4 {
		t.Fatalf("UpsertConversationMeta group = (%d, %v, %v), want (4, true, nil)", seq, changed, err)
	}

	// Re-upsert same group with different participant order -> no seq bump.
	seq, changed, err = st.UpsertConversationMeta(ctx, []Conversation{
		{
			ConvID:          "group_full",
			ShortID:         201,
			ConvType:        2,
			Name:            "Lunch Crew",
			OwnerUID:        "u1",
			ParticipantUIDs: []string{"u1", "u2", "u3"},
			MemberCount:     3,
			MembersPartial:  false,
			MetaSyncedAt:    2000,
		},
	})
	if err != nil || changed || seq != 4 {
		t.Fatalf("UpsertConversationMeta unchanged group = (%d, %v, %v), want (4, false, nil)", seq, changed, err)
	}

	// R-c: partial update to group that already has complete members must preserve complete member list & members_partial=0.
	seq, changed, err = st.UpsertConversationMeta(ctx, []Conversation{
		{
			ConvID:          "group_full",
			ShortID:         201,
			ConvType:        2,
			Name:            "Lunch Crew",
			OwnerUID:        "u1",
			ParticipantUIDs: []string{"u1"},
			MemberCount:     3,
			MembersPartial:  true,
			MetaSyncedAt:    3000,
		},
	})
	if err != nil || changed || seq != 4 {
		t.Fatalf("R-c partial update on full group = (%d, %v, %v), want (4, false, nil)", seq, changed, err)
	}
	gFull, err := st.GetConversation(ctx, "group_full")
	if err != nil {
		t.Fatalf("GetConversation(group_full): %v", err)
	}
	if gFull.MembersPartial {
		t.Fatalf("expected members_partial=false preserved")
	}
	if !reflect.DeepEqual(gFull.ParticipantUIDs, []string{"u1", "u2", "u3"}) {
		t.Fatalf("expected full participants [u1 u2 u3] preserved, got %v", gFull.ParticipantUIDs)
	}

	// R-c: group first discovered by cmd=200 (empty participants) bumps directory_seq (4 -> 5),
	// then partial cmd=610 SHOULD store partial members + members_partial=true and bump directory_seq (5 -> 6).
	if err := st.ApplyInboxBatch(ctx, 2, 10, []DiscoveredConversation{
		{ConvID: "group_huge", ShortID: 202, ConvType: 2},
	}, []string{"group_huge"}, nil, nil); err != nil {
		t.Fatalf("ApplyInboxBatch discover group_huge: %v", err)
	}
	snapMid, err := st.ReadDirectorySnapshot(ctx)
	if err != nil || snapMid.Seq != 5 || len(snapMid.Groups) != 2 {
		t.Fatalf("ReadDirectorySnapshot between discover and meta = (seq=%d, groups=%d, err=%v), want (5, 2, nil)",
			snapMid.Seq, len(snapMid.Groups), err)
	}
	seq, changed, err = st.UpsertConversationMeta(ctx, []Conversation{
		{
			ConvID:          "group_huge",
			ShortID:         202,
			ConvType:        2,
			Name:            "Huge Group",
			ParticipantUIDs: []string{"u1", "u2"},
			MemberCount:     500,
			MembersPartial:  true,
			MetaSyncedAt:    4000,
		},
	})
	if err != nil || !changed || seq != 6 {
		t.Fatalf("UpsertConversationMeta partial huge group = (%d, %v, %v), want (6, true, nil)", seq, changed, err)
	}
	gHuge, err := st.GetConversation(ctx, "group_huge")
	if err != nil {
		t.Fatalf("GetConversation(group_huge): %v", err)
	}
	if !gHuge.MembersPartial || len(gHuge.ParticipantUIDs) != 2 || gHuge.MemberCount != 500 {
		t.Fatalf("unexpected group_huge state: %+v", gHuge)
	}

	// ReadDirectorySnapshot deterministic across two reads.
	snapA, err := st.ReadDirectorySnapshot(ctx)
	if err != nil {
		t.Fatalf("ReadDirectorySnapshot A: %v", err)
	}
	snapB, err := st.ReadDirectorySnapshot(ctx)
	if err != nil {
		t.Fatalf("ReadDirectorySnapshot B: %v", err)
	}
	if !reflect.DeepEqual(snapA, snapB) {
		t.Fatalf("snapshots differ across identical reads")
	}
	if snapA.Seq != 6 || len(snapA.Contacts) != 2 || len(snapA.Groups) != 2 {
		t.Fatalf("unexpected snapshot counts: seq=%d contacts=%d groups=%d", snapA.Seq, len(snapA.Contacts), len(snapA.Groups))
	}
	if snapA.Contacts[0].UID != "u1" || snapA.Contacts[1].UID != "u2" {
		t.Fatalf("contacts not sorted by UID: %+v", snapA.Contacts)
	}
}

func TestDualSourceSyncHeadDirtyVisibleFilteringAndC1RecallMerge(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	// 1. ApplyInboxBatch discovers convs, sets head_dirty=1, records pending recall, NEVER writes messages.
	err = st.ApplyInboxBatch(
		ctx,
		2,
		500,
		[]DiscoveredConversation{
			{ConvID: "0:1:self:u1", ShortID: 1001, ConvType: 1, PeerUID: "u1"},
			{ConvID: "grp:1", ShortID: 2002, ConvType: 2},
		},
		[]string{"0:1:self:u1", "grp:1"},
		[]InboxSignal{
			{
				ServerID:       "sig_recall_1",
				Inbox:          2,
				ConvID:         "grp:1",
				TypeCode:       50002,
				TargetServerID: "msg_10",
				RawJSON:        `{"type":50002}`,
				ReceivedAt:     1700000000000,
			},
		},
		[]InboxSignal{
			{
				ServerID:   "sig_raw_1",
				Inbox:      2,
				ConvID:     "grp:1",
				TypeCode:   50001,
				RawJSON:    `{"type":50001}`,
				ReceivedAt: 1700000000001,
			},
		},
	)
	if err != nil {
		t.Fatalf("ApplyInboxBatch: %v", err)
	}

	// Verify cursor updated.
	cur, err := st.GetSyncCursor(ctx, 2)
	if err != nil || cur.Cursor != 500 || cur.Initialized {
		t.Fatalf("unexpected cursor: %+v, err=%v", cur, err)
	}
	if err := st.MarkInboxInitialized(ctx, 2); err != nil {
		t.Fatalf("MarkInboxInitialized: %v", err)
	}
	cur, err = st.GetSyncCursor(ctx, 2)
	if err != nil || !cur.Initialized {
		t.Fatalf("expected initialized=true, got %+v, err=%v", cur, err)
	}

	// Verify messages and messages_fts remain completely empty after ApplyInboxBatch (N3).
	var msgCount, ftsCount int
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&msgCount); err != nil {
		t.Fatalf("count messages: %v", err)
	}
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM messages_fts`).Scan(&ftsCount); err != nil {
		t.Fatalf("count messages_fts: %v", err)
	}
	if msgCount != 0 || ftsCount != 0 {
		t.Fatalf("N3 violation: ApplyInboxBatch wrote messages=%d fts=%d", msgCount, ftsCount)
	}

	// Verify dirty conversations persisted.
	dirty, err := st.ListDirtyConversations(ctx)
	if err != nil || len(dirty) != 2 {
		t.Fatalf("ListDirtyConversations = (%d, %v), want 2", len(dirty), err)
	}

	// Verify PendingRecallTargets only returns recall signals with processed=0 and target_server_id != ''.
	pending, err := st.PendingRecallTargets(ctx, "grp:1")
	if err != nil || len(pending) != 1 || pending[0].TargetServerID != "msg_10" || pending[0].ServerID != "sig_recall_1" {
		t.Fatalf("unexpected PendingRecallTargets: %+v, err=%v", pending, err)
	}

	// 2. cmd=301 UpsertConversationMessages: visible + invisible messages, coverage update, clear head_dirty.
	exhausted := false
	res, err := st.UpsertConversationMessages(ctx, "grp:1", []Message{
		{
			ServerID:    "msg_10",
			ConvID:      "grp:1",
			SenderUID:   "u1",
			CreatedAtUS: 1700000010000000,
			TimestampMS: 1700000010000,
			VersionMS:   1700000010000,
			MsgType:     "text",
			Visible:     true,
			Content:     "中午吃火锅",
		},
		{
			ServerID:    "msg_20",
			ConvID:      "grp:1",
			SenderUID:   "u2",
			CreatedAtUS: 1700000020000000,
			TimestampMS: 1700000020000,
			VersionMS:   1700000020000,
			MsgType:     "text",
			Visible:     true,
			Content:     "好的马上到",
		},
		{
			ServerID:    "msg_30_invis",
			ConvID:      "grp:1",
			SenderUID:   "u1",
			CreatedAtUS: 1700000030000000,
			TimestampMS: 1700000030000,
			VersionMS:   1700000030000,
			MsgType:     "system",
			AweType:     50002,
			Visible:     false,
			Content:     "内部不可见命令",
		},
	}, CoverageUpdate{
		HeadCoveredServerID: "msg_20",
		HeadCoveredTimeMS:   1700000020000,
		UpdateHead:          true,
		OldestCoveredCursor: 1700000010000000,
		OldestCoveredTimeMS: 1700000010000,
		UpdateOldest:        true,
		HistoryExhausted:    &exhausted,
		ClearHeadDirty:      true,
		LastSweptAt:         1700000040000,
	})
	if err != nil {
		t.Fatalf("UpsertConversationMessages initial: %v", err)
	}
	if len(res.InsertedVisible) != 2 || len(res.RecalledVisible) != 0 {
		t.Fatalf("unexpected upsert result: inserted=%d recalled=%d", len(res.InsertedVisible), len(res.RecalledVisible))
	}

	// Verify only visible=1 indexed in messages_fts.
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM messages_fts`).Scan(&ftsCount); err != nil {
		t.Fatalf("count messages_fts: %v", err)
	}
	if ftsCount != 2 {
		t.Fatalf("expected 2 visible rows in messages_fts, got %d", ftsCount)
	}

	// Verify invisible message is hidden from GetMessage but accessible via GetMessageAny.
	if _, err := st.GetMessage(ctx, "grp:1", "msg_30_invis"); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound for invisible message, got %v", err)
	}
	if anyMsg, err := st.GetMessageAny(ctx, "msg_30_invis"); err != nil || anyMsg.Visible {
		t.Fatalf("GetMessageAny(msg_30_invis) = (%+v, %v)", anyMsg, err)
	}

	// Verify conversation head_dirty cleared, coverage stored, and last_message_* ignores invisible msg_30_invis.
	conv, err := st.GetConversation(ctx, "grp:1")
	if err != nil {
		t.Fatalf("GetConversation(grp:1): %v", err)
	}
	if conv.HeadDirty {
		t.Fatalf("expected head_dirty=false after ClearHeadDirty")
	}
	if conv.HeadCoveredServerID != "msg_20" || conv.HeadCoveredTimeMS != 1700000020000 ||
		conv.OldestCoveredCursor != 1700000010000000 || conv.OldestCoveredTimeMS != 1700000010000 ||
		conv.HistoryExhausted || conv.LastSweptAt != 1700000040000 {
		t.Fatalf("unexpected coverage state: %+v", conv)
	}
	if conv.LastMessageID != "msg_20" || conv.LastMessageTime != 1700000020000 || conv.LastMessagePreview != "好的马上到" {
		t.Fatalf("last_message_* should ignore invisible msg_30_invis, got id=%q time=%d preview=%q",
			conv.LastMessageID, conv.LastMessageTime, conv.LastMessagePreview)
	}

	// 3. C1 whole-page recall merge: msg_10 (<= old head) becomes recalled.
	res2, err := st.UpsertConversationMessages(ctx, "grp:1", []Message{
		{
			ServerID:    "msg_10",
			ConvID:      "grp:1",
			SenderUID:   "u1",
			CreatedAtUS: 1700000010000000,
			TimestampMS: 1700000010000,
			VersionMS:   1700000050000,
			MsgType:     "recall",
			Visible:     true,
			Content:     "撤回了一条消息",
			IsRecalled:  true,
		},
		{
			ServerID:    "msg_20",
			ConvID:      "grp:1",
			SenderUID:   "u2",
			CreatedAtUS: 1700000020000000,
			TimestampMS: 1700000020000,
			VersionMS:   1700000020000,
			MsgType:     "text",
			Visible:     true,
			Content:     "好的马上到",
		},
	}, CoverageUpdate{})
	if err != nil {
		t.Fatalf("UpsertConversationMessages recall merge: %v", err)
	}
	if len(res2.InsertedVisible) != 0 || len(res2.RecalledVisible) != 1 || res2.RecalledVisible[0].ServerID != "msg_10" {
		t.Fatalf("expected msg_10 in RecalledVisible, got inserted=%d recalled=%+v", len(res2.InsertedVisible), res2.RecalledVisible)
	}
	gotMsg10, err := st.GetMessage(ctx, "grp:1", "msg_10")
	if err != nil || !gotMsg10.IsRecalled || gotMsg10.MsgType != "recall" || gotMsg10.Content != "撤回了一条消息" {
		t.Fatalf("expected updated recalled msg_10, got (%+v, %v)", gotMsg10, err)
	}

	// Re-merging already-recalled msg_10 must not emit RecalledVisible a second time.
	res3, err := st.UpsertConversationMessages(ctx, "grp:1", []Message{*gotMsg10}, CoverageUpdate{})
	if err != nil || len(res3.RecalledVisible) != 0 {
		t.Fatalf("duplicate recall merge should not re-emit RecalledVisible: res=%+v err=%v", res3, err)
	}

	// Mark recall processed and verify PendingRecallTargets is empty and re-seeing the signal does not reopen it.
	if err := st.MarkRecallProcessed(ctx, "sig_recall_1"); err != nil {
		t.Fatalf("MarkRecallProcessed: %v", err)
	}
	pending, err = st.PendingRecallTargets(ctx, "grp:1")
	if err != nil || len(pending) != 0 {
		t.Fatalf("expected 0 pending recalls after mark processed, got %+v, err=%v", pending, err)
	}
	if err := st.ApplyInboxBatch(ctx, 2, 501, nil, nil, []InboxSignal{
		{ServerID: "sig_recall_1", Inbox: 2, ConvID: "grp:1", TypeCode: 50002, TargetServerID: "msg_10", ReceivedAt: 1700000060000},
	}, nil); err != nil {
		t.Fatalf("re-apply processed recall signal: %v", err)
	}
	pending, err = st.PendingRecallTargets(ctx, "grp:1")
	if err != nil || len(pending) != 0 {
		t.Fatalf("processed recall should stay processed on duplicate signal, got %+v", pending)
	}
}
