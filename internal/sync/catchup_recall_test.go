package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	stdsync "sync"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

type custom301Client struct {
	*fakeClient
	fn func(ctx context.Context, convID string, shortID uint64, cursor uint64, limit int) (*douyin.GetByConversationResponse, error)
}

func (c *custom301Client) GetByConversation(ctx context.Context, convID string, shortID uint64, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
	return c.fn(ctx, convID, shortID, cursor, limit)
}

func TestCatchUp_MultiRoundGaplessAndStalledCursorRejection(t *testing.T) {
	t.Run("over_50_pages_and_mid_catchup_signal", func(t *testing.T) {
		h := newSyncHarness(t, time.UnixMilli(1700000010000), func(c *Config) { c.HeadCatchUpMaxPages = 50 })
		h.seedSingleDM(testDMConv, 100, "m00001", 1700000001000)
		h.bootstrap()

		h.fc.convMessages[testDMConv] = makeRawBurst(testDMConv, 100, 2502, 1700000000000)
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals:    []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "s2", "2002", "sec_2002", 1700002502000, "burst")},
			NextCursor: 20,
		}

		// Round 1 (50 pages): not yet connected -> keeps head_dirty=true and old head=m00001.
		h.Advance(time.Minute)
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		if c1, _ := h.st.GetConversation(h.ctx, testDMConv); !c1.HeadDirty || c1.HeadCoveredServerID != "m00001" {
			t.Fatalf("round 1 expected dirty=true head=m00001, got dirty=%t head=%q", c1.HeadDirty, c1.HeadCoveredServerID)
		}

		// New signal m02503 arrives between Round 1 and Round 2!
		m2503 := makeRawTextMsg(testDMConv, 1, 100, "m02503", "2002", "sec_2002", 1700002503000, "newest 2503")
		h.fc.convMessages[testDMConv] = append([]douyin.RawMessage{m2503}, h.fc.convMessages[testDMConv]...)
		h.fc.inboxPages[2][20] = &douyin.GetByUserResponse{
			Signals:    []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "s3", "2002", "sec_2002", 1700002503000, "sig 2503")},
			NextCursor: 30,
		}

		// Two subsequent polls connect all pages AND catch m02503 with zero gaps.
		for i := 0; i < 2; i++ {
			h.Advance(time.Minute)
			if _, err := h.eng.PollOnce(h.ctx); err != nil {
				t.Fatal(err)
			}
		}
		if c2, _ := h.st.GetConversation(h.ctx, testDMConv); c2.HeadDirty || c2.HeadCoveredServerID != "m02503" {
			t.Fatalf("after catch-up expected dirty=false head=m02503, got dirty=%t head=%q", c2.HeadDirty, c2.HeadCoveredServerID)
		}
		for _, id := range []string{"m00002", "m00053", "m02502", "m02503"} {
			if _, err := h.st.GetMessage(h.ctx, testDMConv, id); err != nil {
				t.Fatalf("gap detected: %s missing: %v", id, err)
			}
		}
	})

	// Table-driven stalled cursor checks (initial empty, non-advancing page 2, empty page 2 with HasMore=true).
	for _, tc := range []struct {
		name      string
		bootstrap bool
		fn        func(convID string, shortID, cursor uint64) *douyin.GetByConversationResponse
	}{
		{
			name: "initial_head_empty_has_more",
			fn: func(_ string, _, cursor uint64) *douyin.GetByConversationResponse {
				return &douyin.GetByConversationResponse{Messages: nil, NextCursor: cursor, HasMore: true}
			},
		},
		{
			name:      "page2_non_advancing_cursor",
			bootstrap: true,
			fn: func(convID string, shortID, cursor uint64) *douyin.GetByConversationResponse {
				if cursor == 0 {
					return &douyin.GetByConversationResponse{
						Messages:   []douyin.RawMessage{makeRawTextMsg(convID, 1, shortID, "m09999", "2002", "sec_2002", 1700009999000, "new")},
						NextCursor: 1700009998000000, HasMore: true,
					}
				}
				return &douyin.GetByConversationResponse{
					Messages:   []douyin.RawMessage{makeRawTextMsg(convID, 1, shortID, "m09998", "2002", "sec_2002", 1700009998000, "stalled")},
					NextCursor: cursor, HasMore: true,
				}
			},
		},
		{
			name:      "page2_empty_has_more",
			bootstrap: true,
			fn: func(convID string, shortID, cursor uint64) *douyin.GetByConversationResponse {
				if cursor == 0 {
					return &douyin.GetByConversationResponse{
						Messages:   []douyin.RawMessage{makeRawTextMsg(convID, 1, shortID, "m02502", "2002", "sec_2002", 1700002502000, "latest")},
						NextCursor: 1700002501000000, HasMore: true,
					}
				}
				return &douyin.GetByConversationResponse{Messages: nil, NextCursor: cursor, HasMore: true}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
			h.seedSingleDM(testDMConv, 100, "m00001", 1700000001000)
			if tc.bootstrap {
				h.bootstrap()
				_ = h.st.ApplyInboxBatch(h.ctx, 2, 20, nil, []string{testDMConv}, nil, nil)
			}
			wrapped := &custom301Client{
				fakeClient: h.fc,
				fn: func(_ context.Context, convID string, shortID uint64, cursor uint64, _ int) (*douyin.GetByConversationResponse, error) {
					return tc.fn(convID, shortID, cursor), nil
				},
			}
			eng2 := NewEngine(Config{Store: h.st, Client: wrapped, Auth: h.auth, Now: func() time.Time { return h.Now().Add(time.Minute) }})
			if _, err := eng2.PollOnce(h.ctx); !errors.Is(err, douyin.ErrDegraded) {
				t.Fatalf("expected ErrDegraded on stalled cursor, got %v", err)
			}
			c, _ := h.st.GetConversation(h.ctx, testDMConv)
			if !c.HeadDirty || (tc.bootstrap && c.HeadCoveredServerID != "m00001") {
				t.Fatalf("stalled cursor corrupted head state: dirty=%t head=%q", c.HeadDirty, c.HeadCoveredServerID)
			}
		})
	}
}

func TestRecall_TargetedAnchorDenseBurstAndBufferSafety(t *testing.T) {
	t.Run("dense_same_ms_and_unmatched_stays_pending", func(t *testing.T) {
		h := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
		baseUS := uint64(1700000001000) * 1000
		msgs := make([]douyin.RawMessage, 0, 61)
		for i := 61; i >= 1; i-- {
			m := makeRawTextMsg(testDMConv, 1, 100, fmt.Sprintf("m%03d", i), "2002", "sec_2002", 1700000001000, fmt.Sprintf("dense %d", i))
			m.CreatedAtUS = baseUS + uint64(i)*10
			msgs = append(msgs, m)
		}
		h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "s1", "2002", "sec_2002", 1700000001000, "init")}, NextCursor: 10},
		}
		h.fc.convMessages[testDMConv] = msgs
		h.bootstrap()
		if _, err := h.eng.BackfillConversation(h.ctx, testDMConv, 2); err != nil {
			t.Fatal(err)
		}
		h.em.reset()

		// Recall m001 (61st newest); hide m002 from upstream so rc_m002 stays pending.
		h.Advance(time.Minute)
		h.fc.convMessages[testDMConv][60].IsRecalled = true
		h.fc.convMessages[testDMConv][60].VersionMS += 5000
		h.fc.convMessages[testDMConv][60].Ext = map[string]string{"s:is_recalled": "true", "s:recall_uid": "2002"}
		h.fc.convMessages[testDMConv] = append(h.fc.convMessages[testDMConv][:59], h.fc.convMessages[testDMConv][60:]...)
		h.fc.conv301Calls = nil
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals: []douyin.RawMessage{
				makeRecallSignal(testDMConv, 100, "rc_m001", "m001"),
				makeRecallSignal(testDMConv, 100, "rc_m002", "m002"),
			},
			NextCursor: 20,
		}
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		if m1, err := h.st.GetMessage(h.ctx, testDMConv, "m001"); err != nil || !m1.IsRecalled {
			t.Fatalf("m001 should be recalled: %+v err=%v", m1, err)
		}
		if ids := emittedMsgIDs(h.em, "message.updated"); len(ids) != 1 || ids[0] != "m001" {
			t.Fatalf("expected 1 message.updated for m001, got %v", ids)
		}
		if pending, _ := h.st.PendingRecallTargets(h.ctx, testDMConv); len(pending) != 1 || pending[0].TargetServerID != "m002" {
			t.Fatalf("expected rc_m002 still pending, got %+v", pending)
		}
		// Verify missed m002 was anchored only once (no duplicate refresh in same PollOnce).
		var anchorCalls int
		for _, c := range h.fc.conv301Calls {
			if c.Cursor != 0 {
				anchorCalls++
			}
		}
		if anchorCalls != 2 { // 1 for m001 + 1 for m002
			t.Fatalf("expected 2 anchor calls (1 per target), got %d", anchorCalls)
		}
	})

	t.Run("buffered_catchup_and_pending_recall_coordination", func(t *testing.T) {
		h := newSyncHarness(t, time.UnixMilli(1700000010000), func(c *Config) { c.HeadCatchUpMaxPages = 50 })
		h.seedSingleDM(testDMConv, 100, "m00001", 1700000001000)
		h.bootstrap()

		h.fc.convMessages[testDMConv] = makeRawBurst(testDMConv, 100, 2502, 1700000000000)
		// Round 1 delivers both burst and recall for m01000 (still in pendingCatchUps).
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals: []douyin.RawMessage{
				makeRawTextMsg(testDMConv, 1, 100, "s2", "2002", "sec_2002", 1700002502000, "burst"),
				makeRecallSignal(testDMConv, 100, "rc_1000_r1", "m01000"),
			},
			NextCursor: 20,
		}
		h.Advance(time.Minute)
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		// Must NOT prematurely mark rc_1000_r1 processed while pendingCatchUps is active!
		if pending, _ := h.st.PendingRecallTargets(h.ctx, testDMConv); len(pending) != 1 || pending[0].TargetServerID != "m01000" {
			t.Fatalf("recall prematurely acked during pendingCatchUps: %+v", pending)
		}

		// Now upstream actually marks m01000 recalled before Round 2!
		for i := range h.fc.convMessages[testDMConv] {
			if h.fc.convMessages[testDMConv][i].ServerID == "m01000" {
				h.fc.convMessages[testDMConv][i].IsRecalled = true
				h.fc.convMessages[testDMConv][i].VersionMS += 5000
				h.fc.convMessages[testDMConv][i].Ext = map[string]string{"s:is_recalled": "true", "s:recall_uid": "2002"}
			}
		}
		h.fc.inboxPages[2][20] = &douyin.GetByUserResponse{
			Signals:    []douyin.RawMessage{makeRecallSignal(testDMConv, 100, "rc_1000_r2", "m01000")},
			NextCursor: 30,
		}
		h.Advance(time.Minute)
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		if m1000, err := h.st.GetMessage(h.ctx, testDMConv, "m01000"); err != nil || !m1000.IsRecalled {
			t.Fatalf("m01000 recall lost across buffered catchup: %+v err=%v", m1000, err)
		}
		if ids := emittedMsgIDs(h.em, "message.updated"); !slices.Contains(ids, "m01000") {
			t.Fatalf("expected message.updated for m01000, got %v", ids)
		}
	})

	t.Run("strict_less_than_cursor_anchor_plus_one", func(t *testing.T) {
		t0 := time.UnixMilli(1700000000000)
		var mu stdsync.Mutex
		var anchors []uint64
		h := newSyncHarness(t, t0, nil)

		msgs := make([]douyin.RawMessage, 0, 60)
		for i := 59; i >= 0; i-- {
			id := fmt.Sprintf("m_%03d", i)
			if i == 5 {
				id = "m_old_target"
			}
			msgs = append(msgs, makeRawTextMsg(testDMConv, 1, 100, id, "2002", "sec_2002", t0.UnixMilli()-int64(60-i)*1000, "hello "+id))
		}
		msgs[54].RawContent = `{"aweType":2702,"resource_url":{"origin_url_list":["https://p3-sign.douyinpic.com/fresh.jpg"],"skey":"fresh-skey"}}`
		targetUS := msgs[54].CreatedAtUS

		h.fc.convMessages[testDMConv] = msgs
		h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "s_init", "2002", "sec_2002", t0.UnixMilli(), "sig")}, NextCursor: 10},
		}
		sc := &custom301Client{
			fakeClient: h.fc,
			fn: func(_ context.Context, convID string, _ uint64, cursor uint64, limit int) (*douyin.GetByConversationResponse, error) {
				mu.Lock()
				anchors = append(anchors, cursor)
				mu.Unlock()
				if cursor == 0 {
					cursor = douyin.LatestCursorAnchor
				}
				if limit <= 0 {
					limit = 50
				}
				var filtered []douyin.RawMessage
				for _, m := range h.fc.convMessages[convID] {
					if m.CreatedAtUS < cursor {
						filtered = append(filtered, m)
					}
				}
				hasMore := len(filtered) > limit
				if hasMore {
					filtered = filtered[:limit]
				}
				var next uint64
				if len(filtered) > 0 {
					next = filtered[len(filtered)-1].CreatedAtUS
				}
				return &douyin.GetByConversationResponse{Messages: filtered, NextCursor: next, HasMore: hasMore}, nil
			},
		}
		h.eng = NewEngine(Config{Store: h.st, Client: sc, Auth: h.auth, Emitter: h.em, Now: h.Now})
		h.bootstrap()
		if _, err := h.eng.BackfillConversation(h.ctx, testDMConv, 2); err != nil {
			t.Fatal(err)
		}
		h.em.reset()
		mu.Lock()
		anchors = nil
		mu.Unlock()

		freshURL, freshSKey, err := h.eng.RefreshMessageMedia(h.ctx, testDMConv, "m_old_target", "")
		if err != nil || freshURL != "https://p3-sign.douyinpic.com/fresh.jpg" || freshSKey != "fresh-skey" {
			t.Fatalf("RefreshMessageMedia under strict < cursor: url=%q skey=%q err=%v", freshURL, freshSKey, err)
		}
		mu.Lock()
		gotMediaAnchor := anchors[len(anchors)-1]
		anchors = nil
		mu.Unlock()
		if gotMediaAnchor != targetUS+1 {
			t.Fatalf("media refresh anchor=%d want %d", gotMediaAnchor, targetUS+1)
		}

		msgs[54].IsRecalled = true
		msgs[54].Ext = map[string]string{"s:is_recalled": "true"}
		msgs[54].VersionMS = t0.UnixMilli() + 5000
		h.Advance(15 * time.Second)
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals:    []douyin.RawMessage{makeRecallSignal(testDMConv, 100, "sig_recall_old", "m_old_target")},
			NextCursor: 20,
		}
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		if pending, _ := h.st.PendingRecallTargets(h.ctx, testDMConv); len(pending) != 0 {
			t.Fatalf("expected recall processed under strict < cursor, pending=%+v", pending)
		}
		if !slices.Contains(emittedMsgIDs(h.em, "message.updated"), "m_old_target") {
			t.Fatalf("expected message.updated for m_old_target")
		}
		mu.Lock()
		gotAnchors := slices.Clone(anchors)
		mu.Unlock()
		if !slices.Contains(gotAnchors, targetUS+1) {
			t.Fatalf("expected recall anchor %d in %v", targetUS+1, gotAnchors)
		}
	})
}

func TestFingerprintAndMediaInvariants(t *testing.T) {
	t.Run("field_sensitivity_rollback_skip_and_recall_bypass", func(t *testing.T) {
		ctx := context.Background()
		st, convID := newDiskStoreWithDM(t, "fp.db")
		baseMsg := douyin.RawMessage{
			ConvID: convID, ConvType: 1, ShortID: 100, ServerID: "msg-1",
			CreatedAtUS: 1700000001000000, TimestampMS: 1700000001000, VersionMS: 1700000001000,
			TypeCode: 7, SenderUID: "2000", SenderSecUID: "sec_2000",
			RawContent: `{"text":"hello original"}`, Ext: map[string]string{"k1": "v1", "k2": "v2"}, Visible: true,
		}

		// Order-independent Ext map hashing.
		mA, mB := baseMsg, baseMsg
		mA.Ext = map[string]string{"a": "1", "b": "2", "c": "3"}
		mB.Ext = map[string]string{"c": "3", "a": "1", "b": "2"}
		if rawMessageFingerprint(mA, "1000") != rawMessageFingerprint(mB, "1000") {
			t.Fatalf("fingerprint not deterministic across Ext key order")
		}

		// Sensitive to every relevant field.
		fpBase := rawMessageFingerprint(baseMsg, "1000")
		for _, tc := range []struct {
			name string
			edit func(*douyin.RawMessage)
		}{
			{"content", func(m *douyin.RawMessage) { m.RawContent = `{"text":"edited"}` }},
			{"version", func(m *douyin.RawMessage) { m.VersionMS++ }},
			{"ext_val", func(m *douyin.RawMessage) { m.Ext = map[string]string{"k1": "v1", "k2": "changed"} }},
			{"ext_key", func(m *douyin.RawMessage) { m.Ext = map[string]string{"k1": "v1", "k2": "v2", "s:recalled": "true"} }},
			{"status", func(m *douyin.RawMessage) { m.Status = 2 }},
			{"recalled", func(m *douyin.RawMessage) { m.IsRecalled = true }},
			{"ref_msg", func(m *douyin.RawMessage) { m.RefMsg = &douyin.RefMessage{ServerID: "ref-1", Content: "hi"} }},
		} {
			cp := baseMsg
			tc.edit(&cp)
			if rawMessageFingerprint(cp, "1000") == fpBase {
				t.Fatalf("mutation %q did not change fingerprint", tc.name)
			}
		}

		fc := &benchFakeClient{pages: map[string][]douyin.RawMessage{convID: {baseMsg}}}
		em := &fakeEmitter{}
		nowMS := int64(1700000010000)
		eng := NewEngine(Config{Client: fc, Store: st, Emitter: em, Now: func() time.Time { return time.UnixMilli(nowMS).UTC() }})
		conv, _ := st.GetConversation(ctx, convID)

		// Failed DB commit does not poison cache.
		_, _ = st.DB().ExecContext(ctx, `CREATE TRIGGER fail_once BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT, 'fail'); END;`)
		if _, err := eng.catchUpConversationHead(ctx, *conv, false, true, false, nil); err == nil {
			t.Fatalf("expected injected tx failure")
		}
		_, _ = st.DB().ExecContext(ctx, `DROP TRIGGER fail_once`)
		if _, err := st.GetMessage(ctx, convID, "msg-1"); err == nil {
			t.Fatalf("rolled-back msg should not exist")
		}
		if _, err := eng.catchUpConversationHead(ctx, *conv, false, true, false, nil); err != nil {
			t.Fatalf("retry after rollback: %v", err)
		}

		// Unchanged rescan skips normalization while updating last_swept_at & watermark.
		normCount := eng.normalizedCount.Load()
		nowMS += 5000
		if _, err := eng.catchUpConversationHead(ctx, *conv, false, true, false, nil); err != nil {
			t.Fatal(err)
		}
		if eng.normalizedCount.Load() != normCount {
			t.Fatalf("unchanged rescan did not skip normalization")
		}
		convAfter, _ := st.GetConversation(ctx, convID)
		if convAfter.LastSweptAt != nowMS || convAfter.HeadCoveredServerID != "msg-1" {
			t.Fatalf("watermark/last_swept_at corrupted: %+v", convAfter)
		}

		// Recall mutation bypasses cache and emits message.updated.
		recalled := baseMsg
		recalled.VersionMS += 1000
		recalled.Ext = map[string]string{"k1": "v1", "k2": "v2", "s:is_recalled": "true", "s:recall_uid": "2000"}
		fc.pages[convID] = []douyin.RawMessage{recalled}
		nowMS += 5000
		if _, err := eng.catchUpConversationHead(ctx, *convAfter, true, true, false, nil); err != nil {
			t.Fatal(err)
		}
		if eng.normalizedCount.Load() != normCount+1 {
			t.Fatalf("recalled msg did not re-normalize")
		}
		if m, _ := st.GetMessage(ctx, convID, "msg-1"); !m.IsRecalled {
			t.Fatalf("expected recalled in DB")
		}
		if ids := emittedMsgIDs(em, "message.updated"); len(ids) != 1 || ids[0] != "msg-1" {
			t.Fatalf("expected message.updated for msg-1, got %v", ids)
		}
	})

	t.Run("oversized_batch_respects_cap", func(t *testing.T) {
		eng := NewEngine(Config{})
		const total = maxCommittedFingerprints + 1
		batch := make([]committedFPItem, total)
		for i := 0; i < total; i++ {
			var fp [32]byte
			fp[0], fp[1], fp[2] = byte(i), byte(i>>8), byte(i>>16)
			batch[i] = committedFPItem{serverID: fmt.Sprintf("msg_%06d", i), fp: fp}
		}
		eng.recordCommittedFingerprints("conv_huge", batch, nil)
		eng.fpMu.Lock()
		count, actualLen := eng.fpCount, len(eng.committedFPs["conv_huge"])
		eng.fpMu.Unlock()
		if count > maxCommittedFingerprints || actualLen > maxCommittedFingerprints {
			t.Fatalf("fingerprint cache exceeded cap %d: count=%d len=%d", maxCommittedFingerprints, count, actualLen)
		}
		if last := batch[total-1]; !eng.hasCommittedFingerprint("conv_huge", last.serverID, last.fp) {
			t.Fatalf("expected newest entry retained")
		}
	})

	for _, tc := range []struct {
		name, trigger string
	}{
		{"media_insert_abort_heals", `CREATE TRIGGER fail_media BEFORE INSERT ON media_assets BEGIN SELECT RAISE(ABORT, 'fail ins'); END;`},
		{"media_update_abort_heals", `CREATE TRIGGER fail_media BEFORE UPDATE ON media_assets BEGIN SELECT RAISE(ABORT, 'fail upd'); END;`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, convID := newDiskStoreWithDM(t, tc.name+".db")
			imgURL := "https://p3-sign.douyinpic.com/img_heal.jpg?x-signature=sig1"
			fc := &benchFakeClient{pages: map[string][]douyin.RawMessage{convID: {makeEncryptedImgRaw(convID, "img-1", imgURL, 1700000001000)}}}
			eng := NewEngine(Config{Client: fc, Store: st, Now: func() time.Time { return time.UnixMilli(1700000010000).UTC() }})
			conv, _ := st.GetConversation(ctx, convID)

			_, _ = st.DB().ExecContext(ctx, tc.trigger)
			if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
				t.Fatal(err)
			}
			_, _ = st.DB().ExecContext(ctx, `DROP TRIGGER fail_media`)
			if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
				t.Fatal(err)
			}
			gotMsg, _ := st.GetMessage(ctx, convID, "img-1")
			fileID, _ := extractFirstMediaFileID(t, gotMsg.MediaJSON)
			if asset, err := st.GetMediaAsset(ctx, fileID); err != nil || asset.OriginURL != imgURL {
				t.Fatalf("expected healed media_asset %q, got %+v err=%v", imgURL, asset, err)
			}
		})
	}

	t.Run("stale_fingerprint_evicted_on_aba_media_failure", func(t *testing.T) {
		ctx := context.Background()
		st, convID := newDiskStoreWithDM(t, "m2a.db")
		msgA := makeEncryptedImgRaw(convID, "img-aba", "https://p3-sign.douyinpic.com/a.jpg?x-signature=sigA", 1700000001000)
		msgB := makeEncryptedImgRaw(convID, "img-aba", "https://p3-sign.douyinpic.com/b.jpg?x-signature=sigB", 1700000001000)
		fc := &benchFakeClient{pages: map[string][]douyin.RawMessage{convID: {msgA}}}
		eng := NewEngine(Config{Client: fc, Store: st, Now: func() time.Time { return time.UnixMilli(1700000010000).UTC() }})
		conv, _ := st.GetConversation(ctx, convID)

		if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
			t.Fatalf("pass 1 (A): %v", err)
		}
		gotA, err := st.GetMessage(ctx, convID, "img-aba")
		if err != nil {
			t.Fatal(err)
		}
		_, origURLA := extractFirstMediaFileID(t, gotA.MediaJSON)

		if _, err := st.DB().ExecContext(ctx, `CREATE TRIGGER fail_ins BEFORE INSERT ON media_assets BEGIN SELECT RAISE(ABORT, 'fail'); END;`); err != nil {
			t.Fatal(err)
		}
		fc.pages[convID] = []douyin.RawMessage{msgB}
		if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
			t.Fatalf("pass 2 (B with media fail): %v", err)
		}
		gotB, err := st.GetMessage(ctx, convID, "img-aba")
		if err != nil {
			t.Fatal(err)
		}
		failedFileID, failedURLB := extractFirstMediaFileID(t, gotB.MediaJSON)
		if failedURLB == origURLA {
			t.Fatalf("M2a: expected pass 2 message row to merge B's fallback media URL, still got %q", origURLA)
		}
		if _, err := st.GetMediaAsset(ctx, failedFileID); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("M2a: expected trigger to abort B's media_assets insert (ErrNotFound), got err=%v", err)
		}
		if _, err := st.DB().ExecContext(ctx, `DROP TRIGGER fail_ins`); err != nil {
			t.Fatal(err)
		}

		fc.pages[convID] = []douyin.RawMessage{msgA}
		if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
			t.Fatalf("pass 3 (A heal): %v", err)
		}
		gotHealed, err := st.GetMessage(ctx, convID, "img-aba")
		if err != nil {
			t.Fatal(err)
		}
		fileID, healedURL := extractFirstMediaFileID(t, gotHealed.MediaJSON)
		if healedURL != origURLA {
			t.Fatalf("M2a: expected healed URL %q, got %q", origURLA, healedURL)
		}
		if _, err := st.GetMediaAsset(ctx, fileID); err != nil {
			t.Fatalf("M2a: missing media_asset %q: %v", fileID, err)
		}
	})

	t.Run("mp4_promotion_preserved_on_sweep_and_media_update_abort", func(t *testing.T) {
		ctx := context.Background()
		st, convID := newDiskStoreWithDM(t, "m2b.db")
		urlV1 := "https://p3-sign.douyinpic.com/live.jpg?x-signature=v1"
		urlV2 := "https://p3-sign.douyinpic.com/live.jpg?x-signature=v2"
		fc := &benchFakeClient{pages: map[string][]douyin.RawMessage{convID: {makeEncryptedImgRaw(convID, "mp4-1", urlV1, 1700000001000)}}}
		eng := NewEngine(Config{Client: fc, Store: st, Now: func() time.Time { return time.UnixMilli(1700000010000).UTC() }})
		conv, _ := st.GetConversation(ctx, convID)

		if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
			t.Fatalf("initial ingest: %v", err)
		}
		msg1, err := st.GetMessage(ctx, convID, "mp4-1")
		if err != nil {
			t.Fatal(err)
		}
		fileID, _ := extractFirstMediaFileID(t, msg1.MediaJSON)
		if err := st.UpdateMediaAssetStatus(ctx, fileID, store.MediaAssetUpdate{Status: "cached", LocalPath: "/tmp/" + fileID + ".mp4", MIMEType: "video/mp4", Ext: "mp4", SizeBytes: 1024}); err != nil {
			t.Fatal(err)
		}
		if err := st.PromoteMediaAssetToVideo(ctx, fileID); err != nil {
			t.Fatal(err)
		}

		// Signature rotation while BEFORE UPDATE on media_assets aborts must keep video/.mp4.
		if _, err := st.DB().ExecContext(ctx, `CREATE TRIGGER fail_upd BEFORE UPDATE ON media_assets BEGIN SELECT RAISE(ABORT, 'fail'); END;`); err != nil {
			t.Fatal(err)
		}
		fc.pages[convID] = []douyin.RawMessage{makeEncryptedImgRaw(convID, "mp4-1", urlV2, 1700000001000)}
		if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
			t.Fatalf("rotated rescan with media UPDATE abort: %v", err)
		}
		if a, err := st.GetMediaAsset(ctx, fileID); err != nil || a.OriginURL != urlV1 {
			t.Fatalf("M2b: expected trigger to abort media_assets UPDATE (keep %q), got %+v err=%v", urlV1, a, err)
		}
		if m, err := st.GetMessage(ctx, convID, "mp4-1"); err != nil || m.MsgType != model.MessageTypeVideo || !strings.Contains(m.MediaJSON, "media://"+fileID+".mp4") {
			t.Fatalf("M2b: downgraded during media UPDATE abort: type=%q media=%s err=%v", m.MsgType, m.MediaJSON, err)
		}

		// Healing rescan updates origin_url to urlV2 while preserving video/.mp4.
		if _, err := st.DB().ExecContext(ctx, `DROP TRIGGER fail_upd`); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.catchUpConversationHead(ctx, *conv, false, false, false, nil); err != nil {
			t.Fatalf("healing rescan: %v", err)
		}
		if a, err := st.GetMediaAsset(ctx, fileID); err != nil || a.OriginURL != urlV2 || a.Kind != "video" || a.Ext != "mp4" {
			t.Fatalf("M2b: unexpected healed asset: %+v err=%v", a, err)
		}
		if m, err := st.GetMessage(ctx, convID, "mp4-1"); err != nil || m.MsgType != model.MessageTypeVideo || !strings.Contains(m.MediaJSON, "media://"+fileID+".mp4") {
			t.Fatalf("M2b: video/.mp4 not preserved after heal: type=%q media=%s err=%v", m.MsgType, m.MediaJSON, err)
		}
	})

	t.Run("authoritative_group_delta_preserves_merged_members", func(t *testing.T) {
		ctx := context.Background()
		st, _ := store.OpenMemory()
		defer st.Close()

		fc := newFakeClient()
		grpID := "group:rc_protect"
		_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{{
			ConvID: grpID, ShortID: 99, ConvType: 2, Name: "OldName", OwnerUID: "1001",
			ParticipantUIDs: []string{"1001", "2002"}, MemberCount: 2, MembersPartial: false, MetaSyncedAt: 1,
		}})
		fc.convInfos[grpID] = douyin.ConversationInfo{
			ConvID: grpID, ShortID: 99, ConvType: 2, MemberCount: 3, MembersHasMore: true, MembersPartial: true,
			Participants: []douyin.Participant{{UID: "1001", SecUID: "sec_self"}},
			CoreInfo:     douyin.ConversationCoreInfo{Name: "NewName", OwnerUID: "1001"},
		}
		capEm := &capturingGroupEmitter{}
		eng := NewEngine(Config{Store: st, Client: fc, Auth: setupAuthManager(t), Emitter: capEm})
		if err := eng.fetchAndStoreMetaAndUsers(ctx, []douyin.ConversationInfoReq{{ConvID: grpID, ShortID: 99, ConvType: 2}}, nil); err != nil {
			t.Fatal(err)
		}
		if len(capEm.groups) != 1 || len(capEm.groups[0].ParticipantUIDs) != 2 || capEm.groups[0].MembersPartial {
			t.Fatalf("M6: delta must carry authoritative merged members [1001,2002] & partial=false, got %+v", capEm.groups)
		}
		seqBefore, _ := st.GetDirectorySeq(ctx)
		seqAfter, changed, err := st.UpsertConversationMeta(ctx, []store.Conversation{{
			ConvID: grpID, ShortID: 99, ConvType: 2, Name: "NewName", OwnerUID: "1001",
			ParticipantUIDs: []string{"1001", "2002"}, MemberCount: 4, MembersPartial: false, MetaSyncedAt: 2,
		}})
		if err != nil || !changed || seqAfter != seqBefore+1 {
			t.Fatalf("M6: memberCount change must bump directory_seq: %d -> %d changed=%t err=%v", seqBefore, seqAfter, changed, err)
		}

		// Also check direct JSON image promotion survives SweepOnce.
		dmID := "0:1:1001:2002"
		imgContent, _ := json.Marshal(map[string]any{"aweType": 2702, "url": map[string]any{"url_list": []string{"https://p3-pc.douyinpic.com/e.enc"}}, "skey": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"})
		_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{{ConvID: dmID, ShortID: 77, ConvType: 1, PeerUID: "2002", MetaSyncedAt: 1}})
		fc.convMessages[dmID] = []douyin.RawMessage{{ConvID: dmID, ConvType: 1, ShortID: 77, ServerID: "img_mp4_1", CreatedAtUS: 1700000001000000, TimestampMS: 1700000001000, VersionMS: 1700000001000, TypeCode: 7, SenderUID: "2002", SenderSecUID: "sec_2002", RawContent: string(imgContent), Visible: true}}
		_, _ = eng.SweepOnce(ctx)
		m0, _ := st.GetMessage(ctx, dmID, "img_mp4_1")
		fid, _ := extractFirstMediaFileID(t, m0.MediaJSON)
		_ = st.UpdateMediaAssetStatus(ctx, fid, store.MediaAssetUpdate{Status: "cached", LocalPath: "/tmp/p.mp4", MIMEType: "video/mp4", Ext: "mp4", SizeBytes: 100})
		_ = st.PromoteMediaAssetToVideo(ctx, fid)
		_ = st.UpdateLastSweptAt(ctx, dmID, 0)
		_, _ = eng.SweepOnce(ctx)
		if m1, _ := st.GetMessage(ctx, dmID, "img_mp4_1"); m1.MsgType != "video" {
			t.Fatalf("SweepOnce rolled back MP4 promotion: %+v", m1)
		}
	})
}

type capturingGroupEmitter struct {
	fakeEmitter
	groups []store.Conversation
}

func (c *capturingGroupEmitter) EmitDirectoryChanged(_ context.Context, _ int64, _ []store.User, groups []store.Conversation) error {
	c.groups = append(c.groups, groups...)
	return nil
}
