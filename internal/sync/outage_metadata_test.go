package sync

import (
	"context"
	"errors"
	"fmt"
	"slices"
	stdsync "sync"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
)

type hook610Client struct {
	*fakeClient
	mu        stdsync.Mutex
	callsByID map[string]int
	failFn    func([]douyin.ConversationInfoReq) error
}

func (c *hook610Client) GetConversationInfoList(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error) {
	c.mu.Lock()
	if c.callsByID == nil {
		c.callsByID = make(map[string]int)
	}
	for _, r := range reqs {
		c.callsByID[r.ConvID]++
	}
	fn := c.failFn
	c.mu.Unlock()
	if fn != nil {
		if err := fn(reqs); err != nil {
			return nil, err
		}
	}
	return c.fakeClient.GetConversationInfoList(ctx, reqs)
}

func (c *hook610Client) count(convID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.callsByID[convID]
}

func TestSyncIntervalsAndFastCheck(t *testing.T) {
	if DefaultPollInterval != 5*time.Second || MinPollInterval != 2*time.Second || DefaultActiveSweepInterval != 60*time.Second {
		t.Fatalf("unexpected defaults: poll=%v min=%v sweep=%v", DefaultPollInterval, MinPollInterval, DefaultActiveSweepInterval)
	}

	t.Run("cursor_advance_empty_signals_emits_immediately_and_skips_unchanged", func(t *testing.T) {
		t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		h := newSyncHarness(t, t0, func(c *Config) { c.Auth = nil })
		h.fc.convInfos[testDMConv] = douyin.ConversationInfo{ConvID: testDMConv, ShortID: 101, ConvType: 1}
		h.seedSingleDM(testDMConv, 101, "m1", t0.Add(-time.Minute).UnixMilli())
		h.bootstrap()
		h.fc.conv301Calls = nil

		// Unchanged NextCursor -> 0 cmd=301 calls.
		h.Advance(5 * time.Second)
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{NextCursor: 10}
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		if len(h.fc.conv301Calls) != 0 {
			t.Fatalf("expected 0 cmd=301 calls on unchanged cursor, got %d", len(h.fc.conv301Calls))
		}

		// Cursor advances 10 -> 15 with empty signals -> fast-check fetches m2 & emits immediately.
		h.Advance(5 * time.Second)
		m2 := makeRawTextMsg(testDMConv, 1, 101, "m2", "2002", "sec_2002", h.Now().Add(-time.Second).UnixMilli(), "near realtime")
		h.fc.convMessages[testDMConv] = append([]douyin.RawMessage{m2}, h.fc.convMessages[testDMConv]...)
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{NextCursor: 15}
		res, err := h.eng.PollOnce(h.ctx)
		if err != nil || len(h.fc.conv301Calls) != 1 || res.MessagesInserted != 1 {
			t.Fatalf("fast check failed: res=%+v calls=%d err=%v", res, len(h.fc.conv301Calls), err)
		}
		if ids := emittedMsgIDs(h.em, "message.created"); len(ids) != 1 || ids[0] != "m2" {
			t.Fatalf("expected immediate message.created for m2, got %v", ids)
		}

		// Repeat <3s later skips just-swept conv.
		h.Advance(2 * time.Second)
		h.fc.conv301Calls = nil
		h.fc.inboxPages[2][15] = &douyin.GetByUserResponse{NextCursor: 18}
		if _, err := h.eng.PollOnce(h.ctx); err != nil || len(h.fc.conv301Calls) != 0 {
			t.Fatalf("expected 0 calls within 3s window, got %d err=%v", len(h.fc.conv301Calls), err)
		}
	})

	t.Run("bounded_top10_active_and_disabled_on_long_outage", func(t *testing.T) {
		t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		h := newSyncHarness(t, t0, func(c *Config) { c.Auth = nil })
		var initSignals []douyin.RawMessage
		for i := 1; i <= 12; i++ {
			cid := fmt.Sprintf("0:1:1001:30%02d", i)
			sig := makeRawTextMsg(cid, 1, uint64(200+i), fmt.Sprintf("init_%02d", i), fmt.Sprintf("30%02d", i), "", t0.Add(-time.Duration(13-i)*time.Minute).UnixMilli(), "hi")
			initSignals = append(initSignals, sig)
			h.fc.convInfos[cid] = douyin.ConversationInfo{ConvID: cid, ShortID: uint64(200 + i), ConvType: 1}
			h.fc.convMessages[cid] = []douyin.RawMessage{sig}
		}
		oldCID := "0:1:1001:9999"
		oldSig := makeRawTextMsg(oldCID, 1, 999, "init_old", "9999", "", t0.Add(-10*24*time.Hour).UnixMilli(), "ancient")
		initSignals = append(initSignals, oldSig)
		h.fc.convInfos[oldCID] = douyin.ConversationInfo{ConvID: oldCID, ShortID: 999, ConvType: 1}
		h.fc.convMessages[oldCID] = []douyin.RawMessage{oldSig}
		h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{1: {Signals: initSignals, NextCursor: 100}}
		h.bootstrap()

		h.fc.conv301Calls = nil
		h.Advance(5 * time.Second)
		h.fc.inboxPages[2][100] = &douyin.GetByUserResponse{NextCursor: 105}
		if _, err := h.eng.PollOnce(h.ctx); err != nil || len(h.fc.conv301Calls) != 10 {
			t.Fatalf("expected 10 bounded fast-check calls, got %d err=%v", len(h.fc.conv301Calls), err)
		}
		for _, c := range h.fc.conv301Calls {
			if c.ConvID == oldCID || c.ConvID == "0:1:1001:3001" || c.ConvID == "0:1:1001:3002" {
				t.Fatalf("unexpected non-top-10 conv checked: %s", c.ConvID)
			}
		}

		// Long outage (>10m): 0 fast-check calls.
		h.Advance(15 * time.Minute)
		h.fc.conv301Calls = nil
		h.fc.inboxPages[2][105] = &douyin.GetByUserResponse{NextCursor: 110}
		if _, err := h.eng.PollOnce(h.ctx); err != nil || len(h.fc.conv301Calls) != 0 {
			t.Fatalf("expected 0 fast-check calls during outage, got %d err=%v", len(h.fc.conv301Calls), err)
		}
	})
}

func TestOutageAndBootstrapSuppression(t *testing.T) {
	t.Run("online_cold_conv_emits_only_new_and_empty_conv_emits_first", func(t *testing.T) {
		t0 := time.UnixMilli(1700000000000)
		h := newSyncHarness(t, t0, func(c *Config) { c.OutageThreshold = 10 * time.Minute })
		emptyConv, coldConv := "0:1:1001:4004", "0:2:900900"
		h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{
				makeRawTextMsg(testDMConv, 1, 100, "s_init", "2002", "sec_2002", t0.UnixMilli()-1000, "hi"),
				makeRawTextMsg(emptyConv, 1, 404, "s_empty", "4004", "sec_4004", t0.UnixMilli()-1000, ""),
			}, NextCursor: 10},
		}
		h.fc.convMessages[testDMConv] = []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "m_init", "2002", "sec_2002", t0.UnixMilli()-1000, "hi")}
		h.fc.convMessages[emptyConv] = nil
		h.bootstrap()

		if c, _ := h.st.GetConversation(h.ctx, emptyConv); c.HeadCoveredTimeMS != 0 || c.LastSweptAt == 0 {
			t.Fatalf("expected empty window head=0 swept>0, got %+v", c)
		}

		// Cold group wakes up with 2 live msgs + 30 60-day-old msgs; emptyConv gets first live msg.
		h.Advance(30 * time.Second)
		newTS, skewTS, oldBase := t0.Add(25*time.Second).UnixMilli(), t0.Add(-90*time.Second).UnixMilli(), t0.Add(-60*24*time.Hour).UnixMilli()
		coldMsgs := []douyin.RawMessage{
			makeRawTextMsg(coldConv, 2, 900900, "m_new_live", "3003", "sec_3003", newTS, "brand new"),
			makeRawTextMsg(coldConv, 2, 900900, "m_new_skew", "3003", "sec_3003", skewTS, "skew"),
		}
		for i := 0; i < 30; i++ {
			coldMsgs = append(coldMsgs, makeRawTextMsg(coldConv, 2, 900900, fmt.Sprintf("m_old_%02d", i), "3003", "sec_3003", oldBase-int64(i)*1000, "old"))
		}
		h.fc.convMessages[coldConv] = coldMsgs
		h.fc.convInfos[coldConv] = douyin.ConversationInfo{ConvID: coldConv, ShortID: 900900, ConvType: 2, CoreInfo: douyin.ConversationCoreInfo{Name: "Cold Group", OwnerUID: "3003"}, Participants: []douyin.Participant{{UID: "1001"}, {UID: "3003"}}, MemberCount: 2}
		h.fc.convMessages[emptyConv] = []douyin.RawMessage{makeRawTextMsg(emptyConv, 1, 404, "m_first_in_empty", "4004", "sec_4004", newTS, "first")}
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals: []douyin.RawMessage{
				makeRawTextMsg(coldConv, 2, 900900, "s_cold", "3003", "sec_3003", newTS, "new"),
				makeRawTextMsg(emptyConv, 1, 404, "s_first", "4004", "sec_4004", newTS, "first"),
			},
			NextCursor: 20,
		}
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		if stats, _ := h.st.Stats(h.ctx); stats.Messages != 34 {
			t.Fatalf("expected 34 persisted messages, got %d", stats.Messages)
		}
		got := emittedMsgIDs(h.em, "message.created")
		slices.Sort(got)
		if want := []string{"m_first_in_empty", "m_new_live", "m_new_skew"}; !slices.Equal(got, want) {
			t.Fatalf("expected only live messages emitted %v, got %v", want, got)
		}
	})

	t.Run("long_outage_multi_round_and_backoff_skipped_sweep", func(t *testing.T) {
		h := newSyncHarness(t, time.UnixMilli(1700000010000), func(c *Config) {
			c.PollInterval, c.ActiveSweepInterval, c.DegradedInitialBackoff, c.OutageThreshold, c.HeadCatchUpMaxPages =
				15*time.Second, time.Minute, 10*time.Second, 10*time.Minute, 50
		})
		h.seedSingleDM(testDMConv, 100, "m00001", 1700000001000)
		_ = h.eng.stepLoop(h.ctx)
		h.em.reset()

		// 15-min outage, m00002 only in 301, sweep fails twice (10s -> 20s) while poll runs at t+15s.
		h.Advance(15 * time.Minute)
		h.fc.convMessages[testDMConv] = append([]douyin.RawMessage{
			makeRawTextMsg(testDMConv, 1, 100, "m00002", "2002", "sec_2002", 1700000900000, "outage 301"),
		}, h.fc.convMessages[testDMConv]...)
		h.fc.convErr = douyin.ErrDegraded
		_ = h.eng.stepLoop(h.ctx)
		h.Advance(10 * time.Second)
		_ = h.eng.stepLoop(h.ctx)
		h.Advance(5 * time.Second)
		_ = h.eng.stepLoop(h.ctx) // poll ok, sweep skipped by backoff -> MUST keep outageRecovering!

		h.fc.convErr = nil
		h.Advance(15 * time.Second)
		_ = h.eng.stepLoop(h.ctx)
		if _, err := h.st.GetMessage(h.ctx, testDMConv, "m00002"); err != nil {
			t.Fatalf("expected m00002 persisted: %v", err)
		}
		if ids := emittedMsgIDs(h.em, "message.created"); len(ids) != 0 {
			t.Fatalf("outage recovery leaked message.created: %v", ids)
		}

		// Multi-round 5001-message outage across 3 rounds -> ZERO message.created.
		h.Advance(15 * time.Minute)
		h.fc.convMessages[testDMConv] = makeRawBurst(testDMConv, 100, 5002, 1700000000000)
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals:    []douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "s2", "2002", "sec_2002", 1700005002000, "burst")},
			NextCursor: 20,
		}
		for round := 0; round < 3; round++ {
			_ = h.eng.stepLoop(h.ctx)
			h.Advance(15 * time.Second)
		}
		if c, _ := h.st.GetConversation(h.ctx, testDMConv); c.HeadDirty || c.HeadCoveredServerID != "m05002" {
			t.Fatalf("multi-round outage catch-up incomplete: %+v", c)
		}
		if ids := emittedMsgIDs(h.em, "message.created"); len(ids) != 0 {
			t.Fatalf("multi-round outage emitted message.created: %v", ids)
		}
	})

	t.Run("incomplete_bootstrap_retry_and_sweep_suppress_created", func(t *testing.T) {
		// Bootstrap fails on 301 -> recovery emits 0 message.created.
		h1 := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
		h1.seedSingleDM(testDMConv, 100, "m00001", 1700000001000)
		h1.fc.convErr = douyin.ErrDegraded
		if _, err := h1.eng.PollOnce(h1.ctx); err == nil {
			t.Fatal("expected bootstrap 301 failure")
		}
		h1.em.reset()
		h1.fc.convErr = nil
		h1.Advance(time.Minute)
		if _, err := h1.eng.PollOnce(h1.ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := h1.st.GetMessage(h1.ctx, testDMConv, "m00001"); err != nil || len(emittedMsgIDs(h1.em, "message.created")) != 0 {
			t.Fatalf("bootstrap 301 recovery failed: err=%v created=%v", err, emittedMsgIDs(h1.em, "message.created"))
		}

		// Bootstrap fails on 610 -> stepLoop SweepOnce in same cycle emits 0 message.created, then next poll recovers meta!
		grpID := "group:boot_610_fail"
		fail610 := true
		h2 := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
		h2.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{makeRawTextMsg(grpID, 2, 555, "s1", "2002", "sec_2002", 1700000001000, "hi")}, NextCursor: 10},
		}
		h2.fc.convInfos[grpID] = douyin.ConversationInfo{
			ConvID: grpID, ShortID: 555, ConvType: 2, MemberCount: 2,
			Participants: []douyin.Participant{{UID: "1001", SecUID: "sec_self"}, {UID: "2002", SecUID: "sec_2002"}},
			CoreInfo:     douyin.ConversationCoreInfo{Name: "Recovered Group", OwnerUID: "1001"},
		}
		h2.fc.users["sec_2002"] = douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}
		h2.fc.convMessages[grpID] = []douyin.RawMessage{makeRawTextMsg(grpID, 2, 555, "m_boot", "2002", "sec_2002", 1700000001000, "hist")}
		c610 := &hook610Client{fakeClient: h2.fc, failFn: func([]douyin.ConversationInfoReq) error {
			if fail610 {
				return errors.New("temp 610 fail")
			}
			return nil
		}}
		h2.eng = NewEngine(Config{Store: h2.st, Client: c610, Auth: h2.auth, Emitter: h2.em, Now: h2.Now})
		_ = h2.eng.stepLoop(h2.ctx)
		if ids := emittedMsgIDs(h2.em, "message.created"); len(ids) != 0 {
			t.Fatalf("SweepOnce during incomplete bootstrap emitted message.created: %v", ids)
		}
		fail610 = false
		h2.Advance(time.Minute)
		if _, err := h2.eng.PollOnce(h2.ctx); err != nil {
			t.Fatal(err)
		}
		if c, _ := h2.st.GetConversation(h2.ctx, grpID); c.Name != "Recovered Group" || len(c.ParticipantUIDs) != 2 || c.MetaSyncedAt == 0 {
			t.Fatalf("group metadata not recovered: %+v", c)
		}
		if _, err := h2.st.GetUser(h2.ctx, "2002"); err != nil {
			t.Fatalf("user 2002 not recovered: %v", err)
		}
	})
}

func TestDecoupledBackoffAndMetadataRefresh(t *testing.T) {
	t.Run("cmd200_degraded_still_sweeps_and_301_backoff_grows", func(t *testing.T) {
		h := newSyncHarness(t, time.UnixMilli(1700000010000), func(c *Config) {
			c.PollInterval, c.ActiveSweepInterval, c.DegradedInitialBackoff, c.DegradedMaxBackoff =
				15*time.Second, 90*time.Second, 10*time.Second, 5*time.Minute
		})
		h.seedSingleDM(testDMConv, 100, "m001", 1700000001000)
		h.bootstrap()

		h.Advance(2 * time.Minute)
		h.fc.inboxErr = douyin.ErrDegraded
		h.fc.convMessages[testDMConv] = append([]douyin.RawMessage{makeRawTextMsg(testDMConv, 1, 100, "m002_sweep", "2002", "sec_2002", 1700000090000, "swept")}, h.fc.convMessages[testDMConv]...)
		_ = h.eng.stepLoop(h.ctx)
		if _, err := h.st.GetMessage(h.ctx, testDMConv, "m002_sweep"); err != nil {
			t.Fatalf("sweep blocked by cmd=200 degraded: %v", err)
		}

		h.fc.inboxErr = nil
		h.fc.convErr = douyin.ErrDegraded
		h.Advance(2 * time.Minute)
		_ = h.eng.stepLoop(h.ctx)
		if got := h.eng.SweepBackoff(); got != 10*time.Second {
			t.Fatalf("1st 301 fail backoff=%v want 10s", got)
		}
		h.Advance(2 * time.Minute)
		_ = h.eng.stepLoop(h.ctx)
		if got := h.eng.SweepBackoff(); got != 20*time.Second {
			t.Fatalf("2nd 301 fail backoff=%v want 20s", got)
		}
	})

	t.Run("cmd610_omitted_no_spin_single_conv_isolation_user_retry_and_24h_group_refresh", func(t *testing.T) {
		t0 := time.UnixMilli(1700000000000)
		missingConv, groupID, failGrp := "0:2:888777", "0:2:777666", "group:failing_610"
		h := newSyncHarness(t, t0, nil)
		h.fc.convInfos[groupID] = douyin.ConversationInfo{
			ConvID: groupID, ShortID: 777666, ConvType: 2, MemberCount: 2,
			CoreInfo:     douyin.ConversationCoreInfo{Name: "Old Group", OwnerUID: "1001"},
			Participants: []douyin.Participant{{UID: "1001", SecUID: "sec_1001"}, {UID: "2002", SecUID: "sec_2002"}},
		}
		h.fc.users["sec_2002"] = douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}
		h.fc.users["sec_3003"] = douyin.UserProfile{UID: "3003", SecUID: "sec_3003", Nickname: "Bob"}
		h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{
				makeRawTextMsg(missingConv, 2, 888777, "s_miss", "2002", "sec_2002", t0.UnixMilli()-1000, "m"),
				makeRawTextMsg(groupID, 2, 777666, "s_grp", "2002", "sec_2002", t0.UnixMilli()-1000, "g"),
			}, NextCursor: 10},
		}
		h.fc.convMessages[missingConv] = []douyin.RawMessage{makeRawTextMsg(missingConv, 2, 888777, "m_miss", "2002", "sec_2002", t0.UnixMilli()-1000, "m")}
		h.fc.convMessages[groupID] = []douyin.RawMessage{makeRawTextMsg(groupID, 2, 777666, "m_grp", "2002", "sec_2002", t0.UnixMilli()-1000, "g")}

		c610 := &hook610Client{fakeClient: h.fc, failFn: func(reqs []douyin.ConversationInfoReq) error {
			for _, r := range reqs {
				if r.ConvID == failGrp {
					return douyin.ErrDegraded
				}
			}
			return nil
		}}
		h.eng = NewEngine(Config{Store: h.st, Client: c610, Auth: h.auth, Emitter: h.em, ActiveSweepInterval: 90 * time.Second, IdleSweepInterval: 24 * time.Hour, Now: h.Now})
		h.bootstrap()
		if c610.count(missingConv) != 1 || c610.count(groupID) != 1 {
			t.Fatalf("expected 1 bootstrap 610 call each, got miss=%d grp=%d", c610.count(missingConv), c610.count(groupID))
		}

		// Omitted conv does not spin across 5 poll+sweep cycles.
		for i := 0; i < 5; i++ {
			h.Advance(15 * time.Second)
			_, _ = h.eng.PollOnce(h.ctx)
			_, _ = h.eng.SweepOnce(h.ctx)
		}
		if c610.count(missingConv) != 1 {
			t.Fatalf("omitted conv spun 610: count=%d", c610.count(missingConv))
		}

		// Failing failGrp cmd=610 does not block groupID cmd=301 sync.
		failActive := true
		c610.mu.Lock()
		c610.failFn = func(reqs []douyin.ConversationInfoReq) error {
			if !failActive {
				return nil
			}
			for _, r := range reqs {
				if r.ConvID == failGrp {
					return douyin.ErrDegraded
				}
			}
			return nil
		}
		c610.mu.Unlock()
		h.fc.inboxPages[2][10] = &douyin.GetByUserResponse{
			Signals:    []douyin.RawMessage{makeRawTextMsg(failGrp, 2, 200, "sf1", "3003", "sec_3003", h.Now().UnixMilli(), "b1")},
			NextCursor: 20,
		}
		h.fc.convMessages[groupID] = append([]douyin.RawMessage{makeRawTextMsg(groupID, 2, 777666, "m_grp_unblocked", "2002", "sec_2002", h.Now().UnixMilli(), "ok")}, h.fc.convMessages[groupID]...)
		h.Advance(2 * time.Minute)
		_ = h.eng.stepLoop(h.ctx)
		if _, err := h.st.GetMessage(h.ctx, groupID, "m_grp_unblocked"); err != nil {
			t.Fatalf("failing group 610 blocked unrelated 301 sync: %v", err)
		}
		failActive = false

		// Rename group + add Bob; 2h later not yet refreshed; 24h+1m refreshes & emits sync.delta.
		h.fc.convInfos[groupID] = douyin.ConversationInfo{
			ConvID: groupID, ShortID: 777666, ConvType: 2, MemberCount: 3,
			CoreInfo:     douyin.ConversationCoreInfo{Name: "Renamed Group", OwnerUID: "1001"},
			Participants: []douyin.Participant{{UID: "1001", SecUID: "sec_1001"}, {UID: "2002", SecUID: "sec_2002"}, {UID: "3003", SecUID: "sec_3003"}},
		}
		h.Advance(2 * time.Hour)
		_, _ = h.eng.SweepOnce(h.ctx)
		if c610.count(groupID) != 1 {
			t.Fatalf("unexpected 610 refresh before 24h: %d", c610.count(groupID))
		}
		h.Advance(22*time.Hour + time.Minute)
		_, _ = h.eng.SweepOnce(h.ctx)
		if c610.count(groupID) != 2 {
			t.Fatalf("expected 610 refresh after 24h: %d", c610.count(groupID))
		}
		if grp, _ := h.st.GetConversation(h.ctx, groupID); grp.Name != "Renamed Group" || !slices.Contains(grp.ParticipantUIDs, "3003") {
			t.Fatalf("group metadata not updated: %+v", grp)
		}
		if _, err := h.st.GetUser(h.ctx, "3003"); err != nil {
			t.Fatalf("user 3003 not enriched: %v", err)
		}
		var gotDelta bool
		for _, ev := range h.em.snapshot() {
			if ev.Kind == "sync.delta" {
				gotDelta = true
			}
		}
		if !gotDelta {
			t.Fatalf("expected sync.delta after 24h refresh")
		}
	})

	t.Run("user_info_failure_keeps_meta_unsynced_for_retry", func(t *testing.T) {
		h := newSyncHarness(t, time.UnixMilli(1700000010000), nil)
		grpID := "group:user_retry"
		h.fc.inboxPages[2] = map[uint64]*douyin.GetByUserResponse{
			1: {Signals: []douyin.RawMessage{makeRawTextMsg(grpID, 2, 300, "s1", "2002", "sec_2002", 1700000001000, "hi")}, NextCursor: 10},
		}
		h.fc.convInfos[grpID] = douyin.ConversationInfo{
			ConvID: grpID, ShortID: 300, ConvType: 2, MemberCount: 2,
			Participants: []douyin.Participant{{UID: "2002", SecUID: "sec_2002"}, {UID: "3003", SecUID: "sec_3003"}},
			CoreInfo:     douyin.ConversationCoreInfo{Name: "RetryUsersGroup", OwnerUID: "2002"},
		}
		h.fc.users["sec_2002"] = douyin.UserProfile{UID: "2002", SecUID: "sec_2002", Nickname: "Alice"}
		h.fc.users["sec_3003"] = douyin.UserProfile{UID: "3003", SecUID: "sec_3003", Nickname: "Charlie"}
		h.fc.convMessages[grpID] = []douyin.RawMessage{makeRawTextMsg(grpID, 2, 300, "m1", "2002", "sec_2002", 1700000001000, "hi")}
		h.fc.userErr = douyin.ErrDegraded
		_, _ = h.eng.PollOnce(h.ctx)

		h.fc.userErr = nil
		h.Advance(time.Minute)
		if _, err := h.eng.PollOnce(h.ctx); err != nil {
			t.Fatal(err)
		}
		if u3, err := h.st.GetUser(h.ctx, "3003"); err != nil || u3.Nickname != "Charlie" {
			t.Fatalf("user 3003 not recovered: %+v err=%v", u3, err)
		}
	})
}
