package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/id"
)

func TestEstimateMessagesHourLocalDayAndCoverageIncomplete(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	cst := time.FixedZone("Asia/Shanghai", 8*3600)
	now := time.Date(2026, 6, 12, 10, 15, 0, 0, cst)
	day10Start := time.Date(2026, 6, 10, 0, 0, 0, 0, cst)
	day10Late := time.Date(2026, 6, 10, 23, 30, 0, 0, cst)  // 2026-06-10 15:30 UTC
	day11Early := time.Date(2026, 6, 11, 0, 30, 0, 0, cst)  // 2026-06-10 16:30 UTC (same UTC day, DIFFERENT local day!)
	day11Early2 := time.Date(2026, 6, 11, 0, 45, 0, 0, cst) // same local hour as day11Early
	day11Noon := time.Date(2026, 6, 11, 12, 0, 0, 0, cst)

	if _, _, err := st.UpsertConversationMeta(ctx, []Conversation{
		{ConvID: "conv_est", ShortID: 99, ConvType: 2, Name: "Est Group"},
	}); err != nil {
		t.Fatalf("seed conv: %v", err)
	}

	exhaustedFalse := false
	if _, err := st.UpsertConversationMessages(ctx, "conv_est", []Message{
		{ServerID: "e1", ConvID: "conv_est", TimestampMS: day10Late.UnixMilli(), MsgType: "text", Visible: true, Content: "晚安"},     // 6 UTF-8 bytes
		{ServerID: "e2", ConvID: "conv_est", TimestampMS: day11Early.UnixMilli(), MsgType: "text", Visible: true, Content: "hello"}, // 5 UTF-8 bytes
		{ServerID: "e3", ConvID: "conv_est", TimestampMS: day11Early2.UnixMilli(), MsgType: "image", Visible: true, Content: "[图片]"},
		{ServerID: "e4_invis", ConvID: "conv_est", TimestampMS: day11Early2.UnixMilli(), MsgType: "text", Visible: false, Content: "hidden"},
		{ServerID: "e5", ConvID: "conv_est", TimestampMS: day11Noon.UnixMilli(), MsgType: "voice", Visible: true, Content: "[语音]"},
	}, CoverageUpdate{
		HeadCoveredServerID: "e5",
		HeadCoveredTimeMS:   now.UnixMilli(),
		UpdateHead:          true,
		OldestCoveredCursor: day10Start.UnixMicro(),
		OldestCoveredTimeMS: day10Start.UnixMilli(),
		UpdateOldest:        true,
		HistoryExhausted:    &exhaustedFalse,
		ClearHeadDirty:      true,
	}); err != nil {
		t.Fatalf("seed messages: %v", err)
	}

	// 1. Coverage incomplete when start precedes oldest_covered_time_ms and history_exhausted=0.
	if _, err := st.EstimateMessages(ctx, EstimateQuery{
		SessionID: "conv_est",
		Start:     "2026-06-09",
		End:       "2026-06-12",
		G:         "day",
		Now:       now,
		Location:  cst,
	}); !errors.Is(err, ErrCoverageIncomplete) {
		t.Fatalf("expected ErrCoverageIncomplete for start < oldest, got %v", err)
	}

	// Omitted Start while history_exhausted=0 must also return ErrCoverageIncomplete.
	if _, err := st.EstimateMessages(ctx, EstimateQuery{
		SessionID: "conv_est",
		G:         "day",
		Now:       now,
		Location:  cst,
	}); !errors.Is(err, ErrCoverageIncomplete) {
		t.Fatalf("expected ErrCoverageIncomplete for open start with history_exhausted=0, got %v", err)
	}

	// 2. Local timezone day aggregation within covered range [2026-06-10, 2026-06-12) in CST (+08:00).
	// Must split 2026-06-10 23:30+08 and 2026-06-11 00:30+08 into two separate CST days, ignoring e4_invis!
	dayEst, err := st.EstimateMessages(ctx, EstimateQuery{
		SessionID: "conv_est",
		Start:     "2026-06-10",
		End:       "2026-06-12",
		G:         "day",
		Now:       now,
		Location:  cst,
	})
	if err != nil {
		t.Fatalf("EstimateMessages day: %v", err)
	}
	if dayEst.G != "day" || len(dayEst.Items) != 2 {
		t.Fatalf("expected 2 local-day buckets, got g=%s items=%+v", dayEst.G, dayEst.Items)
	}
	if !dayEst.Items[0].Start.Equal(day10Start) || dayEst.Items[0].Messages != 1 || dayEst.Items[0].TextBytes != 6 || dayEst.Items[0].Types["text"] != 1 {
		t.Fatalf("unexpected day 2026-06-10 bucket: %+v", dayEst.Items[0])
	}
	day11Start := time.Date(2026, 6, 11, 0, 0, 0, 0, cst)
	if !dayEst.Items[1].Start.Equal(day11Start) || dayEst.Items[1].Messages != 3 || dayEst.Items[1].TextBytes != 5 ||
		dayEst.Items[1].Types["text"] != 1 || dayEst.Items[1].Types["image"] != 1 || dayEst.Items[1].Types["voice"] != 1 {
		t.Fatalf("unexpected day 2026-06-11 bucket: %+v", dayEst.Items[1])
	}
	if dayEst.Total.Messages != 4 || dayEst.Total.TextBytes != 11 ||
		dayEst.Total.Types["text"] != 2 || dayEst.Total.Types["image"] != 1 || dayEst.Total.Types["voice"] != 1 {
		t.Fatalf("unexpected day total: %+v", dayEst.Total)
	}

	// 3. Hour granularity (auto-selected when range < 24h) across 2026-06-10T23:00+08..2026-06-11T13:00+08.
	hourEst, err := st.EstimateMessages(ctx, EstimateQuery{
		SessionID: "conv_est",
		Start:     time.Date(2026, 6, 10, 23, 0, 0, 0, cst).Format(time.RFC3339),
		End:       time.Date(2026, 6, 11, 13, 0, 0, 0, cst).Format(time.RFC3339),
		Now:       now,
		Location:  cst,
	})
	if err != nil {
		t.Fatalf("EstimateMessages hour: %v", err)
	}
	if hourEst.G != "hour" || len(hourEst.Items) != 3 {
		t.Fatalf("expected auto hour granularity with 3 nonempty buckets, got g=%s len=%d", hourEst.G, len(hourEst.Items))
	}
	if hourEst.Items[1].Messages != 2 || hourEst.Items[1].TextBytes != 5 || hourEst.Items[1].Types["text"] != 1 || hourEst.Items[1].Types["image"] != 1 {
		t.Fatalf("unexpected 00:00 hour bucket: %+v", hourEst.Items[1])
	}
	if hourEst.Total.Messages != 4 || hourEst.Total.TextBytes != 11 {
		t.Fatalf("unexpected hour total: %+v", hourEst.Total)
	}

	// 4. After marking history_exhausted=true, omitted Start succeeds from earliest message.
	exhaustedTrue := true
	if _, err := st.UpsertConversationMessages(ctx, "conv_est", nil, CoverageUpdate{HistoryExhausted: &exhaustedTrue}); err != nil {
		t.Fatalf("mark exhausted: %v", err)
	}
	openEst, err := st.EstimateMessages(ctx, EstimateQuery{
		SessionID: "conv_est",
		Now:       now,
		Location:  cst,
	})
	if err != nil {
		t.Fatalf("EstimateMessages open exhausted: %v", err)
	}
	if openEst.G != "day" || openEst.Total.Messages != 4 || openEst.Total.TextBytes != 11 {
		t.Fatalf("unexpected open exhausted estimate: %+v", openEst)
	}

	// 5. Validation errors.
	if _, err := st.EstimateMessages(ctx, EstimateQuery{SessionID: "conv_est", G: "week", Now: now, Location: cst}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for g=week, got %v", err)
	}
	if _, err := st.EstimateMessages(ctx, EstimateQuery{SessionID: "missing_conv", Start: "2026-06-10", Now: now, Location: cst}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing session, got %v", err)
	}
}

func TestMediaAssetsIdempotentEnsureStatusTouchAndLRUEviction(t *testing.T) {
	ctx := context.Background()
	st, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer st.Close()

	// EnsureMediaAsset is idempotent by source_key and generates valid TypeID.
	a1, err := st.EnsureMediaAsset(ctx, MediaAsset{
		SourceKey: "avatar:u1:hash1",
		ConvID:    "c1",
		Kind:      "avatar",
		OriginURL: "https://p3.douyinpic.com/a1.jpg",
		Ext:       "jpg",
		CreatedAt: 1000,
	})
	if err != nil {
		t.Fatalf("EnsureMediaAsset a1: %v", err)
	}
	if !id.ValidTypeID(a1.FileID, "file") {
		t.Fatalf("invalid generated FileID: %q", a1.FileID)
	}
	if a1.Status != "pending" {
		t.Fatalf("expected initial status pending, got %q", a1.Status)
	}

	a1Again, err := st.EnsureMediaAsset(ctx, MediaAsset{
		SourceKey: "avatar:u1:hash1",
		Kind:      "avatar",
	})
	if err != nil {
		t.Fatalf("EnsureMediaAsset a1 again: %v", err)
	}
	if a1Again.FileID != a1.FileID {
		t.Fatalf("EnsureMediaAsset not idempotent: first=%s second=%s", a1.FileID, a1Again.FileID)
	}

	a2, err := st.EnsureMediaAsset(ctx, MediaAsset{SourceKey: "avatar:u2:hash2", Kind: "avatar", CreatedAt: 2000})
	if err != nil {
		t.Fatalf("EnsureMediaAsset a2: %v", err)
	}
	c1, err := st.EnsureMediaAsset(ctx, MediaAsset{SourceKey: "cover:v1", Kind: "cover", CreatedAt: 3000})
	if err != nil {
		t.Fatalf("EnsureMediaAsset c1: %v", err)
	}
	img1, err := st.EnsureMediaAsset(ctx, MediaAsset{SourceKey: "image:m1", Kind: "image", CreatedAt: 500})
	if err != nil {
		t.Fatalf("EnsureMediaAsset img1: %v", err)
	}
	pend1, err := st.EnsureMediaAsset(ctx, MediaAsset{SourceKey: "avatar:pending", Kind: "avatar", CreatedAt: 100})
	if err != nil {
		t.Fatalf("EnsureMediaAsset pend1: %v", err)
	}
	_ = pend1

	// Update statuses to cached with sizes and access times.
	if err := st.UpdateMediaAssetStatus(ctx, a1.FileID, MediaAssetUpdate{
		Status:         "cached",
		LocalPath:      "/tmp/a1.jpg",
		MIMEType:       "image/jpeg",
		Ext:            "jpg",
		SizeBytes:      100,
		SHA256:         "sha_a1",
		LastAccessedAt: 1000,
	}); err != nil {
		t.Fatalf("UpdateMediaAssetStatus a1: %v", err)
	}
	if err := st.UpdateMediaAssetStatus(ctx, a2.FileID, MediaAssetUpdate{
		Status:         "cached",
		LocalPath:      "/tmp/a2.jpg",
		SizeBytes:      100,
		LastAccessedAt: 2000,
	}); err != nil {
		t.Fatalf("UpdateMediaAssetStatus a2: %v", err)
	}
	if err := st.UpdateMediaAssetStatus(ctx, c1.FileID, MediaAssetUpdate{
		Status:         "cached",
		LocalPath:      "/tmp/c1.jpg",
		SizeBytes:      100,
		LastAccessedAt: 3000,
	}); err != nil {
		t.Fatalf("UpdateMediaAssetStatus c1: %v", err)
	}
	if err := st.UpdateMediaAssetStatus(ctx, img1.FileID, MediaAssetUpdate{
		Status:         "cached",
		LocalPath:      "/tmp/img1.jpg",
		SizeBytes:      500,
		LastAccessedAt: 500,
	}); err != nil {
		t.Fatalf("UpdateMediaAssetStatus img1: %v", err)
	}

	gotA1, err := st.GetMediaAsset(ctx, a1.FileID)
	if err != nil || gotA1.Status != "cached" || gotA1.SizeBytes != 100 || gotA1.SHA256 != "sha_a1" {
		t.Fatalf("GetMediaAsset a1 unexpected: %+v, err=%v", gotA1, err)
	}

	// Total cached avatar+cover = 300B; must exclude img1 (kind=image) and pend1 (status=pending).
	totalBytes, err := st.CachedMediaBytesByKinds(ctx, []string{"avatar", "cover"})
	if err != nil || totalBytes != 300 {
		t.Fatalf("expected 300 cached avatar+cover bytes, got %d err=%v", totalBytes, err)
	}

	// ListCachedMediaByKinds returns oldest-accessed first: [a1@1000, a2@2000, c1@3000].
	cached, err := st.ListCachedMediaByKinds(ctx, []string{"avatar", "cover"})
	if err != nil || len(cached) != 3 || cached[0].FileID != a1.FileID || cached[1].FileID != a2.FileID || cached[2].FileID != c1.FileID {
		t.Fatalf("expected LRU order [a1, a2, c1], got %+v, err=%v", cached, err)
	}

	// Touch a1 so it becomes the most recently accessed (4000) -> LRU order becomes [a2@2000, c1@3000, a1@4000].
	if err := st.TouchMediaAsset(ctx, a1.FileID, 4000); err != nil {
		t.Fatalf("TouchMediaAsset a1: %v", err)
	}
	cachedAfterTouch, err := st.ListCachedMediaByKinds(ctx, []string{"avatar", "cover"})
	if err != nil || len(cachedAfterTouch) != 3 || cachedAfterTouch[0].FileID != a2.FileID || cachedAfterTouch[1].FileID != c1.FileID || cachedAfterTouch[2].FileID != a1.FileID {
		t.Fatalf("expected LRU order [a2, c1, a1] after touching a1, got %+v, err=%v", cachedAfterTouch, err)
	}

	if _, err := st.GetMediaAsset(ctx, "file_nonexistent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown fileID, got %v", err)
	}
	if err := st.TouchMediaAsset(ctx, "file_nonexistent", 5000); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on touch unknown fileID, got %v", err)
	}
}
