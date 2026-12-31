package store

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Realistic diverse Chinese vocabulary (~200 distinct words / ~400 distinct Hanzi) so benchmarks
// exercise realistic inverted-index & B-tree cardinality instead of repetitive synthetic templates.
// None of these contain the test probe words: "常见词", "翡翠", "紫檀木", "彗星".
var diverseBenchWords = []string{
	"今天", "明天", "周末", "早上", "晚上", "下午", "中午", "刚才", "马上", "已经",
	"天气", "下雨", "阳光", "微风", "降温", "暖和", "空调", "咖啡", "奶茶", "早饭",
	"午饭", "晚饭", "夜宵", "外卖", "餐厅", "排队", "味道", "不错", "推荐", "打卡",
	"地铁", "公交", "打车", "堵车", "开车", "停车", "机场", "高铁", "酒店", "旅行",
	"工作", "开会", "项目", "需求", "上线", "发布", "测试", "修复", "优化", "评审",
	"文档", "方案", "计划", "进度", "排期", "同事", "老板", "客户", "合作", "合同",
	"代码", "接口", "数据", "缓存", "网络", "日志", "监控", "告警", "性能", "延迟",
	"手机", "电脑", "耳机", "键盘", "屏幕", "电池", "充电", "快递", "订单", "退款",
	"电影", "音乐", "视频", "直播", "评论", "点赞", "收藏", "转发", "关注", "粉丝",
	"朋友", "家人", "聚会", "生日", "礼物", "照片", "相册", "记录", "分享", "开心",
	"运动", "跑步", "健身", "游泳", "爬山", "骑行", "散步", "休息", "睡觉", "起床",
	"学习", "阅读", "笔记", "课程", "考试", "复习", "练习", "思考", "总结", "经验",
	"医院", "体检", "感冒", "药店", "健康", "睡眠", "饮食", "水果", "蔬菜", "牛奶",
	"超市", "商场", "市场", "公园", "湖边", "海边", "山顶", "城市", "街道", "小区",
	"房子", "装修", "家具", "厨房", "客厅", "阳台", "书房", "打扫", "整理", "收纳",
	"宠物", "猫咪", "小狗", "喂食", "洗澡", "玩具", "衣服", "鞋子", "包包", "眼镜",
	"预算", "发票", "报销", "转账", "工资", "理财", "基金", "账单", "消费", "折扣",
	"讨论", "确认", "回复", "提醒", "安排", "预约", "取消", "修改", "补充", "更新",
	"问题", "原因", "结果", "影响", "风险", "细节", "建议", "反馈", "体验", "效果",
	"非常", "确实", "应该", "可能", "大概", "其实", "顺便", "另外", "不过", "但是",
}

func diverseBenchContent(i int) string {
	// Deterministic LCG mixing picks 8 distinct words per message across the vocabulary,
	// yielding ~20-35 unique Chinese bigrams per message with high cross-message diversity.
	x := uint64(i)*6364136223846793005 + 1442695040888963407
	n := uint64(len(diverseBenchWords))
	var sb strings.Builder
	sb.Grow(80)
	for k := 0; k < 8; k++ {
		x = x*2862933555777941757 + 3037000493
		if k > 0 && k%3 == 0 {
			sb.WriteString("，")
		}
		sb.WriteString(diverseBenchWords[(x>>33)%n])
	}
	return sb.String()
}

func seedScalingBenchDB(b *testing.B, dbPath string, totalMsgs int) (*Store, []string) {
	b.Helper()
	ctx := context.Background()
	st, err := Open(dbPath)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = st.Close() })

	const numConvs = 20
	convIDs := make([]string, numConvs)

	tx, err := st.DB().BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}

	for c := 0; c < numConvs; c++ {
		cid := fmt.Sprintf("0:1:1000:%d", 2000+c)
		convIDs[c] = cid
		uid := fmt.Sprintf("%d", 2000+c)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO users (uid, sec_uid, unique_id, nickname, avatar_file_id, updated_at)
			VALUES (?, ?, ?, ?, ?, 1700000000000)
		`, uid, "sec_"+uid, "handle_"+uid, "User "+uid, "file_av_"+uid); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO conversations (conv_id, short_id, conv_type, peer_uid, last_message_time, history_exhausted, updated_at)
			VALUES (?, ?, 1, ?, ?, 1, 1700000000000)
		`, cid, 100+c, uid, int64(1700000000000+totalMsgs-c)); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
	}

	insMsg, err := tx.PrepareContext(ctx, `
		INSERT INTO messages (server_id, conv_id, sender_uid, sender_sec_uid, created_at_us, timestamp_ms, version_ms, msg_type, visible, content, media_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'text', 1, ?, '[]')
	`)
	if err != nil {
		_ = tx.Rollback()
		b.Fatal(err)
	}
	insRaw, err := tx.PrepareContext(ctx, `INSERT INTO message_raw (msg_id, raw_json) VALUES (?, ?)`)
	if err != nil {
		_ = insMsg.Close()
		_ = tx.Rollback()
		b.Fatal(err)
	}
	insFTS, err := tx.PrepareContext(ctx, `INSERT INTO messages_fts (rowid, content) VALUES (?, ?)`)
	if err != nil {
		_ = insRaw.Close()
		_ = insMsg.Close()
		_ = tx.Rollback()
		b.Fatal(err)
	}
	insBG, err := tx.PrepareContext(ctx, `INSERT INTO messages_bigrams_fts (rowid, grams) VALUES (?, ?)`)
	if err != nil {
		_ = insFTS.Close()
		_ = insRaw.Close()
		_ = insMsg.Close()
		_ = tx.Rollback()
		b.Fatal(err)
	}

	// Realistic diverse Chinese corpus:
	// - Every 10th message contains common 3-char "常见词" and common 2-char "常见"
	// - Exactly 5 messages contain rare 2-char "翡翠" and rare 3-char "紫檀木"
	// - Zero messages contain miss 2-char "彗星"
	for i := 0; i < totalMsgs; i++ {
		c := i % numConvs
		cid := convIDs[c]
		uid := fmt.Sprintf("%d", 2000+c)
		ts := int64(1700000000000 + i)
		sid := fmt.Sprintf("m_%07d", i)
		body := diverseBenchContent(i)
		var content string
		switch {
		case i%10000 == 5000 && i < 50000:
			content = body + " 翡翠 紫檀木"
		case i%10 == 0:
			content = body + " 常见词"
		default:
			content = body
		}
		raw := fmt.Sprintf(`{"text":%q,"sig":"s_%d"}`, content, i)
		res, err := insMsg.ExecContext(ctx, sid, cid, uid, "sec_"+uid, ts*1000, ts, ts, content)
		if err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		msgID, _ := res.LastInsertId()
		if _, err := insRaw.ExecContext(ctx, msgID, raw); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		if _, err := insFTS.ExecContext(ctx, msgID, content); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		if gramsHex := encodeBigramsHex(content); gramsHex != "" {
			if _, err := insBG.ExecContext(ctx, msgID, gramsHex); err != nil {
				_ = tx.Rollback()
				b.Fatal(err)
			}
		}
	}
	_ = insBG.Close()
	_ = insFTS.Close()
	_ = insRaw.Close()
	_ = insMsg.Close()
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if _, err := st.DB().ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE); ANALYZE;`); err != nil {
		b.Fatal(err)
	}
	return st, convIDs
}

func BenchmarkScaling50kVs200k(b *testing.B) {
	ctx := context.Background()

	runSuite := func(b *testing.B, totalMsgs int) map[string]time.Duration {
		b.Helper()
		dbPath := filepath.Join(b.TempDir(), fmt.Sprintf("scale_%dk.db", totalMsgs/1000))
		st, convIDs := seedScalingBenchDB(b, dbPath, totalMsgs)

		rescanPages := make([][]Message, 10)
		rotatedPages := make([][]Message, 10)
		for c := 0; c < 10; c++ {
			p, err := st.ListMessages(ctx, MessageListQuery{SessionID: convIDs[c], Before: "END", Limit: 50})
			if err != nil {
				b.Fatal(err)
			}
			for i := range p.Items {
				raw, _ := st.GetMessageRaw(ctx, p.Items[i].ServerID)
				p.Items[i].RawJSON = raw
			}
			rescanPages[c] = p.Items
			rot := make([]Message, len(p.Items))
			copy(rot, p.Items)
			for i := range rot {
				rot[i].RawJSON = rot[i].RawJSON + " "
			}
			rotatedPages[c] = rot
		}

		results := make(map[string]time.Duration)
		measure := func(name string, iters int, fn func(i int)) {
			fn(0)
			start := time.Now()
			for i := 1; i <= iters; i++ {
				fn(i)
			}
			avg := time.Since(start) / time.Duration(iters)
			results[name] = avg
			b.ReportMetric(float64(avg.Microseconds()), fmt.Sprintf("%dk_%s_us", totalMsgs/1000, name))
		}

		targetMsg := rescanPages[0][0]
		measure("content_update_1", 20, func(i int) {
			m := targetMsg
			m.VersionMS = targetMsg.VersionMS + int64(i+1)
			m.Content = fmt.Sprintf("正文已编辑版本 %d 翡翠新词", i)
			if _, err := st.UpsertConversationMessages(ctx, m.ConvID, []Message{m}, CoverageUpdate{}); err != nil {
				b.Fatal(err)
			}
		})

		measure("sig_rotated_rescan_10x50", 5, func(i int) {
			for c := 0; c < 10; c++ {
				pages := rotatedPages[c]
				for j := range pages {
					pages[j].RawJSON = fmt.Sprintf(`{"sig":"rot_%d_%d"}`, i, j)
				}
				if _, err := st.UpsertConversationMessages(ctx, convIDs[c], pages, CoverageUpdate{}); err != nil {
					b.Fatal(err)
				}
			}
		})

		measure("unchanged_rescan_10x50", 5, func(_ int) {
			for c := 0; c < 10; c++ {
				if _, err := st.UpsertConversationMessages(ctx, convIDs[c], rotatedPages[c], CoverageUpdate{}); err != nil {
					b.Fatal(err)
				}
			}
		})

		measure("search_2char_hit", 50, func(_ int) {
			p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "翡翠", Before: "END", Limit: 50})
			if err != nil || len(p.Items) == 0 {
				b.Fatalf("search_2char_hit failed: len=%d err=%v", len(p.Items), err)
			}
		})

		measure("search_2char_miss", 50, func(_ int) {
			p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "彗星", Before: "END", Limit: 50})
			if err != nil || len(p.Items) != 0 {
				b.Fatalf("search_2char_miss failed: len=%d err=%v", len(p.Items), err)
			}
		})

		measure("search_3char_common", 50, func(_ int) {
			p, err := st.SearchMessages(ctx, MessageSearchQuery{Keyword: "常见词", Before: "END", Limit: 50})
			if err != nil || len(p.Items) != 50 {
				b.Fatalf("search_3char_common failed: len=%d err=%v", len(p.Items), err)
			}
		})

		measure("message_list_50", 100, func(_ int) {
			p, err := st.ListMessages(ctx, MessageListQuery{SessionID: convIDs[0], Before: "END", Limit: 50})
			if err != nil || len(p.Items) != 50 {
				b.Fatalf("message_list_50 failed: len=%d err=%v", len(p.Items), err)
			}
		})

		measure("session_list", 100, func(_ int) {
			p, err := st.ListSessions(ctx, SessionListQuery{Limit: 50})
			if err != nil || len(p.Items) != 20 {
				b.Fatalf("session_list failed: len=%d err=%v", len(p.Items), err)
			}
		})

		measure("stats", 200, func(_ int) {
			s, err := st.Stats(ctx)
			if err != nil || s.Messages < int64(totalMsgs) {
				b.Fatalf("stats failed: %+v err=%v", s, err)
			}
		})

		measure("fresh_insert_50", 10, func(i int) {
			batch := make([]Message, 50)
			for j := 0; j < 50; j++ {
				seq := i*50 + j
				ts := int64(1800000000000 + seq)
				content := diverseBenchContent(1_000_000 + seq)
				batch[j] = Message{
					ServerID:     fmt.Sprintf("fresh_%dk_%d", totalMsgs/1000, seq),
					ConvID:       convIDs[0],
					SenderUID:    "2000",
					SenderSecUID: "sec_2000",
					CreatedAtUS:  ts * 1000,
					TimestampMS:  ts,
					VersionMS:    ts,
					MsgType:      "text",
					Visible:      true,
					Content:      content,
					MediaJSON:    "[]",
					RawJSON:      fmt.Sprintf(`{"text":%q}`, content),
				}
			}
			if _, err := st.UpsertConversationMessages(ctx, convIDs[0], batch, CoverageUpdate{}); err != nil {
				b.Fatal(err)
			}
		})

		return results
	}

	m50 := runSuite(b, 50_000)
	m200 := runSuite(b, 200_000)

	metrics := []string{
		"content_update_1",
		"sig_rotated_rescan_10x50",
		"unchanged_rescan_10x50",
		"search_2char_hit",
		"search_2char_miss",
		"search_3char_common",
		"message_list_50",
		"session_list",
		"stats",
		"fresh_insert_50",
	}
	b.Logf("=== Diverse-Chinese Scaling Report (50k vs 200k) ===")
	for _, k := range metrics {
		ratio := float64(m200[k]) / float64(max(m50[k], time.Nanosecond))
		b.Logf("  %-26s  50k=%10v   200k=%10v   ratio=%.2fx", k, m50[k], m200[k], ratio)
	}
}
