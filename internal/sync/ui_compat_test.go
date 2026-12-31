package sync

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

// Item 2: Morning ChatPage message.send compatibility (anchorMessageID, text/mixed blocks with media[],
// empty content with image/video/file media[], M4 recalled anchor rejection, expanded cap <= 100).
func TestUICompat_ChatPageMessageSend(t *testing.T) {
	setup := func(t *testing.T) (*Engine, *store.Store, *r1MockClient) {
		t.Helper()
		st, err := store.Open(filepath.Join(t.TempDir(), "douyin.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		ctx := context.Background()
		const convID = "0:1:1001:2002"
		_ = st.ApplyInboxBatch(ctx, 0, 1, []store.DiscoveredConversation{{ConvID: convID, ShortID: 11, ConvType: 1}}, nil, nil, nil)
		_, err = st.UpsertConversationMessages(ctx, convID, []store.Message{
			{
				ServerID: "100", ConvID: convID, SenderUID: "2002",
				TimestampMS: 1700000001000, VersionMS: 1700000001000,
				MsgType: model.MessageTypeText, AweType: 700, Visible: true,
				Content: "hello original", RawJSON: `{"aweType":700,"text":"hello original"}`,
			},
			{
				ServerID: "101", ConvID: convID, SenderUID: "2002",
				TimestampMS: 1700000002000, VersionMS: 1700000002000,
				MsgType: model.MessageTypeRecall, AweType: 700, Visible: true,
				Content: "撤回了一条消息", IsRecalled: true,
				RawJSON: `{"aweType":700,"text":"SECRET_RECALLED"}`,
			},
		}, store.CoverageUpdate{})
		if err != nil {
			t.Fatal(err)
		}
		mc := &r1MockClient{fakeClient: newFakeClient()}
		eng := NewEngine(Config{Store: st, Client: mc})
		return eng, st, mc
	}

	t.Run("image_only_in_text_block_uploads_and_sends_awe2702", func(t *testing.T) {
		eng, _, mc := setup(t)
		var (
			mu       sync.Mutex
			richReqs []douyin.SendMessageInput
			imgUps   int
		)
		mc.onUploadImage = func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
			mu.Lock()
			imgUps++
			mu.Unlock()
			return &douyin.UploadedAsset{URI: "tos-cn-o/img1", SKey: strings.Repeat("aa", 32), MD5: "abc", DataSize: int64(len(data)), Width: 10, Height: 20}, nil
		}
		mc.onSendRich = func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
			mu.Lock()
			richReqs = append(richReqs, in)
			mu.Unlock()
			return &douyin.SendMessageResp{ServerMessageID: "801", ServerTimeMS: 1700000010000}, nil
		}

		msgs, err := eng.SendMessageWithOptions(context.Background(), model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents: []model.SendContent{{
				Type:    model.MessageTypeText,
				Content: "",
				Media:   []model.SendMedia{{URL: "media://file_img1.png", Type: model.MediaTypeImage, MIMEType: "image/png", Name: "pic.png"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				return []byte("png-bytes"), "image/png", nil
			},
		})
		if err != nil {
			t.Fatalf("ChatPage image-only text block failed: %v", err)
		}
		if len(msgs) != 1 || imgUps != 1 || len(richReqs) != 1 || richReqs[0].MessageType != douyin.IMMsgTypeImage {
			t.Fatalf("expected 1 image upload & aweType=2702 send, got msgs=%d imgUps=%d richReqs=%+v", len(msgs), imgUps, richReqs)
		}
		if !strings.Contains(richReqs[0].ContentJSON, `"aweType":2702`) {
			t.Fatalf("expected aweType=2702 in ContentJSON, got %s", richReqs[0].ContentJSON)
		}
	})

	t.Run("video_in_text_block_uploads_and_sends_as_file_awe15001", func(t *testing.T) {
		eng, _, mc := setup(t)
		var (
			mu       sync.Mutex
			richReqs []douyin.SendMessageInput
			fileUps  int
		)
		mc.onUploadFile = func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
			mu.Lock()
			fileUps++
			mu.Unlock()
			return &douyin.UploadedAsset{URI: "tos-cn-o/vid1", SKey: strings.Repeat("bb", 32), MD5: "def", DataSize: int64(len(data))}, nil
		}
		mc.onSendRich = func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
			mu.Lock()
			richReqs = append(richReqs, in)
			mu.Unlock()
			return &douyin.SendMessageResp{ServerMessageID: "802", ServerTimeMS: 1700000011000}, nil
		}

		msgs, err := eng.SendMessageWithOptions(context.Background(), model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents: []model.SendContent{{
				Type:    model.MessageTypeText,
				Content: "",
				Media:   []model.SendMedia{{URL: "media://file_vid1.mp4", Type: model.MediaTypeVideo, MIMEType: "video/mp4", Name: "clip.mp4"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				return []byte("mp4-bytes"), "video/mp4", nil
			},
		})
		if err != nil {
			t.Fatalf("ChatPage video attachment in text block failed: %v", err)
		}
		if len(msgs) != 1 || fileUps != 1 || len(richReqs) != 1 || richReqs[0].MessageType != douyin.IMMsgTypeFile {
			t.Fatalf("expected 1 file upload & aweType=15001 send, got msgs=%d fileUps=%d richReqs=%+v", len(msgs), fileUps, richReqs)
		}
		if !strings.Contains(richReqs[0].ContentJSON, `"aweType":15001`) {
			t.Fatalf("expected aweType=15001 in ContentJSON, got %s", richReqs[0].ContentJSON)
		}
		if msgs[0].Content != "[文件] clip.mp4" {
			t.Fatalf("outbound file message Content=%q, want %q (Channel boundary normalizes to bare [文件])", msgs[0].Content, "[文件] clip.mp4")
		}
	})

	t.Run("text_plus_image_with_anchorMessageID_sends_quoted_text_then_image", func(t *testing.T) {
		eng, _, mc := setup(t)
		var (
			mu       sync.Mutex
			textReqs []douyin.SendMessageReq
			richReqs []douyin.SendMessageInput
			nextID   = 810
		)
		mc.onSendText = func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			mu.Lock()
			textReqs = append(textReqs, req)
			nextID++
			id := nextID
			mu.Unlock()
			return &douyin.SendMessageResp{ServerMessageID: string(rune('0'+id%10)) + "810", ServerTimeMS: 1700000012000}, nil
		}
		mc.onUploadImage = func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
			return &douyin.UploadedAsset{URI: "tos-cn-o/img2", SKey: strings.Repeat("cc", 32), MD5: "123", DataSize: int64(len(data))}, nil
		}
		mc.onSendRich = func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
			mu.Lock()
			richReqs = append(richReqs, in)
			mu.Unlock()
			return &douyin.SendMessageResp{ServerMessageID: "812", ServerTimeMS: 1700000013000}, nil
		}

		msgs, err := eng.SendMessageWithOptions(context.Background(), model.SendRequest{
			SessionID:       "0:1:1001:2002",
			AnchorMessageID: "100",
			Contents: []model.SendContent{{
				Type:    model.MessageTypeText,
				Content: "看看这个",
				Media:   []model.SendMedia{{URL: "media://file_img2.png", Type: model.MediaTypeImage, MIMEType: "image/png"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				return []byte("png-2"), "image/png", nil
			},
		})
		if err != nil {
			t.Fatalf("ChatPage text+image+anchorMessageID failed: %v", err)
		}
		if len(msgs) != 2 || len(textReqs) != 1 || len(richReqs) != 1 {
			t.Fatalf("expected 2 outbound messages (1 text + 1 image), got msgs=%d text=%d rich=%d", len(msgs), len(textReqs), len(richReqs))
		}
		if textReqs[0].Reference == nil || textReqs[0].Reference.ServerMessageID != "100" {
			t.Fatalf("first message (text) must carry anchorMessageID 100 as reference, got %+v", textReqs[0].Reference)
		}
		if richReqs[0].Reference != nil {
			t.Fatalf("second expanded message (image) must not duplicate anchor reference, got %+v", richReqs[0].Reference)
		}
	})

	t.Run("anchorMessageID_recalled_target_rejected_M4_preserved", func(t *testing.T) {
		eng, _, mc := setup(t)
		var sendCalls atomic.Int32
		mc.onSendText = func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			sendCalls.Add(1)
			return &douyin.SendMessageResp{ServerMessageID: "820", ServerTimeMS: 1700000014000}, nil
		}

		_, err := eng.SendMessage(context.Background(), model.SendRequest{
			SessionID:       "0:1:1001:2002",
			AnchorMessageID: "101", // Recalled message!
			Contents:        []model.SendContent{{Type: model.MessageTypeText, Content: "reply to recalled"}},
		})
		if !errors.Is(err, store.ErrInvalidArgument) {
			t.Fatalf("expected store.ErrInvalidArgument for recalled anchorMessageID, got %v", err)
		}
		if sendCalls.Load() != 0 {
			t.Fatalf("expected 0 sends for recalled anchorMessageID, got %d", sendCalls.Load())
		}
	})

	t.Run("expanded_items_over_100_rejected_before_any_send", func(t *testing.T) {
		eng, _, mc := setup(t)
		var sendCalls atomic.Int32
		mc.onSendText = func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			sendCalls.Add(1)
			return &douyin.SendMessageResp{ServerMessageID: "830", ServerTimeMS: 1700000015000}, nil
		}
		media100 := make([]model.SendMedia, 100)
		for i := range media100 {
			media100[i] = model.SendMedia{URL: "media://file_x.png", Type: model.MediaTypeImage}
		}
		// 1 text + 100 images = 101 expanded items -> MUST fail before sending anything!
		_, err := eng.SendMessageWithOptions(context.Background(), model.SendRequest{
			SessionID: "0:1:1001:2002",
			Contents:  []model.SendContent{{Type: model.MessageTypeText, Content: "caption", Media: media100}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				return []byte("x"), "image/png", nil
			},
		})
		if !errors.Is(err, store.ErrInvalidArgument) {
			t.Fatalf("expected store.ErrInvalidArgument for 101 expanded items, got %v", err)
		}
		if sendCalls.Load() != 0 {
			t.Fatalf("expected 0 sends when expanded count > 100, got %d", sendCalls.Load())
		}
		_ = json.RawMessage(nil)
	})

	t.Run("M21_non_canonical_anchor_and_reply_rejected_before_db_or_send", func(t *testing.T) {
		eng, _, mc := setup(t)
		var sendCalls atomic.Int32
		mc.onSendText = func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			sendCalls.Add(1)
			return &douyin.SendMessageResp{ServerMessageID: "840", ServerTimeMS: 1700000016000}, nil
		}

		for _, bad := range []string{"0101", "+101", "-101", "00", "0"} {
			if _, err := eng.SendMessage(context.Background(), model.SendRequest{
				SessionID:       "0:1:1001:2002",
				AnchorMessageID: bad,
				Contents:        []model.SendContent{{Type: model.MessageTypeText, Content: "hi"}},
			}); !errors.Is(err, store.ErrInvalidArgument) {
				t.Fatalf("M21 anchor=%q: want ErrInvalidArgument, got %v", bad, err)
			}
			if _, err := eng.SendMessage(context.Background(), model.SendRequest{
				SessionID: "0:1:1001:2002",
				Contents:  []model.SendContent{{Type: model.MessageTypeText, Content: "hi", ReplyToMessageID: bad}},
			}); !errors.Is(err, store.ErrInvalidArgument) {
				t.Fatalf("M21 reply=%q: want ErrInvalidArgument, got %v", bad, err)
			}
		}
		if sendCalls.Load() != 0 {
			t.Fatalf("M21: expected 0 sends, got %d", sendCalls.Load())
		}
	})

	t.Run("M22_conflicting_anchor_and_first_reply_rejected_identical_merged", func(t *testing.T) {
		eng, _, mc := setup(t)
		var (
			sendCalls atomic.Int32
			lastRef   *douyin.SendReference
		)
		mc.onSendText = func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			sendCalls.Add(1)
			lastRef = req.Reference
			return &douyin.SendMessageResp{ServerMessageID: "850", ServerTimeMS: 1700000017000}, nil
		}

		// Conflict: recalled 101 vs valid 100 -> rejected before any send.
		_, err := eng.SendMessage(context.Background(), model.SendRequest{
			SessionID:       "0:1:1001:2002",
			AnchorMessageID: "101",
			Contents:        []model.SendContent{{Type: model.MessageTypeText, Content: "hi", ReplyToMessageID: "100"}},
		})
		if !errors.Is(err, store.ErrInvalidArgument) {
			t.Fatalf("M22 conflict: want ErrInvalidArgument, got %v", err)
		}
		if sendCalls.Load() != 0 {
			t.Fatalf("M22 conflict: expected 0 sends, got %d", sendCalls.Load())
		}

		// Identical: both 100 -> merged cleanly, sent once.
		msgs, err := eng.SendMessage(context.Background(), model.SendRequest{
			SessionID:       "0:1:1001:2002",
			AnchorMessageID: "100",
			Contents:        []model.SendContent{{Type: model.MessageTypeText, Content: "hi", ReplyToMessageID: "100"}},
		})
		if err != nil {
			t.Fatalf("M22 identical: unexpected error %v", err)
		}
		if len(msgs) != 1 || sendCalls.Load() != 1 || lastRef == nil || lastRef.ServerMessageID != "100" {
			t.Fatalf("M22 identical: want 1 send referencing 100, got msgs=%d calls=%d ref=%+v", len(msgs), sendCalls.Load(), lastRef)
		}
	})

	t.Run("M23_whitespace_only_content_in_text_and_mixed_blocks", func(t *testing.T) {
		eng, _, mc := setup(t)
		var (
			textReqs []douyin.SendMessageReq
			richReqs []douyin.SendMessageInput
		)
		mc.onSendText = func(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
			textReqs = append(textReqs, req)
			return &douyin.SendMessageResp{ServerMessageID: "860", ServerTimeMS: 1700000018000}, nil
		}
		mc.onUploadImage = func(ctx context.Context, data []byte) (*douyin.UploadedAsset, error) {
			return &douyin.UploadedAsset{URI: "tos-cn-o/img3", SKey: strings.Repeat("dd", 32), MD5: "456", DataSize: int64(len(data))}, nil
		}
		mc.onSendRich = func(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error) {
			richReqs = append(richReqs, in)
			return &douyin.SendMessageResp{ServerMessageID: "861", ServerTimeMS: 1700000019000}, nil
		}

		// Whitespace-only without media -> ErrInvalidArgument.
		for _, typ := range []string{"mixed", model.MessageTypeText, ""} {
			if _, err := eng.SendMessage(context.Background(), model.SendRequest{
				SessionID: "0:1:1001:2002",
				Contents:  []model.SendContent{{Type: typ, Content: " \t\n"}},
			}); !errors.Is(err, store.ErrInvalidArgument) {
				t.Fatalf("M23 type=%q whitespace without media: want ErrInvalidArgument, got %v", typ, err)
			}
		}

		// Whitespace-only with media + anchor -> 0 text sends, 1 image send carrying quote 100.
		msgs, err := eng.SendMessageWithOptions(context.Background(), model.SendRequest{
			SessionID:       "0:1:1001:2002",
			AnchorMessageID: "100",
			Contents: []model.SendContent{{
				Type:    "mixed",
				Content: " \t\n ",
				Media:   []model.SendMedia{{URL: "media://file_img3.png", Type: model.MediaTypeImage, MIMEType: "image/png"}},
			}},
		}, SendOptions{
			OpenAttachment: func(ctx context.Context, rawURL string) ([]byte, string, error) {
				return []byte("png-3"), "image/png", nil
			},
		})
		if err != nil {
			t.Fatalf("M23 whitespace with media failed: %v", err)
		}
		if len(msgs) != 1 || len(textReqs) != 0 || len(richReqs) != 1 {
			t.Fatalf("M23 expected 0 text + 1 image send, got msgs=%d text=%d rich=%d", len(msgs), len(textReqs), len(richReqs))
		}
		if richReqs[0].Reference == nil || richReqs[0].Reference.ServerMessageID != "100" {
			t.Fatalf("M23 expected first media to carry quote 100, got %+v", richReqs[0].Reference)
		}
	})
}
