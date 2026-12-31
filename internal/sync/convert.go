package sync

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

func derivePeerUID(convID string, convType uint64, senderUID, selfUID string) string {
	if convType != 1 && !strings.HasPrefix(convID, "0:1:") {
		return ""
	}
	parts := strings.Split(convID, ":")
	if len(parts) == 4 && parts[0] == "0" && parts[1] == "1" {
		a, b := strings.TrimSpace(parts[2]), strings.TrimSpace(parts[3])
		if selfUID != "" {
			if a == selfUID && b != "" {
				return b
			}
			if b == selfUID && a != "" {
				return a
			}
		}
		if a != "" && a != selfUID {
			return a
		}
		if b != "" {
			return b
		}
	}
	if senderUID != "" && senderUID != selfUID {
		return senderUID
	}
	return ""
}

func (e *Engine) ensureAvatarAsset(ctx context.Context, prefix, originURL string) string {
	originURL = media.NormalizeCDNURL(strings.TrimSpace(originURL))
	if originURL == "" {
		return ""
	}
	asset, err := e.cfg.Store.EnsureMediaAsset(ctx, store.MediaAsset{
		SourceKey: prefix + ":" + originURL,
		Kind:      "avatar",
		OriginURL: originURL,
		Ext:       "jpg",
	})
	if err != nil || asset == nil {
		return ""
	}
	return asset.FileID
}

func (e *Engine) currentSelfUID(ctx context.Context) string {
	e.mu.Lock()
	uid := strings.TrimSpace(e.selfID)
	if uid == "" && e.selfProfile != nil {
		uid = strings.TrimSpace(e.selfProfile.UID)
	}
	e.mu.Unlock()
	if uid != "" {
		return uid
	}
	if e.cfg.Auth != nil {
		if creds := e.cfg.Auth.Current(); creds != nil && strings.TrimSpace(creds.BoundUID) != "" {
			return strings.TrimSpace(creds.BoundUID)
		}
	}
	if e.cfg.Store != nil {
		if meta, err := e.cfg.Store.GetAccountMeta(ctx); err == nil && meta != nil && strings.TrimSpace(meta.BoundUID) != "" {
			return strings.TrimSpace(meta.BoundUID)
		}
	}
	return ""
}

func (e *Engine) normalizeToStoreMessage(ctx context.Context, raw douyin.RawMessage) (store.Message, []douyin.ExtractedMediaAsset, bool) {
	e.normalizedCount.Add(1)
	mediaOK := true
	alloc := func(sourceKey string) string {
		if strings.TrimSpace(sourceKey) == "" {
			return id.NewTypeID("file")
		}
		a, err := e.cfg.Store.EnsureMediaAsset(ctx, store.MediaAsset{
			SourceKey:   sourceKey,
			Kind:        "image",
			ConvID:      raw.ConvID,
			MsgServerID: raw.ServerID,
		})
		if err != nil || a == nil {
			mediaOK = false
			return id.NewTypeID("file")
		}
		return a.FileID
	}

	nm := douyin.NormalizeMessageWithSelf(raw, e.currentSelfUID(ctx), alloc)

	for _, ea := range nm.MediaAssets {
		if ea.FileID == "" {
			continue
		}
		if err := e.cfg.Store.UpsertMediaAssetMetadata(ctx, store.MediaAsset{
			FileID:      ea.FileID,
			SourceKey:   ea.SourceKey,
			MsgServerID: raw.ServerID,
			ConvID:      raw.ConvID,
			Kind:        ea.Kind,
			OriginURL:   media.NormalizeCDNURL(ea.OriginURL),
			TOSKey:      ea.TOSKey,
			SKey:        ea.SKey,
			Ext:         ea.Ext,
			SizeBytes:   ea.ExpectedSize,
		}); err != nil {
			mediaOK = false
		}
		// M9 + M18: Preserve already-decrypted & sniffed video/mp4 promotion across subsequent cmd=301 merges
		// for animated image assets, while NEVER promoting aweType=15001 file (.mp4) messages to MediaTypeVideo.
		existing, err := e.cfg.Store.GetMediaAsset(ctx, ea.FileID)
		if err != nil || existing == nil {
			mediaOK = false
			continue
		}
		if !strings.EqualFold(ea.Kind, "file") && nm.Type != model.MessageTypeFile &&
			existing.Status == "cached" && (strings.EqualFold(existing.MIMEType, "video/mp4") || strings.EqualFold(existing.Ext, "mp4")) {
			for i := range nm.Media {
				if strings.Contains(nm.Media[i].URL, ea.FileID) {
					nm.Media[i].Type = model.MediaTypeVideo
					nm.Media[i].MIMEType = "video/mp4"
					nm.Media[i].URL = "media://" + ea.FileID + ".mp4"
				}
			}
			if nm.Type == model.MessageTypeImage {
				nm.Type = model.MessageTypeVideo
			}
		}
	}

	mediaJSON := "[]"
	if len(nm.Media) > 0 {
		if b, err := json.Marshal(nm.Media); err == nil {
			mediaJSON = string(b)
		}
	}
	var subJSON string
	if len(nm.Submessages) > 0 {
		if b, err := json.Marshal(nm.Submessages); err == nil {
			subJSON = string(b)
		}
	}

	msg := store.Message{
		ServerID:        nm.ServerID,
		ConvID:          nm.ConvID,
		SenderUID:       nm.SenderUID,
		SenderSecUID:    nm.SenderSecUID,
		CreatedAtUS:     int64(nm.CreatedAtUS),
		TimestampMS:     nm.TimestampMS,
		VersionMS:       nm.VersionMS,
		MsgType:         nm.Type,
		AweType:         nm.AweType,
		Visible:         nm.Visible,
		Content:         nm.Content,
		TextBytes:       int64(nm.TextBytes),
		IsRecalled:      nm.IsRecalled,
		ReplyToID:       nm.ReplyToID,
		MediaJSON:       mediaJSON,
		SubmessagesJSON: subJSON,
		PayloadJSON:     string(nm.Payload),
		RawJSON:         nm.RawJSON,
	}
	return msg, nm.MediaAssets, mediaOK
}

func msgPosAfter(tsMS int64, serverID string, wmTime int64, wmID string) bool {
	if wmTime == 0 {
		return true
	}
	if tsMS != wmTime {
		return tsMS > wmTime
	}
	return serverID > wmID
}

func msgPosAtOrBefore(tsMS int64, serverID string, wmTime int64, wmID string) bool {
	if wmTime == 0 {
		return false
	}
	if tsMS != wmTime {
		return tsMS < wmTime
	}
	return serverID <= wmID
}
