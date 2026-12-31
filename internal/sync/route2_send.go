package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

const defaultSpotlightSyncCount = 100

// MetaBackoff returns the current maximum background metadata/spotlight exponential backoff duration (Opus A1).
func (e *Engine) MetaBackoff() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return max(e.metaBO.delay, e.spotlightBO.delay)
}

func (e *Engine) isMetaBackedOff(now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return !e.metaBO.allow(now)
}

func (e *Engine) recordMetaFailure(now time.Time) {
	e.mu.Lock()
	e.metaBO.recordFailure(now, e.cfg.DegradedInitialBackoff, e.cfg.DegradedMaxBackoff)
	e.mu.Unlock()
}

func (e *Engine) resetMetaBackoff() {
	e.mu.Lock()
	e.metaBO.reset()
	e.mu.Unlock()
}

func (e *Engine) isSpotlightBackedOff(now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return !e.spotlightBO.allow(now)
}

func (e *Engine) recordSpotlightFailure(now time.Time) {
	e.mu.Lock()
	e.spotlightBO.recordFailure(now, e.cfg.DegradedInitialBackoff, e.cfg.DegradedMaxBackoff)
	e.mu.Unlock()
}

func (e *Engine) resetSpotlightBackoff() {
	e.mu.Lock()
	e.spotlightBO.reset()
	e.mu.Unlock()
}

func (e *Engine) hasStaleGroupsDue(ctx context.Context, now time.Time) bool {
	convs, err := e.cfg.Store.ListAllConversations(ctx)
	if err != nil {
		return false
	}
	for _, conv := range convs {
		if conv.ConvType == 2 && conv.MetaSyncedAt > 0 && now.Sub(time.UnixMilli(conv.MetaSyncedAt)) >= e.cfg.GroupMetaRefreshInterval {
			return true
		}
	}
	return false
}

func (e *Engine) isSpotlightDue(now time.Time) bool {
	e.mu.Lock()
	last := e.lastSpotlightAt
	e.mu.Unlock()
	return last.IsZero() || now.Sub(last) >= e.cfg.GroupMetaRefreshInterval
}

func (e *Engine) enrichSpotlightRelations(ctx context.Context, now time.Time) error {
	if _, err := e.ensureIdentity(ctx, false); err != nil {
		return err
	}
	spotUsers, err := e.cfg.Client.SpotlightRelations(ctx, defaultSpotlightSyncCount)
	if err != nil {
		return e.confirmNonCoreAuthExpired(ctx, err)
	}
	nowMS := now.UnixMilli()
	users := make([]store.User, 0, len(spotUsers))
	for _, su := range spotUsers {
		if strings.TrimSpace(su.UID) == "" {
			continue
		}
		avatarID := e.ensureAvatarAsset(ctx, "user_avatar", su.AvatarURL)
		users = append(users, store.User{
			UID:          su.UID,
			SecUID:       su.SecUID,
			UniqueID:     su.UniqueID,
			Nickname:     su.Nickname,
			AvatarFileID: avatarID,
			UpdatedAt:    nowMS,
		})
	}
	if len(users) > 0 {
		seq, changed, err := e.cfg.Store.UpsertUsers(ctx, users)
		if err != nil {
			return err
		}
		if changed && e.cfg.Emitter != nil {
			if err := e.ensureSelfPublished(ctx); err == nil {
				_ = e.cfg.Emitter.EmitDirectoryChanged(ctx, seq, users, nil)
			}
		}
	}
	e.mu.Lock()
	e.lastSpotlightAt = now
	e.mu.Unlock()
	return nil
}

// SendOptions provides optional attachment reading and local media cache seeding hooks
// used by the channel layer for outbound image and file blocks.
type SendOptions struct {
	OpenAttachment func(ctx context.Context, rawURL string) (data []byte, mimeType string, err error)
	CacheMedia     func(ctx context.Context, fileID, ext, mimeType string, data []byte) error
	OnCacheWarning func(fileID string, err error)
}

// SendMessage validates a morning SendRequest, sends each block via cmd=100, persists each sent
// message atomically into SQLite (provisional version_ms=0 so subsequent cmd=301 polls deduplicate
// cleanly without advancing head_covered_*), and returns the persisted messages in request order.
func (e *Engine) SendMessage(ctx context.Context, req model.SendRequest) ([]store.Message, error) {
	return e.SendMessageWithOptions(ctx, req, SendOptions{})
}

// SendMessageWithOptions sends text, image, file, and sticker blocks (each with optional replyToMessageID)
// using opts.OpenAttachment to fetch attachment bytes and opts.CacheMedia to seed local cache immediately.
func (e *Engine) SendMessageWithOptions(ctx context.Context, req model.SendRequest, opts SendOptions) ([]store.Message, error) {
	if err := e.ensureOnlineAuth(); err != nil {
		return nil, err
	}

	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: sessionID is required", store.ErrInvalidArgument)
	}
	if strings.TrimSpace(req.SubsessionID) != "" {
		return nil, fmt.Errorf("%w: subsessionID is not supported by Douyin", store.ErrInvalidArgument)
	}
	anchorID, _, err := parseCanonicalMessageID(req.AnchorMessageID, "anchorMessageID")
	if err != nil {
		return nil, err
	}
	if rawOpts := strings.TrimSpace(string(req.Options)); rawOpts != "" && rawOpts != "null" && rawOpts != "{}" {
		var optMap map[string]any
		if err := json.Unmarshal(req.Options, &optMap); err != nil || len(optMap) > 0 {
			return nil, fmt.Errorf("%w: options are not supported by Douyin", store.ErrInvalidArgument)
		}
	}
	if len(req.Contents) < 1 || len(req.Contents) > 100 {
		return nil, fmt.Errorf("%w: contents must contain between 1 and 100 blocks", store.ErrInvalidArgument)
	}
	expanded, err := expandOutboundSendBlocks(req.Contents, anchorID)
	if err != nil {
		return nil, err
	}

	conv, err := e.cfg.Store.GetConversation(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if conv.ShortID <= 0 {
		return nil, fmt.Errorf("%w: conversation %s is missing short_id", douyin.ErrDegraded, conv.ConvID)
	}
	// Pre-validate all reply targets before any network hop, upload, or send side effect.
	for _, blk := range expanded {
		if blk.ReplyToMessageID != "" {
			if _, err := e.buildSendReference(ctx, conv.ConvID, blk.ReplyToMessageID); err != nil {
				return nil, err
			}
		}
	}
	convType := uint64(conv.ConvType)
	if convType == 0 {
		convType = 1
	}

	profile, err := e.verifyIdentityBarrier(ctx)
	if err != nil {
		return nil, err
	}
	selfUID := profile.UID
	selfSecUID := profile.SecUID

	sent := make([]store.Message, 0, len(expanded))
	for _, blk := range expanded {
		profile, err = e.verifyIdentityBarrier(ctx)
		if err != nil {
			return sent, err
		}
		selfUID = profile.UID
		selfSecUID = profile.SecUID

		blkType := blk.Type
		if blkType == "" {
			blkType = model.MessageTypeText
		}
		var ref *douyin.SendReference
		if replyID := strings.TrimSpace(blk.ReplyToMessageID); replyID != "" {
			ref, err = e.buildSendReference(ctx, conv.ConvID, replyID)
			if err != nil {
				return sent, err
			}
		}

		var (
			resp        *douyin.SendMessageResp
			rawContent  string
			msgTypeCode uint64
			cacheData   []byte
			cacheMIME   string
		)

		switch blkType {
		case model.MessageTypeText:
			msgTypeCode = douyin.IMMsgTypeText
			resp, err = e.cfg.Client.SendMessage(ctx, douyin.SendMessageReq{
				ConvID:    conv.ConvID,
				ConvType:  convType,
				ShortID:   uint64(conv.ShortID),
				Text:      blk.Content,
				Reference: ref,
			})
			if err != nil {
				return sent, e.confirmNonCoreAuthExpired(ctx, err)
			}
			rawContent, _ = douyin.BuildSendTextContentWithReply(blk.Content, ref != nil)

		case model.MessageTypeImage:
			if opts.OpenAttachment == nil {
				return sent, fmt.Errorf("%w: attachment reader is unavailable", store.ErrInvalidArgument)
			}
			data, mimeType, oerr := opts.OpenAttachment(ctx, blk.Media[0].URL)
			if oerr != nil {
				return sent, oerr
			}
			// R2-M1: Re-verify bound identity after attachment read (which may resolve/refresh media)
			// and BEFORE uploading bytes or requesting upload STS config.
			profile, err = e.verifyIdentityBarrier(ctx)
			if err != nil {
				return sent, err
			}
			selfUID = profile.UID
			selfSecUID = profile.SecUID

			uploaded, uerr := e.cfg.Client.UploadImage(ctx, data)
			if uerr != nil {
				return sent, e.confirmNonCoreAuthExpired(ctx, uerr)
			}
			// M1: Re-verify bound identity after upload network hops right before cmd=100 write.
			profile, err = e.verifyIdentityBarrier(ctx)
			if err != nil {
				return sent, err
			}
			selfUID = profile.UID
			selfSecUID = profile.SecUID
			// R2-M4: Re-verify reply target was not recalled while reading/uploading attachment.
			if replyID := strings.TrimSpace(blk.ReplyToMessageID); replyID != "" {
				ref, err = e.buildSendReference(ctx, conv.ConvID, replyID)
				if err != nil {
					return sent, err
				}
			}

			rawContent, err = douyin.BuildSendImageContent(uploaded.URI, uploaded.SKey, uploaded.MD5, uploaded.DataSize, uploaded.Width, uploaded.Height)
			if err != nil {
				return sent, err
			}
			msgTypeCode = douyin.IMMsgTypeImage
			resp, err = e.cfg.Client.SendMessageRich(ctx, douyin.SendMessageInput{
				ConvID:      conv.ConvID,
				ConvType:    convType,
				ShortID:     uint64(conv.ShortID),
				MessageType: msgTypeCode,
				ContentJSON: rawContent,
				Reference:   ref,
			})
			if err != nil {
				return sent, e.confirmNonCoreAuthExpired(ctx, err)
			}
			cacheData = data
			cacheMIME = mimeType

		case model.MessageTypeFile:
			if opts.OpenAttachment == nil {
				return sent, fmt.Errorf("%w: attachment reader is unavailable", store.ErrInvalidArgument)
			}
			data, mimeType, oerr := opts.OpenAttachment(ctx, blk.Media[0].URL)
			if oerr != nil {
				return sent, oerr
			}
			// R2-M1: Re-verify bound identity after attachment read (which may resolve/refresh media)
			// and BEFORE uploading bytes or requesting upload STS config.
			profile, err = e.verifyIdentityBarrier(ctx)
			if err != nil {
				return sent, err
			}
			selfUID = profile.UID
			selfSecUID = profile.SecUID

			uploaded, uerr := e.cfg.Client.UploadFile(ctx, data)
			if uerr != nil {
				return sent, e.confirmNonCoreAuthExpired(ctx, uerr)
			}
			// M1: Re-verify bound identity after upload network hops right before cmd=100 write.
			profile, err = e.verifyIdentityBarrier(ctx)
			if err != nil {
				return sent, err
			}
			selfUID = profile.UID
			selfSecUID = profile.SecUID
			// R2-M4: Re-verify reply target was not recalled while reading/uploading attachment.
			if replyID := strings.TrimSpace(blk.ReplyToMessageID); replyID != "" {
				ref, err = e.buildSendReference(ctx, conv.ConvID, replyID)
				if err != nil {
					return sent, err
				}
			}

			fileName, fileFmt := deriveOutboundFileNameAndFormat(blk.Media[0], mimeType)
			rawContent, err = douyin.BuildSendFileContent(fileName, uploaded.URI, uploaded.SKey, uploaded.MD5, fileFmt, uploaded.DataSize)
			if err != nil {
				return sent, err
			}
			msgTypeCode = douyin.IMMsgTypeFile
			resp, err = e.cfg.Client.SendMessageRich(ctx, douyin.SendMessageInput{
				ConvID:      conv.ConvID,
				ConvType:    convType,
				ShortID:     uint64(conv.ShortID),
				MessageType: msgTypeCode,
				ContentJSON: rawContent,
				Reference:   ref,
			})
			if err != nil {
				return sent, e.confirmNonCoreAuthExpired(ctx, err)
			}
			cacheData = data
			cacheMIME = mimeType

		case model.MessageTypeSticker:
			var sticker douyin.StickerItem
			if len(blk.Media) == 1 {
				normURL := media.NormalizeCDNURL(strings.TrimSpace(blk.Media[0].URL))
				displayName := strings.TrimSpace(blk.Media[0].Name)
				if displayName == "" {
					displayName = strings.TrimSpace(blk.Content)
				}
				if displayName == "" {
					displayName = "表情"
				}
				sticker = douyin.StickerItem{
					DisplayName: displayName,
					URL:         normURL,
				}
			} else {
				searchRes, serr := e.cfg.Client.SearchStickers(ctx, blk.Content)
				if serr != nil {
					return sent, e.confirmNonCoreAuthExpired(ctx, serr)
				}
				if searchRes == nil || len(searchRes.Items) == 0 {
					return sent, fmt.Errorf("%w: no sticker found matching %q", store.ErrNotFound, strings.TrimSpace(blk.Content))
				}
				sticker = searchRes.Items[0]
				sticker.URL = media.NormalizeCDNURL(sticker.URL)
				// M1: Re-verify bound identity after sticker search network hop right before cmd=100 write.
				profile, err = e.verifyIdentityBarrier(ctx)
				if err != nil {
					return sent, err
				}
				selfUID = profile.UID
				selfSecUID = profile.SecUID
				// R2-M4: Re-verify reply target was not recalled during sticker search.
				if replyID := strings.TrimSpace(blk.ReplyToMessageID); replyID != "" {
					ref, err = e.buildSendReference(ctx, conv.ConvID, replyID)
					if err != nil {
						return sent, err
					}
				}
			}
			rawContent, err = douyin.BuildSendStickerContent(sticker)
			if err != nil {
				return sent, err
			}
			msgTypeCode = douyin.IMMsgTypeSticker
			resp, err = e.cfg.Client.SendMessageRich(ctx, douyin.SendMessageInput{
				ConvID:      conv.ConvID,
				ConvType:    convType,
				ShortID:     uint64(conv.ShortID),
				MessageType: msgTypeCode,
				ContentJSON: rawContent,
				Reference:   ref,
			})
			if err != nil {
				return sent, e.confirmNonCoreAuthExpired(ctx, err)
			}
		}

		var refMsg *douyin.RefMessage
		if ref != nil {
			refMsg = &douyin.RefMessage{
				ServerID:      ref.ServerMessageID,
				Content:       ref.Content,
				Nickname:      ref.Nickname,
				SecUID:        ref.SenderSecUID,
				RefMsgContent: ref.RawContent,
			}
		}

		rawEcho := douyin.RawMessage{
			ConvID:       conv.ConvID,
			ConvType:     convType,
			ShortID:      uint64(conv.ShortID),
			ServerID:     resp.ServerMessageID,
			CreatedAtUS:  uint64(resp.ServerTimeMS) * 1000,
			TimestampMS:  resp.ServerTimeMS,
			VersionMS:    0, // M2: Provisional echo uses version_ms=0 so cmd=301 always takes over cleanly
			TypeCode:     msgTypeCode,
			SenderUID:    selfUID,
			SenderSecUID: selfSecUID,
			RawContent:   rawContent,
			RefMsg:       refMsg,
			Visible:      true,
		}
		msg, assets, _ := e.normalizeToStoreMessage(ctx, rawEcho)
		msg.VersionMS = 0

		// Seed local media cache immediately for outbound image/file so GET /files/* works without re-downloading.
		// M17: Surface local cache seeding failure without failing the confirmed send or losing messageID.
		if len(cacheData) > 0 && opts.CacheMedia != nil && len(assets) > 0 && assets[0].FileID != "" {
			if cerr := opts.CacheMedia(ctx, assets[0].FileID, assets[0].Ext, cacheMIME, cacheData); cerr != nil {
				slog.Warn("douyin outbound media cache seed failed", "file_id", assets[0].FileID, "err", sanitizeDiagnosticError(cerr))
				if opts.OnCacheWarning != nil {
					opts.OnCacheWarning(assets[0].FileID, cerr)
				}
			}
		}

		// M3: Include remotely-confirmed message before local persistence so even a post-send
		// storage/lock error reports the known server_message_id back to the caller/outbox.
		sent = append(sent, msg)

		unlock, lerr := e.lockConv(ctx, conv.ConvID)
		if lerr != nil {
			return sent, lerr
		}
		// M1+M2: Provisional INSERT OR IGNORE does NOT advance head_covered_* or overwrite cmd=301.
		uerr := e.cfg.Store.InsertProvisionalSentMessage(ctx, msg)
		unlock()
		if uerr != nil {
			return sent, uerr
		}
	}
	return sent, nil
}

// parseCanonicalMessageID validates raw as a strict canonical positive int64 decimal string
// (rejecting leading zeros, '+' signs, non-digits, zero, or negative values) so SQLite
// lookups, recall checks, conflict comparisons, and protobuf varint encoding always agree.
func parseCanonicalMessageID(raw, field string) (string, int64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", 0, nil
	}
	id, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != trimmed {
		return "", 0, fmt.Errorf("%w: %s must be a canonical positive numeric Douyin message ID", store.ErrInvalidArgument, field)
	}
	return trimmed, id, nil
}

func expandOutboundSendBlocks(contents []model.SendContent, anchorID string) ([]model.SendContent, error) {
	expanded := make([]model.SendContent, 0, len(contents))
	for i, blk := range contents {
		if len(blk.Mentions) > 0 {
			return nil, fmt.Errorf("%w: contents[%d].mentions is not supported by Douyin", store.ErrInvalidArgument, i)
		}
		replyID, _, err := parseCanonicalMessageID(blk.ReplyToMessageID, fmt.Sprintf("contents[%d].replyToMessageID", i))
		if err != nil {
			return nil, err
		}
		if i == 0 && anchorID != "" {
			if replyID != "" && replyID != anchorID {
				return nil, fmt.Errorf("%w: anchorMessageID (%s) conflicts with contents[0].replyToMessageID (%s)", store.ErrInvalidArgument, anchorID, replyID)
			}
			replyID = anchorID
		}

		blkType := blk.Type
		switch blkType {
		case "", model.MessageTypeText, "mixed":
			hasText := strings.TrimSpace(blk.Content) != ""
			if !hasText && len(blk.Media) == 0 {
				return nil, fmt.Errorf("%w: contents[%d] requires non-empty content or media", store.ErrInvalidArgument, i)
			}
			if len(blk.Media) == 0 {
				expanded = append(expanded, model.SendContent{
					Type:             model.MessageTypeText,
					Content:          blk.Content,
					ReplyToMessageID: replyID,
				})
				continue
			}
			pendingReply := replyID
			if hasText {
				expanded = append(expanded, model.SendContent{
					Type:             model.MessageTypeText,
					Content:          blk.Content,
					ReplyToMessageID: pendingReply,
				})
				pendingReply = ""
			}
			for j, m := range blk.Media {
				rawURL := strings.TrimSpace(m.URL)
				if rawURL == "" {
					return nil, fmt.Errorf("%w: contents[%d].media[%d].url must be non-empty", store.ErrInvalidArgument, i, j)
				}
				switch {
				case m.Type == model.MediaTypeImage || (m.Type == "" && strings.HasPrefix(strings.ToLower(strings.TrimSpace(m.MIMEType)), "image/")):
					expanded = append(expanded, model.SendContent{
						Type:             model.MessageTypeImage,
						Media:            []model.SendMedia{m},
						ReplyToMessageID: pendingReply,
					})
				case m.Type == model.MediaTypeSticker:
					if strings.HasPrefix(rawURL, "media://") {
						expanded = append(expanded, model.SendContent{
							Type:             model.MessageTypeImage,
							Media:            []model.SendMedia{m},
							ReplyToMessageID: pendingReply,
						})
					} else {
						normURL := media.NormalizeCDNURL(rawURL)
						u, perr := url.Parse(normURL)
						if normURL == "" || perr != nil || media.ValidateHopURL(u) != nil {
							return nil, fmt.Errorf("%w: contents[%d].media[%d] sticker url must be an allowlisted Douyin CDN HTTPS URL", store.ErrInvalidArgument, i, j)
						}
						expanded = append(expanded, model.SendContent{
							Type:             model.MessageTypeSticker,
							Content:          blk.Content,
							Media:            []model.SendMedia{m},
							ReplyToMessageID: pendingReply,
						})
					}
				default:
					// File, video, voice, etc. attached from morning Chat UI composer are uploaded as Douyin files (aweType=15001).
					expanded = append(expanded, model.SendContent{
						Type:             model.MessageTypeFile,
						Media:            []model.SendMedia{m},
						ReplyToMessageID: pendingReply,
					})
				}
				pendingReply = ""
			}

		case model.MessageTypeImage, model.MessageTypeFile:
			if len(blk.Media) != 1 || strings.TrimSpace(blk.Media[0].URL) == "" {
				return nil, fmt.Errorf("%w: contents[%d] (%s) requires exactly 1 media item with non-empty url", store.ErrInvalidArgument, i, blkType)
			}
			expanded = append(expanded, model.SendContent{
				Type:             blkType,
				Media:            blk.Media,
				ReplyToMessageID: replyID,
			})

		case model.MessageTypeSticker:
			if len(blk.Media) > 1 {
				return nil, fmt.Errorf("%w: contents[%d] (sticker) accepts at most 1 media item", store.ErrInvalidArgument, i)
			}
			if len(blk.Media) == 1 {
				rawURL := media.NormalizeCDNURL(strings.TrimSpace(blk.Media[0].URL))
				u, perr := url.Parse(rawURL)
				if rawURL == "" || perr != nil || media.ValidateHopURL(u) != nil {
					return nil, fmt.Errorf("%w: contents[%d] sticker media url must be an allowlisted Douyin CDN HTTPS URL", store.ErrInvalidArgument, i)
				}
			} else if strings.TrimSpace(blk.Content) == "" {
				return nil, fmt.Errorf("%w: contents[%d] (sticker) requires media[0].url or non-empty content keyword", store.ErrInvalidArgument, i)
			}
			expanded = append(expanded, model.SendContent{
				Type:             model.MessageTypeSticker,
				Content:          blk.Content,
				Media:            blk.Media,
				ReplyToMessageID: replyID,
			})

		default:
			return nil, fmt.Errorf("%w: contents[%d].type %q is not supported by Douyin", store.ErrInvalidArgument, i, blk.Type)
		}
	}
	if len(expanded) < 1 || len(expanded) > 100 {
		return nil, fmt.Errorf("%w: total outbound messages (%d) must be between 1 and 100", store.ErrInvalidArgument, len(expanded))
	}
	return expanded, nil
}

func (e *Engine) verifyIdentityBarrier(ctx context.Context) (*douyin.UserProfile, error) {
	profile, err := e.ensureIdentity(ctx, false)
	if err != nil {
		if errors.Is(err, douyin.ErrAuthExpired) || errors.Is(err, auth.ErrAccountMismatch) {
			e.handlePathError(ctx, "poll", err)
		}
		return nil, err
	}
	return profile, nil
}

func (e *Engine) buildSendReference(ctx context.Context, convID, replyID string) (*douyin.SendReference, error) {
	ref := &douyin.SendReference{
		ServerMessageID: replyID,
		RefMsgType:      douyin.IMMsgTypeText,
	}
	target, err := e.cfg.Store.GetMessage(ctx, convID, replyID)
	if err != nil || target == nil {
		return ref, nil
	}
	// M4: Never read or leak recalled message raw_json in outbound f11 reference.
	if target.IsRecalled || target.MsgType == model.MessageTypeRecall {
		return nil, fmt.Errorf("%w: cannot reply to a recalled message", store.ErrInvalidArgument)
	}
	switch target.MsgType {
	case model.MessageTypeImage:
		ref.RefMsgType = douyin.IMMsgTypeImage
	case model.MessageTypeFile:
		ref.RefMsgType = douyin.IMMsgTypeFile
	case model.MessageTypeSticker:
		ref.RefMsgType = douyin.IMMsgTypeSticker
	default:
		ref.RefMsgType = douyin.IMMsgTypeText
	}
	ref.Content = target.Content
	ref.SenderUID = target.SenderUID
	ref.SenderSecUID = target.SenderSecUID
	if target.SenderUID != "" {
		if u, uerr := e.cfg.Store.GetUser(ctx, target.SenderUID); uerr == nil && u != nil && u.Nickname != "" {
			ref.Nickname = u.Nickname
		}
	}
	if rawJSON, rerr := e.cfg.Store.GetMessageRaw(ctx, replyID); rerr == nil && rawJSON != "" {
		ref.RawContent = rawJSON
	}
	return ref, nil
}

func deriveOutboundFileNameAndFormat(m model.SendMedia, mimeType string) (name string, format string) {
	name = sanitizeOutboundFileName(m.Name)
	if name == "" {
		if u, err := url.Parse(strings.TrimSpace(m.URL)); err == nil && u != nil {
			base := path.Base(u.Path)
			if base != "" && base != "." && base != "/" {
				name = sanitizeOutboundFileName(base)
			}
		}
	}
	if name != "" {
		if ext := strings.TrimPrefix(strings.ToLower(path.Ext(name)), "."); ext != "" {
			format = sanitizeExt(ext)
		}
	}
	if format == "" {
		format = extFromMIMEType(firstNonEmptyString(m.MIMEType, mimeType))
	}
	if format == "" {
		format = "bin"
	}
	if name == "" {
		name = "file." + format
	}
	return name, format
}

func sanitizeOutboundFileName(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, "\\", "/")
	s = path.Base(s)
	s = strings.NewReplacer("\r", "", "\n", "", "\x00", "").Replace(s)
	if s == "" || s == "." || s == ".." || s == "/" {
		return ""
	}
	return s
}

func sanitizeExt(ext string) string {
	ext = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(ext)), ".")
	if ext == "" || len(ext) > 16 {
		return ""
	}
	for i := 0; i < len(ext); i++ {
		c := ext[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return ""
		}
	}
	return ext
}

func extFromMIMEType(mt string) string {
	base, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(mt)), ";")
	switch strings.TrimSpace(base) {
	case "text/plain":
		return "txt"
	case "text/markdown":
		return "md"
	case "text/csv":
		return "csv"
	case "application/json":
		return "json"
	case "application/pdf":
		return "pdf"
	case "application/zip":
		return "zip"
	case "image/jpeg":
		return "jpg"
	case "image/png":
		return "png"
	case "image/webp":
		return "webp"
	case "image/gif":
		return "gif"
	default:
		return ""
	}
}

func firstNonEmptyString(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func (e *Engine) ensureOnlineAuth() error {
	if !e.hasCredentials() {
		return auth.ErrNotConfigured
	}
	if e.currentState() == StateAuthExpired {
		return douyin.ErrAuthExpired
	}
	return nil
}

// confirmNonCoreAuthExpired (Opus R3 G1) cross-checks a non-core endpoint's ErrAuthExpired
// against ProfileSelf so a single 403/permission rejection on Spotlight, Route 2 read-only tools,
// or SendMessage never trips global auth_expired or halts core IM sync while the session is active.
func (e *Engine) confirmNonCoreAuthExpired(ctx context.Context, err error) error {
	if err == nil || !errors.Is(err, douyin.ErrAuthExpired) {
		return err
	}
	if _, perr := e.cfg.Client.ProfileSelf(ctx); errors.Is(perr, douyin.ErrAuthExpired) {
		e.handlePathError(ctx, "poll", err)
		return err
	}
	return fmt.Errorf("%w: non-core endpoint rejected while session active", douyin.ErrDegraded)
}

func runRoute2Read[T any](e *Engine, ctx context.Context, fn func() (T, error)) (T, error) {
	var zero T
	if err := e.ensureOnlineAuth(); err != nil {
		return zero, err
	}
	resp, err := fn()
	if err != nil {
		return zero, e.confirmNonCoreAuthExpired(ctx, err)
	}
	return resp, nil
}

// NoticeList delegates to douyin.Client.NoticeList (and optionally NoticeCount) after checking auth readiness.
func (e *Engine) NoticeList(ctx context.Context, params douyin.NoticeListParams, includeCounts bool) (*douyin.NoticeListResponse, error) {
	return runRoute2Read(e, ctx, func() (*douyin.NoticeListResponse, error) {
		resp, err := e.cfg.Client.NoticeList(ctx, params)
		if err != nil {
			return nil, err
		}
		if includeCounts {
			counts, cerr := e.cfg.Client.NoticeCount(ctx)
			if cerr != nil {
				return nil, cerr
			}
			resp.Counts = counts
		}
		return resp, nil
	})
}

// WatchHistory delegates to douyin.Client.WatchHistory after checking auth readiness.
func (e *Engine) WatchHistory(ctx context.Context, maxCursor int64, count int) (*douyin.VideoListResponse, error) {
	return runRoute2Read(e, ctx, func() (*douyin.VideoListResponse, error) {
		return e.cfg.Client.WatchHistory(ctx, maxCursor, count)
	})
}

// WatchLaterList delegates to douyin.Client.WatchLaterList after checking auth readiness.
func (e *Engine) WatchLaterList(ctx context.Context, offset int64, count int) (*douyin.VideoListResponse, error) {
	return runRoute2Read(e, ctx, func() (*douyin.VideoListResponse, error) {
		return e.cfg.Client.WatchLaterList(ctx, offset, count)
	})
}

// CreatorWorks delegates to douyin.Client.CreatorWorks after checking auth readiness.
func (e *Engine) CreatorWorks(ctx context.Context, maxCursor int64, count int, status int) (*douyin.CreatorWorksResponse, error) {
	return runRoute2Read(e, ctx, func() (*douyin.CreatorWorksResponse, error) {
		return e.cfg.Client.CreatorWorks(ctx, maxCursor, count, status)
	})
}

// CreatorOverview delegates to douyin.Client.CreatorOverview after checking auth readiness.
func (e *Engine) CreatorOverview(ctx context.Context) (*douyin.CreatorOverviewResponse, error) {
	return runRoute2Read(e, ctx, func() (*douyin.CreatorOverviewResponse, error) {
		return e.cfg.Client.CreatorOverview(ctx)
	})
}

// ListStickers delegates to douyin.Client.ListStickers after checking auth readiness.
func (e *Engine) ListStickers(ctx context.Context) (*douyin.StickerListResponse, error) {
	return runRoute2Read(e, ctx, func() (*douyin.StickerListResponse, error) {
		return e.cfg.Client.ListStickers(ctx)
	})
}

// SearchStickers delegates to douyin.Client.SearchStickers after validating keyword and auth readiness.
func (e *Engine) SearchStickers(ctx context.Context, keyword string) (*douyin.StickerListResponse, error) {
	keyword = strings.TrimSpace(keyword)
	if keyword == "" {
		return nil, fmt.Errorf("%w: keyword is required", store.ErrInvalidArgument)
	}
	return runRoute2Read(e, ctx, func() (*douyin.StickerListResponse, error) {
		return e.cfg.Client.SearchStickers(ctx, keyword)
	})
}
