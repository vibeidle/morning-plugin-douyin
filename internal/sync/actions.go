package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

// NormalizeReactionKey converts a user-supplied emoji label (e.g. "[微笑]", "微笑", "se:[微笑]", or "👍")
// into the canonical ByteDance IM property key (e.g. "se:[微笑]" or "se:👍").
// Returns "" if emoji is empty or blank.
func NormalizeReactionKey(emoji string, reg *EmojiRegistry) string {
	s := strings.TrimSpace(emoji)
	if s == "" {
		return ""
	}
	if rest, ok := strings.CutPrefix(s, "se:"); ok {
		rest = strings.TrimSpace(rest)
		if rest == "" {
			return ""
		}
		return "se:" + rest
	}
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		if strings.TrimSpace(s[1:len(s)-1]) == "" {
			return ""
		}
		return "se:" + s
	}
	if reg != nil {
		bracketed := "[" + s + "]"
		if _, ok := reg.Lookup(bracketed); ok {
			return "se:" + bracketed
		}
	}
	return "se:" + s
}

// RecallMessage recalls an existing message via Frontier WebSocket cmd=702 and triggers a
// best-effort head catch-up so local SQLite and Morning reflect the recall immediately.
func (e *Engine) RecallMessage(ctx context.Context, convID, messageID string) error {
	if err := e.ensureOnlineAuth(); err != nil {
		return err
	}
	convID = strings.TrimSpace(convID)
	messageID = strings.TrimSpace(messageID)
	if convID == "" {
		return fmt.Errorf("%w: sessionID is required", store.ErrInvalidArgument)
	}
	canonicalMsgID, msgIDInt, err := parseCanonicalMessageID(messageID, "messageID")
	if err != nil {
		return err
	}
	if canonicalMsgID == "" {
		return fmt.Errorf("%w: messageID must be a canonical positive numeric Douyin message ID", store.ErrInvalidArgument)
	}
	msgIDNum := uint64(msgIDInt)

	profile, err := e.verifyIdentityBarrier(ctx)
	if err != nil {
		return err
	}

	conv, err := e.cfg.Store.GetConversation(ctx, convID)
	if err != nil {
		return err
	}
	if conv.ShortID <= 0 {
		return fmt.Errorf("%w: conversation %s is missing short_id", store.ErrInvalidArgument, conv.ConvID)
	}
	convType := uint64(conv.ConvType)
	if convType == 0 {
		convType = 1
	}

	// M1: Re-verify bound identity right before outbound cmd=702 recall write.
	profile, err = e.verifyIdentityBarrier(ctx)
	if err != nil {
		return err
	}

	if err := e.cfg.Client.RecallMessage(ctx, profile.UID, douyin.RecallMessageRequest{
		ConvID:          conv.ConvID,
		ConvShortID:     uint64(conv.ShortID),
		ConvType:        convType,
		ServerMessageID: msgIDNum,
	}); err != nil {
		return e.confirmNonCoreAuthExpired(ctx, err)
	}

	// Best-effort immediate refresh so SQLite and Morning delta reflect the recall right away,
	// respecting long-outage suppression (M15).
	emitCreated := !e.shouldSuppressCreated(ctx)
	_, _ = e.catchUpConversationHead(ctx, *conv, emitCreated, true, false, nil)
	return nil
}

// ReactMessage adds or removes an emoji reaction on an existing message via Frontier WebSocket cmd=705
// and triggers a best-effort head catch-up so payload.reactions updates immediately.
// Returns the normalized ByteDance reaction key (e.g. "se:[微笑]").
func (e *Engine) ReactMessage(ctx context.Context, convID, messageID, emoji string, remove bool) (string, error) {
	if err := e.ensureOnlineAuth(); err != nil {
		return "", err
	}
	convID = strings.TrimSpace(convID)
	messageID = strings.TrimSpace(messageID)
	if convID == "" {
		return "", fmt.Errorf("%w: sessionID is required", store.ErrInvalidArgument)
	}
	canonicalMsgID, msgIDInt, err := parseCanonicalMessageID(messageID, "messageID")
	if err != nil {
		return "", err
	}
	if canonicalMsgID == "" {
		return "", fmt.Errorf("%w: messageID must be a canonical positive numeric Douyin message ID", store.ErrInvalidArgument)
	}
	messageID = canonicalMsgID
	msgIDNum := uint64(msgIDInt)
	key := NormalizeReactionKey(emoji, e.emojiReg)
	if key == "" {
		return "", fmt.Errorf("%w: emoji is required", store.ErrInvalidArgument)
	}

	profile, err := e.verifyIdentityBarrier(ctx)
	if err != nil {
		return "", err
	}

	conv, err := e.cfg.Store.GetConversation(ctx, convID)
	if err != nil {
		return "", err
	}
	if conv.ShortID <= 0 {
		return "", fmt.Errorf("%w: conversation %s is missing short_id", store.ErrInvalidArgument, conv.ConvID)
	}
	convType := uint64(conv.ConvType)
	if convType == 0 {
		convType = 1
	}

	ticket := e.getConvTicket(conv.ConvID)
	fromCache := ticket != ""
	if ticket == "" {
		// R2-P1: Fetch ticket on a stable identityEpoch; fail closed with ErrDegraded if rotations
		// exhaust the retry budget instead of issuing a ticketless cmd=705 write.
		fetched, verified, ferr := e.fetchSettledConvTicket(ctx, conv.ConvID, uint64(conv.ShortID), convType)
		if ferr != nil {
			return "", ferr
		}
		ticket = fetched
		profile = verified
	} else {
		// M1: Re-verify bound identity right before outbound cmd=705 write.
		profile, err = e.verifyIdentityBarrier(ctx)
		if err != nil {
			return "", err
		}
	}

	clientMsgID := e.extractStoredClientMsgID(ctx, messageID)
	op := douyin.ModifyPropertyOpAdd
	if remove {
		op = douyin.ModifyPropertyOpRemove
	}

	req := douyin.ModifyPropertyRequest{
		ConvID:          conv.ConvID,
		ConvType:        convType,
		ConvShortID:     uint64(conv.ShortID),
		ServerMessageID: msgIDNum,
		ClientMessageID: clientMsgID,
		Operation:       op,
		Key:             key,
		Value:           "",
		IdempotentID:    profile.UID,
		Ticket:          ticket,
	}

	err = e.cfg.Client.ModifyMessageProperty(ctx, profile.UID, req)
	if err != nil && !errors.Is(err, douyin.ErrAuthExpired) && fromCache {
		// Retry once with a freshly fetched cmd=610 ticket settled on a stable epoch.
		refreshed, verified, ferr := e.fetchSettledConvTicket(ctx, conv.ConvID, uint64(conv.ShortID), convType)
		if ferr != nil {
			return "", ferr
		}
		if refreshed != "" && refreshed != ticket {
			req.IdempotentID = verified.UID
			req.Ticket = refreshed
			err = e.cfg.Client.ModifyMessageProperty(ctx, verified.UID, req)
		}
	}
	if err != nil {
		return "", e.confirmNonCoreAuthExpired(ctx, err)
	}

	// Best-effort immediate refresh so SQLite payload.reactions updates right away,
	// respecting long-outage suppression (M15).
	emitCreated := !e.shouldSuppressCreated(ctx)
	_, _ = e.catchUpConversationHead(ctx, *conv, emitCreated, true, false, nil)
	return key, nil
}

const maxTicketFetchAttempts = 4

// fetchSettledConvTicket fetches a cmd=610 conversation ticket bound to a stable identityEpoch.
// If NotifyCredentialsChanged advances identityEpoch while cmd=610 is in flight, it re-verifies
// identity and retries up to maxTicketFetchAttempts times. If credentials keep rotating and the
// budget is exhausted without settling on a stable epoch, it fails closed with douyin.ErrDegraded
// so callers NEVER issue a stale or ticketless cmd=705 write (R2-P1).
// When a fetch completes on a stable epoch and the server legitimately returns no ticket,
// it returns ("", verifiedProfile, nil), preserving Wave C optional-ticket behavior.
func (e *Engine) fetchSettledConvTicket(ctx context.Context, convID string, shortID, convType uint64) (string, *douyin.UserProfile, error) {
	for attempt := 0; attempt < maxTicketFetchAttempts; attempt++ {
		startEpoch := e.currentIdentityEpoch()
		fetched, stale := e.fetchConvTicket(ctx, convID, shortID, convType)
		if stale || e.currentIdentityEpoch() != startEpoch {
			if _, err := e.verifyIdentityBarrier(ctx); err != nil {
				return "", nil, err
			}
			continue
		}
		profile, err := e.verifyIdentityBarrier(ctx)
		if err != nil {
			return "", nil, err
		}
		if e.currentIdentityEpoch() != startEpoch {
			continue
		}
		return fetched, profile, nil
	}
	return "", nil, fmt.Errorf("%w: credentials changed during ticket fetch", douyin.ErrDegraded)
}

func (e *Engine) fetchConvTicket(ctx context.Context, convID string, shortID, convType uint64) (ticket string, stale bool) {
	startEpoch := e.currentIdentityEpoch()
	infos, err := e.cfg.Client.GetConversationInfoList(ctx, []douyin.ConversationInfoReq{{
		ConvID:   convID,
		ShortID:  shortID,
		ConvType: convType,
	}})
	if e.currentIdentityEpoch() != startEpoch {
		return "", true
	}
	if err != nil {
		return "", false
	}
	for _, info := range infos {
		if info.ConvID == convID && strings.TrimSpace(info.Ticket) != "" {
			tkt := strings.TrimSpace(info.Ticket)
			e.setConvTicket(convID, tkt, startEpoch)
			if e.currentIdentityEpoch() != startEpoch {
				return "", true
			}
			return tkt, false
		}
	}
	return "", false
}

func (e *Engine) extractStoredClientMsgID(ctx context.Context, serverID string) string {
	// M20: Prefer persisted s:client_message_id from authoritative f9 ext (stored in payload.douyin.clientMessageId).
	if msg, err := e.cfg.Store.GetMessageAny(ctx, serverID); err == nil && msg != nil {
		if strings.TrimSpace(msg.PayloadJSON) != "" {
			var p struct {
				Douyin struct {
					ClientMessageID string `json:"clientMessageId"`
				} `json:"douyin"`
			}
			if json.Unmarshal([]byte(msg.PayloadJSON), &p) == nil && strings.TrimSpace(p.Douyin.ClientMessageID) != "" {
				return strings.TrimSpace(p.Douyin.ClientMessageID)
			}
		}
		if strings.TrimSpace(msg.RawJSON) != "" {
			var obj map[string]any
			if json.Unmarshal([]byte(msg.RawJSON), &obj) == nil {
				for _, k := range []string{"client_message_id", "s:client_message_id"} {
					if s, ok := obj[k].(string); ok && strings.TrimSpace(s) != "" {
						return strings.TrimSpace(s)
					}
				}
			}
		}
	}
	return ""
}
