package channel

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"strings"
	"time"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

const douyinSkillMarkdown = `# Douyin Channel

This Douyin IM channel synchronizes direct messages, group chats, contacts (including following/mutual relations via ` + "`im/spotlight/relation`" + `), encrypted media, account notifications, watch lists, and Creator Center insights for a single bound Douyin account.

## Capabilities & Boundaries
- **Sending, Recalling & Reacting**:
  - ` + "`message.send`" + `: Supports sending ` + "`text`" + ` (including mixed ` + "`text`" + `/` + "`mixed`" + ` blocks with ` + "`media[]`" + ` from morning Chat UI), ` + "`image`" + `, ` + "`file`" + `, and ` + "`sticker`" + ` blocks (1–100 expanded outbound messages per call) with optional ` + "`replyToMessageID`" + ` or top-level ` + "`anchorMessageID`" + ` quoting to existing direct-message and group sessions. Image and file attachments (up to 50 MiB; non-image composer attachments such as video/pdf are uploaded as Douyin files) are read via morning's file API and uploaded encrypted through Volcengine VOD/TOS; stickers accept either an allowlisted Douyin sticker URL or a search keyword. Mentions, subsessions, options, explicit video/voice block types, and marking read are unsupported and rejected explicitly.
  - ` + "`message.recall`" + `: Recalls a sent message in a session (` + "`sessionID`" + `, ` + "`messageID`" + `) over Douyin's Frontier WebSocket (` + "`cmd=702`" + `).
  - ` + "`message.react`" + `: Adds or removes an emoji reaction (` + "`emoji`" + ` like ` + "`[微笑]`" + `, ` + "`微笑`" + `, or Unicode emoji; set ` + "`remove: true`" + ` to remove) over Frontier WebSocket (` + "`cmd=705`" + `).
  - **Only invoke ` + "`message.send`" + `, ` + "`message.recall`" + `, or ` + "`message.react`" + ` when the user explicitly asks** and verify the target session/message first.
- **Real-Time Sync, Sessions & Messages**: Incoming messages, recalls, and reactions are delivered in real time via Douyin's Frontier WebSocket (` + "`cmd=500`" + ` push wakeup) with automatic HTTP polling fallback when disconnected. Use ` + "`session.list`" + ` (filterable by ` + "`contactID`" + ` or ` + "`groupID`" + `), ` + "`message.list`" + ` (automatically backfills older history on demand via ` + "`cmd=301`" + `), ` + "`message.search`" + ` (literal substring search across visible messages), and ` + "`message.estimate`" + ` (real-time hour/day volume aggregation).
- **Contacts**: Contacts are enriched from both IM participants (` + "`im/user/info`" + `) and mutual/following relations (` + "`im/spotlight/relation`" + ` during initial sync and 24-hour periodic refresh), exposed via ` + "`sync.pull`" + ` and ` + "`contact.get`" + `.
- **Sticker Discovery & Account / Creator Read-Only Tools**:
  - ` + "`sticker.list`" + `: List available and trending Douyin IM stickers.
  - ` + "`sticker.search`" + `: Search Douyin IM stickers by ` + "`keyword`" + `.
  - ` + "`notice.list`" + `: Read Douyin notifications (follows, likes, comments, mentions, system notices) and optional unread counts (` + "`includeCounts: true`" + `).
  - ` + "`history.list`" + `: Read recent watch history with watch timestamps and video stats.
  - ` + "`watchlater.list`" + `: Read the account's watch-later video list.
  - ` + "`creator.works`" + `: Read published works and engagement metrics from Creator Center.
  - ` + "`creator.overview`" + `: Read Creator Center overview metrics (plays, fans, likes, comments, shares, profile views, search).
- **Diagnostics & Manual Sync**: Use ` + "`account.health`" + ` to check login status and Cookie expiry; use ` + "`sync.now`" + ` to trigger an immediate incremental sync; use ` + "`sync.conversation`" + ` to backfill older pages or refresh conversation metadata.

## Handling Authentication Errors
If any tool returns ` + "`channel.action_required`" + ` (HTTP 503), the Douyin session Cookie has expired or is not configured. Guide the administrator to open **Admin Plugins -> Douyin (/plugins/douyin/main)** to paste a fresh Cookie or Chrome Copy-as-cURL. Local cached messages remain readable while offline.
`

// DouyinIcon returns the self-contained single-path musical-note SVG icon for Douyin (Scheme B).
func DouyinIcon() *model.ChannelIcon {
	return &model.ChannelIcon{
		Path:    "M19.59 6.69a4.83 4.83 0 0 1-3.77-4.25V2h-3.45v13.67a2.89 2.89 0 0 1-2.88 2.5 2.89 2.89 0 0 1-2.89-2.89 2.89 2.89 0 0 1 2.89-2.89c.28 0 .54.04.79.1V9.01a6.27 6.27 0 0 0-.79-.05 6.34 6.34 0 0 0-6.34 6.34 6.34 6.34 0 0 0 6.34 6.34 6.34 6.34 0 0 0 6.33-6.34V8.69a8.18 8.18 0 0 0 4.78 1.52V6.76a4.85 4.85 0 0 1-1.01-.07Z",
		ViewBox: "0 0 24 24",
		Mode:    "fill",
	}
}

func avatarMediaRef(fileID string) string {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return ""
	}
	return "media://" + fileID + ".jpg"
}

func toModelPagination(p store.Pagination) model.Pagination {
	return model.Pagination{
		HasMoreBefore: p.HasMoreBefore,
		HasMoreAfter:  p.HasMoreAfter,
		BeforeCursor:  p.BeforeCursor,
		AfterCursor:   p.AfterCursor,
	}
}

func toModelContact(u store.User) model.Contact {
	displayName := u.Nickname
	if displayName == "" {
		displayName = u.UniqueID
	}
	if displayName == "" {
		displayName = u.UID
	}
	var payload jsontext.Value
	if u.SecUID != "" || u.UniqueID != "" {
		dy := map[string]any{}
		if u.SecUID != "" {
			dy["secUid"] = u.SecUID
		}
		if u.UniqueID != "" {
			dy["uniqueId"] = u.UniqueID
		}
		if raw, err := json.Marshal(map[string]any{"douyin": dy}); err == nil {
			payload = raw
		}
	}
	return model.Contact{
		ID:          u.UID,
		DisplayName: displayName,
		SortName:    displayName,
		Name:        u.Nickname,
		AvatarURL:   avatarMediaRef(u.AvatarFileID),
		Phones:      []string{},
		Emails:      []string{},
		Labels:      []string{},
		IsContact:   true,
		Payload:     payload,
	}
}

// groupDetailsWire ensures "members": [] is always serialized on group.get even for empty groups,
// satisfying channelclient.GetGroup's non-nil Members contract under json/v2.
type groupDetailsWire struct {
	DisplayName  string              `json:"displayName"`
	SortName     string              `json:"sortName"`
	Members      []model.GroupMember `json:"members"`
	ID           string              `json:"id"`
	Name         string              `json:"name"`
	Remark       string              `json:"remark"`
	AvatarURL    string              `json:"avatarURL"`
	Announcement string              `json:"announcement"`
	OwnerID      string              `json:"ownerID"`
	Payload      jsontext.Value      `json:"payload,omitzero"`
}

func toModelGroup(g store.Conversation, userLookup func(uid string) *store.User) model.Group {
	name := g.Name
	if name == "" {
		name = g.ConvID
	}
	members := make([]model.GroupMember, 0, len(g.ParticipantUIDs))
	for _, uid := range g.ParticipantUIDs {
		if uid == "" {
			continue
		}
		mName := uid
		if userLookup != nil {
			if u := userLookup(uid); u != nil && u.Nickname != "" {
				mName = u.Nickname
			}
		}
		members = append(members, model.GroupMember{
			ContactID:   uid,
			DisplayName: mName,
			SortName:    mName,
			Name:        mName,
		})
	}

	var payload jsontext.Value
	if g.MembersPartial || g.MemberCount > 0 || g.ShortID > 0 {
		dy := map[string]any{}
		if g.MembersPartial {
			dy["membersPartial"] = true
		}
		if g.MemberCount > 0 {
			dy["memberCount"] = g.MemberCount
		}
		if g.ShortID > 0 {
			dy["shortId"] = g.ShortID
		}
		if raw, err := json.Marshal(map[string]any{"douyin": dy}); err == nil {
			payload = raw
		}
	}

	return model.Group{
		ID:          g.ConvID,
		DisplayName: name,
		SortName:    name,
		Name:        name,
		AvatarURL:   avatarMediaRef(g.AvatarFileID),
		OwnerID:     g.OwnerUID,
		Members:     members,
		Payload:     payload,
	}
}

func toGroupDetailsWire(g model.Group) groupDetailsWire {
	members := g.Members
	if members == nil {
		members = []model.GroupMember{}
	}
	return groupDetailsWire{
		DisplayName:  g.DisplayName,
		SortName:     g.SortName,
		Members:      members,
		ID:           g.ID,
		Name:         g.Name,
		Remark:       g.Remark,
		AvatarURL:    g.AvatarURL,
		Announcement: g.Announcement,
		OwnerID:      g.OwnerID,
		Payload:      g.Payload,
	}
}

type sessionPayloadEnvelope struct {
	content.SessionPayload
	Douyin map[string]any `json:"douyin,omitempty"`
}

func (a *App) toModelSession(ctx context.Context, c store.Conversation) model.Session {
	name := c.Name
	avatar := avatarMediaRef(c.AvatarFileID)
	var contactID, groupID string
	var sp content.SessionPayload

	if c.ConvType == 2 {
		groupID = c.ConvID
		sp.ChatType = "group"
		if c.MemberCount > 0 {
			mc := int64(c.MemberCount)
			sp.MemberCount = &mc
		}
		if name == "" {
			name = c.ConvID
		}
	} else {
		contactID = c.PeerUID
		if c.ConvType == 1 || contactID != "" {
			sp.ChatType = "direct"
		}
		if contactID != "" {
			var u *store.User
			if c.PeerUserLoaded {
				u = c.PeerUser
			} else if loaded, err := a.cfg.Store.GetUser(ctx, contactID); err == nil {
				u = loaded
			}
			if u != nil {
				if name == "" && u.Nickname != "" {
					name = u.Nickname
				}
				if avatar == "" && u.AvatarFileID != "" {
					avatar = avatarMediaRef(u.AvatarFileID)
				}
				if handle := strings.TrimSpace(u.UniqueID); handle != "" {
					sp.Handle = handle
				}
			}
		}
		if name == "" {
			if contactID != "" {
				name = contactID
			} else {
				name = c.ConvID
			}
		}
	}

	if c.UnreadCount >= 0 {
		uc := int64(c.UnreadCount)
		sp.UnreadCount = &uc
	}

	var dy map[string]any
	if c.ShortID > 0 || c.MembersPartial {
		dy = make(map[string]any)
		if c.ShortID > 0 {
			dy["shortId"] = c.ShortID
		}
		if c.MembersPartial {
			dy["membersPartial"] = true
		}
	}
	var payload jsontext.Value
	if raw, err := json.Marshal(sessionPayloadEnvelope{SessionPayload: sp, Douyin: dy}); err == nil && len(raw) > 0 && string(raw) != "{}" {
		payload = jsontext.Value(raw)
	}

	var lastTime time.Time
	if c.LastMessageTime > 0 {
		lastTime = time.UnixMilli(c.LastMessageTime).UTC()
	}

	// Older history beyond the initial head window is fetched lazily on demand via message.list / sync.conversation;
	// only report "indexing" before a session's initial head sync has completed.
	indexingState := "indexing"
	if c.HeadCoveredTimeMS > 0 || c.HistoryExhausted || c.LastSweptAt > 0 {
		indexingState = "indexed"
	}

	return model.Session{
		ID:              c.ConvID,
		IndexingState:   indexingState,
		Name:            name,
		AvatarURL:       avatar,
		ContactID:       contactID,
		GroupID:         groupID,
		LastMessageTime: lastTime,
		Content:         c.LastMessagePreview,
		Payload:         payload,
	}
}

func (a *App) emojiRegistry() *synceng.EmojiRegistry {
	if a.cfg.EmojiRegistry != nil {
		return a.cfg.EmojiRegistry
	}
	if a.cfg.Sync != nil {
		return a.cfg.Sync.EmojiRegistry()
	}
	return nil
}

func (a *App) toModelMessage(ctx context.Context, m store.Message, selfUID string, convCache map[string]*store.Conversation, userCache map[string]*store.User) model.Message {
	var conv *store.Conversation
	if convCache != nil {
		if c, ok := convCache[m.ConvID]; ok {
			conv = c
		}
	}
	if conv == nil {
		if c, err := a.cfg.Store.GetConversation(ctx, m.ConvID); err == nil && c != nil {
			conv = c
			if convCache != nil {
				convCache[m.ConvID] = c
			}
		}
	}

	lookupUser := func(uid string) *store.User {
		if uid == "" {
			return nil
		}
		if userCache != nil {
			if u, ok := userCache[uid]; ok {
				return u
			}
		}
		u, err := a.cfg.Store.GetUser(ctx, uid)
		if err != nil {
			u = nil
		}
		if userCache != nil {
			userCache[uid] = u
		}
		return u
	}

	sessionName := ""
	if conv != nil {
		sessionName = conv.Name
		if sessionName == "" && conv.PeerUID != "" {
			if u := lookupUser(conv.PeerUID); u != nil && u.Nickname != "" {
				sessionName = u.Nickname
			}
		}
		if sessionName == "" {
			sessionName = conv.ConvID
		}
	}

	var senderUser *store.User
	senderName := ""
	if m.SenderUID != "" {
		senderUser = lookupUser(m.SenderUID)
		if senderUser != nil && senderUser.Nickname != "" {
			senderName = senderUser.Nickname
		} else {
			senderName = m.SenderUID
		}
	}

	var mediaItems []model.Media
	if m.MediaJSON != "" && m.MediaJSON != "[]" {
		_ = json.Unmarshal([]byte(m.MediaJSON), &mediaItems)
	}
	if mediaItems == nil {
		mediaItems = []model.Media{}
	}

	var submessages []model.Submessage
	if m.SubmessagesJSON != "" {
		_ = json.Unmarshal([]byte(m.SubmessagesJSON), &submessages)
	}

	msgType := m.MsgType
	if msgType == "" {
		msgType = model.MessageTypeOther
	}

	payload := a.enrichMessagePayload(m, msgType, conv, senderUser)

	var msgTime time.Time
	if m.TimestampMS > 0 {
		msgTime = time.UnixMilli(m.TimestampMS).UTC()
	}

	msgContent := normalizeChannelMessageContent(msgType, m.Content, mediaItems)

	return model.Message{
		ID:              m.ServerID,
		SessionID:       m.ConvID,
		SessionName:     sessionName,
		SenderID:        m.SenderUID,
		SenderName:      senderName,
		IsSelf:          selfUID != "" && m.SenderUID == selfUID,
		IsMentionSelf:   false,
		Time:            msgTime,
		Type:            msgType,
		Content:         msgContent,
		Media:           mediaItems,
		Mentions:        []model.Mention{},
		Payload:         payload,
		ReplyTo:         m.ReplyToID,
		SubmessageCount: len(submessages),
		Submessages:     submessages,
	}
}

// normalizeChannelMessageContent suppresses redundant filename captions on file messages
// at the Channel output boundary so morning renders a single clean file card for both new
// and legacy SQLite rows while preserving filenames in SQLite for search and session previews.
func normalizeChannelMessageContent(msgType, msgContent string, mediaItems []model.Media) string {
	if msgType == model.MessageTypeFile &&
		len(mediaItems) > 0 &&
		mediaItems[0].Type == model.MediaTypeFile {
		if name := strings.TrimSpace(mediaItems[0].Name); name != "" {
			trimmed := strings.TrimSpace(msgContent)
			if trimmed == "[文件] "+name || trimmed == name {
				return "[文件]"
			}
		}
	}
	return msgContent
}

func (a *App) enrichMessagePayload(
	m store.Message,
	msgType string,
	conv *store.Conversation,
	senderUser *store.User,
) jsontext.Value {
	var rawTrimmed string
	var baseValid bool
	if trimmed := strings.TrimSpace(m.PayloadJSON); len(trimmed) > 0 && trimmed[0] == '{' {
		v := jsontext.Value(trimmed)
		if v.IsValid() {
			rawTrimmed = trimmed
			baseValid = true
		}
	}

	var senderHandle, senderAvatar, senderRole string
	if senderUser != nil {
		senderHandle = strings.TrimSpace(senderUser.UniqueID)
		senderAvatar = avatarMediaRef(senderUser.AvatarFileID)
	}
	if conv != nil && conv.ConvType == 2 && conv.OwnerUID != "" && m.SenderUID == conv.OwnerUID {
		senderRole = "owner"
	}
	hasSender := senderHandle != "" || senderAvatar != "" || senderRole != ""

	reg := a.emojiRegistry()
	var textEmojiEntities []content.Entity
	if msgType == model.MessageTypeText && m.Content != "" && reg != nil && reg.Len() > 0 {
		textEmojiEntities = scanEmojiEntities(m.Content, reg)
	}

	needQuoteCheck := baseValid && reg != nil && reg.Len() > 0 && strings.Contains(rawTrimmed, `"quote"`)
	needReactionCheck := baseValid && reg != nil && reg.Len() > 0 && strings.Contains(rawTrimmed, `"reactions"`)

	if !hasSender && !m.IsRecalled && len(textEmojiEntities) == 0 && !needQuoteCheck && !needReactionCheck {
		if baseValid {
			return jsontext.Value(rawTrimmed)
		}
		return nil
	}

	payloadMap := make(map[string]json.RawMessage)
	if baseValid {
		if err := json.Unmarshal([]byte(rawTrimmed), &payloadMap); err != nil {
			payloadMap = make(map[string]json.RawMessage)
		}
	}
	modified := false

	// 1. Standard Sender metadata (preserve any pre-existing sender fields).
	if hasSender {
		var sender content.Sender
		if existing, ok := payloadMap["sender"]; ok {
			_ = json.Unmarshal(existing, &sender)
		}
		if sender.Handle == "" && senderHandle != "" {
			sender.Handle = senderHandle
			modified = true
		}
		if sender.Avatar == "" && senderAvatar != "" {
			sender.Avatar = senderAvatar
			modified = true
		}
		if sender.Role == "" && senderRole != "" {
			sender.Role = senderRole
			modified = true
		}
		if raw, err := json.Marshal(&sender); err == nil {
			payloadMap["sender"] = raw
		}
	}

	// 2. Standard Meta metadata (Recalled).
	if m.IsRecalled {
		var meta content.Meta
		if existing, ok := payloadMap["meta"]; ok {
			_ = json.Unmarshal(existing, &meta)
		}
		if !meta.Recalled {
			meta.Recalled = true
			if raw, err := json.Marshal(&meta); err == nil {
				payloadMap["meta"] = raw
				modified = true
			}
		}
	}

	// 3. Official Douyin inline emoji entities on MessageTypeText (retroactive for stored rows).
	if len(textEmojiEntities) > 0 {
		var existing []content.Entity
		if rawEnt, ok := payloadMap["entities"]; ok {
			_ = json.Unmarshal(rawEnt, &existing)
		}
		merged, added := mergeEntities(existing, textEmojiEntities)
		if added {
			if raw, err := json.Marshal(merged); err == nil {
				payloadMap["entities"] = raw
				modified = true
			}
		}
	}

	// 4. Official Douyin inline emoji entities on Quote.Content.
	if needQuoteCheck {
		if rawQuote, ok := payloadMap["quote"]; ok {
			var q content.Quote
			if json.Unmarshal(rawQuote, &q) == nil && q.Content != "" {
				if qEnts := scanEmojiEntities(q.Content, reg); len(qEnts) > 0 {
					merged, added := mergeEntities(q.Entities, qEnts)
					if added {
						q.Entities = merged
						if raw, err := json.Marshal(&q); err == nil {
							payloadMap["quote"] = raw
							modified = true
						}
					}
				}
			}
		}
	}

	// 5. Official Douyin reaction icons from EmojiRegistry.
	if needReactionCheck {
		if rawReactions, ok := payloadMap["reactions"]; ok {
			var reactions []content.Reaction
			if json.Unmarshal(rawReactions, &reactions) == nil && len(reactions) > 0 {
				reactionsChanged := false
				for i := range reactions {
					if reactions[i].Image == "" && reactions[i].Name != "" {
						if mediaRef, found := reg.Lookup(reactions[i].Name); found {
							reactions[i].Image = mediaRef
							reactionsChanged = true
						}
					}
				}
				if reactionsChanged {
					if raw, err := json.Marshal(reactions); err == nil {
						payloadMap["reactions"] = raw
						modified = true
					}
				}
			}
		}
	}

	if !modified {
		if baseValid {
			return jsontext.Value(rawTrimmed)
		}
		return nil
	}
	if len(payloadMap) == 0 {
		return nil
	}
	raw, err := json.Marshal(payloadMap)
	if err != nil {
		if baseValid {
			return jsontext.Value(rawTrimmed)
		}
		return nil
	}
	return jsontext.Value(raw)
}

// scanEmojiEntities scans plain text for official Douyin inline emoji tokens (e.g. "[捂脸]")
// present in reg and returns UTF-16 code-unit indexed content.Entity items.
func scanEmojiEntities(text string, reg *synceng.EmojiRegistry) []content.Entity {
	if text == "" || reg == nil {
		return nil
	}
	var entities []content.Entity
	i := 0
	for i < len(text) {
		openIdx := strings.IndexByte(text[i:], '[')
		if openIdx < 0 {
			break
		}
		start := i + openIdx
		// Scan forward for the matching ']', restarting if a nested '[' appears before ']'.
		closeIdx := -1
		for j := start + 1; j < len(text); j++ {
			if text[j] == '[' {
				start = j
				continue
			}
			if text[j] == ']' {
				closeIdx = j
				break
			}
		}
		if closeIdx < 0 {
			break
		}
		end := closeIdx + 1
		token := text[start:end]
		if mediaRef, ok := reg.Lookup(token); ok {
			off, length := content.UTF16Range(text, start, end)
			if length > 0 {
				entities = append(entities, content.Entity{
					Type:   "emoji",
					Offset: off,
					Length: length,
					Image:  mediaRef,
				})
			}
		}
		i = end
	}
	return entities
}

func mergeEntities(existing, additions []content.Entity) ([]content.Entity, bool) {
	if len(additions) == 0 {
		return existing, false
	}
	type key struct {
		typ    string
		offset int
		length int
	}
	seen := make(map[key]struct{}, len(existing))
	for _, e := range existing {
		seen[key{typ: e.Type, offset: e.Offset, length: e.Length}] = struct{}{}
	}
	out := append([]content.Entity(nil), existing...)
	added := false
	for _, e := range additions {
		k := key{typ: e.Type, offset: e.Offset, length: e.Length}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, e)
		added = true
	}
	return out, added
}

func toModelEstimate(est store.MessageEstimate) model.MessageEstimate {
	totalTypes := est.Total.Types
	if totalTypes == nil {
		totalTypes = map[string]int64{}
	}
	items := make([]model.MessageEstimateItem, 0, len(est.Items))
	for _, b := range est.Items {
		bt := b.Types
		if bt == nil {
			bt = map[string]int64{}
		}
		items = append(items, model.MessageEstimateItem{
			Start:     b.Start,
			End:       b.End,
			Messages:  b.Messages,
			TextBytes: b.TextBytes,
			Types:     bt,
		})
	}
	return model.MessageEstimate{
		G:     est.G,
		Start: est.Start,
		End:   est.End,
		Total: model.MessageEstimateCounts{
			Messages:  est.Total.Messages,
			TextBytes: est.Total.TextBytes,
			Types:     totalTypes,
		},
		Items: items,
	}
}
