package douyin

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"math"
	"mime"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/vibeidle/morning/pkg/channel/content"
	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"
	"github.com/vibeidle/morning/pkg/mediaref"
)

const (
	maxForwardSubmessages = 1000
	maxForwardDepth       = 5
	maxInlinePicBytes     = 256 << 10 // 256 KiB decoded
)

var (
	commodityIDRe          = regexp.MustCompile(`commodity_id=(\d+)`)
	redPacketTitleAmountRe = regexp.MustCompile(`[¥￥]\s*(\d+(?:\.\d{1,2})?)`)
	sysInviteRe            = regexp.MustCompile(`^(.+?)邀请(.+?)加入了?群聊$`)
	sysRemoveRe            = regexp.MustCompile(`^(.+?)将(.+?)移出了?群聊$`)
	sysLeaveRe             = regexp.MustCompile(`^(.+?)退出了?群聊$`)
	sysTitleChangeRe       = regexp.MustCompile(`^(.+?)(?:将群名称修改为|将群名修改为|修改群名称为|修改群名为)[“"](.+?)[”"]$`)
)

// NormalizeMessage converts a decoded ByteDance IM RawMessage into morning's standard
// NormalizedMessage representation (aligned with SPEC §3.4 & §3.6).
func NormalizeMessage(raw RawMessage, alloc FileIDAllocator) NormalizedMessage {
	return NormalizeMessageWithSelf(raw, "", alloc)
}

// NormalizeMessageWithSelf converts a decoded ByteDance IM RawMessage using selfUID
// to evaluate Douyin's s:visible / s:invisible UID-scoped visibility flags.
func NormalizeMessageWithSelf(raw RawMessage, selfUID string, alloc FileIDAllocator) NormalizedMessage {
	if alloc == nil {
		alloc = func(string) string { return id.NewTypeID("file") }
	}
	isRecalled := raw.IsRecalled || DetectRecalled(raw.Ext)
	visible := DetectVisibleForUser(raw.TypeCode, raw.Ext, selfUID)
	if IsControlMessage(raw.TypeCode, raw.ServerID, raw.RawContent, raw.Ext) {
		visible = false
	}
	emptyRaw := isEmptyJSONObject(raw.RawContent)
	if isRecalled && emptyRaw && raw.RefMsg == nil {
		vis := ""
		if raw.Ext != nil {
			vis = strings.TrimSpace(raw.Ext["s:visible"])
		}
		if vis != "0" && !strings.EqualFold(vis, "all") {
			visible = false
		}
	}
	if emptyRaw && raw.RefMsg == nil && len(raw.Ext) > 0 {
		vis := strings.TrimSpace(raw.Ext["s:visible"])
		inv := strings.TrimSpace(raw.Ext["s:invisible"])
		if (vis != "" && vis != "0" && !strings.EqualFold(vis, "all")) ||
			inv != "" ||
			strings.EqualFold(strings.TrimSpace(raw.Ext["a:is_server"]), "true") ||
			strings.EqualFold(strings.TrimSpace(raw.Ext["s:do_not_increase_unread"]), "true") {
			visible = false
		}
	}
	targetServerID := raw.TargetServerID
	if targetServerID == "" && raw.Ext != nil {
		targetServerID = ExtractRecallTargetID(raw.Ext)
	}

	nm := NormalizedMessage{
		ServerID:       raw.ServerID,
		ConvID:         raw.ConvID,
		SenderUID:      raw.SenderUID,
		SenderSecUID:   raw.SenderSecUID,
		CreatedAtUS:    raw.CreatedAtUS,
		TimestampMS:    raw.TimestampMS,
		VersionMS:      raw.VersionMS,
		Visible:        visible,
		IsRecalled:     isRecalled,
		TargetServerID: targetServerID,
		Ext:            raw.Ext,
		RawJSON:        raw.RawContent,
		AweType:        -1,
	}

	var stdPayload content.Payload
	var douyinExt map[string]any
	setDouyin := func(k string, v any) {
		if v == nil || v == "" {
			return
		}
		if douyinExt == nil {
			douyinExt = make(map[string]any)
		}
		douyinExt[k] = v
	}

	if raw.Ext != nil {
		if cid := firstNonEmptyStr(raw.Ext["s:client_message_id"], raw.Ext["client_message_id"]); cid != "" {
			setDouyin("clientMessageId", cid)
		}
	}

	if raw.RefMsg != nil && (raw.RefMsg.ServerID != "" || raw.RefMsg.Content != "" || raw.RefMsg.Nickname != "") {
		nm.ReplyToID = raw.RefMsg.ServerID
		stdPayload.Quote = &content.Quote{
			MessageID:  raw.RefMsg.ServerID,
			SenderName: raw.RefMsg.Nickname,
			Content:    extractRefText(raw.RefMsg),
		}
	}

	cj := parseRawJSONObject(raw.RawContent)
	if cj != nil {
		nm.AweType = intFromAny(cj["aweType"], -1)
	}

	if isRecalled {
		nm.Type = model.MessageTypeRecall
		nm.Content = "撤回了一条消息"
		stdPayload.Meta = &content.Meta{Recalled: true}
		if raw.Ext != nil {
			setDouyin("recallUid", raw.Ext["s:recall_uid"])
			setDouyin("recallRole", raw.Ext["s:recall_role"])
		}
		nm.Payload = marshalCombinedPayload(stdPayload, douyinExt)
		return nm
	}

	stdPayload.Reactions = extractReactions(raw.Properties, selfUID)

	if cj == nil {
		if raw.RawContent != "" {
			nm.Type = model.MessageTypeText
			nm.Content = raw.RawContent
			nm.TextBytes = len(nm.Content)
		} else {
			nm.Type = model.MessageTypeOther
		}
		nm.Payload = marshalCombinedPayload(stdPayload, douyinExt)
		return nm
	}

	awe := nm.AweType
	switch {
	case awe == 13600:
		normalizeForward(&nm, cj, &stdPayload, setDouyin)
	case awe == 2702 || awe == 2703 || awe == 2704 || isImageJSON(cj):
		normalizeImage(&nm, cj, raw.ServerID, alloc)
	case isVideoJSON(cj):
		normalizeVideo(&nm, cj, raw.ServerID, alloc, setDouyin)
	case isVoiceJSON(cj):
		normalizeVoice(&nm, cj, raw.ServerID, alloc)
	case (awe >= 500 && awe <= 520) || cj["stickers"] != nil || cj["joker_stickers"] != nil:
		normalizeSticker(&nm, cj, alloc)
	case awe == 15001 || isFileJSON(cj):
		normalizeFile(&nm, cj, raw.ServerID, alloc, setDouyin)
	case isContactCardJSON(cj):
		normalizeContactCard(&nm, cj, alloc, &stdPayload, setDouyin)
	case isShareLinkJSON(cj, awe):
		nm.Type = model.MessageTypeLink
		link, dyKind, itemID, author := extractShareLink(cj, awe, &nm, alloc, raw.ServerID)
		stdPayload.Link = link
		nm.Content = firstNonEmptyStr(link.Title, link.Description, "[分享]")
		setDouyin("kind", dyKind)
		setDouyin("itemId", itemID)
		setDouyin("author", author)
		if awe >= 0 {
			setDouyin("aweType", awe)
		}
	case isSystemTipsJSON(cj, awe):
		nm.Type = model.MessageTypeSystem
		nm.Content = renderSystemTemplate(cj)
		if ev := extractSystemEvent(cj, nm.Content); ev != nil {
			stdPayload.Event = ev
		}
	case isRedPacketJSON(cj):
		nm.Type = model.MessageTypeOther
		payment, fallbackContent := extractRedPacket(cj)
		stdPayload.Payment = payment
		nm.Content = fallbackContent
		setDouyin("kind", "redpacket")
		setDouyin("orderNo", firstFieldStr(cj, "order_no", "redpacket_no"))
	case awe == 0 || awe == 700 || awe == 701 || awe == 703:
		if text := rawNonEmptyField(cj, "text", "description"); text != "" {
			nm.Type = model.MessageTypeText
			nm.Content = text
			setDouyin("relatedItemId", pathStr(cj, "related_share_video.itemId"))
		} else {
			nm.Type = model.MessageTypeOther
			nm.Content = firstNonEmptyStr(firstFieldStr(cj, "push_detail", "hint_text"), "[其他消息]")
			if awe >= 0 {
				setDouyin("aweType", awe)
			}
		}
	default:
		nm.Type = model.MessageTypeOther
		nm.Content = firstNonEmptyStr(firstFieldStr(cj, "text", "push_detail", "display_name"), "[其他消息]")
		if awe >= 0 {
			setDouyin("aweType", awe)
		}
	}

	if nm.Visible && (nm.Type == model.MessageTypeSystem || nm.Type == model.MessageTypeOther) && isVersionFilteredOut(cj) {
		nm.Visible = false
	}
	if nm.Type == model.MessageTypeText {
		nm.TextBytes = len(nm.Content)
	}
	nm.Payload = marshalCombinedPayload(stdPayload, douyinExt)
	return nm
}

func extractReactions(props map[string][]PropertyItem, selfUID string) []content.Reaction {
	if len(props) == 0 {
		return nil
	}
	selfUID = strings.TrimSpace(selfUID)
	keys := make([]string, 0, len(props))
	for k, items := range props {
		if len(items) == 0 {
			continue
		}
		if label, ok := strings.CutPrefix(k, "se:"); ok && strings.TrimSpace(label) != "" {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	out := make([]content.Reaction, 0, len(keys))
	for _, k := range keys {
		items := props[k]
		label := strings.TrimSpace(strings.TrimPrefix(k, "se:"))
		chosen := false
		if selfUID != "" {
			for _, it := range items {
				if it.UID != 0 && strconv.FormatInt(it.UID, 10) == selfUID {
					chosen = true
					break
				}
			}
		}
		r := content.Reaction{
			Name:   label,
			Count:  int64(len(items)),
			Chosen: chosen,
		}
		if !(strings.HasPrefix(label, "[") && strings.HasSuffix(label, "]")) {
			r.Emoji = label
		}
		out = append(out, r)
	}
	return out
}

func normalizeForward(nm *NormalizedMessage, cj map[string]any, stdPayload *content.Payload, setDouyin func(string, any)) {
	nm.Type = model.MessageTypeForward
	title := strFromAny(cj["title"])
	if title == "" {
		title = "聊天记录"
	}
	stdPayload.Forward = &content.Forward{Title: title}
	nm.Content = title
	if list, ok := cj["list_content"].([]any); ok {
		nm.Submessages = buildForwardSubmessages(list, 1)
	}
	setDouyin("kind", "forward")
	var forwardCount int64
	if msgIDs, ok := cj["msg_ids"].([]any); ok && len(msgIDs) > 0 {
		forwardCount = int64(len(msgIDs))
		setDouyin("count", len(msgIDs))
	} else if cnt := intFromAny(cj["count"], 0); cnt > 0 {
		forwardCount = int64(cnt)
	} else if len(nm.Submessages) > 0 {
		forwardCount = int64(len(nm.Submessages))
	}
	if forwardCount > 0 {
		stdPayload.Forward.Count = &forwardCount
	}
	setDouyin("tosKey", strFromAny(cj["tos_key"]))
}

func normalizeImage(nm *NormalizedMessage, cj map[string]any, serverID string, alloc FileIDAllocator) {
	nm.Type = model.MessageTypeImage
	res := mapFromAny(cj["resource_url"])
	imgURL := firstURLFromMap(res, "origin_url_list", "large_url_list", "medium_url_list", "url_list", "thumb_url_list")
	skey := strFromAny(res["skey"])
	width, height := extractImageDimensionsFromMap(cj)
	ext := guessExtFromURL(imgURL, "jpg")
	if imgURL == "" {
		if inlineBytes, ok := decodeInlinePicString(strFromAny(cj["inline_pic"])); ok {
			ext = sniffInlinePicExt(inlineBytes)
		}
	} else if skey != "" {
		ext = "jpg"
	}
	stableID := nonZeroStableID(strFromAny(res["oid"]), nonHTTPURI(res["uri"]), strFromAny(res["tos_key"]))
	_, mediaURL := registerAsset(nm, alloc, ExtractedMediaAsset{
		SourceKey: stableSourceKey("image", serverID, stableID, imgURL),
		Kind:      "image",
		OriginURL: imgURL,
		TOSKey:    stableID,
		SKey:      skey,
		Ext:       ext,
		Width:     width,
		Height:    height,
	})
	nm.Media = append(nm.Media, model.Media{URL: mediaURL, Type: model.MediaTypeImage, Width: width, Height: height})
	nm.Content = "[图片]"
}

func normalizeVideo(nm *NormalizedMessage, cj map[string]any, serverID string, alloc FileIDAllocator, setDouyin func(string, any)) {
	nm.Type = model.MessageTypeVideo
	vidMap := mapFromAny(cj["video"])
	vid := nonZeroStableID(strFromAny(vidMap["vid"]))
	durMs := parseVideoDurationMs(cj["duration"])
	vidURL := firstURLFromMap(vidMap, "url_list", "origin_url_list")
	_, mediaURL := registerAsset(nm, alloc, ExtractedMediaAsset{
		SourceKey:  stableSourceKey("video", serverID, vid, vidURL),
		Kind:       "video",
		OriginURL:  vidURL,
		TOSKey:     vid,
		Ext:        "mp4",
		DurationMs: durMs,
	})
	var thumbRef string
	if poster := mapFromAny(cj["poster"]); poster != nil {
		if posterURL := firstURLFromMap(poster, "origin_url_list", "url_list", "large_url_list"); posterURL != "" {
			posterStableID := nonZeroStableID(strFromAny(poster["oid"]), nonHTTPURI(poster["uri"]), strFromAny(poster["tos_key"]))
			_, thumbRef = registerAsset(nm, alloc, ExtractedMediaAsset{
				SourceKey: stableSourceKey("poster", serverID, posterStableID, posterURL),
				Kind:      "poster",
				OriginURL: posterURL,
				TOSKey:    posterStableID,
				SKey:      strFromAny(poster["skey"]),
				Ext:       "jpg",
			})
		}
	}
	nm.Media = append(nm.Media, model.Media{
		URL:                  mediaURL,
		Type:                 model.MediaTypeVideo,
		DurationMilliseconds: durMs,
		Thumbnail:            thumbRef,
	})
	nm.Content = "[视频]"
	setDouyin("kind", "video")
	setDouyin("vid", vid)
}

func normalizeVoice(nm *NormalizedMessage, cj map[string]any, serverID string, alloc FileIDAllocator) {
	nm.Type = model.MessageTypeVoice
	res := mapFromAny(cj["resource_url"])
	voiceURL := firstURLFromMap(res, "url_list", "origin_url_list")
	if voiceURL == "" {
		voiceURL = strFromAny(res["url"])
	}
	durMs := parseVoiceDurationMs(cj["duration"], res["duration"])
	ext := guessExtFromURL(voiceURL, "mpeg")
	stableID := nonZeroStableID(strFromAny(cj["tkey"]), strFromAny(res["oid"]), nonHTTPURI(res["uri"]), strFromAny(res["tos_key"]))
	_, mediaURL := registerAsset(nm, alloc, ExtractedMediaAsset{
		SourceKey:  stableSourceKey("voice", serverID, stableID, voiceURL),
		Kind:       "voice",
		OriginURL:  voiceURL,
		TOSKey:     stableID,
		Ext:        ext,
		DurationMs: durMs,
	})
	nm.Media = append(nm.Media, model.Media{URL: mediaURL, Type: model.MediaTypeVoice, DurationMilliseconds: durMs})
	nm.Content = "[语音]"
}

func normalizeSticker(nm *NormalizedMessage, cj map[string]any, alloc FileIDAllocator) {
	nm.Type = model.MessageTypeSticker
	displayName := firstNonEmptyStr(strFromAny(cj["display_name"]), "表情")
	if strings.HasPrefix(displayName, "[") && strings.HasSuffix(displayName, "]") {
		nm.Content = displayName
	} else {
		nm.Content = "[" + displayName + "]"
	}
	if stickerURL := extractStickerURL(cj); stickerURL != "" {
		stableID := nonZeroStableID(strFromAny(cj["sticker_id"]), strFromAny(cj["id"]))
		_, mediaURL := registerAsset(nm, alloc, ExtractedMediaAsset{
			SourceKey: stableSourceKey("sticker", "", stableID, stickerURL),
			Kind:      "sticker",
			OriginURL: stickerURL,
			Ext:       guessExtFromURL(stickerURL, "webp"),
		})
		nm.Media = append(nm.Media, model.Media{URL: mediaURL, Type: model.MediaTypeSticker, Name: displayName})
	}
}

func normalizeContactCard(nm *NormalizedMessage, cj map[string]any, alloc FileIDAllocator, stdPayload *content.Payload, setDouyin func(string, any)) {
	nm.Type = model.MessageTypeContact
	name := strFromAny(cj["name"])
	secUID := firstFieldStr(cj, "secUID", "sec_uid")
	uid := strFromAny(cj["uid"])
	profileURL := ""
	if profileKey := firstNonEmptyStr(secUID, uid); profileKey != "" {
		profileURL = "https://www.douyin.com/user/" + url.PathEscape(profileKey)
	}
	var avatarRef string
	if avatarURL := firstURLFromMap(cj, "avatar_thumb", "avatar", "avatar_url", "cover_url"); avatarURL != "" {
		_, avatarRef = registerAsset(nm, alloc, ExtractedMediaAsset{
			SourceKey: stableSourceKey("avatar", "", "", avatarURL),
			Kind:      "avatar",
			OriginURL: avatarURL,
			Ext:       guessExtFromURL(avatarURL, "jpg"),
		})
	}
	stdPayload.Contact = &content.Contact{
		ContactID:   firstNonEmptyStr(uid, secUID),
		Name:        name,
		Avatar:      avatarRef,
		Handle:      firstFieldStr(cj, "unique_id", "uniqueId", "short_id", "shortId", "handle"),
		Description: firstFieldStr(cj, "signature", "desc", "description", "bio"),
		Kind:        "user",
	}
	nm.Content = name
	setDouyin("kind", "contact")
	setDouyin("secUid", secUID)
	setDouyin("profileUrl", profileURL)
}

func isFileJSON(cj map[string]any) bool {
	if isVideoJSON(cj) || isVoiceJSON(cj) || isImageJSON(cj) || isContactCardJSON(cj) {
		return false
	}
	uri := nonHTTPURI(firstFieldStr(cj, "uri", "tos_key"))
	if uri == "" {
		return false
	}
	return firstFieldStr(cj, "name", "file_name") != "" &&
		(cj["data_size"] != nil || firstFieldStr(cj, "format", "ext") != "" || strFromAny(cj["skey"]) != "")
}

func normalizeFile(nm *NormalizedMessage, cj map[string]any, serverID string, alloc FileIDAllocator, setDouyin func(string, any)) {
	nm.Type = model.MessageTypeFile
	name := strings.TrimSpace(firstFieldStr(cj, "name", "file_name"))
	format := strings.TrimSpace(firstFieldStr(cj, "format", "ext"))
	dataSize, _ := nonNegInt64FromAny(cj["data_size"])
	if dataSize == 0 {
		dataSize, _ = nonNegInt64FromAny(cj["size"])
	}
	uri := nonHTTPURI(firstFieldStr(cj, "uri", "tos_key"))
	skey := strings.TrimSpace(strFromAny(cj["skey"]))
	md5Hex := strings.TrimSpace(strFromAny(cj["md5"]))
	ext := normalizeFileExt(format, name)

	_, mediaURL := registerAsset(nm, alloc, ExtractedMediaAsset{
		SourceKey:    stableSourceKey("file", serverID, uri, ""),
		Kind:         "file",
		OriginURL:    "",
		TOSKey:       uri,
		SKey:         skey,
		Ext:          ext,
		ExpectedSize: dataSize,
	})
	nm.Media = append(nm.Media, model.Media{
		URL:      mediaURL,
		Type:     model.MediaTypeFile,
		Name:     name,
		Size:     dataSize,
		MIMEType: mimeFromExt(ext),
	})
	if name != "" {
		nm.Content = "[文件] " + name
	} else {
		nm.Content = "[文件]"
	}
	setDouyin("kind", "file")
	setDouyin("md5", md5Hex)
}

func normalizeFileExt(format, name string) string {
	cand := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(format)), ".")
	if cand == "" && name != "" {
		cand = strings.TrimPrefix(strings.ToLower(path.Ext(name)), ".")
	}
	if cand == "" || len(cand) > 16 {
		return "bin"
	}
	for i := 0; i < len(cand); i++ {
		c := cand[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return "bin"
		}
	}
	return cand
}

var commonFileMIMETypes = map[string]string{
	"txt":  "text/plain",
	"md":   "text/markdown",
	"csv":  "text/csv",
	"json": "application/json",
	"xml":  "application/xml",
	"html": "text/html",
	"htm":  "text/html",
	"pdf":  "application/pdf",
	"zip":  "application/zip",
	"gz":   "application/gzip",
	"gzip": "application/gzip",
	"tar":  "application/x-tar",
	"7z":   "application/x-7z-compressed",
	"rar":  "application/vnd.rar",
	"doc":  "application/msword",
	"docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	"xls":  "application/vnd.ms-excel",
	"xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	"ppt":  "application/vnd.ms-powerpoint",
	"pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
	"jpg":  "image/jpeg",
	"jpeg": "image/jpeg",
	"png":  "image/png",
	"gif":  "image/gif",
	"webp": "image/webp",
	"svg":  "image/svg+xml",
	"heic": "image/heic",
	"mp4":  "video/mp4",
	"mov":  "video/quicktime",
	"mp3":  "audio/mpeg",
	"mpeg": "audio/mpeg",
	"m4a":  "audio/mp4",
	"wav":  "audio/wav",
	"ogg":  "audio/ogg",
}

func mimeFromExt(ext string) string {
	ext = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(ext)), ".")
	if ext == "" || ext == "bin" {
		return "application/octet-stream"
	}
	if m, ok := commonFileMIMETypes[ext]; ok {
		return m
	}
	if m := mime.TypeByExtension("." + ext); m != "" {
		if base, _, ok := strings.Cut(m, ";"); ok {
			return strings.TrimSpace(base)
		}
		return m
	}
	return "application/octet-stream"
}

func registerAsset(nm *NormalizedMessage, alloc FileIDAllocator, asset ExtractedMediaAsset) (string, string) {
	fileID := alloc(asset.SourceKey)
	if !id.ValidTypeID(fileID, "file") {
		fileID = id.NewTypeID("file")
	}
	asset.FileID = fileID
	nm.MediaAssets = append(nm.MediaAssets, asset)
	return fileID, (mediaref.Reference{FileID: fileID, Ext: asset.Ext}).String()
}

func nonZeroStableID(vals ...string) string {
	for _, s := range vals {
		if s = strings.TrimSpace(s); s != "" && s != "0" {
			return s
		}
	}
	return ""
}

func stableSourceKey(kind, serverID, stableID, rawURL string) string {
	var identity string
	if s := nonZeroStableID(stableID); s != "" {
		identity = "id:" + s
	} else if u := canonicalURLIdentity(rawURL); u != "" {
		identity = "url:" + u
	}
	h := sha256.Sum256([]byte(kind + "|" + serverID + "|" + identity))
	return kind + ":" + hex.EncodeToString(h[:16])
}

var virtualModernIOSVersion = []int64{99, 0, 0}

const virtualModernAndroidVersion int64 = 999999

// isVersionFilteredOut evaluates Douyin's client-version-gated duplicate system/notice bounds
// against virtual modern clients (iOS 99.0.0, Android 999999).
func isVersionFilteredOut(cj map[string]any) bool {
	if cj == nil {
		return false
	}
	if iosMin, iosMax := strings.TrimSpace(strFromAny(cj["ios_filter_min_version"])), strings.TrimSpace(strFromAny(cj["ios_filter_max_version"])); iosMin != "" || iosMax != "" {
		return versionOutOfDottedBounds(iosMin, iosMax)
	}
	andMin := strings.TrimSpace(strFromAny(cj["android_filter_min_version"]))
	andMax := strings.TrimSpace(strFromAny(cj["android_filter_max_version"]))
	if andMin == "" && andMax == "" {
		return false
	}
	checkAnd := func(bound string, wantMin bool) bool {
		if bound == "" {
			return false
		}
		if n, err := strconv.ParseInt(bound, 10, 64); err == nil {
			if wantMin {
				return virtualModernAndroidVersion < n
			}
			return virtualModernAndroidVersion > n
		}
		if parts, ok := parseDottedVersion(bound); ok {
			cmp := compareDottedVersion(virtualModernIOSVersion, parts)
			if wantMin {
				return cmp < 0
			}
			return cmp > 0
		}
		return false
	}
	return checkAnd(andMin, true) || checkAnd(andMax, false)
}

func versionOutOfDottedBounds(minStr, maxStr string) bool {
	if minStr != "" {
		if p, ok := parseDottedVersion(minStr); ok && compareDottedVersion(virtualModernIOSVersion, p) < 0 {
			return true
		}
	}
	if maxStr != "" {
		if p, ok := parseDottedVersion(maxStr); ok && compareDottedVersion(virtualModernIOSVersion, p) > 0 {
			return true
		}
	}
	return false
}

func parseDottedVersion(s string) ([]int64, bool) {
	s = strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(s), "v"), "V")
	if s == "" {
		return nil, false
	}
	rawParts := strings.Split(s, ".")
	parts := make([]int64, 0, len(rawParts))
	for _, p := range rawParts {
		n, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil {
			return nil, false
		}
		parts = append(parts, n)
	}
	return parts, len(parts) > 0
}

func compareDottedVersion(a, b []int64) int {
	for i := range max(len(a), len(b)) {
		var av, bv int64
		if i < len(a) {
			av = a[i]
		}
		if i < len(b) {
			bv = b[i]
		}
		if av != bv {
			if av < bv {
				return -1
			}
			return 1
		}
	}
	return 0
}

var ephemeralQueryParams = map[string]struct{}{
	"sig": {}, "sign": {}, "signature": {},
	"x-expires": {}, "x-signature": {}, "x-signature-extra": {},
	"x-tos-signature": {}, "x-tos-date": {}, "x-tos-expires": {}, "x-tos-security-token": {},
	"x-amz-signature": {}, "x-amz-expires": {}, "x-amz-date": {}, "x-amz-security-token": {},
	"lk3s": {}, "l": {}, "s": {}, "expire": {}, "expires": {},
	"token": {}, "a_bogus": {}, "mstoken": {}, "x-bogus": {},
}

func canonicalURLIdentity(rawURL string) string {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	u.Fragment = ""
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			if _, drop := ephemeralQueryParams[strings.ToLower(k)]; drop {
				delete(q, k)
			}
		}
		u.RawQuery = q.Encode()
	}
	u.ForceQuery = false
	return u.String()
}

func nonHTTPURI(v any) string {
	s := strings.TrimSpace(strFromAny(v))
	if s == "" || strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		return ""
	}
	return s
}

func rawNonEmptyField(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

type combinedMessagePayload struct {
	content.Payload
	Douyin map[string]any `json:"douyin,omitempty"`
}

func marshalCombinedPayload(std content.Payload, douyinExt map[string]any) jsontext.Value {
	b, err := json.Marshal(combinedMessagePayload{Payload: std, Douyin: douyinExt})
	if err != nil || len(b) == 0 || string(b) == "{}" {
		return nil
	}
	return jsontext.Value(b)
}

func isVideoJSON(cj map[string]any) bool {
	return pathStr(cj, "video.vid") != ""
}

func isVoiceJSON(cj map[string]any) bool {
	res := mapFromAny(cj["resource_url"])
	if res == nil {
		return false
	}
	hasMarker := cj["tkey"] != nil || cj["voice_wave"] != nil || boolFromAny(res["is_voice"])
	awe := intFromAny(cj["aweType"], -1)
	if ((awe >= 2702 && awe <= 2704) || isVideoJSON(cj)) && !hasMarker {
		return false
	}
	return hasMarker || cj["duration"] != nil || res["duration"] != nil
}

func isContactCardJSON(cj map[string]any) bool {
	if strFromAny(cj["name"]) == "" {
		return false
	}
	return firstFieldStr(cj, "secUID", "sec_uid") != "" ||
		(strFromAny(cj["uid"]) != "" && strFromAny(cj["source"]) == "others_homepage")
}

func isShareLinkJSON(cj map[string]any, awe int) bool {
	if (awe >= 11054 && awe <= 11070) || (awe >= 800 && awe <= 805) ||
		awe == 10500 || awe == 10401 || awe == 11029 || awe == 9000 || awe == 2104 {
		return true
	}
	if firstFieldStr(cj, "content_title", "poi_name", "aweme_poi_id", "itemId", "item_id") != "" || cj["im_dynamic_patch"] != nil {
		return true
	}
	if strFromAny(cj["tips"]) != "" || strFromAny(cj["hint_text"]) != "" || hasLocaleResources(cj) || rawNonEmptyField(cj, "text") != "" {
		return false
	}
	return firstFieldStr(cj, "room_id", "roomId", "music_id", "musicId", "product_id", "goods_id") != "" ||
		cj["live_room"] != nil || cj["music_info"] != nil
}

// ExtractInlinePic parses a Douyin IM message raw_json payload, extracts its embedded
// base64 "inline_pic" thumbnail (stripping ASCII whitespace such as \r\n), enforces a
// 256 KiB decoded size cap, and verifies WebP/PNG/JPEG/GIF image magic bytes.
func ExtractInlinePic(rawJSON string) ([]byte, bool) {
	trimmed := strings.TrimSpace(rawJSON)
	if !strings.HasPrefix(trimmed, "{") {
		return nil, false
	}
	var env struct {
		InlinePic string `json:"inline_pic"`
	}
	if err := json.Unmarshal([]byte(trimmed), &env); err != nil {
		return nil, false
	}
	return decodeInlinePicString(env.InlinePic)
}

func decodeInlinePicString(raw string) ([]byte, bool) {
	if raw == "" {
		return nil, false
	}
	cleaned := strings.Map(func(r rune) rune {
		if r == ' ' || r == '\t' || r == '\r' || r == '\n' {
			return -1
		}
		return r
	}, raw)
	if cleaned == "" || base64.StdEncoding.DecodedLen(len(cleaned)) > maxInlinePicBytes+3 {
		return nil, false
	}
	decoded, err := base64.StdEncoding.DecodeString(cleaned)
	if err != nil {
		decoded, err = base64.RawStdEncoding.DecodeString(cleaned)
		if err != nil {
			return nil, false
		}
	}
	if len(decoded) == 0 || len(decoded) > maxInlinePicBytes || sniffInlinePicExt(decoded) == "" {
		return nil, false
	}
	return decoded, true
}

func sniffInlinePicExt(b []byte) string {
	switch {
	case len(b) >= 12 && string(b[:4]) == "RIFF" && string(b[8:12]) == "WEBP":
		return "webp"
	case len(b) >= 8 && string(b[:8]) == "\x89PNG\r\n\x1a\n":
		return "png"
	case len(b) >= 3 && b[0] == 0xFF && b[1] == 0xD8 && b[2] == 0xFF:
		return "jpg"
	case len(b) >= 6 && (string(b[:6]) == "GIF87a" || string(b[:6]) == "GIF89a"):
		return "gif"
	default:
		return ""
	}
}

// extractImageDimensions parses a Douyin IM message raw_json payload and resolves positive
// pixel dimensions (width, height) from consistent source pairs in priority order:
// resource_url -> root width/height -> cover_width/cover_height -> inline_pic image header.
func extractImageDimensions(rawJSON string) (width, height int) {
	return extractImageDimensionsFromMap(parseRawJSONObject(rawJSON))
}

func extractImageDimensionsFromMap(cj map[string]any) (int, int) {
	if cj == nil {
		return 0, 0
	}
	dimPairs := [][2]string{
		{"resource_url.width", "resource_url.height"},
		{"width", "height"},
		{"cover_width", "cover_height"},
	}
	for _, pair := range dimPairs {
		if w, h := intFromAny(lookupPath(cj, pair[0]), 0), intFromAny(lookupPath(cj, pair[1]), 0); w > 0 && h > 0 {
			return w, h
		}
	}
	if inlineBytes, ok := decodeInlinePicString(strFromAny(cj["inline_pic"])); ok {
		if w, h := decodeImageHeaderDimensions(inlineBytes); w > 0 && h > 0 {
			return w, h
		}
	}
	return 0, 0
}

func decodeImageHeaderDimensions(b []byte) (int, int) {
	if len(b) >= 12 && string(b[:4]) == "RIFF" && string(b[8:12]) == "WEBP" {
		return decodeWebPDimensions(b)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(b))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 {
		return 0, 0
	}
	return cfg.Width, cfg.Height
}

func decodeWebPDimensions(b []byte) (int, int) {
	if len(b) < 20 || string(b[:4]) != "RIFF" || string(b[8:12]) != "WEBP" {
		return 0, 0
	}
	riffSize := binary.LittleEndian.Uint32(b[4:8])
	riffEnd := uint64(8) + uint64(riffSize)
	if riffSize < 12 || riffEnd > uint64(len(b)) {
		return 0, 0
	}
	chunkSize := binary.LittleEndian.Uint32(b[16:20])
	padded := uint64(chunkSize) + (uint64(chunkSize) & 1)
	if uint64(20)+uint64(chunkSize) > riffEnd || uint64(20)+padded > riffEnd {
		return 0, 0
	}
	switch string(b[12:16]) {
	case "VP8X":
		if chunkSize != 10 || len(b) < 30 {
			return 0, 0
		}
		w := (int(b[24]) | int(b[25])<<8 | int(b[26])<<16) + 1
		h := (int(b[27]) | int(b[28])<<8 | int(b[29])<<16) + 1
		if uint64(w)*uint64(h) > math.MaxUint32 {
			return 0, 0
		}
		return w, h
	case "VP8L":
		if chunkSize < 5 || len(b) < 25 || b[20] != 0x2f {
			return 0, 0
		}
		bits := binary.LittleEndian.Uint32(b[21:25])
		if bits>>29 != 0 {
			return 0, 0
		}
		return int(bits&0x3fff) + 1, int((bits>>14)&0x3fff) + 1
	case "VP8 ":
		if chunkSize < 10 || len(b) < 30 || b[20]&1 != 0 || b[23] != 0x9d || b[24] != 0x01 || b[25] != 0x2a {
			return 0, 0
		}
		w := int(binary.LittleEndian.Uint16(b[26:28]) & 0x3fff)
		h := int(binary.LittleEndian.Uint16(b[28:30]) & 0x3fff)
		if w <= 0 || h <= 0 {
			return 0, 0
		}
		return w, h
	default:
		return 0, 0
	}
}

func isImageJSON(cj map[string]any) bool {
	if isVideoJSON(cj) || isVoiceJSON(cj) {
		return false
	}
	res := mapFromAny(cj["resource_url"])
	if res != nil && firstURLFromMap(res, "origin_url_list", "large_url_list", "medium_url_list", "thumb_url_list") != "" {
		if strFromAny(res["skey"]) != "" ||
			res["large_url_list"] != nil ||
			res["medium_url_list"] != nil ||
			res["thumb_url_list"] != nil ||
			intFromAny(cj["width"], 0) > 0 ||
			intFromAny(res["width"], 0) > 0 {
			return true
		}
	}
	if inlineStr, ok := cj["inline_pic"].(string); ok && inlineStr != "" {
		_, valid := decodeInlinePicString(inlineStr)
		return valid
	}
	return false
}

func isRedPacketJSON(cj map[string]any) bool {
	return cj["redpacket_type"] != nil || cj["redpacket_no"] != nil ||
		cj["redpacket_channel"] != nil || cj["red_packet_id"] != nil ||
		strFromAny(cj["redpacket_title"]) != "" ||
		(strFromAny(cj["order_no"]) != "" && strFromAny(cj["cover_sub_title"]) != "")
}

func hasLocaleResources(cj map[string]any) bool {
	arr, ok := cj["locale_resources"].([]any)
	if !ok {
		return false
	}
	for _, elem := range arr {
		if strings.TrimSpace(strFromAny(mapFromAny(elem)["text"])) != "" {
			return true
		}
	}
	return false
}

func isSystemTipsJSON(cj map[string]any, awe int) bool {
	if strFromAny(cj["tips"]) != "" || strFromAny(cj["hint_text"]) != "" || hasLocaleResources(cj) {
		return true
	}
	return awe >= 100000 && strFromAny(cj["push_detail"]) != ""
}

// Declarative candidate path tables for share-card normalization.
var (
	shareItemIDPaths    = []string{"itemId", "item_id", "aweme_info.item_id", "related_share_video.itemId"}
	shareRoomIDPaths    = []string{"room_id", "roomId", "live_room.room_id", "live_room.id"}
	shareMusicIDPaths   = []string{"music_id", "musicId", "music_info.id", "music_info.music_id"}
	shareAuthorObjPaths = []string{"author", "aweme_info.author", "room_owner", "live_room.owner", "owner"}
	shareTitlePreProd   = []string{"content_title", "aweme_title", "title", "live_room.title", "music_info.title"}
	shareTitlePostProd  = []string{"poi_name", "push_detail", "bottom_card_title"}
	shareDescPaths      = []string{"comment", "sub_title", "description", "desc", "aweme_info.desc"}
	shareCoverPreProd   = []string{
		"cover_url", "cover_info.resource_url", "content_thumb", "cover_info",
		"aweme_info.cover_url", "live_room.cover", "music_info.cover_large",
		"music_info.cover_thumb",
	}
	shareDurationMsPaths = []string{"duration_ms", "durationMs", "aweme_info.duration_ms", "music_info.duration_ms"}
	shareDurationPaths   = []string{"duration", "aweme_info.duration", "aweme_info.video.duration", "video.duration", "music_info.duration"}
	shareAspectPaths     = []string{"", "cover_info", "cover_info.resource_url", "cover_url", "video", "aweme_info.video", "aweme_info"}
)

func extractShareLink(cj map[string]any, awe int, nm *NormalizedMessage, alloc FileIDAllocator, serverID string) (*content.Link, string, string, string) {
	var layout map[string]any
	if patch := mapFromAny(cj["im_dynamic_patch"]); patch != nil {
		switch raw := patch["raw_data"].(type) {
		case string:
			_ = json.Unmarshal([]byte(raw), &layout)
		case map[string]any:
			layout = raw
		}
	}

	productInfo := firstMapPath(cj, "product_info", "product")
	authorObj := firstMapPath(cj, shareAuthorObjPaths...)

	itemID := firstPathStr(cj, shareItemIDPaths...)
	roomID := firstPathStr(cj, shareRoomIDPaths...)
	musicID := firstPathStr(cj, shareMusicIDPaths...)
	productID := firstNonEmptyStr(
		firstFieldStr(cj, "product_id", "goods_id"),
		firstFieldStr(productInfo, "product_id", "id"),
	)

	author := firstNonEmptyStr(
		pathStr(layout, "top_bottom_content_right.content"),
		firstFieldStr(cj, "content_name", "comment_user_name", "author_name"),
		firstFieldStr(authorObj, "nickname", "name"),
		pathStr(cj, "music_info.author"),
		strFromAny(cj["shop_name"]),
		strFromAny(productInfo["shop_name"]),
	)
	authorHandle := firstNonEmptyStr(
		firstFieldStr(authorObj, "unique_id", "uniqueId", "short_id"),
		firstFieldStr(cj, "author_unique_id", "unique_id"),
	)
	authorAvatarURL := extractFirstURL(
		authorObj["avatar_thumb"], authorObj["avatar_medium"], authorObj["avatar"],
		cj["author_avatar"], cj["content_avatar"], cj["owner_avatar"], cj["avatar_thumb"],
		lookupPath(layout, "top_bottom_content_left.content"),
	)
	var authorAvatarRef string
	if authorAvatarURL != "" {
		_, authorAvatarRef = registerAsset(nm, alloc, ExtractedMediaAsset{
			SourceKey: stableSourceKey("avatar", "", "", authorAvatarURL),
			Kind:      "avatar",
			OriginURL: authorAvatarURL,
			Ext:       guessExtFromURL(authorAvatarURL, "jpg"),
		})
	}
	var linkAuthor *content.LinkAuthor
	if author != "" || authorHandle != "" || authorAvatarRef != "" {
		linkAuthor = &content.LinkAuthor{Name: author, Handle: authorHandle, Avatar: authorAvatarRef}
	}

	title := firstNonEmptyStr(
		pathStr(layout, "top_bottom_top.content"),
		pathStr(layout, "content_top.content"),
		firstPathStr(cj, shareTitlePreProd...),
		strFromAny(productInfo["title"]),
		firstPathStr(cj, shareTitlePostProd...),
	)
	desc := firstPathStr(cj, shareDescPaths...)

	targetURL, dyKind := resolveShareTargetURL(cj, layout, productID, roomID, musicID, itemID)
	dyKind, title = refineShareKind(cj, awe, dyKind, title, roomID, productID, musicID, productInfo)
	linkKind := mapShareLinkKind(dyKind, awe, targetURL)

	coverURL := extractFirstURL(lookupPath(layout, "top.content"), firstPathURL(cj, shareCoverPreProd...), productInfo["cover"])
	var thumbRef string
	if coverURL != "" {
		coverInfo := mapFromAny(cj["cover_info"])
		coverStableID := nonZeroStableID(
			strFromAny(coverInfo["oid"]), nonHTTPURI(coverInfo["uri"]),
			pathStr(coverInfo, "resource_url.oid"), nonHTTPURI(lookupPath(coverInfo, "resource_url.uri")),
		)
		_, thumbRef = registerAsset(nm, alloc, ExtractedMediaAsset{
			SourceKey: stableSourceKey("cover", serverID, coverStableID, coverURL),
			Kind:      "cover",
			OriginURL: coverURL,
			TOSKey:    coverStableID,
			Ext:       guessExtFromURL(coverURL, "jpg"),
		})
	}

	var price, liveStatus string
	if linkKind == "product" || cj["price"] != nil || cj["min_price"] != nil || cj["price_fen"] != nil || productInfo != nil {
		price = extractSharePrice(cj, layout, productInfo)
	}
	if linkKind == "live" {
		liveStatus = extractLiveStatus(cj)
	}

	return &content.Link{
		URL:         targetURL,
		Title:       title,
		Description: desc,
		Source:      "抖音",
		Thumbnail:   thumbRef,
		Kind:        linkKind,
		Author:      linkAuthor,
		DurationMs:  extractShareDurationMs(cj),
		AspectRatio: extractShareAspectRatio(cj),
		Price:       price,
		Status:      liveStatus,
		Metrics:     extractLinkMetrics(cj, productInfo),
	}, dyKind, itemID, author
}

func resolveShareTargetURL(cj, layout map[string]any, productID, roomID, musicID, itemID string) (string, string) {
	if actions, ok := lookupPath(layout, "whole_card.action_info").([]any); ok {
		for _, a := range actions {
			if m := commodityIDRe.FindStringSubmatch(pathStr(mapFromAny(a), "params.schema")); len(m) == 2 {
				return "https://www.douyin.com/product/" + m[1], "goods"
			}
		}
	}
	routes := []struct {
		id, prefix, kind string
	}{
		{productID, "https://www.douyin.com/product/", "goods"},
		{roomID, "https://live.douyin.com/", "live"},
		{musicID, "https://www.douyin.com/music/", "music"},
		{itemID, "https://www.douyin.com/video/", "video_share"},
	}
	for _, r := range routes {
		if r.id != "" {
			return r.prefix + url.PathEscape(r.id), r.kind
		}
	}
	return firstURLFromMap(cj, "url", "link_url", "share_url"), "share"
}

func refineShareKind(cj map[string]any, awe int, dyKind, title, roomID, productID, musicID string, productInfo map[string]any) (string, string) {
	switch {
	case awe == 9000:
		if title == "" {
			title = "一起看视频"
		}
		return "watch_together", title
	case awe == 10500:
		return "comment_share", title
	case awe == 2104 || roomID != "" || cj["live_room"] != nil || cj["live_status"] != nil || cj["room_status"] != nil:
		if dyKind == "share" {
			return "live", title
		}
	case awe == 10401 || awe == 11029 || productID != "" || productInfo != nil:
		if dyKind == "share" {
			return "goods", title
		}
	case musicID != "" || cj["music_info"] != nil:
		if dyKind == "share" {
			return "music", title
		}
	case firstFieldStr(cj, "poi_name", "aweme_poi_id") != "":
		return "poi", title
	}
	return dyKind, title
}

func mapShareLinkKind(dyKind string, awe int, targetURL string) string {
	switch dyKind {
	case "video_share", "watch_together":
		return "video"
	case "live":
		return "live"
	case "goods":
		return "product"
	case "music":
		return "music"
	case "comment_share", "poi":
		return "post"
	}
	if awe >= 11054 && awe <= 11070 {
		return "video"
	}
	if targetURL != "" && !strings.Contains(targetURL, "douyin.com/video/") {
		return "article"
	}
	return "post"
}

func extractShareDurationMs(cj map[string]any) int64 {
	if v := firstPathFloat(cj, shareDurationMsPaths...); v > 0 {
		return int64(math.Round(v))
	}
	if v := firstPathFloat(cj, shareDurationPaths...); v > 0 {
		if v >= 1000 {
			return int64(math.Round(v))
		}
		return int64(math.Round(v * 1000))
	}
	return 0
}

func extractShareAspectRatio(cj map[string]any) float64 {
	for _, p := range shareAspectPaths {
		m := cj
		if p != "" {
			m = mapFromAny(lookupPath(cj, p))
		}
		if m == nil {
			continue
		}
		w := floatFromAny(m["width"])
		if w <= 0 {
			w = floatFromAny(m["cover_width"])
		}
		h := floatFromAny(m["height"])
		if h <= 0 {
			h = floatFromAny(m["cover_height"])
		}
		if w > 0 && h > 0 {
			return math.Round((w/h)*10000) / 10000
		}
	}
	return 0
}

func extractSharePrice(cj, layout, productInfo map[string]any) string {
	for _, raw := range []any{
		cj["price_str"],
		cj["price"],
		cj["product_price"],
		cj["goods_price"],
		productInfo["price_str"],
		productInfo["price"],
		lookupPath(layout, "price.content"),
	} {
		if s := strings.TrimSpace(strFromAny(raw)); s != "" {
			if strings.HasPrefix(s, "¥") || strings.HasPrefix(s, "￥") || strings.HasPrefix(s, "$") || strings.HasPrefix(s, "€") {
				return strings.Replace(s, "￥", "¥", 1)
			}
			if f, err := strconv.ParseFloat(s, 64); err == nil && f > 0 {
				return fmt.Sprintf("¥%.2f", f)
			}
			return s
		}
	}
	for _, raw := range []any{cj["price_fen"], cj["min_price"], productInfo["price_fen"], productInfo["min_price"]} {
		if v := floatFromAny(raw); v > 0 {
			return fmt.Sprintf("¥%.2f", v/100.0)
		}
	}
	return ""
}

func extractLiveStatus(cj map[string]any) string {
	for _, src := range []struct {
		path string
		live bool
	}{
		{"live_status", true},
		{"room_status", false},
		{"live_room.status", false},
	} {
		raw := lookupPath(cj, src.path)
		if raw == nil {
			continue
		}
		switch v := raw.(type) {
		case string:
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "live", "living", "playing", "on":
				return "live"
			case "ended", "finished", "offline", "closed", "off":
				return "ended"
			case "scheduled", "upcoming", "preview":
				return "scheduled"
			}
		case json.Number, float64, int, int64:
		default:
			continue
		}
		n := intFromAny(raw, -1)
		if src.live {
			if n == 1 {
				return "live"
			}
			if n == 0 || n == 4 {
				return "ended"
			}
		} else {
			if n == 2 || n == 1 {
				return "live"
			}
			if n == 4 || n == 0 {
				return "ended"
			}
		}
	}
	return ""
}

func extractLinkMetrics(cj, productInfo map[string]any) *content.LinkMetrics {
	awemeInfo := mapFromAny(cj["aweme_info"])
	liveRoom := mapFromAny(cj["live_room"])
	sources := []map[string]any{
		mapFromAny(cj["statistics"]), mapFromAny(cj["stats"]),
		mapFromAny(awemeInfo["statistics"]), mapFromAny(awemeInfo["stats"]),
		mapFromAny(liveRoom["stats"]), liveRoom, productInfo, cj,
	}
	var m content.LinkMetrics
	hasAny := false
	specs := []struct {
		dst  **int64
		keys []string
	}{
		{&m.Views, []string{"play_count", "view_count", "views"}},
		{&m.Likes, []string{"digg_count", "like_count", "likes"}},
		{&m.Comments, []string{"comment_count", "comments"}},
		{&m.Shares, []string{"share_count", "shares"}},
		{&m.Viewers, []string{"user_count", "viewer_count", "viewers", "online_count"}},
		{&m.Sold, []string{"sales", "sold_count", "sold"}},
	}
	for _, sp := range specs {
	findMetric:
		for _, src := range sources {
			if src == nil {
				continue
			}
			for _, k := range sp.keys {
				if raw, ok := src[k]; ok && raw != nil {
					if v, valid := nonNegInt64FromAny(raw); valid {
						*sp.dst = &v
						hasAny = true
						break findMetric
					}
				}
			}
		}
	}
	if !hasAny {
		return nil
	}
	return &m
}

func nonNegInt64FromAny(v any) (int64, bool) {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil && n >= 0 {
			return n, true
		}
		if f, err := x.Float64(); err == nil && f >= 0 && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return int64(f), true
		}
	case float64:
		if x >= 0 && !math.IsNaN(x) && !math.IsInf(x, 0) {
			return int64(x), true
		}
	case int:
		if x >= 0 {
			return int64(x), true
		}
	case int64:
		if x >= 0 {
			return x, true
		}
	case string:
		if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil && n >= 0 {
			return n, true
		}
	}
	return 0, false
}

var redPacketStatusMap = map[string]string{
	"pending": "pending", "unopened": "pending",
	"accepted": "accepted", "received": "accepted",
	"opened": "opened", "claimed": "opened",
	"refunded": "refunded", "expired": "expired",
}

func extractRedPacket(cj map[string]any) (*content.Payment, string) {
	note := firstFieldStr(cj, "title", "redpacket_title", "blessing", "wish", "cover_sub_title")
	currency := firstNonEmptyStr(strFromAny(cj["currency"]), "CNY")

	var amount string
	if s, ok := cj["amount_str"].(string); ok {
		cleaned := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(s), "¥"), "￥"))
		if f, err := strconv.ParseFloat(cleaned, 64); err == nil && f > 0 {
			amount = fmt.Sprintf("%.2f", f)
		} else if cleaned != "" {
			amount = cleaned
		}
	}
	if amount == "" {
		if v := firstPathFloat(cj, "amount_fen", "total_amount_fen"); v > 0 {
			amount = fmt.Sprintf("%.2f", v/100.0)
		}
	}
	if amount == "" && note != "" {
		if m := redPacketTitleAmountRe.FindStringSubmatch(note); len(m) == 2 {
			if f, err := strconv.ParseFloat(m[1], 64); err == nil && f > 0 {
				amount = fmt.Sprintf("%.2f", f)
			}
		}
	}

	var status string
	for _, k := range []string{"redpacket_status", "status"} {
		if mapped, ok := redPacketStatusMap[strings.ToLower(strings.TrimSpace(strFromAny(cj[k])))]; ok {
			status = mapped
			break
		}
	}

	payment := &content.Payment{Kind: "red_packet", Amount: amount, Currency: currency, Note: note, Status: status}
	symbol := ""
	if strings.EqualFold(currency, "CNY") {
		symbol = "¥"
	}
	switch {
	case amount != "" && note != "":
		if strings.Contains(note, amount) {
			return payment, "[红包] " + note
		}
		return payment, "[红包] " + symbol + amount + " " + note
	case amount != "":
		return payment, "[红包] " + symbol + amount
	case note != "":
		return payment, "[红包] " + note
	default:
		return payment, "[红包]"
	}
}

func extractEventActors(raw any, idKeys, nameKeys []string) []content.EventActor {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]content.EventActor, 0, len(arr))
	for _, elem := range arr {
		m := mapFromAny(elem)
		if m == nil {
			continue
		}
		uid := firstFieldStr(m, idKeys...)
		name := firstFieldStr(m, nameKeys...)
		if uid == "" && name == "" {
			continue
		}
		out = append(out, content.EventActor{ID: uid, Name: name})
	}
	return out
}

func buildUniqueActorIDMap(cj map[string]any) map[string]string {
	ids := make(map[string]string)
	ambiguous := make(map[string]bool)
	record := func(actors []content.EventActor) {
		for _, a := range actors {
			name, uid := strings.TrimSpace(a.Name), strings.TrimSpace(a.ID)
			if name == "" || uid == "" || ambiguous[name] {
				continue
			}
			if prev, exists := ids[name]; exists && prev != uid {
				delete(ids, name)
				ambiguous[name] = true
				continue
			}
			ids[name] = uid
		}
	}
	record(extractEventActors(cj["active_users"], []string{"uid", "id"}, []string{"nickname", "name"}))
	record(extractEventActors(cj["passive_users"], []string{"uid", "id"}, []string{"nickname", "name"}))
	record(extractEventActors(cj["template"], []string{"uid", "id", "sec_uid"}, []string{"name"}))
	return ids
}

func hasAmbiguousSystemClause(s string) bool {
	for _, kw := range []string{"通过", "二维码", "扫码", "申请", "等待", "审核", "被", "，", "。", "\n", "\r"} {
		if strings.Contains(s, kw) {
			return true
		}
	}
	return false
}

func extractSystemEvent(cj map[string]any, rendered string) *content.Event {
	text := strings.TrimSpace(rendered)
	if text == "" {
		return nil
	}
	nameToID := buildUniqueActorIDMap(cj)
	makeActor := func(rawName string) *content.EventActor {
		if name := strings.Trim(strings.TrimSpace(rawName), `"'“”「」`); name != "" {
			return &content.EventActor{ID: nameToID[name], Name: name}
		}
		return nil
	}
	makeTargets := func(raw string) []content.EventActor {
		parts := strings.Split(strings.NewReplacer("、", ",", "，", ",").Replace(strings.TrimSpace(raw)), ",")
		out := make([]content.EventActor, 0, len(parts))
		for _, p := range parts {
			if name := strings.Trim(strings.TrimSpace(p), `"'“”「」`); name != "" {
				out = append(out, content.EventActor{ID: nameToID[name], Name: name})
			}
		}
		return out
	}

	// 1. Strict group title change
	if m := sysTitleChangeRe.FindStringSubmatch(text); len(m) == 3 {
		actorRaw, title := strings.TrimSpace(m[1]), strings.TrimSpace(m[2])
		if title != "" && !hasAmbiguousSystemClause(actorRaw) {
			if actor := makeActor(actorRaw); actor != nil {
				return &content.Event{Kind: "title_changed", Actor: actor, Title: title}
			}
		}
		return nil
	}
	if hasAmbiguousSystemClause(text) {
		return nil
	}
	// 2 & 3. Strict member removal / invite
	for _, rule := range []struct {
		re   *regexp.Regexp
		kind string
	}{
		{sysRemoveRe, "member_removed"},
		{sysInviteRe, "member_joined"},
	} {
		if m := rule.re.FindStringSubmatch(text); len(m) == 3 {
			actor, targets := makeActor(m[1]), makeTargets(m[2])
			if actor != nil && len(targets) > 0 {
				return &content.Event{Kind: rule.kind, Actor: actor, Targets: targets}
			}
			return nil
		}
	}
	// 4. Strict member leave
	if m := sysLeaveRe.FindStringSubmatch(text); len(m) == 2 {
		if actor := makeActor(m[1]); actor != nil {
			return &content.Event{Kind: "member_left", Actor: actor}
		}
	}
	return nil
}

func renderSystemTemplate(cj map[string]any) string {
	applyTemplate := func(text string) string {
		if tpl, ok := cj["template"].([]any); ok {
			for _, item := range tpl {
				if m := mapFromAny(item); m != nil && m["key"] != nil {
					text = strings.ReplaceAll(text, "{{"+strFromAny(m["key"])+"}}", strFromAny(m["name"]))
				}
			}
		}
		return text
	}
	if tips := strFromAny(cj["tips"]); tips != "" {
		return applyTemplate(tips)
	}
	if locText := pickLocaleResourceText(cj["locale_resources"]); locText != "" {
		text := locText
		if active := joinUserNicknames(cj["active_users"]); active != "" {
			text = strings.ReplaceAll(text, "{0}", active)
		}
		if passive := joinUserNicknames(cj["passive_users"]); passive != "" {
			text = strings.ReplaceAll(text, "{1}", passive)
		}
		return strings.TrimSpace(applyTemplate(text))
	}
	if hint := strFromAny(cj["hint_text"]); hint != "" {
		return applyTemplate(hint)
	}
	return firstNonEmptyStr(strFromAny(cj["push_detail"]), "[系统消息]")
}

func pickLocaleResourceText(raw any) string {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return ""
	}
	var fallback string
	for _, pref := range []string{"zh-Hans", "zh-CN", "zh"} {
		for _, elem := range arr {
			m := mapFromAny(elem)
			txt := strings.TrimSpace(strFromAny(m["text"]))
			if txt == "" {
				continue
			}
			if fallback == "" {
				fallback = txt
			}
			lang := strings.TrimSpace(strFromAny(m["lang"]))
			if strings.EqualFold(lang, pref) || strings.HasPrefix(strings.ToLower(lang), strings.ToLower(pref)) {
				return txt
			}
		}
	}
	return fallback
}

func joinUserNicknames(raw any) string {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return ""
	}
	names := make([]string, 0, len(arr))
	for _, elem := range arr {
		if name := firstFieldStr(mapFromAny(elem), "nickname", "name", "uid"); name != "" {
			names = append(names, name)
		}
	}
	return strings.Join(names, "、")
}

func buildForwardSubmessages(list []any, depth int) []model.Submessage {
	if depth > maxForwardDepth || len(list) == 0 {
		return nil
	}
	limit := min(len(list), maxForwardSubmessages)
	subs := make([]model.Submessage, 0, limit)
	for i := range limit {
		switch v := list[i].(type) {
		case string:
			sender, body := "", v
			if s, rest, ok := strings.Cut(v, ": "); ok {
				sender, body = strings.TrimSpace(s), strings.TrimSpace(rest)
			}
			subs = append(subs, model.Submessage{SenderName: sender, Type: model.MessageTypeText, Content: body})
		case map[string]any:
			subs = append(subs, model.Submessage{
				SenderName: firstFieldStr(v, "sender_name", "nickname"),
				Type:       model.MessageTypeText,
				Content:    firstFieldStr(v, "content", "text"),
			})
		}
	}
	return subs
}

func extractRefText(ref *RefMessage) string {
	if ref == nil {
		return ""
	}
	if strings.TrimSpace(ref.Content) != "" {
		return ref.Content
	}
	if m := parseRawJSONObject(ref.RefMsgContent); m != nil {
		if t := firstFieldStr(m, "text", "content_title", "display_name"); t != "" {
			return t
		}
	}
	return "[消息]"
}

func extractStickerURL(cj map[string]any) string {
	for _, listKey := range []string{"stickers", "joker_stickers"} {
		if arr, ok := cj[listKey].([]any); ok && len(arr) > 0 {
			if u := firstURLFromMap(mapFromAny(arr[0]), "static_url", "animate_url"); u != "" {
				return u
			}
		}
	}
	return firstURLFromMap(cj, "url", "static_url", "animate_url")
}

func parseVoiceDurationMs(primary, secondary any) int64 {
	v := floatFromAny(primary)
	if v <= 0 {
		v = floatFromAny(secondary)
	}
	if v <= 0 {
		return 0
	}
	return int64(math.Round(v))
}

func parseVideoDurationMs(raw any) int64 {
	v := floatFromAny(raw)
	if v <= 0 {
		return 0
	}
	if v > 10000 {
		return int64(math.Round(v))
	}
	return int64(math.Round(v * 1000))
}

func guessExtFromURL(rawURL, fallback string) string {
	if rawURL == "" {
		return fallback
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fallback
	}
	ext := strings.TrimPrefix(strings.ToLower(path.Ext(u.Path)), ".")
	switch ext {
	case "jpg", "jpeg", "png", "gif", "webp", "heic", "mp4", "mpeg", "mp3", "m4a", "aac", "ogg":
		return ext
	default:
		return fallback
	}
}

// --- JSON path & type conversion helpers ---

func parseRawJSONObject(raw string) map[string]any {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "{") {
		return nil
	}
	var m map[string]any
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil
	}
	return m
}

func lookupPath(m map[string]any, dotted string) any {
	if m == nil || dotted == "" {
		return nil
	}
	cur := any(m)
	for {
		k, rest, hasDot := strings.Cut(dotted, ".")
		obj, ok := cur.(map[string]any)
		if !ok || obj == nil {
			return nil
		}
		cur = obj[k]
		if !hasDot || cur == nil {
			return cur
		}
		dotted = rest
	}
}

func pathStr(m map[string]any, dotted string) string {
	return strFromAny(lookupPath(m, dotted))
}

func firstPathStr(m map[string]any, paths ...string) string {
	for _, p := range paths {
		if s := strings.TrimSpace(strFromAny(lookupPath(m, p))); s != "" {
			return s
		}
	}
	return ""
}

func firstFieldStr(m map[string]any, keys ...string) string {
	if m == nil {
		return ""
	}
	for _, k := range keys {
		if s := strings.TrimSpace(strFromAny(m[k])); s != "" {
			return s
		}
	}
	return ""
}

func firstMapPath(m map[string]any, paths ...string) map[string]any {
	for _, p := range paths {
		if sub := mapFromAny(lookupPath(m, p)); sub != nil {
			return sub
		}
	}
	return nil
}

func firstPathURL(m map[string]any, paths ...string) string {
	for _, p := range paths {
		if u := extractFirstURL(lookupPath(m, p)); u != "" {
			return u
		}
	}
	return ""
}

func firstPathFloat(m map[string]any, paths ...string) float64 {
	for _, p := range paths {
		if v := floatFromAny(lookupPath(m, p)); v > 0 {
			return v
		}
	}
	return 0
}

func mapFromAny(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func strFromAny(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		if x == math.Trunc(x) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case json.Number:
		return x.String()
	default:
		return ""
	}
}

func intFromAny(v any, def int) int {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return int(n)
		}
		if f, err := x.Float64(); err == nil {
			return int(f)
		}
	case float64:
		return int(x)
	case int:
		return x
	case int64:
		return int(x)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	}
	return def
}

func floatFromAny(v any) float64 {
	switch x := v.(type) {
	case json.Number:
		if f, err := x.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f
		}
	case float64:
		return x
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f
		}
	}
	return 0
}

func boolFromAny(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case json.Number:
		n, err := x.Int64()
		return err == nil && n != 0
	case float64:
		return x != 0
	case string:
		return x == "true" || x == "1"
	default:
		return false
	}
}

func firstNonEmptyStr(vals ...string) string {
	for _, s := range vals {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}

func firstURLFromMap(m map[string]any, keys ...string) string {
	if m == nil {
		return ""
	}
	for _, k := range keys {
		if u := extractFirstURL(m[k]); u != "" {
			return u
		}
	}
	return ""
}

func extractFirstURL(vals ...any) string {
	for _, v := range vals {
		switch x := v.(type) {
		case string:
			if strings.HasPrefix(x, "http://") || strings.HasPrefix(x, "https://") {
				return x
			}
		case []any:
			for _, elem := range x {
				if u := extractFirstURL(elem); u != "" {
					return u
				}
			}
		case map[string]any:
			for _, k := range []string{"url_list", "origin_url_list", "large_url_list", "medium_url_list", "thumb_url_list", "url", "uri"} {
				if u := extractFirstURL(x[k]); u != "" {
					return u
				}
			}
		}
	}
	return ""
}
