package douyin

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// ProtoField represents a single decoded protobuf wire field.
type ProtoField struct {
	Num  uint64
	Wire uint64
	Var  uint64
	Data []byte
}

// AppendVarint appends a base-128 unsigned varint to b.
func AppendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

// EncodeVarintField encodes a wire-type 0 (varint) field.
func EncodeVarintField(field uint64, v uint64) []byte {
	b := AppendVarint(nil, (field<<3)|0)
	return AppendVarint(b, v)
}

// EncodeBytesField encodes a wire-type 2 (length-delimited) field.
func EncodeBytesField(field uint64, data []byte) []byte {
	b := AppendVarint(nil, (field<<3)|2)
	b = AppendVarint(b, uint64(len(data)))
	return append(b, data...)
}

// EncodeStringField encodes a UTF-8 string as a wire-type 2 field.
func EncodeStringField(field uint64, s string) []byte {
	return EncodeBytesField(field, []byte(s))
}

// EncodeStringMapEntry encodes a protobuf map<string, string> entry (f1=key, f2=value) under field.
func EncodeStringMapEntry(field uint64, k, v string) []byte {
	return EncodeBytesField(field, ConcatBytes(EncodeStringField(1, k), EncodeStringField(2, v)))
}

// ConcatBytes concatenates byte slices into a single buffer.
func ConcatBytes(parts ...[]byte) []byte {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	out := make([]byte, 0, total)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// ConsumeVarint decodes one unsigned base-128 varint from b.
func ConsumeVarint(b []byte) (uint64, int) {
	var v uint64
	for i := 0; i < len(b) && i < 10; i++ {
		c := b[i]
		v |= uint64(c&0x7F) << (7 * i)
		if c < 0x80 {
			return v, i + 1
		}
	}
	return 0, 0
}

// DecodeProtoFields decodes top-level protobuf fields from buf without schema compilation.
func DecodeProtoFields(buf []byte) ([]ProtoField, bool) {
	var fields []ProtoField
	pos := 0
	for pos < len(buf) {
		tag, n := ConsumeVarint(buf[pos:])
		if n <= 0 {
			return fields, false
		}
		pos += n
		num := tag >> 3
		wire := tag & 7
		if num == 0 {
			return fields, false
		}
		switch wire {
		case 0:
			v, m := ConsumeVarint(buf[pos:])
			if m <= 0 {
				return fields, false
			}
			pos += m
			fields = append(fields, ProtoField{Num: num, Wire: wire, Var: v})
		case 1:
			if pos+8 > len(buf) {
				return fields, false
			}
			fields = append(fields, ProtoField{Num: num, Wire: wire, Data: buf[pos : pos+8]})
			pos += 8
		case 2:
			l, m := ConsumeVarint(buf[pos:])
			if m <= 0 {
				return fields, false
			}
			pos += m
			if l > uint64(len(buf)-pos) {
				return fields, false
			}
			end := pos + int(l)
			fields = append(fields, ProtoField{Num: num, Wire: wire, Data: buf[pos:end]})
			pos = end
		case 5:
			if pos+4 > len(buf) {
				return fields, false
			}
			fields = append(fields, ProtoField{Num: num, Wire: wire, Data: buf[pos : pos+4]})
			pos += 4
		default:
			return fields, false
		}
	}
	return fields, true
}

// BuildIMRequest builds the ByteDance Web IM outer request protobuf envelope verified in cmd/probe/main.go.
func BuildIMRequest(cmd uint64, seq uint64, inbox uint64, bodyInner []byte) []byte {
	bodyWrapper := EncodeBytesField(cmd, bodyInner)
	return ConcatBytes(
		EncodeVarintField(1, cmd),
		EncodeVarintField(2, seq),
		EncodeStringField(3, "0.1.8"),
		EncodeStringField(4, ""),
		EncodeVarintField(5, 3),
		EncodeVarintField(6, inbox),
		EncodeStringField(7, "0d50935:feat/pc-im"),
		EncodeBytesField(8, bodyWrapper),
		EncodeStringField(9, "0"),
		EncodeStringField(11, "douyin_pc"),
		EncodeStringField(14, "360000"),
		EncodeVarintField(18, 1),
		EncodeStringField(21, "douyin_pc"),
	)
}

// BuildIMWebRequest builds the verified ByteDance Web SDK outer protobuf envelope for
// imapi commands (cmd=100 send, cmd=702 recall, cmd=705 modify property).
func BuildIMWebRequest(cmd, seq uint64, bodyInner []byte) []byte {
	bodyWrapper := EncodeBytesField(cmd, bodyInner)
	return ConcatBytes(
		EncodeVarintField(1, cmd),
		EncodeVarintField(2, seq),
		EncodeVarintField(5, 3),
		EncodeVarintField(6, 0),
		EncodeBytesField(8, bodyWrapper),
		EncodeStringField(9, "0"),
		EncodeStringField(11, "douyin_pc"),
		EncodeStringField(14, "0"),
		EncodeStringMapEntry(15, "aid", "6383"),
		EncodeStringMapEntry(15, "app_name", "douyin_pc"),
		EncodeStringMapEntry(15, "flow-tag", "new"),
		EncodeStringMapEntry(15, "session_aid", "6383"),
		EncodeStringMapEntry(15, "session_did", "0"),
		EncodeStringMapEntry(15, "priority_region", "cn"),
		EncodeVarintField(18, 1),
		EncodeStringField(21, "douyin_web"),
		EncodeStringField(22, "web_sdk"),
	)
}

// BuildIMSendRequest builds the verified cmd=100 (POST /v1/message/send) outer protobuf envelope.
func BuildIMSendRequest(seq uint64, bodyInner []byte) []byte {
	return BuildIMWebRequest(100, seq, bodyInner)
}

// BuildSendTextContent builds the canonical JSON body for Douyin text messages (aweType=700).
func BuildSendTextContent(text string) (string, error) {
	return BuildSendTextContentWithReply(text, false)
}

// BuildSendTextContentWithReply builds the canonical JSON body for Douyin text messages
// (aweType=700 for normal text, aweType=703 when replying/quoting another message).
func BuildSendTextContentWithReply(text string, isReply bool) (string, error) {
	aweType := 700
	if isReply {
		aweType = 703
	}
	payload := struct {
		AweType       int    `json:"aweType"`
		Type          int    `json:"type"`
		RichTextInfos []any  `json:"richTextInfos"`
		Text          string `json:"text"`
	}{
		AweType:       aweType,
		Type:          0,
		RichTextInfos: []any{},
		Text:          text,
	}
	contentBytes, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("douyin: marshal send text content: %w", err)
	}
	return string(contentBytes), nil
}

// BuildSendImageContent builds the canonical JSON body for Douyin encrypted IM image messages (aweType=2702).
func BuildSendImageContent(oid, skey, md5Hex string, dataSize int64, width, height int) (string, error) {
	type resourceURL struct {
		OID      string `json:"oid"`
		SKey     string `json:"skey"`
		DataSize int64  `json:"data_size"`
		MD5      string `json:"md5"`
	}
	payload := struct {
		AweType     int         `json:"aweType"`
		ResourceURL resourceURL `json:"resource_url"`
		CoverWidth  int         `json:"cover_width"`
		CoverHeight int         `json:"cover_height"`
		CheckPics   []any       `json:"check_pics"`
		MD5         string      `json:"md5"`
	}{
		AweType: 2702,
		ResourceURL: resourceURL{
			OID:      oid,
			SKey:     skey,
			DataSize: dataSize,
			MD5:      md5Hex,
		},
		CoverWidth:  width,
		CoverHeight: height,
		CheckPics:   []any{},
		MD5:         md5Hex,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("douyin: marshal send image content: %w", err)
	}
	return string(b), nil
}

// BuildSendFileContent builds the canonical JSON body for Douyin encrypted IM file messages (aweType=15001).
func BuildSendFileContent(name, uri, skey, md5Hex, format string, dataSize int64) (string, error) {
	payload := struct {
		AweType  int    `json:"aweType"`
		Name     string `json:"name"`
		DataSize int64  `json:"data_size"`
		MD5      string `json:"md5"`
		SKey     string `json:"skey"`
		URI      string `json:"uri"`
		Format   string `json:"format"`
	}{
		AweType:  15001,
		Name:     name,
		DataSize: dataSize,
		MD5:      md5Hex,
		SKey:     skey,
		URI:      uri,
		Format:   format,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("douyin: marshal send file content: %w", err)
	}
	return string(b), nil
}

// BuildSendStickerContent builds the canonical JSON body for Douyin IM sticker messages (aweType=507).
func BuildSendStickerContent(st StickerItem) (string, error) {
	type stickerURLObj struct {
		URLList []string `json:"url_list"`
		URI     string   `json:"uri"`
		Width   int      `json:"width"`
		Height  int      `json:"height"`
	}
	imgType := strings.TrimSpace(st.ImageType)
	if imgType == "" {
		imgType = guessExtFromURL(st.URL, "webp")
	}
	imageID := st.ImageID
	if imageID == 0 {
		imageID = st.ID
	}
	displayName := strings.TrimSpace(st.DisplayName)
	if displayName == "" {
		displayName = "表情"
	}
	payload := struct {
		AweType      int           `json:"aweType"`
		DisplayName  string        `json:"display_name"`
		Width        int           `json:"width"`
		Height       int           `json:"height"`
		ImageType    string        `json:"image_type"`
		ImageID      int64         `json:"image_id"`
		PackageID    int64         `json:"package_id"`
		ResourceType int           `json:"resource_type"`
		URL          stickerURLObj `json:"url"`
	}{
		AweType:      507,
		DisplayName:  displayName,
		Width:        st.Width,
		Height:       st.Height,
		ImageType:    imgType,
		ImageID:      imageID,
		PackageID:    st.PackageID,
		ResourceType: 4,
		URL: stickerURLObj{
			URLList: []string{st.URL},
			URI:     st.URI,
			Width:   st.Width,
			Height:  st.Height,
		},
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("douyin: marshal send sticker content: %w", err)
	}
	return string(b), nil
}

// EncodeReferenceInfo encodes SendReference as the nested protobuf message for cmd=100 f11 (ReferenceInfo).
func EncodeReferenceInfo(ref *SendReference) ([]byte, error) {
	if ref == nil {
		return nil, nil
	}
	refID, err := strconv.ParseUint(strings.TrimSpace(ref.ServerMessageID), 10, 64)
	if err != nil || refID == 0 {
		return nil, fmt.Errorf("douyin: invalid reference server_message_id %q", ref.ServerMessageID)
	}
	refType := ref.RefMsgType
	if refType == 0 {
		refType = IMMsgTypeText
	}
	hint := struct {
		RefMsgType    uint64 `json:"refmsg_type"`
		Content       string `json:"content,omitempty"`
		RefMsgUID     string `json:"refmsg_uid,omitempty"`
		RefMsgSecUID  string `json:"refmsg_sec_uid,omitempty"`
		Nickname      string `json:"nickname,omitempty"`
		RefMsgContent string `json:"refmsg_content,omitempty"`
	}{
		RefMsgType:    refType,
		Content:       ref.Content,
		RefMsgUID:     ref.SenderUID,
		RefMsgSecUID:  ref.SenderSecUID,
		Nickname:      ref.Nickname,
		RefMsgContent: ref.RawContent,
	}
	hintJSON, err := json.Marshal(hint)
	if err != nil {
		return nil, fmt.Errorf("douyin: marshal reference hint: %w", err)
	}
	return ConcatBytes(
		EncodeVarintField(1, refID),
		EncodeStringField(2, string(hintJSON)),
		EncodeVarintField(3, refType),
	), nil
}

// BuildSendRichMessageBody encodes SendMessageRequestBody (f8 -> f100) for text, image, file, or sticker messages,
// attaching f11 (ReferenceInfo) when in.Reference is non-nil.
func BuildSendRichMessageBody(in SendMessageInput, clientMsgID string, nowMS int64) ([]byte, error) {
	convType := in.ConvType
	if convType == 0 {
		convType = 1
	}
	msgType := in.MessageType
	if msgType == 0 {
		msgType = IMMsgTypeText
	}
	parts := [][]byte{
		EncodeStringField(1, in.ConvID),
		EncodeVarintField(2, convType),
		EncodeVarintField(3, in.ShortID),
		EncodeStringField(4, in.ContentJSON),
		EncodeStringMapEntry(5, "s:client_message_id", clientMsgID),
		EncodeStringMapEntry(5, "im_client_send_msg_time", strconv.FormatInt(nowMS, 10)),
		EncodeVarintField(6, msgType),
		EncodeStringField(8, clientMsgID),
	}
	if in.Reference != nil {
		refBytes, err := EncodeReferenceInfo(in.Reference)
		if err != nil {
			return nil, err
		}
		parts = append(parts, EncodeBytesField(11, refBytes))
	}
	parts = append(parts, EncodeStringMapEntry(12, "s:send_ignore_ticket", "true"))
	return ConcatBytes(parts...), nil
}

// BuildSendMessageBody encodes SendMessageRequestBody (f8 -> f100) for text messages (aweType=700, msgType=7).
func BuildSendMessageBody(convID string, convType, shortID uint64, text, clientMsgID string, nowMS int64) ([]byte, string, error) {
	contentJSON, err := BuildSendTextContent(text)
	if err != nil {
		return nil, "", err
	}
	inner, err := BuildSendRichMessageBody(SendMessageInput{
		ConvID:      convID,
		ConvType:    convType,
		ShortID:     shortID,
		MessageType: IMMsgTypeText,
		ContentJSON: contentJSON,
	}, clientMsgID, nowMS)
	if err != nil {
		return nil, "", err
	}
	return inner, contentJSON, nil
}

// ParseSendMessageResponseBody decodes SendMessageResponseBody (f6 -> f100).
func ParseSendMessageResponseBody(buf []byte) (*SendMessageResp, bool) {
	if len(buf) == 0 {
		return &SendMessageResp{}, false
	}
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return nil, false
	}
	resp := &SendMessageResp{}
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 0:
			if f.Var > 0 {
				resp.ServerMessageID = strconv.FormatUint(f.Var, 10)
			}
		case f.Num == 3 && f.Wire == 0:
			resp.Status = f.Var
		case f.Num == 4 && f.Wire == 2:
			resp.ClientMessageID = string(f.Data)
		case f.Num == 5 && f.Wire == 0:
			resp.CheckCode = f.Var
		case f.Num == 7 && f.Wire == 2:
			resp.ExtraInfo = string(f.Data)
		}
	}
	return resp, true
}

// IMEnvelope holds the decoded outer IM response envelope and extracted command payload.
type IMEnvelope struct {
	Cmd          uint64
	Seq          uint64
	StatusCode   uint64
	ErrorDesc    string
	Payload      []byte
	ServerTime10 int64
	ServerTimeMS int64
}

// DecodeIMResponse parses the outer ByteDance IM response envelope and extracts body[expectedCmd].
func DecodeIMResponse(buf []byte, expectedCmd uint64) (*IMEnvelope, error) {
	if len(buf) == 0 {
		return nil, fmt.Errorf("douyin: empty imapi response")
	}
	outer, ok := DecodeProtoFields(buf)
	if !ok {
		return nil, fmt.Errorf("douyin: malformed imapi protobuf envelope")
	}
	env := &IMEnvelope{}
	var f6 []byte
	for _, f := range outer {
		switch {
		case f.Num == 1 && f.Wire == 0:
			env.Cmd = f.Var
		case f.Num == 2 && f.Wire == 0:
			env.Seq = f.Var
		case f.Num == 3 && f.Wire == 0:
			env.StatusCode = f.Var
		case f.Num == 4 && f.Wire == 2:
			env.ErrorDesc = string(f.Data)
		case f.Num == 6 && f.Wire == 2:
			f6 = f.Data
		case f.Num == 10 && f.Wire == 0:
			env.ServerTime10 = int64(f.Var)
		case f.Num == 11 && f.Wire == 0:
			env.ServerTimeMS = int64(f.Var)
		}
	}
	if len(f6) > 0 {
		targetCmd := expectedCmd
		if targetCmd == 0 {
			targetCmd = env.Cmd
		}
		if targetCmd > 0 {
			if bodyFields, ok := DecodeProtoFields(f6); ok {
				for _, bf := range bodyFields {
					if bf.Num == targetCmd && bf.Wire == 2 {
						env.Payload = bf.Data
						break
					}
				}
			}
		}
	}
	return env, nil
}

// ParseMessageBody decodes a ByteDance IM MessageBody protobuf (f1..f18) into RawMessage.
func ParseMessageBody(buf []byte) (RawMessage, bool) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return RawMessage{}, false
	}
	var m RawMessage
	var serverIDNum uint64
	for _, f := range fields {
		switch f.Wire {
		case 0:
			switch f.Num {
			case 2:
				m.ConvType = f.Var
			case 3:
				serverIDNum = f.Var
				m.ServerID = strconv.FormatUint(f.Var, 10)
			case 4:
				m.CreatedAtUS = f.Var
			case 5:
				m.ShortID = f.Var
			case 6:
				m.TypeCode = f.Var
			case 7:
				m.SenderUID = strconv.FormatUint(f.Var, 10)
			case 10:
				m.TimestampMS = int64(f.Var)
			case 11:
				m.VersionMS = int64(f.Var)
			case 12:
				m.Status = f.Var
			case 13:
				m.OrderInConv = f.Var
			}
		case 2:
			switch f.Num {
			case 1:
				m.ConvID = string(f.Data)
			case 8:
				m.RawContent = string(f.Data)
			case 9:
				if k, v, ok := decodeStringMapEntry(f.Data); ok {
					if m.Ext == nil {
						m.Ext = make(map[string]string)
					}
					m.Ext[k] = v
				}
			case 14:
				m.SenderSecUID = string(f.Data)
			case 15:
				if k, items, ok := decodePropertyListEntry(f.Data); ok {
					if m.Properties == nil {
						m.Properties = make(map[string][]PropertyItem)
					}
					m.Properties[k] = append(m.Properties[k], items...)
				}
			case 18:
				if ref := parseRefMessageProto(f.Data); ref != nil {
					m.RefMsg = ref
				}
			}
		}
	}
	if m.TimestampMS == 0 {
		if m.CreatedAtUS > 1e14 {
			m.TimestampMS = int64(m.CreatedAtUS / 1000)
		} else if serverIDNum > 0 {
			if sec := serverIDNum >> 32; sec > 1_000_000_000 && sec < 4_000_000_000 {
				m.TimestampMS = int64(sec) * 1000
			}
		}
	}
	m.IsRecalled = DetectRecalled(m.Ext)
	m.TargetServerID = ExtractRecallTargetID(m.Ext)
	m.Visible = DetectVisible(m.TypeCode, m.Ext) && !IsControlMessage(m.TypeCode, m.ServerID, m.RawContent, m.Ext)
	return m, m.ServerID != "" || m.ConvID != ""
}

// ExtractRecallTargetID returns the referenced target server message ID from recall control ext entries.
func ExtractRecallTargetID(ext map[string]string) string {
	if len(ext) == 0 {
		return ""
	}
	for _, k := range []string{"s:target_server_message_id", "s:recall_message_id", "recall_message_id"} {
		if v := strings.TrimSpace(ext[k]); v != "" {
			return v
		}
	}
	return ""
}

// isEmptyJSONObject reports whether raw is blank or a JSON object with zero keys (e.g. "{}", "{ }", "{\n}").
func isEmptyJSONObject(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return true
	}
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return false
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return false
	}
	return len(obj) == 0
}

// IsControlMessage reports whether a message is an internal ByteDance IM control envelope
// (such as cmd 50001/50002 or a recall control stub with empty raw JSON / recall target ext)
// that MUST NOT render as a visible chat message.
func IsControlMessage(typeCode uint64, serverID, rawContent string, ext map[string]string) bool {
	if typeCode == 50001 || typeCode == 50002 {
		return true
	}
	emptyRaw := isEmptyJSONObject(rawContent)
	if len(ext) > 0 {
		if target := ExtractRecallTargetID(ext); target != "" && (target != serverID || emptyRaw) {
			return true
		}
		if emptyRaw && DetectRecalled(ext) {
			vis := strings.TrimSpace(ext["s:visible"])
			broadcastVisible := vis == "0" || strings.EqualFold(vis, "all")
			if !broadcastVisible ||
				strings.EqualFold(strings.TrimSpace(ext["a:is_server"]), "true") ||
				strings.EqualFold(strings.TrimSpace(ext["s:do_not_increase_unread"]), "true") {
				return true
			}
		}
	}
	return false
}

// DetectRecalled implements the SPEC §3.4 recall rule strictly from f9 ext map (never f11).
func DetectRecalled(ext map[string]string) bool {
	if len(ext) == 0 {
		return false
	}
	for _, key := range []string{"s:is_recalled", "s:recalled"} {
		recalled := strings.TrimSpace(ext[key])
		if recalled == "true" || recalled == "1" {
			return true
		}
		if recalled != "" && strings.TrimSpace(ext["s:recall_uid"]) != "" {
			return true
		}
	}
	return false
}

// DetectVisible implements the SPEC §3.4 visibility rule without account context.
func DetectVisible(typeCode uint64, ext map[string]string) bool {
	return DetectVisibleForUser(typeCode, ext, "")
}

// DetectVisibleForUser evaluates message visibility for a specific logged-in user UID,
// handling Douyin IM's s:visible (UID allowlist or "0" broadcast) and s:invisible (bool or UID denylist).
func DetectVisibleForUser(typeCode uint64, ext map[string]string, selfUID string) bool {
	if typeCode == 50001 || typeCode == 50002 {
		return false
	}
	selfUID = strings.TrimSpace(selfUID)
	if len(ext) > 0 {
		inv := strings.TrimSpace(ext["s:invisible"])
		if inv == "true" || inv == "1" {
			return false
		}
		if inv != "" && selfUID != "" && uidInCSV(inv, selfUID) {
			return false
		}
		vis := strings.TrimSpace(ext["s:visible"])
		if vis != "" && vis != "0" && !strings.EqualFold(vis, "all") && selfUID != "" {
			if !uidInCSV(vis, selfUID) {
				return false
			}
		}
	}
	return true
}

func uidInCSV(csv, target string) bool {
	if csv == "" || target == "" {
		return false
	}
	for _, part := range strings.Split(csv, ",") {
		if strings.TrimSpace(part) == target {
			return true
		}
	}
	return false
}

func parseRefMessageProto(buf []byte) *RefMessage {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return nil
	}
	ref := &RefMessage{}
	var hintJSON string
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 0:
			ref.ServerID = strconv.FormatUint(f.Var, 10)
		case f.Num == 1 && f.Wire == 2:
			ref.ServerID = string(f.Data)
		case f.Num == 2 && f.Wire == 2:
			hintJSON = string(f.Data)
		}
	}
	if hintJSON != "" {
		var hint struct {
			Content       string `json:"content"`
			Nickname      string `json:"nickname"`
			RefMsgSecUID  string `json:"refmsg_sec_uid"`
			RefMsgContent string `json:"refmsg_content"`
		}
		if json.Unmarshal([]byte(hintJSON), &hint) == nil {
			ref.Content = hint.Content
			ref.Nickname = hint.Nickname
			ref.SecUID = hint.RefMsgSecUID
			ref.RefMsgContent = hint.RefMsgContent
		} else if ref.Content == "" {
			ref.Content = hintJSON
		}
	}
	if ref.ServerID == "" && ref.Content == "" && ref.Nickname == "" {
		return nil
	}
	return ref
}

// ParseConversationInfoV2 decodes ConversationInfoV2 (cmd=610 item) including f6, f7, f50.
func ParseConversationInfoV2(buf []byte) (ConversationInfo, bool) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return ConversationInfo{}, false
	}
	var info ConversationInfo
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 2:
			info.ConvID = string(f.Data)
		case f.Num == 2 && f.Wire == 0:
			info.ShortID = f.Var
		case f.Num == 3 && f.Wire == 0:
			info.ConvType = f.Var
		case f.Num == 4 && f.Wire == 2:
			info.Ticket = string(f.Data)
		case f.Num == 6 && f.Wire == 2:
			parseParticipantsPage(f.Data, &info)
		case f.Num == 7 && f.Wire == 0:
			info.MemberCount = int(f.Var)
		case f.Num == 50 && f.Wire == 2:
			info.CoreInfo = parseCoreInfo(f.Data)
		}
	}
	info.MembersPartial = info.MembersHasMore || (info.MemberCount > 0 && len(info.Participants) < info.MemberCount)
	return info, info.ConvID != ""
}

func parseParticipantsPage(buf []byte, out *ConversationInfo) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return
	}
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 2:
			if p, ok := parseParticipant(f.Data); ok {
				out.Participants = append(out.Participants, p)
			}
		case f.Num == 2 && f.Wire == 0:
			out.MembersHasMore = f.Var == 1
		}
	}
}

func parseParticipant(buf []byte) (Participant, bool) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return Participant{}, false
	}
	var p Participant
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 0:
			p.UID = strconv.FormatUint(f.Var, 10)
		case f.Num == 5 && f.Wire == 2:
			p.SecUID = string(f.Data)
		}
	}
	return p, p.UID != "" || p.SecUID != ""
}

func parseCoreInfo(buf []byte) ConversationCoreInfo {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return ConversationCoreInfo{}
	}
	var c ConversationCoreInfo
	for _, f := range fields {
		switch {
		case f.Num == 5 && f.Wire == 2:
			c.Name = string(f.Data)
		case f.Num == 7 && f.Wire == 2:
			c.Icon = string(f.Data)
		case f.Num == 12 && f.Wire == 0:
			c.OwnerUID = strconv.FormatUint(f.Var, 10)
		}
	}
	return c
}

func decodeStringMapEntry(buf []byte) (string, string, bool) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return "", "", false
	}
	var k, v string
	var hasKey bool
	for _, f := range fields {
		if f.Wire != 2 {
			continue
		}
		if f.Num == 1 {
			k = string(f.Data)
			hasKey = true
		} else if f.Num == 2 {
			v = string(f.Data)
		}
	}
	return k, v, hasKey
}

func decodePropertyListEntry(buf []byte) (string, []PropertyItem, bool) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return "", nil, false
	}
	var key string
	var hasKey bool
	var items []PropertyItem
	for _, f := range fields {
		if f.Wire != 2 {
			continue
		}
		switch f.Num {
		case 1:
			key = string(f.Data)
			hasKey = true
		case 2:
			listFields, ok := DecodeProtoFields(f.Data)
			if !ok {
				continue
			}
			for _, lf := range listFields {
				if lf.Num == 1 && lf.Wire == 2 {
					if it, ok := decodePropertyItem(lf.Data); ok {
						items = append(items, it)
					}
				}
			}
		}
	}
	return key, items, hasKey
}

func decodePropertyItem(buf []byte) (PropertyItem, bool) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return PropertyItem{}, false
	}
	var it PropertyItem
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 0:
			it.UID = int64(f.Var)
		case f.Num == 3 && f.Wire == 0:
			it.CreateTime = int64(f.Var)
		case f.Num == 4 && f.Wire == 2:
			it.IdempotentID = string(f.Data)
		case f.Num == 5 && f.Wire == 2:
			it.Value = string(f.Data)
		}
	}
	return it, true
}
