package douyin

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
)

const (
	frontierServiceIM uint64 = 5
	frontierMethodReq uint64 = 1

	frontierFPID   = "9"
	frontierAppKey = "e1bd35ec9db7b8d846de66ed140b1ad9"
	frontierSalt   = "f8a69f1719916z"

	// IM command IDs carried over Frontier WebSocket binary frames.
	IMCmdNewMsgNotify  uint64 = 500
	IMCmdRecallMessage uint64 = 702
	IMCmdModifyProp    uint64 = 705

	// ModifyProperty operations for cmd=705.
	ModifyPropertyOpAdd    uint64 = 0
	ModifyPropertyOpRemove uint64 = 1
)

// FrontierFrameHeader represents a key-value header entry (f5) inside a Frontier Frame.
type FrontierFrameHeader struct {
	Key   string
	Value string
}

// FrontierFrame represents the outer binary WebSocket frame used on wss://frontier-im.douyin.com/ws/v2.
type FrontierFrame struct {
	SeqID           uint64
	LogID           uint64
	Service         uint64
	Method          uint64
	Headers         []FrontierFrameHeader
	PayloadEncoding string
	PayloadType     string
	Payload         []byte
}

// RecallMessageRequest specifies parameters for cmd=702 (RECALL_MESSAGE).
type RecallMessageRequest struct {
	ConvID          string
	ConvShortID     uint64
	ConvType        uint64 // 1=direct, 2=group
	ServerMessageID uint64
}

// ModifyPropertyRequest specifies parameters for cmd=705 (MODIFY_MESSAGE_PROPERTY / emoji reaction).
type ModifyPropertyRequest struct {
	ConvID          string
	ConvType        uint64 // 1=direct, 2=group
	ConvShortID     uint64
	ServerMessageID uint64
	ClientMessageID string
	Operation       uint64 // 0=ADD, 1=REMOVE
	Key             string // e.g. "se:[微笑]"
	Value           string // ""
	IdempotentID    string // selfUID
	Ticket          string // ConversationInfo.Ticket (optional)
}

// BuildFrontierAccessKey computes the deterministic 32-char lowercase MD5 access_key for Frontier WS handshake.
func BuildFrontierAccessKey(selfUID string) string {
	sum := md5.Sum([]byte(frontierFPID + frontierAppKey + strings.TrimSpace(selfUID) + frontierSalt))
	return hex.EncodeToString(sum[:])
}

// BuildFrontierWSURL builds the authenticated Frontier WebSocket handshake URL for selfUID.
func BuildFrontierWSURL(baseURL, selfUID string) (string, error) {
	baseURL = strings.TrimSpace(baseURL)
	selfUID = strings.TrimSpace(selfUID)
	if baseURL == "" {
		return "", fmt.Errorf("douyin: empty frontier ws base url")
	}
	if selfUID == "" {
		return "", fmt.Errorf("douyin: frontier ws requires non-empty selfUID")
	}
	u, err := url.Parse(baseURL)
	if err != nil || u == nil {
		return "", fmt.Errorf("douyin: invalid frontier ws url")
	}
	q := u.Query()
	q.Set("aid", "6383")
	q.Set("fpid", frontierFPID)
	q.Set("device_id", selfUID)
	q.Set("access_key", BuildFrontierAccessKey(selfUID))
	q.Set("device_platform", "douyin_pc")
	q.Set("version_code", "0")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// EncodeFrontierFrame encodes a Frontier outer binary Frame protobuf.
func EncodeFrontierFrame(f FrontierFrame) []byte {
	parts := [][]byte{
		EncodeVarintField(1, f.SeqID),
		EncodeVarintField(2, f.LogID),
		EncodeVarintField(3, f.Service),
		EncodeVarintField(4, f.Method),
	}
	for _, h := range f.Headers {
		parts = append(parts, EncodeStringMapEntry(5, h.Key, h.Value))
	}
	if f.PayloadEncoding != "" {
		parts = append(parts, EncodeStringField(6, f.PayloadEncoding))
	}
	if f.PayloadType != "" {
		parts = append(parts, EncodeStringField(7, f.PayloadType))
	}
	if len(f.Payload) > 0 {
		parts = append(parts, EncodeBytesField(8, f.Payload))
	}
	return ConcatBytes(parts...)
}

// DecodeFrontierFrame decodes a Frontier outer binary Frame protobuf.
func DecodeFrontierFrame(buf []byte) (FrontierFrame, bool) {
	fields, ok := DecodeProtoFields(buf)
	if !ok {
		return FrontierFrame{}, false
	}
	var out FrontierFrame
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 0:
			out.SeqID = f.Var
		case f.Num == 2 && f.Wire == 0:
			out.LogID = f.Var
		case f.Num == 3 && f.Wire == 0:
			out.Service = f.Var
		case f.Num == 4 && f.Wire == 0:
			out.Method = f.Var
		case f.Num == 5 && f.Wire == 2:
			if k, v, ok := decodeStringMapEntry(f.Data); ok {
				out.Headers = append(out.Headers, FrontierFrameHeader{Key: k, Value: v})
			}
		case f.Num == 6 && f.Wire == 2:
			out.PayloadEncoding = string(f.Data)
		case f.Num == 7 && f.Wire == 2:
			out.PayloadType = string(f.Data)
		case f.Num == 8 && f.Wire == 2:
			out.Payload = f.Data
		}
	}
	return out, true
}

// DecodeNewMsgNotifyConvID extracts conv_id from a cmd=500 (NEW_MSG_NOTIFY) payload (f500 -> f2, fallback f5 -> f1).
func DecodeNewMsgNotifyConvID(payload []byte) string {
	if len(payload) == 0 {
		return ""
	}
	fields, ok := DecodeProtoFields(payload)
	if !ok {
		return ""
	}
	var fallbackMsg []byte
	for _, f := range fields {
		if f.Wire != 2 {
			continue
		}
		if f.Num == 2 {
			if cid := strings.TrimSpace(string(f.Data)); cid != "" {
				return cid
			}
		} else if f.Num == 5 && len(fallbackMsg) == 0 {
			fallbackMsg = f.Data
		}
	}
	if len(fallbackMsg) > 0 {
		if mFields, ok := DecodeProtoFields(fallbackMsg); ok {
			for _, mf := range mFields {
				if mf.Num == 1 && mf.Wire == 2 {
					return strings.TrimSpace(string(mf.Data))
				}
			}
		}
	}
	return ""
}

// EncodeRecallMessageRequest encodes the inner body for cmd=702 (RECALL_MESSAGE).
func EncodeRecallMessageRequest(req RecallMessageRequest) []byte {
	convType := req.ConvType
	if convType == 0 {
		convType = 1
	}
	return ConcatBytes(
		EncodeStringField(1, req.ConvID),
		EncodeVarintField(2, req.ConvShortID),
		EncodeVarintField(3, convType),
		EncodeVarintField(4, req.ServerMessageID),
	)
}

// EncodeModifyPropertyRequest encodes the inner body for cmd=705 (MODIFY_MESSAGE_PROPERTY).
func EncodeModifyPropertyRequest(req ModifyPropertyRequest) []byte {
	convType := req.ConvType
	if convType == 0 {
		convType = 1
	}
	propContent := ConcatBytes(
		EncodeVarintField(1, req.Operation),
		EncodeStringField(2, req.Key),
		EncodeStringField(3, req.Value),
		EncodeStringField(4, req.IdempotentID),
	)
	body := ConcatBytes(
		EncodeStringField(1, req.ConvID),
		EncodeVarintField(2, convType),
		EncodeVarintField(3, req.ConvShortID),
		EncodeVarintField(4, req.ServerMessageID),
		EncodeStringField(5, req.ClientMessageID),
		EncodeBytesField(6, propContent),
	)
	if ticket := strings.TrimSpace(req.Ticket); ticket != "" {
		return ConcatBytes(
			EncodeBytesField(1, body),
			EncodeStringField(2, ticket),
		)
	}
	return EncodeBytesField(1, body)
}

// ParseModifyPropertyStatus decodes the inner f6.f705.f1 status varint from a cmd=705 response payload.
func ParseModifyPropertyStatus(payload []byte) (status uint64, hasStatus bool) {
	if len(payload) == 0 {
		return 0, false
	}
	fields, ok := DecodeProtoFields(payload)
	if !ok {
		return 0, false
	}
	for _, f := range fields {
		if f.Num == 1 && f.Wire == 0 {
			return f.Var, true
		}
	}
	return 0, false
}
