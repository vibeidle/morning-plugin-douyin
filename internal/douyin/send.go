package douyin

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"strings"
	"time"
)

func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("douyin: generate uuid v4: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// SendMessage sends a text message (optionally replying to a reference) via POST {IMAPIBaseURL}/v1/message/send (cmd=100).
func (c *Client) SendMessage(ctx context.Context, req SendMessageReq) (*SendMessageResp, error) {
	if req.Text == "" {
		return nil, fmt.Errorf("douyin: send message requires non-empty text")
	}
	contentJSON, err := BuildSendTextContentWithReply(req.Text, req.Reference != nil)
	if err != nil {
		return nil, err
	}
	return c.SendMessageRich(ctx, SendMessageInput{
		ConvID:          req.ConvID,
		ConvType:        req.ConvType,
		ShortID:         req.ShortID,
		MessageType:     IMMsgTypeText,
		ContentJSON:     contentJSON,
		ClientMessageID: req.ClientMessageID,
		Reference:       req.Reference,
	})
}

// SendMessageRich sends a text, image, file, or sticker message via POST {IMAPIBaseURL}/v1/message/send (cmd=100).
func (c *Client) SendMessageRich(ctx context.Context, in SendMessageInput) (*SendMessageResp, error) {
	convID := strings.TrimSpace(in.ConvID)
	if convID == "" {
		return nil, fmt.Errorf("douyin: send message requires non-empty convID")
	}
	if in.ShortID == 0 {
		return nil, fmt.Errorf("douyin: send message requires shortID > 0")
	}
	if strings.TrimSpace(in.ContentJSON) == "" {
		return nil, fmt.Errorf("douyin: send message requires non-empty contentJSON")
	}
	in.ConvID = convID
	if in.ConvType == 0 {
		in.ConvType = 1
	}
	if in.MessageType == 0 {
		in.MessageType = IMMsgTypeText
	}
	clientMsgID := strings.TrimSpace(in.ClientMessageID)
	if clientMsgID == "" {
		id, err := newUUIDv4()
		if err != nil {
			return nil, err
		}
		clientMsgID = id
	}

	nowMS := time.Now().UnixMilli()
	bodyInner, err := BuildSendRichMessageBody(in, clientMsgID, nowMS)
	if err != nil {
		return nil, err
	}
	seq := c.seq.Add(1)
	reqBody := BuildIMSendRequest(seq, bodyInner)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.imapiBaseURL+"/v1/message/send", bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("douyin: build imapi cmd=100 request: %w", err)
	}
	c.applyHeaders(httpReq, "application/x-protobuf")
	httpReq.Header.Set("Accept", "application/x-protobuf")

	body, err := c.do(ctx, httpReq, "imapi/cmd=100")
	if err != nil {
		return nil, err
	}
	env, err := DecodeIMResponse(body, 100)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDegraded, err)
	}
	if err := classifyIMStatus(env.StatusCode, env.ErrorDesc); err != nil {
		return nil, err
	}

	resp, ok := ParseSendMessageResponseBody(env.Payload)
	if !ok {
		return nil, fmt.Errorf("%w: malformed cmd=100 payload", ErrDegraded)
	}
	if resp.Status != 0 || resp.CheckCode != 0 {
		return nil, &SendRejectedError{
			Status:    resp.Status,
			CheckCode: resp.CheckCode,
			Detail:    strings.TrimSpace(resp.ExtraInfo),
		}
	}
	if resp.ServerMessageID == "" {
		return nil, fmt.Errorf("%w: cmd=100 missing server_message_id", ErrDegraded)
	}
	if resp.ClientMessageID == "" {
		resp.ClientMessageID = clientMsgID
	}

	serverTime := env.ServerTimeMS
	if serverTime <= 0 {
		serverTime = env.ServerTime10
	}
	if serverTime > 0 && serverTime < 1_000_000_000_000 {
		serverTime *= 1000
	}
	if serverTime <= 0 {
		serverTime = time.Now().UnixMilli()
	}
	resp.ServerTimeMS = serverTime
	return resp, nil
}
