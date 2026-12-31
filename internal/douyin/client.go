package douyin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/proxy"
)

const (
	douyinOrigin  = "https://www.douyin.com"
	douyinReferer = "https://www.douyin.com/chat?isPopup=1"
	maxRespBytes  = 16 << 20
)

// Client is a pure-Go HTTP + Protobuf client for Douyin Web IM APIs.
type Client struct {
	baseURL                   string
	imapiBaseURL              string
	creatorBaseURL            string
	webHJBaseURL              string
	vodBaseURL                string
	frontierWSURL             string
	frontierDisabled          bool
	frontierHeartbeatInterval time.Duration
	frontierReconnectBase     time.Duration
	httpClient                *http.Client
	cookieHeader              string
	cookieProv                func() string
	userAgent                 string
	throttle                  time.Duration
	skipLoopbackThrottle      bool

	seq        atomic.Uint64
	throttleMu sync.Mutex
	lastReqAt  time.Time

	frontierMu         sync.Mutex
	activeFrontier     *frontierConn
	frontierPushCb     func(convID string)
	frontierGen        uint64
	frontierDialInProg *frontierDialFlight
}

// NewClient constructs a Client with safe defaults (200ms request throttle, 20s HTTP timeout).
func NewClient(cfg Config) *Client {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		base = DefaultBaseURL
	}
	imapi := strings.TrimRight(strings.TrimSpace(cfg.IMAPIBaseURL), "/")
	if imapi == "" {
		imapi = DefaultIMAPIBaseURL
	}
	creator := strings.TrimRight(strings.TrimSpace(cfg.CreatorBaseURL), "/")
	if creator == "" {
		creator = DefaultCreatorBaseURL
	}
	webHJ := strings.TrimRight(strings.TrimSpace(cfg.WebHJBaseURL), "/")
	if webHJ == "" {
		webHJ = DefaultWebHJBaseURL
	}
	vod := strings.TrimRight(strings.TrimSpace(cfg.VODBaseURL), "/")
	if vod == "" {
		vod = DefaultVODBaseURL
	}
	frontierWS := strings.TrimSpace(cfg.FrontierWSURL)
	frontierDisabled := cfg.DisableFrontierWS
	if frontierWS == "" {
		// Auto-disable Frontier WS when running against a non-default mock imapi base URL
		// unless FrontierWSURL was explicitly configured, so tests never dial real internet.
		if imapi != DefaultIMAPIBaseURL {
			frontierDisabled = true
		} else {
			frontierWS = DefaultFrontierWSURL
		}
	}
	heartbeat := cfg.FrontierHeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = defaultFrontierHeartbeat
	}
	reconnectBase := cfg.FrontierReconnectBase
	if reconnectBase <= 0 {
		reconnectBase = defaultFrontierReconnectBase
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout:   20 * time.Second,
			Transport: proxy.NewTransport(),
		}
	} else if hc.Transport == nil {
		cp := *hc
		cp.Transport = proxy.NewTransport()
		hc = &cp
	}
	ua := strings.TrimSpace(cfg.UserAgent)
	if ua == "" {
		ua = DefaultUserAgent
	}
	throttle := cfg.Throttle
	if throttle == 0 && !cfg.DisableThrottle {
		throttle = DefaultThrottle
	}
	if cfg.DisableThrottle {
		throttle = 0
	}
	c := &Client{
		baseURL:                   base,
		imapiBaseURL:              imapi,
		creatorBaseURL:            creator,
		webHJBaseURL:              webHJ,
		vodBaseURL:                vod,
		frontierWSURL:             frontierWS,
		frontierDisabled:          frontierDisabled,
		frontierHeartbeatInterval: heartbeat,
		frontierReconnectBase:     reconnectBase,
		httpClient:                hc,
		cookieHeader:              cfg.CookieHeader,
		cookieProv:                cfg.CookieProvider,
		userAgent:                 ua,
		throttle:                  throttle,
		skipLoopbackThrottle:      cfg.DisableThrottleOnLoopback,
	}
	c.seq.Store(10000)
	return c
}

// webStatusHeader is embedded in Douyin Web JSON response envelopes for generic doJSON decoding.
type webStatusHeader struct {
	StatusCode int    `json:"status_code"`
	StatusMsg  string `json:"status_msg"`
}

func (h *webStatusHeader) webStatus() (int, string) { return h.StatusCode, h.StatusMsg }

type webStatusEnvelope interface {
	webStatus() (int, string)
}

func doWebJSON[T any, PT interface {
	*T
	webStatusEnvelope
}](c *Client, ctx context.Context, method, endpoint, contentType string, reqBody io.Reader, originOverride, refererOverride, op string) (*T, error) {
	return doWebJSONCore[T, PT](c, ctx, method, endpoint, contentType, reqBody, originOverride, refererOverride, op, false)
}

func doWebJSONNoRedirect[T any, PT interface {
	*T
	webStatusEnvelope
}](c *Client, ctx context.Context, method, endpoint, contentType string, reqBody io.Reader, originOverride, refererOverride, op string) (*T, error) {
	return doWebJSONCore[T, PT](c, ctx, method, endpoint, contentType, reqBody, originOverride, refererOverride, op, true)
}

func doWebJSONCore[T any, PT interface {
	*T
	webStatusEnvelope
}](c *Client, ctx context.Context, method, endpoint, contentType string, reqBody io.Reader, originOverride, refererOverride, op string, blockRedirect bool) (*T, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reqBody)
	if err != nil {
		return nil, fmt.Errorf("douyin: build %s request: %w", op, err)
	}
	c.applyHeaders(req, contentType)
	if originOverride != "" {
		req.Header.Set("Origin", originOverride)
	}
	if refererOverride != "" {
		req.Header.Set("Referer", refererOverride)
	}
	req.Header.Set("Accept", "application/json, text/plain, */*")

	body, err := c.doCore(ctx, req, op, blockRedirect)
	if err != nil {
		return nil, err
	}
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("%w: %s non-json response", ErrDegraded, op)
	}
	code, msg := PT(&out).webStatus()
	if err := classifyWebStatus(code, msg); err != nil {
		return nil, err
	}
	return &out, nil
}

// ProfileSelf fetches the authenticated account's own profile metadata.
func (c *Client) ProfileSelf(ctx context.Context) (*UserProfile, error) {
	type profileResp struct {
		webStatusHeader
		User *struct {
			UID          json.RawMessage `json:"uid"`
			SecUID       string          `json:"sec_uid"`
			Nickname     string          `json:"nickname"`
			UniqueID     string          `json:"unique_id"`
			AvatarThumb  *urlListObj     `json:"avatar_thumb"`
			AvatarMedium *urlListObj     `json:"avatar_medium"`
			AvatarLarger *urlListObj     `json:"avatar_larger"`
		} `json:"user"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/user/profile/self/?device_platform=webapp&aid=6383"
	resp, err := doWebJSON[profileResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "", "profile/self")
	if err != nil {
		return nil, err
	}
	if resp.User == nil {
		return nil, fmt.Errorf("%w: profile/self missing user object", ErrDegraded)
	}
	uid := rawJSONString(resp.User.UID)
	if uid == "" || uid == "0" {
		return nil, fmt.Errorf("%w: profile/self missing uid", ErrDegraded)
	}
	return &UserProfile{
		UID:       uid,
		SecUID:    resp.User.SecUID,
		Nickname:  resp.User.Nickname,
		UniqueID:  resp.User.UniqueID,
		AvatarURL: firstNonEmptyURL(resp.User.AvatarThumb, resp.User.AvatarMedium, resp.User.AvatarLarger),
	}, nil
}

// GetByUser calls POST /v1/message/get_by_user (cmd=200) for the specified inbox (0 or 2).
func (c *Client) GetByUser(ctx context.Context, inbox uint64, cursor uint64, limit int) (*GetByUserResponse, error) {
	if cursor == 0 {
		cursor = 1
	}
	if limit <= 0 {
		limit = DefaultPageLimit
	}
	inner := ConcatBytes(
		EncodeVarintField(1, cursor),
		EncodeVarintField(2, uint64(limit)),
	)
	env, err := c.doIMAPI(ctx, "/v1/message/get_by_user", 200, inbox, inner)
	if err != nil {
		return nil, err
	}
	out := &GetByUserResponse{}
	if len(env.Payload) == 0 {
		return out, nil
	}
	fields, ok := DecodeProtoFields(env.Payload)
	if !ok {
		return nil, fmt.Errorf("%w: malformed cmd=200 payload", ErrDegraded)
	}
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 2:
			if m, ok := ParseMessageBody(f.Data); ok {
				out.Signals = append(out.Signals, m)
			}
		case f.Num == 2 && f.Wire == 0:
			out.NextCursor = f.Var
		case f.Num == 3 && f.Wire == 0:
			out.HasMore = f.Var != 0
		}
	}
	return out, nil
}

// GetConversationInfoList calls POST /v2/conversation/get_info_list (cmd=610).
func (c *Client) GetConversationInfoList(ctx context.Context, reqs []ConversationInfoReq) ([]ConversationInfo, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	parts := make([][]byte, 0, len(reqs))
	for _, r := range reqs {
		convType := r.ConvType
		if convType == 0 {
			convType = 1
		}
		item := ConcatBytes(
			EncodeStringField(1, r.ConvID),
			EncodeVarintField(2, r.ShortID),
			EncodeVarintField(3, convType),
		)
		parts = append(parts, EncodeBytesField(1, item))
	}
	env, err := c.doIMAPI(ctx, "/v2/conversation/get_info_list", 610, 0, ConcatBytes(parts...))
	if err != nil {
		return nil, err
	}
	if len(env.Payload) == 0 {
		return nil, nil
	}
	fields, ok := DecodeProtoFields(env.Payload)
	if !ok {
		return nil, fmt.Errorf("%w: malformed cmd=610 payload", ErrDegraded)
	}
	var out []ConversationInfo
	for _, f := range fields {
		if f.Num == 1 && f.Wire == 2 {
			if info, ok := ParseConversationInfoV2(f.Data); ok {
				out = append(out, info)
			}
		}
	}
	return out, nil
}

// GetByConversation calls POST /v1/message/get_by_conversation (cmd=301).
// Passing cursor=0 starts from the latest anchor (9999999999999999).
func (c *Client) GetByConversation(ctx context.Context, convID string, shortID uint64, cursor uint64, limit int) (*GetByConversationResponse, error) {
	if cursor == 0 {
		cursor = LatestCursorAnchor
	}
	if limit <= 0 {
		limit = DefaultPageLimit
	}
	inner := ConcatBytes(
		EncodeStringField(1, convID),
		EncodeVarintField(2, 1),
		EncodeVarintField(3, shortID),
		EncodeVarintField(4, 1),
		EncodeVarintField(5, cursor),
		EncodeVarintField(6, uint64(limit)),
	)
	env, err := c.doIMAPI(ctx, "/v1/message/get_by_conversation", 301, 0, inner)
	if err != nil {
		return nil, err
	}
	out := &GetByConversationResponse{}
	if len(env.Payload) == 0 {
		return out, nil
	}
	fields, ok := DecodeProtoFields(env.Payload)
	if !ok {
		return nil, fmt.Errorf("%w: malformed cmd=301 payload", ErrDegraded)
	}
	for _, f := range fields {
		switch {
		case f.Num == 1 && f.Wire == 2:
			if m, ok := ParseMessageBody(f.Data); ok {
				out.Messages = append(out.Messages, m)
			}
		case f.Num == 2 && f.Wire == 0:
			out.NextCursor = f.Var
		case f.Num == 3 && f.Wire == 0:
			out.HasMore = f.Var != 0
		}
	}
	return out, nil
}

// BatchUserInfo calls POST /aweme/v1/web/im/user/info/ in batches of at most 20 sec_user_ids.
func (c *Client) BatchUserInfo(ctx context.Context, secUIDs []string) ([]UserProfile, error) {
	unique := make([]string, 0, len(secUIDs))
	seen := make(map[string]struct{}, len(secUIDs))
	for _, id := range secUIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return nil, nil
	}

	var all []UserProfile
	for start := 0; start < len(unique); start += DefaultBatchSize {
		end := min(start+DefaultBatchSize, len(unique))
		batch, err := c.fetchUserInfoBatch(ctx, unique[start:end])
		if err != nil {
			return nil, err
		}
		all = append(all, batch...)
	}
	return all, nil
}

func (c *Client) fetchUserInfoBatch(ctx context.Context, batch []string) ([]UserProfile, error) {
	payloadJSON, err := json.Marshal(batch)
	if err != nil {
		return nil, err
	}
	form := url.Values{}
	form.Set("sec_user_ids", string(payloadJSON))

	type userInfoResp struct {
		webStatusHeader
		Data []struct {
			UID          json.RawMessage `json:"uid"`
			SecUID       string          `json:"sec_uid"`
			Nickname     string          `json:"nickname"`
			UniqueID     string          `json:"unique_id"`
			AvatarThumb  *urlListObj     `json:"avatar_thumb"`
			AvatarMedium *urlListObj     `json:"avatar_medium"`
			AvatarLarger *urlListObj     `json:"avatar_larger"`
		} `json:"data"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/im/user/info/"
	resp, err := doWebJSON[userInfoResp](c, ctx, http.MethodPost, endpoint, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()), "", "", "im/user/info")
	if err != nil {
		return nil, err
	}
	profiles := make([]UserProfile, 0, len(resp.Data))
	for _, u := range resp.Data {
		profiles = append(profiles, UserProfile{
			UID:       rawJSONString(u.UID),
			SecUID:    u.SecUID,
			Nickname:  u.Nickname,
			UniqueID:  u.UniqueID,
			AvatarURL: firstNonEmptyURL(u.AvatarThumb, u.AvatarMedium, u.AvatarLarger),
		})
	}
	return profiles, nil
}

// ResolveFileMeta resolves fresh signed CDN download URLs for an IM file attachment
// via GET /aweme/v1/web/im/file/meta/ (pure HTTP + Cookie, zero a_bogus).
func (c *Client) ResolveFileMeta(ctx context.Context, convShortID int64, msgServerID, uri string) ([]string, error) {
	msgServerID = strings.TrimSpace(msgServerID)
	uri = strings.TrimSpace(uri)
	if convShortID <= 0 || msgServerID == "" || uri == "" {
		return nil, fmt.Errorf("douyin: im/file/meta requires conv_short_id, msg_id, and uri")
	}
	q := url.Values{}
	q.Set("aid", "6383")
	q.Set("device_platform", "webapp")
	q.Set("conv_short_id", strconv.FormatInt(convShortID, 10))
	q.Set("msg_id", msgServerID)
	q.Set("uri", uri)

	type fileMetaResp struct {
		webStatusHeader
		Meta *struct {
			FileStatus int      `json:"file_status"`
			URI        string   `json:"uri"`
			URLList    []string `json:"url_list"`
		} `json:"meta"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/im/file/meta/?" + q.Encode()
	resp, err := doWebJSON[fileMetaResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "https://www.douyin.com/chat", "im/file/meta")
	if err != nil {
		return nil, err
	}
	if resp.Meta == nil {
		return nil, nil
	}
	urls := make([]string, 0, len(resp.Meta.URLList))
	for _, raw := range resp.Meta.URLList {
		if u := strings.TrimSpace(raw); u != "" {
			urls = append(urls, u)
		}
	}
	return urls, nil
}

// BatchBuildImage re-signs Douyin IM image TOS URIs into fresh HD signed CDN URLs via
// POST {WebHJBaseURL}/aweme/v1/web/privacy/batch_build_image/?aid=6383&device_platform=webapp.
func (c *Client) BatchBuildImage(ctx context.Context, uris []string) (map[string][]string, error) {
	type convertParam struct {
		URI    string `json:"uri"`
		Format string `json:"format"`
		Tpl    string `json:"tpl"`
	}
	params := make([]convertParam, 0, len(uris))
	seen := make(map[string]struct{}, len(uris))
	for _, raw := range uris {
		u := strings.TrimSpace(raw)
		if u == "" {
			continue
		}
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		params = append(params, convertParam{
			URI:    u,
			Format: "tplv-x-get:large.image",
			Tpl:    "%s://%v/%v~%v",
		})
	}
	if len(params) == 0 {
		return nil, nil
	}
	reqBytes, err := json.Marshal(struct {
		ConvertParams []convertParam `json:"convert_params"`
	}{ConvertParams: params})
	if err != nil {
		return nil, fmt.Errorf("douyin: marshal batch_build_image request: %w", err)
	}

	type batchBuildResp struct {
		webStatusHeader
		Data *struct {
			PackResults []struct {
				URI     string   `json:"Uri"`
				URLList []string `json:"UrlList"`
			} `json:"pack_results"`
		} `json:"data"`
	}
	endpoint := c.webHJBaseURL + "/aweme/v1/web/privacy/batch_build_image/?aid=6383&device_platform=webapp"
	resp, err := doWebJSON[batchBuildResp](c, ctx, http.MethodPost, endpoint, "application/json", bytes.NewReader(reqBytes), "", "https://www.douyin.com/chat", "privacy/batch_build_image")
	if err != nil {
		return nil, err
	}
	out := make(map[string][]string)
	if resp.Data == nil {
		return out, nil
	}
	for _, pr := range resp.Data.PackResults {
		key := strings.TrimSpace(pr.URI)
		if key == "" {
			continue
		}
		urls := make([]string, 0, len(pr.URLList))
		for _, raw := range pr.URLList {
			if u := strings.TrimSpace(raw); u != "" {
				urls = append(urls, u)
			}
		}
		if len(urls) > 0 {
			out[key] = urls
		}
	}
	return out, nil
}

func (c *Client) doIMAPI(ctx context.Context, path string, cmd, inbox uint64, bodyInner []byte) (*IMEnvelope, error) {
	seq := c.seq.Add(1)
	reqBody := BuildIMRequest(cmd, seq, inbox, bodyInner)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.imapiBaseURL+path, bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("douyin: build imapi cmd=%d request: %w", cmd, err)
	}
	c.applyHeaders(req, "application/x-protobuf")
	req.Header.Set("Accept", "application/x-protobuf")

	body, err := c.do(ctx, req, fmt.Sprintf("imapi/cmd=%d", cmd))
	if err != nil {
		return nil, err
	}
	env, err := DecodeIMResponse(body, cmd)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDegraded, err)
	}
	if err := classifyIMStatus(env.StatusCode, env.ErrorDesc); err != nil {
		return nil, err
	}
	return env, nil
}

func (c *Client) do(ctx context.Context, req *http.Request, op string) ([]byte, error) {
	return c.doCore(ctx, req, op, false)
}

func (c *Client) doCore(ctx context.Context, req *http.Request, op string, blockRedirect bool) ([]byte, error) {
	if err := c.waitThrottle(ctx, req.URL); err != nil {
		return nil, err
	}
	hc := c.httpClient
	cp := *hc
	needCopy := false
	if snapJar, ok := hc.Jar.(interface{ SnapshotJar() http.CookieJar }); ok {
		cp.Jar = snapJar.SnapshotJar()
		needCopy = true
	}
	if blockRedirect {
		cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			return fmt.Errorf("%w: upload redirect blocked", ErrUploadHostBlocked)
		}
		needCopy = true
	}
	if needCopy {
		hc = &cp
	}
	resp, err := hc.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, err
		}
		if errors.Is(err, ErrUploadHostBlocked) {
			return nil, fmt.Errorf("%w: %s redirect blocked", ErrUploadHostBlocked, op)
		}
		return nil, fmt.Errorf("%w: %s transport error", ErrDegraded, op)
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRespBytes))
	if readErr != nil {
		return nil, fmt.Errorf("%w: %s read error", ErrDegraded, op)
	}
	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		return nil, fmt.Errorf("%w: %s HTTP 401", ErrAuthExpired, op)
	case resp.StatusCode == http.StatusForbidden:
		if strings.TrimSpace(resp.Header.Get("Retry-After")) != "" || isRateLimitHint(string(body)) || hasExplicit429Body(body) {
			return nil, fmt.Errorf("%w: %s HTTP 403 rate limited", ErrDegraded, op)
		}
		return nil, fmt.Errorf("%w: %s HTTP 403", ErrAuthExpired, op)
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return nil, fmt.Errorf("%w: %s HTTP %d", ErrDegraded, op, resp.StatusCode)
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		return nil, fmt.Errorf("%w: %s unexpected HTTP %d", ErrDegraded, op, resp.StatusCode)
	}
	return body, nil
}

func (c *Client) waitThrottle(ctx context.Context, target *url.URL) error {
	if c.throttle <= 0 {
		return nil
	}
	// M5: Skip request throttling only for local loopback test seams when opted in; real external hosts always keep 200ms throttle.
	if c.skipLoopbackThrottle && target != nil && IsLoopbackHost(target.Hostname()) {
		return nil
	}
	c.throttleMu.Lock()
	defer c.throttleMu.Unlock()

	now := time.Now()
	if !c.lastReqAt.IsZero() {
		wait := c.throttle - now.Sub(c.lastReqAt)
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	c.lastReqAt = time.Now()
	return nil
}

// IsLoopbackHost reports whether host is localhost or a loopback IP (127.0.0.0/8, ::1).
func IsLoopbackHost(host string) bool {
	h := strings.TrimSpace(strings.TrimSuffix(host, "."))
	if strings.EqualFold(h, "localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// IsLoopbackURL reports whether rawURL targets a local loopback host.
func IsLoopbackURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u == nil {
		return false
	}
	return IsLoopbackHost(u.Hostname())
}

func isDouyinHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(host, ".")))
	return h == "douyin.com" || strings.HasSuffix(h, ".douyin.com")
}

func (c *Client) applyHeaders(req *http.Request, contentType string) {
	req.Header.Set("User-Agent", c.userAgent)
	req.Header.Set("Origin", douyinOrigin)
	req.Header.Set("Referer", douyinReferer)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	// M5: Strictly isolate explicit Cookie header injection:
	// - When an http.CookieJar is attached, Jar handles all *.douyin.com requests (exactly 1 copy, 0 to external hosts);
	//   manual CookieProvider/CookieHeader fallback is ONLY applied to local loopback httptest targets.
	// - When no Jar is attached (one-shot CLI client), allow explicit Cookie only for *.douyin.com or loopback hosts.
	var host string
	if req.URL != nil {
		host = req.URL.Hostname()
	}
	allowManualCookie := IsLoopbackHost(host)
	if !allowManualCookie && (c.httpClient == nil || c.httpClient.Jar == nil) {
		allowManualCookie = isDouyinHost(host)
	}
	if !allowManualCookie {
		return
	}
	var cookie string
	if c.cookieProv != nil {
		cookie = c.cookieProv()
	} else if c.cookieHeader != "" {
		cookie = c.cookieHeader
	}
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
}

func classifyWebStatus(code int, msg string) error {
	if code == 0 {
		return nil
	}
	if code == 429 || code == 500 || code == 502 || code == 503 || code == 504 || code == 100001 || isRateLimitHint(msg) {
		return fmt.Errorf("%w: web status_code=%d", ErrDegraded, code)
	}
	switch code {
	case 8, 9, 10, 1004, 1005, 1006, 2002:
		return fmt.Errorf("%w: web status_code=%d", ErrAuthExpired, code)
	}
	if isExplicitAuthExpiredHint(msg) {
		return fmt.Errorf("%w: web status_code=%d", ErrAuthExpired, code)
	}
	return fmt.Errorf("%w: web status_code=%d", ErrDegraded, code)
}

func classifyIMStatus(code uint64, desc string) error {
	if code == 0 || code == 200 {
		return nil
	}
	if code == 429 || code == 500 || code == 502 || code == 503 || code == 504 || code == 100001 || isRateLimitHint(desc) {
		return fmt.Errorf("%w: imapi status=%d", ErrDegraded, code)
	}
	switch code {
	case 2, 3, 100, 401, 403:
		return fmt.Errorf("%w: imapi status=%d", ErrAuthExpired, code)
	}
	if isExplicitAuthExpiredHint(desc) {
		return fmt.Errorf("%w: imapi status=%d", ErrAuthExpired, code)
	}
	return fmt.Errorf("%w: imapi status=%d", ErrDegraded, code)
}

func hasExplicit429Body(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	var web struct {
		StatusCode int `json:"status_code"`
	}
	if json.Unmarshal(body, &web) == nil && web.StatusCode == 429 {
		return true
	}
	if fields, ok := DecodeProtoFields(body); ok {
		for _, f := range fields {
			if f.Num == 3 && f.Wire == 0 && f.Var == 429 {
				return true
			}
		}
	}
	return false
}

func isRateLimitHint(msg string) bool {
	lower := strings.ToLower(msg)
	for _, kw := range []string{
		"rate limit", "ratelimit", "too many", "limit exceeded",
		"frequent", "throttl", "busy", "overloaded", "retry later",
		"限流", "频繁", "稍后重试", "请求过多",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

func isExplicitAuthExpiredHint(msg string) bool {
	lower := strings.ToLower(msg)
	for _, kw := range []string{
		"not login", "not logged in", "unauthenticated", "unauthorized",
		"session expired", "session invalid", "invalid session",
		"token expired", "token invalid", "invalid token",
		"未登录", "登录失效", "登录已过期", "会话失效", "会话已过期",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

type urlListObj struct {
	URLList []string `json:"url_list"`
}

func firstNonEmptyURL(objs ...*urlListObj) string {
	for _, o := range objs {
		if o == nil {
			continue
		}
		for _, u := range o.URLList {
			if strings.TrimSpace(u) != "" {
				return strings.TrimSpace(u)
			}
		}
	}
	return ""
}

func rawJSONString(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return ""
	}
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return str
	}
	return s
}
