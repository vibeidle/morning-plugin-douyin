package douyin

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// MaxUploadBytes bounds raw image/file uploads to 50 MiB.
	MaxUploadBytes int64 = 50 << 20

	vodSigV4Region  = "cn-north-1"
	vodSigV4Service = "vod"
	vodAPIVersion   = "2020-11-19"
)

var ErrUploadHostBlocked = errors.New("douyin: upload host blocked by anti-SSRF policy")

var allowedUploadHostSuffixes = []string{
	"bytedanceapi.com",
	"bytedance.com",
	"byteimg.com",
	"bytetos.com",
	"ibytedtos.com",
	"bytednsdoc.com",
	"bytedstatic.com",
	"bytegoofy.com",
	"bytecdn.cn",
	"douyin.com",
	"douyinpic.com",
	"douyincdn.com",
	"douyinvod.com",
	"douyinstatic.com",
	"iesdouyin.com",
	"amemv.com",
	"snssdk.com",
	"pstatp.com",
	"toutiaopic.com",
	"zjcdn.com",
	"zijieapi.com",
	"volces.com",
	"volccdn.com",
}

// IsAllowedUploadHost reports whether host belongs to ByteDance/Volcengine upload domains.
func IsAllowedUploadHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	h = strings.TrimSuffix(h, ".")
	if h == "" {
		return false
	}
	if _, err := netip.ParseAddr(h); err == nil {
		return false
	}
	for _, suffix := range allowedUploadHostSuffixes {
		if h == suffix || strings.HasSuffix(h, "."+suffix) {
			return true
		}
	}
	return false
}

// SignAWSV4 signs req using AWS Signature Version 4 (AWS4-HMAC-SHA256) with pure Go stdlib crypto.
func SignAWSV4(req *http.Request, body []byte, accessKey, secretKey, sessionToken, region, service string, now time.Time) {
	nowUTC := now.UTC()
	amzDate := nowUTC.Format("20060102T150405Z")
	dateStamp := nowUTC.Format("20060102")

	payloadSum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(payloadSum[:])

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", sessionToken)
	}

	host := req.Host
	if host == "" && req.URL != nil {
		host = req.URL.Host
	}

	canonicalURI := "/"
	if req.URL != nil && req.URL.EscapedPath() != "" {
		canonicalURI = req.URL.EscapedPath()
	}

	canonicalQuery := canonicalAWSQuery(req.URL)

	headers := map[string]string{
		"host":                 strings.TrimSpace(host),
		"x-amz-content-sha256": payloadHash,
		"x-amz-date":           amzDate,
	}
	if sessionToken != "" {
		headers["x-amz-security-token"] = strings.TrimSpace(sessionToken)
	}
	headerKeys := make([]string, 0, len(headers))
	for k := range headers {
		headerKeys = append(headerKeys, k)
	}
	slices.Sort(headerKeys)

	var canonHeaders strings.Builder
	for _, k := range headerKeys {
		canonHeaders.WriteString(k)
		canonHeaders.WriteByte(':')
		canonHeaders.WriteString(headers[k])
		canonHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(headerKeys, ";")

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	canonReqHash := sha256.Sum256([]byte(canonicalRequest))
	credentialScope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, region, service)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		hex.EncodeToString(canonReqHash[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
}

func hmacSHA256(key []byte, msg string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, msg)
	return mac.Sum(nil)
}

func canonicalAWSQuery(u *url.URL) string {
	if u == nil || u.RawQuery == "" {
		return ""
	}
	q := u.Query()
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		vals := slices.Clone(q[k])
		slices.Sort(vals)
		encK := awsPercentEncode(k)
		for _, v := range vals {
			parts = append(parts, encK+"="+awsPercentEncode(v))
		}
	}
	return strings.Join(parts, "&")
}

func awsPercentEncode(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// GetUploadConfig calls GET /aweme/v1/web/im/upload/config/v2 to obtain temporary VOD/TOS STS credentials.
func (c *Client) GetUploadConfig(ctx context.Context) (*UploadConfig, error) {
	type uploadConfigResp struct {
		webStatusHeader
		InnerImageConfig *UploadSTSConfig `json:"inner_image_config"`
		PublicFileConfig *UploadSTSConfig `json:"public_file_config"`
		Data             *UploadConfig    `json:"data"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/im/upload/config/v2?aid=6383&device_platform=webapp"
	resp, err := doWebJSONNoRedirect[uploadConfigResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "https://www.douyin.com/chat", "im/upload/config/v2")
	if err != nil {
		return nil, err
	}
	out := &UploadConfig{
		InnerImageConfig: resp.InnerImageConfig,
		PublicFileConfig: resp.PublicFileConfig,
	}
	if resp.Data != nil {
		if out.InnerImageConfig == nil {
			out.InnerImageConfig = resp.Data.InnerImageConfig
		}
		if out.PublicFileConfig == nil {
			out.PublicFileConfig = resp.Data.PublicFileConfig
		}
	}
	return out, nil
}

// UploadImage uploads raw image bytes through the 4-step Douyin IM Volcengine VOD/TOS pipeline
// (config -> ApplyUploadInner -> TOS upload with CRC32 -> CommitUploadInner) and extracts pixel dimensions.
func (c *Client) UploadImage(ctx context.Context, data []byte) (*UploadedAsset, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("douyin: image upload data is empty")
	}
	if int64(len(data)) > MaxUploadBytes {
		return nil, fmt.Errorf("douyin: image upload exceeds %d byte limit", MaxUploadBytes)
	}
	cfg, err := c.GetUploadConfig(ctx)
	if err != nil {
		return nil, err
	}
	if cfg.InnerImageConfig == nil {
		return nil, fmt.Errorf("%w: im/upload/config/v2 missing inner_image_config", ErrDegraded)
	}
	asset, err := c.uploadViaVOD(ctx, cfg.InnerImageConfig, data, "image", false)
	if err != nil {
		return nil, err
	}
	asset.Width, asset.Height = decodeImageHeaderDimensions(data)
	return asset, nil
}

// UploadFile uploads raw file bytes through the 4-step Douyin IM Volcengine VOD/TOS pipeline
// using public_file_config with OpenGcmEnc=true.
func (c *Client) UploadFile(ctx context.Context, data []byte) (*UploadedAsset, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("douyin: file upload data is empty")
	}
	if int64(len(data)) > MaxUploadBytes {
		return nil, fmt.Errorf("douyin: file upload exceeds %d byte limit", MaxUploadBytes)
	}
	cfg, err := c.GetUploadConfig(ctx)
	if err != nil {
		return nil, err
	}
	if cfg.PublicFileConfig == nil {
		return nil, fmt.Errorf("%w: im/upload/config/v2 missing public_file_config", ErrDegraded)
	}
	return c.uploadViaVOD(ctx, cfg.PublicFileConfig, data, "object", true)
}

const vodUploadTimeout = 5 * time.Minute

func (c *Client) vodHTTPClient() *http.Client {
	// Use jar-less HTTP client copy so Douyin account cookies NEVER leak to VOD/TOS endpoints,
	// block all HTTP redirects so STS tokens, SessionKey, or raw attachment bytes never
	// leave the validated upload endpoint (M2), and use a dedicated 5m upload timeout instead
	// of inheriting the 20s short API timeout so large attachments up to 50 MiB succeed (Opus S1).
	hc := *c.httpClient
	hc.Jar = nil
	hc.Timeout = vodUploadTimeout
	hc.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return fmt.Errorf("%w: upload redirect blocked", ErrUploadHostBlocked)
	}
	return &hc
}

func (c *Client) uploadViaVOD(ctx context.Context, sts *UploadSTSConfig, data []byte, fileType string, openGCMEnc bool) (*UploadedAsset, error) {
	if sts == nil || strings.TrimSpace(sts.AccessKeyID) == "" || strings.TrimSpace(sts.SecretAccessKey) == "" || strings.TrimSpace(sts.SpaceName) == "" {
		return nil, fmt.Errorf("%w: incomplete upload STS credentials", ErrDegraded)
	}

	hc := c.vodHTTPClient()

	// Step 2: ApplyUploadInner (AWS SigV4 signed).
	applyQ := url.Values{}
	applyQ.Set("Action", "ApplyUploadInner")
	applyQ.Set("FileSize", strconv.Itoa(len(data)))
	applyQ.Set("FileType", fileType)
	applyQ.Set("IsInner", "1")
	applyQ.Set("NeedFallback", "true")
	applyQ.Set("SpaceName", sts.SpaceName)
	applyQ.Set("Version", vodAPIVersion)
	if openGCMEnc {
		applyQ.Set("OpenGcmEnc", "true")
	}
	applyReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.vodBaseURL+"/?"+applyQ.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("douyin: build ApplyUploadInner request: %w", err)
	}
	applyReq.Header.Set("User-Agent", c.userAgent)
	SignAWSV4(applyReq, nil, sts.AccessKeyID, sts.SecretAccessKey, sts.SessionToken, vodSigV4Region, vodSigV4Service, time.Now())

	applyBody, err := c.doVODRequest(hc, applyReq, "vod/ApplyUploadInner")
	if err != nil {
		return nil, err
	}
	var applyResp struct {
		ResponseMetadata *struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
		} `json:"ResponseMetadata"`
		Result *struct {
			UploadAddress *struct {
				SessionKey  string   `json:"SessionKey"`
				UploadHosts []string `json:"UploadHosts"`
				StoreInfos  []struct {
					StoreURI string `json:"StoreUri"`
					Auth     string `json:"Auth"`
				} `json:"StoreInfos"`
			} `json:"UploadAddress"`
		} `json:"Result"`
	}
	if err := json.Unmarshal(applyBody, &applyResp); err != nil {
		return nil, fmt.Errorf("%w: ApplyUploadInner non-json response", ErrDegraded)
	}
	if applyResp.ResponseMetadata != nil && applyResp.ResponseMetadata.Error != nil && applyResp.ResponseMetadata.Error.Code != "" {
		return nil, fmt.Errorf("%w: ApplyUploadInner error %s", ErrDegraded, applyResp.ResponseMetadata.Error.Code)
	}
	if applyResp.Result == nil || applyResp.Result.UploadAddress == nil ||
		len(applyResp.Result.UploadAddress.UploadHosts) == 0 ||
		len(applyResp.Result.UploadAddress.StoreInfos) == 0 ||
		strings.TrimSpace(applyResp.Result.UploadAddress.SessionKey) == "" {
		return nil, fmt.Errorf("%w: ApplyUploadInner missing upload address", ErrDegraded)
	}

	addr := applyResp.Result.UploadAddress
	uploadURL, err := c.buildValidatedUploadURL(addr.UploadHosts[0], addr.StoreInfos[0].StoreURI)
	if err != nil {
		return nil, err
	}

	// Step 3: Upload raw bytes to TOS with IEEE CRC32 integrity header.
	crcHex := fmt.Sprintf("%08x", crc32.ChecksumIEEE(data))
	tosReq, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("douyin: build TOS upload request: %w", err)
	}
	tosReq.Header.Set("User-Agent", c.userAgent)
	tosReq.Header.Set("Content-Type", "application/octet-stream")
	tosReq.Header.Set("Authorization", addr.StoreInfos[0].Auth)
	tosReq.Header.Set("Content-CRC32", crcHex)

	tosBody, err := c.doVODRequest(hc, tosReq, "tos/upload")
	if err != nil {
		return nil, err
	}
	var tosResp struct {
		Code int `json:"code"`
	}
	if err := json.Unmarshal(tosBody, &tosResp); err != nil || tosResp.Code != 2000 {
		return nil, fmt.Errorf("%w: TOS upload failed (code=%d)", ErrDegraded, tosResp.Code)
	}

	// Step 4: CommitUploadInner (AWS SigV4 signed).
	// Real Volcengine VOD only returns Results[0].Encryption.{Uri, SecretKey} when
	// Functions includes the Encryption v2 policy function.
	commitPayload, err := json.Marshal(struct {
		SessionKey string `json:"SessionKey"`
		Functions  []any  `json:"Functions"`
	}{
		SessionKey: addr.SessionKey,
		Functions: []any{
			map[string]any{
				"Name": "Encryption",
				"Input": map[string]any{
					"PolicyParams": map[string]any{
						"Version": "v2",
					},
				},
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("douyin: marshal CommitUploadInner body: %w", err)
	}
	commitQ := url.Values{}
	commitQ.Set("Action", "CommitUploadInner")
	commitQ.Set("SpaceName", sts.SpaceName)
	commitQ.Set("Version", vodAPIVersion)
	commitReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.vodBaseURL+"/?"+commitQ.Encode(), bytes.NewReader(commitPayload))
	if err != nil {
		return nil, fmt.Errorf("douyin: build CommitUploadInner request: %w", err)
	}
	commitReq.Header.Set("User-Agent", c.userAgent)
	commitReq.Header.Set("Content-Type", "application/json")
	SignAWSV4(commitReq, commitPayload, sts.AccessKeyID, sts.SecretAccessKey, sts.SessionToken, vodSigV4Region, vodSigV4Service, time.Now())

	commitBody, err := c.doVODRequest(hc, commitReq, "vod/CommitUploadInner")
	if err != nil {
		return nil, err
	}
	var commitResp struct {
		ResponseMetadata *struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
		} `json:"ResponseMetadata"`
		Result *struct {
			Results []struct {
				URI        string `json:"Uri"`
				URIStatus  int    `json:"UriStatus"`
				Encryption struct {
					URI       string `json:"Uri"`
					SecretKey string `json:"SecretKey"`
				} `json:"Encryption"`
			} `json:"Results"`
		} `json:"Result"`
	}
	if err := json.Unmarshal(commitBody, &commitResp); err != nil {
		return nil, fmt.Errorf("%w: CommitUploadInner non-json response", ErrDegraded)
	}
	if commitResp.ResponseMetadata != nil && commitResp.ResponseMetadata.Error != nil && commitResp.ResponseMetadata.Error.Code != "" {
		return nil, fmt.Errorf("%w: CommitUploadInner error %s", ErrDegraded, commitResp.ResponseMetadata.Error.Code)
	}
	if commitResp.Result == nil || len(commitResp.Result.Results) == 0 {
		return nil, fmt.Errorf("%w: CommitUploadInner returned empty results", ErrDegraded)
	}
	r0 := commitResp.Result.Results[0]
	if r0.URIStatus != 0 && r0.URIStatus != 2000 {
		return nil, fmt.Errorf("%w: CommitUploadInner uri_status=%d", ErrDegraded, r0.URIStatus)
	}
	encURI := strings.TrimSpace(r0.Encryption.URI)
	encKey := strings.TrimSpace(r0.Encryption.SecretKey)
	if encURI == "" || encKey == "" {
		return nil, fmt.Errorf("%w: CommitUploadInner missing encryption uri or secret key", ErrDegraded)
	}
	md5Sum := md5.Sum(data)
	return &UploadedAsset{
		URI:      encURI,
		SKey:     encKey,
		MD5:      hex.EncodeToString(md5Sum[:]),
		DataSize: int64(len(data)),
	}, nil
}

func (c *Client) buildValidatedUploadURL(rawHost, storeURI string) (string, error) {
	hostStr := strings.TrimSpace(rawHost)
	storeURI = strings.TrimLeft(strings.TrimSpace(storeURI), "/")
	if hostStr == "" || storeURI == "" {
		return "", fmt.Errorf("%w: empty upload host or store uri", ErrUploadHostBlocked)
	}
	if strings.Contains(hostStr, "/") || strings.Contains(hostStr, "@") || strings.Contains(hostStr, "?") || strings.Contains(hostStr, "#") {
		return "", fmt.Errorf("%w: malformed upload host", ErrUploadHostBlocked)
	}
	if strings.Contains(storeURI, "..") || strings.Contains(storeURI, "?") || strings.Contains(storeURI, "#") {
		return "", fmt.Errorf("%w: malformed store uri", ErrUploadHostBlocked)
	}

	scheme := "https"
	if IsLoopbackURL(c.vodBaseURL) {
		if vu, err := url.Parse(c.vodBaseURL); err == nil && vu != nil && vu.Scheme != "" {
			scheme = vu.Scheme
		}
	}
	parsed, err := url.Parse(scheme + "://" + hostStr + "/upload/v1/" + storeURI)
	if err != nil || parsed == nil || parsed.User != nil {
		return "", fmt.Errorf("%w: invalid upload url", ErrUploadHostBlocked)
	}
	hostname := parsed.Hostname()
	if IsLoopbackURL(c.vodBaseURL) && IsLoopbackHost(hostname) {
		return parsed.String(), nil
	}
	if !strings.EqualFold(parsed.Scheme, "https") || !IsAllowedUploadHost(hostname) {
		return "", fmt.Errorf("%w: disallowed upload host", ErrUploadHostBlocked)
	}
	return parsed.String(), nil
}

func (c *Client) doVODRequest(hc *http.Client, req *http.Request, op string) ([]byte, error) {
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
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: %s HTTP %d", ErrDegraded, op, resp.StatusCode)
	}
	return body, nil
}
