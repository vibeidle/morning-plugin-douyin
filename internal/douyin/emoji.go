package douyin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// EmojiItem describes one official Douyin inline emoji entry from /aweme/v1/web/emoji/list.
type EmojiItem struct {
	DisplayName string `json:"display_name"`
	URI         string `json:"uri"`
	URL         string `json:"url"`
}

// EmojiList fetches the official Douyin inline emoji catalog via GET /aweme/v1/web/emoji/list.
// This is a public unauthenticated endpoint: it executes directly with a jar-less copy of
// c.httpClient using only safe headers so it NEVER attaches account cookies and NEVER writes
// response Set-Cookie headers back into the account's CookieJar / auth.Manager.
func (c *Client) EmojiList(ctx context.Context) ([]EmojiItem, error) {
	endpoint := c.baseURL + "/aweme/v1/web/emoji/list"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("douyin: build emoji/list request: %w", err)
	}
	req.Header.Set("User-Agent", c.userAgent)
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Origin", douyinOrigin)
	req.Header.Set("Referer", douyinReferer)

	hc := *c.httpClient
	hc.Jar = nil

	resp, err := hc.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: emoji/list transport error", ErrDegraded)
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRespBytes))
	if readErr != nil {
		return nil, fmt.Errorf("%w: emoji/list read error", ErrDegraded)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: emoji/list HTTP %d", ErrDegraded, resp.StatusCode)
	}

	var parsed struct {
		StatusCode int    `json:"status_code"`
		StatusMsg  string `json:"status_msg"`
		EmojiList  []struct {
			DisplayName string `json:"display_name"`
			EmojiURL    *struct {
				URI     string   `json:"uri"`
				URLList []string `json:"url_list"`
			} `json:"emoji_url"`
		} `json:"emoji_list"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("%w: emoji/list non-json response", ErrDegraded)
	}
	if err := classifyWebStatus(parsed.StatusCode, parsed.StatusMsg); err != nil {
		return nil, err
	}

	items := make([]EmojiItem, 0, len(parsed.EmojiList))
	seen := make(map[string]struct{}, len(parsed.EmojiList))
	for _, entry := range parsed.EmojiList {
		name := strings.TrimSpace(entry.DisplayName)
		if name == "" || entry.EmojiURL == nil {
			continue
		}
		var rawURL string
		for _, u := range entry.EmojiURL.URLList {
			if s := strings.TrimSpace(u); s != "" {
				rawURL = s
				break
			}
		}
		if rawURL == "" {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}

		uri := strings.TrimSpace(entry.EmojiURL.URI)
		if uri == "" {
			canon := canonicalURLIdentity(rawURL)
			sum := sha256.Sum256([]byte(canon))
			uri = hex.EncodeToString(sum[:16])
		}
		items = append(items, EmojiItem{
			DisplayName: name,
			URI:         uri,
			URL:         rawURL,
		})
	}
	return items, nil
}
