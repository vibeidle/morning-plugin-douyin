package douyin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

type rawStickerURLObj struct {
	URLList []string `json:"url_list"`
	URI     string   `json:"uri"`
	Width   int      `json:"width"`
	Height  int      `json:"height"`
}

type rawStickerEntry struct {
	ID              json.RawMessage   `json:"id"`
	IDStr           string            `json:"id_str"`
	DisplayName     string            `json:"display_name"`
	StickerType     int               `json:"sticker_type"`
	ImageID         json.RawMessage   `json:"image_id"`
	OriginPackageID json.RawMessage   `json:"origin_package_id"`
	PackageID       json.RawMessage   `json:"package_id"`
	ImageType       string            `json:"image_type"`
	Origin          *rawStickerURLObj `json:"origin"`
	Thumbnail       *rawStickerURLObj `json:"thumbnail"`
	StaticURL       *rawStickerURLObj `json:"static_url"`
	AnimateURL      *rawStickerURLObj `json:"animate_url"`
}

type rawStickerListResp struct {
	webStatusHeader
	EmoticonData *struct {
		StickerList []rawStickerEntry `json:"sticker_list"`
		Stickers    []rawStickerEntry `json:"stickers"`
	} `json:"emoticon_data"`
	StickerList []rawStickerEntry `json:"sticker_list"`
	Stickers    []rawStickerEntry `json:"stickers"`
	Resources   []struct {
		ID          json.RawMessage   `json:"id"`
		StickerList []rawStickerEntry `json:"sticker_list"`
		Stickers    []rawStickerEntry `json:"stickers"`
	} `json:"resources"`
	Data *struct {
		EmoticonData *struct {
			StickerList []rawStickerEntry `json:"sticker_list"`
			Stickers    []rawStickerEntry `json:"stickers"`
		} `json:"emoticon_data"`
		StickerList []rawStickerEntry `json:"sticker_list"`
		Stickers    []rawStickerEntry `json:"stickers"`
		Resources   []struct {
			ID          json.RawMessage   `json:"id"`
			StickerList []rawStickerEntry `json:"sticker_list"`
			Stickers    []rawStickerEntry `json:"stickers"`
		} `json:"resources"`
	} `json:"data"`
}

func (r *rawStickerListResp) extractItems(source string) []StickerItem {
	var rawEntries []struct {
		entry rawStickerEntry
		pkgID int64
	}
	appendSlice := func(list []rawStickerEntry, pkgID int64) {
		for _, e := range list {
			rawEntries = append(rawEntries, struct {
				entry rawStickerEntry
				pkgID int64
			}{entry: e, pkgID: pkgID})
		}
	}
	if r.EmoticonData != nil {
		appendSlice(r.EmoticonData.StickerList, 0)
		appendSlice(r.EmoticonData.Stickers, 0)
	}
	appendSlice(r.StickerList, 0)
	appendSlice(r.Stickers, 0)
	for _, res := range r.Resources {
		pid := parseRawInt64(res.ID)
		appendSlice(res.StickerList, pid)
		appendSlice(res.Stickers, pid)
	}
	if r.Data != nil {
		if r.Data.EmoticonData != nil {
			appendSlice(r.Data.EmoticonData.StickerList, 0)
			appendSlice(r.Data.EmoticonData.Stickers, 0)
		}
		appendSlice(r.Data.StickerList, 0)
		appendSlice(r.Data.Stickers, 0)
		for _, res := range r.Data.Resources {
			pid := parseRawInt64(res.ID)
			appendSlice(res.StickerList, pid)
			appendSlice(res.Stickers, pid)
		}
	}

	items := make([]StickerItem, 0, len(rawEntries))
	for _, re := range rawEntries {
		if it, ok := convertRawSticker(re.entry, re.pkgID, source); ok {
			items = append(items, it)
		}
	}
	return items
}

func convertRawSticker(e rawStickerEntry, fallbackPkgID int64, source string) (StickerItem, bool) {
	primary := firstStickerURLObj(e.Origin, e.AnimateURL, e.StaticURL, e.Thumbnail)
	if primary == nil {
		return StickerItem{}, false
	}
	rawURL := firstNonEmptyInSlice(primary.URLList)
	if rawURL == "" && e.Thumbnail != nil {
		rawURL = firstNonEmptyInSlice(e.Thumbnail.URLList)
	}
	if rawURL == "" {
		return StickerItem{}, false
	}
	thumbURL := ""
	if e.Thumbnail != nil {
		thumbURL = firstNonEmptyInSlice(e.Thumbnail.URLList)
	}
	idNum := parseRawInt64(e.ID)
	idStr := strings.TrimSpace(e.IDStr)
	if idStr == "" && idNum > 0 {
		idStr = strconv.FormatInt(idNum, 10)
	}
	if idNum == 0 && idStr != "" {
		if parsed, err := strconv.ParseInt(idStr, 10, 64); err == nil {
			idNum = parsed
		}
	}
	imageID := parseRawInt64(e.ImageID)
	if imageID == 0 {
		imageID = idNum
	}
	pkgID := parseRawInt64(e.OriginPackageID)
	if pkgID == 0 {
		pkgID = parseRawInt64(e.PackageID)
	}
	if pkgID == 0 {
		pkgID = fallbackPkgID
	}
	imgType := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(e.ImageType)), ".")
	if imgType == "" {
		imgType = guessExtFromURL(rawURL, "webp")
	}
	return StickerItem{
		ID:           idNum,
		IDStr:        idStr,
		DisplayName:  strings.TrimSpace(e.DisplayName),
		StickerType:  e.StickerType,
		ImageID:      imageID,
		PackageID:    pkgID,
		ImageType:    imgType,
		URL:          rawURL,
		URI:          strings.TrimSpace(primary.URI),
		Width:        primary.Width,
		Height:       primary.Height,
		ThumbnailURL: thumbURL,
		Source:       source,
	}, true
}

func firstStickerURLObj(objs ...*rawStickerURLObj) *rawStickerURLObj {
	for _, o := range objs {
		if o != nil && firstNonEmptyInSlice(o.URLList) != "" {
			return o
		}
	}
	return nil
}

func firstNonEmptyInSlice(list []string) string {
	for _, s := range list {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}

func parseRawInt64(raw json.RawMessage) int64 {
	s := rawJSONString(raw)
	if s == "" {
		return 0
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func dedupeStickers(items []StickerItem) []StickerItem {
	out := make([]StickerItem, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, it := range items {
		stableID := nonZeroStableID(it.IDStr)
		if stableID == "" && it.ID > 0 {
			stableID = strconv.FormatInt(it.ID, 10)
		}
		key := firstNonEmptyStr(stableID, nonZeroStableID(it.URI), canonicalURLIdentity(it.URL))
		if key == "" {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, it)
	}
	return out
}

// ListStickers fetches available Douyin IM stickers from aggregation and trending endpoints.
func (c *Client) ListStickers(ctx context.Context) (*StickerListResponse, error) {
	aggEndpoint := c.webHJBaseURL + "/aweme/v1/web/im/resource/list/aggregation/?aid=6383&app_id=6383&device_platform=webapp"
	aggResp, aggErr := doWebJSON[rawStickerListResp](c, ctx, http.MethodGet, aggEndpoint, "", nil, "", "https://www.douyin.com/chat", "im/resource/list/aggregation")
	if aggErr != nil && errors.Is(aggErr, ErrAuthExpired) {
		return nil, aggErr
	}

	trendEndpoint := c.baseURL + "/aweme/v1/web/im/resources/emoticon/trending?aid=6383&device_platform=webapp"
	trendResp, trendErr := doWebJSON[rawStickerListResp](c, ctx, http.MethodGet, trendEndpoint, "", nil, "", "https://www.douyin.com/chat", "im/resources/emoticon/trending")
	if trendErr != nil && errors.Is(trendErr, ErrAuthExpired) {
		return nil, trendErr
	}

	if aggErr != nil && trendErr != nil {
		return nil, aggErr
	}

	var combined []StickerItem
	if aggResp != nil {
		combined = append(combined, aggResp.extractItems("aggregation")...)
	}
	if trendResp != nil {
		combined = append(combined, trendResp.extractItems("trending")...)
	}
	return &StickerListResponse{Items: dedupeStickers(combined)}, nil
}

// SearchStickers searches Douyin IM stickers by keyword via /aweme/v1/web/im/resource/emoticon/search/.
func (c *Client) SearchStickers(ctx context.Context, keyword string) (*StickerListResponse, error) {
	keyword = strings.TrimSpace(keyword)
	if keyword == "" {
		return nil, fmt.Errorf("douyin: sticker search requires non-empty keyword")
	}
	q := url.Values{}
	q.Set("aid", "6383")
	q.Set("device_platform", "webapp")
	q.Set("keyword", keyword)
	q.Set("source", "0")
	q.Set("cursor", "0")

	endpoint := c.webHJBaseURL + "/aweme/v1/web/im/resource/emoticon/search/?" + q.Encode()
	resp, err := doWebJSON[rawStickerListResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "https://www.douyin.com/chat", "im/resource/emoticon/search")
	if err != nil {
		return nil, err
	}
	return &StickerListResponse{Items: dedupeStickers(resp.extractItems("search"))}, nil
}
