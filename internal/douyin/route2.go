package douyin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	creatorOrigin         = "https://creator.douyin.com"
	creatorWorksReferer   = "https://creator.douyin.com/creator-micro/content/manage"
	creatorOverviewRefer  = "https://creator.douyin.com/creator-micro/home"
	defaultRoute2Count    = 20
	maxRoute2Count        = 50
	defaultNoticeGroup    = 700
	defaultSpotlightCount = 100
)

func standardWebQuery() url.Values {
	q := url.Values{}
	q.Set("device_platform", "webapp")
	q.Set("aid", "6383")
	q.Set("channel", "channel_pc_web")
	q.Set("pc_client_type", "1")
	q.Set("version_code", "190500")
	return q
}

func clampCount(count, def, maxVal int) int {
	if count <= 0 {
		return def
	}
	if count > maxVal {
		return maxVal
	}
	return count
}

// flexBool unmarshals JSON booleans and numeric 0/1 flags used across Douyin Web APIs.
type flexBool bool

func (b *flexBool) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	switch s {
	case "true", "1", `"true"`, `"1"`:
		*b = true
		return nil
	case "false", "0", `"false"`, `"0"`, "null", "":
		*b = false
		return nil
	}
	var n int64
	if err := json.Unmarshal(data, &n); err == nil {
		*b = n != 0
		return nil
	}
	return fmt.Errorf("douyin: cannot parse bool from %s", s)
}

// SpotlightRelations calls GET /aweme/v1/web/im/spotlight/relation/.
func (c *Client) SpotlightRelations(ctx context.Context, count int) ([]SpotlightUser, error) {
	if count <= 0 {
		count = defaultSpotlightCount
	}
	q := standardWebQuery()
	q.Set("count", strconv.Itoa(count))
	q.Set("need_remove_share_panel", "true")

	type spotlightResp struct {
		webStatusHeader
		Followings []struct {
			UID            json.RawMessage `json:"uid"`
			SecUID         string          `json:"sec_uid"`
			UniqueID       string          `json:"unique_id"`
			ShortID        json.RawMessage `json:"short_id"`
			Nickname       string          `json:"nickname"`
			Signature      string          `json:"signature"`
			AvatarThumb    *urlListObj     `json:"avatar_thumb"`
			AvatarMedium   *urlListObj     `json:"avatar_medium"`
			FollowStatus   int             `json:"follow_status"`
			FollowerStatus int             `json:"follower_status"`
		} `json:"followings"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/im/spotlight/relation/?" + q.Encode()
	resp, err := doWebJSON[spotlightResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "", "im/spotlight/relation")
	if err != nil {
		return nil, err
	}

	out := make([]SpotlightUser, 0, len(resp.Followings))
	for _, u := range resp.Followings {
		uid := rawJSONString(u.UID)
		if uid == "" || uid == "0" {
			continue
		}
		out = append(out, SpotlightUser{
			UID:            uid,
			SecUID:         strings.TrimSpace(u.SecUID),
			UniqueID:       strings.TrimSpace(u.UniqueID),
			ShortID:        rawJSONString(u.ShortID),
			Nickname:       u.Nickname,
			Signature:      u.Signature,
			AvatarURL:      firstNonEmptyURL(u.AvatarThumb, u.AvatarMedium),
			FollowStatus:   u.FollowStatus,
			FollowerStatus: u.FollowerStatus,
		})
	}
	return out, nil
}

type rawUserInfo struct {
	UID          json.RawMessage `json:"uid"`
	SecUID       string          `json:"sec_uid"`
	Nickname     string          `json:"nickname"`
	UniqueID     string          `json:"unique_id"`
	AvatarThumb  *urlListObj     `json:"avatar_thumb"`
	AvatarMedium *urlListObj     `json:"avatar_medium"`
}

func (u *rawUserInfo) baseIdentity() (uid, secUID, avatar string, ok bool) {
	if u == nil {
		return "", "", "", false
	}
	uid = rawJSONString(u.UID)
	if uid == "" && u.SecUID == "" && u.Nickname == "" {
		return "", "", "", false
	}
	return uid, strings.TrimSpace(u.SecUID), firstNonEmptyURL(u.AvatarThumb, u.AvatarMedium), true
}

func (u *rawUserInfo) toNoticeActor() *NoticeActor {
	uid, secUID, avatar, ok := u.baseIdentity()
	if !ok {
		return nil
	}
	return &NoticeActor{UID: uid, SecUID: secUID, Nickname: u.Nickname, AvatarURL: avatar}
}

func (u *rawUserInfo) toVideoAuthor() *VideoAuthor {
	uid, secUID, avatar, ok := u.baseIdentity()
	if !ok {
		return nil
	}
	return &VideoAuthor{UID: uid, SecUID: secUID, Nickname: u.Nickname, UniqueID: strings.TrimSpace(u.UniqueID), AvatarURL: avatar}
}

type rawAwemeBrief struct {
	AwemeID json.RawMessage `json:"aweme_id"`
	Desc    string          `json:"desc"`
}

// NoticeList calls GET /aweme/v1/web/notice/.
func (c *Client) NoticeList(ctx context.Context, params NoticeListParams) (*NoticeListResponse, error) {
	count := clampCount(params.Count, defaultRoute2Count, maxRoute2Count)
	group := params.Group
	if group <= 0 {
		group = defaultNoticeGroup
	}
	q := standardWebQuery()
	q.Set("count", strconv.Itoa(count))
	q.Set("max_time", strconv.FormatInt(max(params.MaxTime, 0), 10))
	q.Set("min_time", "0")
	q.Set("notice_group", strconv.Itoa(group))
	q.Set("is_mark_read", "0")

	type noticeListResp struct {
		webStatusHeader
		HasMore    flexBool `json:"has_more"`
		MaxTime    int64    `json:"max_time"`
		MinTime    int64    `json:"min_time"`
		NoticeList []struct {
			NIDStr     string          `json:"nid_str"`
			NID        json.RawMessage `json:"nid"`
			Type       int             `json:"type"`
			CreateTime int64           `json:"create_time"`
			HasRead    flexBool        `json:"has_read"`
			User       *rawUserInfo    `json:"user"`
			Comment    *struct {
				Aweme   *rawAwemeBrief `json:"aweme"`
				Text    string         `json:"text"`
				Comment *struct {
					Text string       `json:"text"`
					User *rawUserInfo `json:"user"`
				} `json:"comment"`
			} `json:"comment"`
			Digg *struct {
				LabelText string         `json:"label_text"`
				Aweme     *rawAwemeBrief `json:"aweme"`
				FromUser  []rawUserInfo  `json:"from_user"`
			} `json:"digg"`
			Follow *struct {
				FromUser *rawUserInfo `json:"from_user"`
				Content  string       `json:"content"`
			} `json:"follow"`
			At *struct {
				Content  string         `json:"content"`
				Title    string         `json:"title"`
				Aweme    *rawAwemeBrief `json:"aweme"`
				UserInfo *rawUserInfo   `json:"user_info"`
			} `json:"at"`
			GeneralNotice *struct {
				Title   string         `json:"title"`
				Content string         `json:"content"`
				Aweme   *rawAwemeBrief `json:"aweme"`
				Sender  *rawUserInfo   `json:"sender"`
			} `json:"general_notice"`
		} `json:"notice_list"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/notice/?" + q.Encode()
	resp, err := doWebJSON[noticeListResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "", "notice/list")
	if err != nil {
		return nil, err
	}

	items := make([]NoticeItem, 0, len(resp.NoticeList))
	for _, n := range resp.NoticeList {
		nid := firstNonEmptyStr(n.NIDStr, rawJSONString(n.NID))
		item := NoticeItem{
			NoticeID:   nid,
			Type:       n.Type,
			Category:   "other",
			CreateTime: n.CreateTime,
			HasRead:    bool(n.HasRead),
		}
		var aweme *rawAwemeBrief
		switch {
		case n.Comment != nil:
			item.Category = "comment"
			aweme = n.Comment.Aweme
			if n.Comment.Comment != nil {
				item.Summary = strings.TrimSpace(n.Comment.Comment.Text)
				item.Actor = n.Comment.Comment.User.toNoticeActor()
			}
			if item.Summary == "" {
				item.Summary = strings.TrimSpace(n.Comment.Text)
			}
		case n.At != nil:
			item.Category = "at"
			aweme = n.At.Aweme
			item.Actor = n.At.UserInfo.toNoticeActor()
			item.Summary = firstNonEmptyStr(n.At.Content, n.At.Title)
		case n.Digg != nil:
			item.Category = "like"
			aweme = n.Digg.Aweme
			if len(n.Digg.FromUser) > 0 {
				item.Actor = n.Digg.FromUser[0].toNoticeActor()
			}
			item.Summary = strings.TrimSpace(n.Digg.LabelText)
			if item.Summary == "" && aweme != nil {
				item.Summary = strings.TrimSpace(aweme.Desc)
			}
		case n.Follow != nil:
			item.Category = "follow"
			item.Actor = n.Follow.FromUser.toNoticeActor()
			item.Summary = firstNonEmptyStr(n.Follow.Content, "关注了你")
		case n.GeneralNotice != nil:
			item.Category = "system"
			aweme = n.GeneralNotice.Aweme
			item.Actor = n.GeneralNotice.Sender.toNoticeActor()
			title := strings.TrimSpace(n.GeneralNotice.Title)
			body := strings.TrimSpace(n.GeneralNotice.Content)
			if title != "" && body != "" && title != body {
				item.Summary = title + ": " + body
			} else {
				item.Summary = firstNonEmptyStr(body, title)
			}
		default:
			item.Category = classifyNoticeTypeFallback(n.Type)
		}
		if item.Actor == nil && n.User != nil {
			item.Actor = n.User.toNoticeActor()
		}
		if aweme != nil {
			item.AwemeID = rawJSONString(aweme.AwemeID)
			item.AwemeDesc = strings.TrimSpace(aweme.Desc)
		}
		items = append(items, item)
	}

	return &NoticeListResponse{
		Items:       items,
		HasMore:     bool(resp.HasMore),
		NextMaxTime: resp.MaxTime,
		MinTime:     resp.MinTime,
	}, nil
}

func classifyNoticeTypeFallback(t int) string {
	switch t {
	case 31, 44:
		return "comment"
	case 41:
		return "like"
	case 33:
		return "follow"
	case 45:
		return "at"
	case 1, 2:
		return "system"
	default:
		return "other"
	}
}

// NoticeCount calls GET /aweme/v1/web/notice/count/.
func (c *Client) NoticeCount(ctx context.Context) (*NoticeCountResponse, error) {
	type noticeCountResp struct {
		webStatusHeader
		NoticeCount []struct {
			Group      int   `json:"group"`
			Count      int   `json:"count"`
			DotCount   int   `json:"dot_count"`
			LatestTime int64 `json:"latest_time"`
		} `json:"notice_count"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/notice/count/?" + standardWebQuery().Encode()
	resp, err := doWebJSON[noticeCountResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "", "notice/count")
	if err != nil {
		return nil, err
	}
	groups := make([]NoticeGroupCount, 0, len(resp.NoticeCount))
	total := 0
	for _, g := range resp.NoticeCount {
		total += g.Count
		groups = append(groups, NoticeGroupCount{
			Group:      g.Group,
			Count:      g.Count,
			DotCount:   g.DotCount,
			LatestTime: g.LatestTime,
		})
	}
	return &NoticeCountResponse{TotalUnread: total, Groups: groups}, nil
}

type rawAwemeItem struct {
	AwemeID    json.RawMessage `json:"aweme_id"`
	Desc       string          `json:"desc"`
	CreateTime int64           `json:"create_time"`
	Duration   int64           `json:"duration"`
	AwemeType  int             `json:"aweme_type"`
	IsPicWord  flexBool        `json:"is_pic_word"`
	Images     []any           `json:"images"`
	ImageInfos []any           `json:"image_infos"`
	Author     *rawUserInfo    `json:"author"`
	Statistics *struct {
		PlayCount    int64 `json:"play_count"`
		DiggCount    int64 `json:"digg_count"`
		CommentCount int64 `json:"comment_count"`
		CollectCount int64 `json:"collect_count"`
		ShareCount   int64 `json:"share_count"`
		ForwardCount int64 `json:"forward_count"`
	} `json:"statistics"`
	Aweme *rawAwemeItem `json:"aweme"`
}

func (a *rawAwemeItem) toVideoItem(watchedAt int64) (VideoItem, bool) {
	if a == nil {
		return VideoItem{}, false
	}
	if rawJSONString(a.AwemeID) == "" && a.Aweme != nil {
		return a.Aweme.toVideoItem(watchedAt)
	}
	id := rawJSONString(a.AwemeID)
	if id == "" {
		return VideoItem{}, false
	}
	item := VideoItem{
		AwemeID:    id,
		Desc:       a.Desc,
		URL:        "https://www.douyin.com/video/" + id,
		CreateTime: a.CreateTime,
		WatchedAt:  watchedAt,
		DurationMS: a.Duration,
		IsPicWord:  bool(a.IsPicWord) || a.AwemeType == 68 || len(a.Images) > 0 || len(a.ImageInfos) > 0,
		Author:     a.Author.toVideoAuthor(),
	}
	if a.Statistics != nil {
		item.Stats = &VideoStats{
			PlayCount:    a.Statistics.PlayCount,
			DiggCount:    a.Statistics.DiggCount,
			CommentCount: a.Statistics.CommentCount,
			CollectCount: a.Statistics.CollectCount,
			ShareCount:   a.Statistics.ShareCount,
			ForwardCount: a.Statistics.ForwardCount,
		}
	}
	return item, true
}

func convertAwemeItems(src []rawAwemeItem, watchedAtByID map[string]int64) []VideoItem {
	items := make([]VideoItem, 0, len(src))
	for i := range src {
		var watchedAt int64
		if watchedAtByID != nil {
			watchedAt = watchedAtByID[rawJSONString(src[i].AwemeID)]
		}
		if v, ok := src[i].toVideoItem(watchedAt); ok {
			items = append(items, v)
		}
	}
	return items
}

// WatchHistory calls GET /aweme/v1/web/history/read/.
func (c *Client) WatchHistory(ctx context.Context, maxCursor int64, count int) (*VideoListResponse, error) {
	q := standardWebQuery()
	q.Set("max_cursor", strconv.FormatInt(max(maxCursor, 0), 10))
	q.Set("count", strconv.Itoa(clampCount(count, defaultRoute2Count, maxRoute2Count)))

	type historyResp struct {
		webStatusHeader
		HasMore   flexBool         `json:"has_more"`
		MaxCursor int64            `json:"max_cursor"`
		AwemeDate map[string]int64 `json:"aweme_date"`
		AwemeList []rawAwemeItem   `json:"aweme_list"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/history/read/?" + q.Encode()
	resp, err := doWebJSON[historyResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "", "history/read")
	if err != nil {
		return nil, err
	}
	return &VideoListResponse{
		Items:      convertAwemeItems(resp.AwemeList, resp.AwemeDate),
		HasMore:    bool(resp.HasMore),
		NextCursor: resp.MaxCursor,
	}, nil
}

// WatchLaterList calls GET /aweme/v1/web/watchlater/list/.
func (c *Client) WatchLaterList(ctx context.Context, offset int64, count int) (*VideoListResponse, error) {
	q := standardWebQuery()
	q.Set("cursor", strconv.FormatInt(max(offset, 0), 10))
	q.Set("count", strconv.Itoa(clampCount(count, defaultRoute2Count, maxRoute2Count)))

	type watchLaterResp struct {
		webStatusHeader
		HasMore   flexBool       `json:"has_more"`
		Offset    int64          `json:"offset"`
		Cursor    int64          `json:"cursor"`
		ListNum   int            `json:"list_num"`
		Items     []rawAwemeItem `json:"items"`
		AwemeList []rawAwemeItem `json:"aweme_list"`
	}
	endpoint := c.baseURL + "/aweme/v1/web/watchlater/list/?" + q.Encode()
	resp, err := doWebJSON[watchLaterResp](c, ctx, http.MethodGet, endpoint, "", nil, "", "", "watchlater/list")
	if err != nil {
		return nil, err
	}
	src := resp.Items
	if len(src) == 0 {
		src = resp.AwemeList
	}
	nextCursor := resp.Offset
	if nextCursor == 0 && resp.Cursor > 0 {
		nextCursor = resp.Cursor
	}
	return &VideoListResponse{
		Items:      convertAwemeItems(src, nil),
		HasMore:    bool(resp.HasMore),
		NextCursor: nextCursor,
		Total:      resp.ListNum,
	}, nil
}

// CreatorWorks calls GET {CreatorBaseURL}/janus/douyin/creator/pc/work_list.
func (c *Client) CreatorWorks(ctx context.Context, maxCursor int64, count int, status int) (*CreatorWorksResponse, error) {
	q := url.Values{}
	q.Set("status", strconv.Itoa(max(status, 0)))
	q.Set("count", strconv.Itoa(clampCount(count, defaultRoute2Count, maxRoute2Count)))
	q.Set("max_cursor", strconv.FormatInt(max(maxCursor, 0), 10))
	q.Set("scene", "star_atlas")
	q.Set("device_platform", "android")
	q.Set("aid", "1128")

	type creatorWorksResp struct {
		webStatusHeader
		HasMore   flexBool       `json:"has_more"`
		MaxCursor int64          `json:"max_cursor"`
		AwemeList []rawAwemeItem `json:"aweme_list"`
	}
	endpoint := c.creatorBaseURL + "/janus/douyin/creator/pc/work_list?" + q.Encode()
	resp, err := doWebJSON[creatorWorksResp](c, ctx, http.MethodGet, endpoint, "", nil, creatorOrigin, creatorWorksReferer, "creator/work_list")
	if err != nil {
		return nil, err
	}
	return &CreatorWorksResponse{
		Items:      convertAwemeItems(resp.AwemeList, nil),
		HasMore:    bool(resp.HasMore),
		NextCursor: resp.MaxCursor,
	}, nil
}

// flexInt64 unmarshals JSON numbers and numeric strings (including negative values and "" -> 0).
type flexInt64 int64

func (v *flexInt64) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" || s == `""` {
		*v = 0
		return nil
	}
	if strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) {
		var str string
		if err := json.Unmarshal(data, &str); err != nil {
			return err
		}
		if str = strings.TrimSpace(str); str == "" {
			*v = 0
			return nil
		}
		if n, err := strconv.ParseInt(str, 10, 64); err == nil {
			*v = flexInt64(n)
			return nil
		}
		f, err := strconv.ParseFloat(str, 64)
		if err != nil {
			return err
		}
		*v = flexInt64(f)
		return nil
	}
	var n int64
	if err := json.Unmarshal(data, &n); err != nil {
		return err
	}
	*v = flexInt64(n)
	return nil
}

// flexFloat64 unmarshals JSON numbers and numeric/percentage strings (e.g. "-9.82%", "-", "" -> 0).
type flexFloat64 float64

func (v *flexFloat64) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" || s == `""` {
		*v = 0
		return nil
	}
	if strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) {
		var str string
		if err := json.Unmarshal(data, &str); err != nil {
			return err
		}
		str = strings.TrimSpace(str)
		if str == "" || str == "-" || str == "--" {
			*v = 0
			return nil
		}
		isPct := strings.HasSuffix(str, "%")
		if isPct {
			str = strings.TrimSpace(strings.TrimSuffix(str, "%"))
		}
		f, err := strconv.ParseFloat(str, 64)
		if err != nil {
			return err
		}
		if isPct {
			f /= 100
		}
		*v = flexFloat64(f)
		return nil
	}
	var f float64
	if err := json.Unmarshal(data, &f); err != nil {
		return err
	}
	*v = flexFloat64(f)
	return nil
}

type rawOverviewPoint struct {
	Date            string      `json:"date"`
	StatDate        string      `json:"stat_date"`
	Count           *flexInt64  `json:"count"`
	Value           *flexInt64  `json:"value"`
	LastDayIncrRate flexFloat64 `json:"last_day_incr_rate"`
}

var creatorOverviewMetricKeys = []string{
	"play", "fans", "new_fans", "cancel_fans",
	"digg", "comment", "share", "profile",
	"account_search", "post_search",
}

func firstFlexInt64(vals ...*flexInt64) int64 {
	for _, v := range vals {
		if v != nil {
			return int64(*v)
		}
	}
	return 0
}

// CreatorOverview calls GET {CreatorBaseURL}/aweme/janus/creator/data/overview/all/.
func (c *Client) CreatorOverview(ctx context.Context) (*CreatorOverviewResponse, error) {
	q := url.Values{}
	q.Set("aid", "2906")
	q.Set("app_name", "aweme_creator_platform")
	q.Set("device_platform", "web")

	type overviewResp struct {
		webStatusHeader
		Data map[string]json.RawMessage `json:"data"`
	}
	endpoint := c.creatorBaseURL + "/aweme/janus/creator/data/overview/all/?" + q.Encode()
	resp, err := doWebJSON[overviewResp](c, ctx, http.MethodGet, endpoint, "", nil, creatorOrigin, creatorOverviewRefer, "creator/overview")
	if err != nil {
		return nil, err
	}

	metrics := make(map[string]CreatorMetric, len(creatorOverviewMetricKeys))
	for _, key := range creatorOverviewMetricKeys {
		raw, ok := resp.Data[key]
		if !ok || len(raw) == 0 || string(raw) == "null" {
			continue
		}
		var m struct {
			CurrentCount   *flexInt64         `json:"current_count"`
			TotalCount     *flexInt64         `json:"total_count"`
			LastPeriodIncr *flexInt64         `json:"last_period_incr"`
			IncrCount      *flexInt64         `json:"incr_count"`
			OptionList     []rawOverviewPoint `json:"option_list"`
			Series         []rawOverviewPoint `json:"series"`
			List           []rawOverviewPoint `json:"list"`
			Trend          []rawOverviewPoint `json:"trend"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			continue
		}
		cm := CreatorMetric{
			CurrentCount:   firstFlexInt64(m.CurrentCount, m.TotalCount),
			LastPeriodIncr: firstFlexInt64(m.LastPeriodIncr, m.IncrCount),
			Series:         []CreatorMetricPoint{},
		}
		var pts []rawOverviewPoint
		for _, candidate := range [][]rawOverviewPoint{m.OptionList, m.Series, m.List, m.Trend} {
			if len(candidate) > 0 {
				pts = candidate
				break
			}
		}
		for _, pt := range pts {
			cm.Series = append(cm.Series, CreatorMetricPoint{
				Date:            firstNonEmptyStr(pt.Date, pt.StatDate),
				Count:           firstFlexInt64(pt.Count, pt.Value),
				LastDayIncrRate: float64(pt.LastDayIncrRate),
			})
		}
		metrics[key] = cm
	}

	return &CreatorOverviewResponse{Metrics: metrics}, nil
}
