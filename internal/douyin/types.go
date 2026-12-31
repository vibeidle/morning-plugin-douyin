package douyin

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"
)

var (
	// ErrAuthExpired indicates an explicit unauthenticated / expired session condition.
	ErrAuthExpired = errors.New("douyin: auth expired or session invalid")
	// ErrDegraded indicates a transient upstream failure (timeout, 429, 5xx, rate limit).
	ErrDegraded = errors.New("douyin: upstream temporarily degraded")
	// ErrSendRejected indicates Douyin IM rejected a send request (non-zero status or check_code).
	ErrSendRejected = errors.New("douyin: send message rejected")
)

// SendRejectedError captures non-zero status or check_code returned by cmd=100.
type SendRejectedError struct {
	Status    uint64
	CheckCode uint64
	Detail    string
}

func (e *SendRejectedError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("douyin: send message rejected (status=%d check_code=%d: %s)", e.Status, e.CheckCode, e.Detail)
	}
	return fmt.Sprintf("douyin: send message rejected (status=%d check_code=%d)", e.Status, e.CheckCode)
}

func (e *SendRejectedError) Unwrap() error { return ErrSendRejected }

const (
	DefaultBaseURL        = "https://www.douyin.com"
	DefaultIMAPIBaseURL   = "https://imapi.douyin.com"
	DefaultCreatorBaseURL = "https://creator.douyin.com"
	DefaultWebHJBaseURL   = "https://www-hj.douyin.com"
	DefaultVODBaseURL     = "https://vod.bytedanceapi.com"
	DefaultFrontierWSURL  = "wss://frontier-im.douyin.com/ws/v2"
	DefaultUserAgent      = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	DefaultThrottle       = 200 * time.Millisecond
	DefaultBatchSize      = 20
	DefaultPageLimit      = 50
	LatestCursorAnchor    = uint64(9999999999999999)
)

// Config configures a pure-Go Douyin HTTP + Protobuf client.
type Config struct {
	BaseURL                   string
	IMAPIBaseURL              string
	CreatorBaseURL            string
	WebHJBaseURL              string
	VODBaseURL                string
	FrontierWSURL             string
	DisableFrontierWS         bool
	FrontierHeartbeatInterval time.Duration
	FrontierReconnectBase     time.Duration
	HTTPClient                *http.Client
	CookieHeader              string
	CookieProvider            func() string
	UserAgent                 string
	Throttle                  time.Duration
	DisableThrottle           bool
	DisableThrottleOnLoopback bool
}

// UserProfile represents a Douyin user's identity and profile metadata.
type UserProfile struct {
	UID       string `json:"uid"`
	SecUID    string `json:"sec_uid"`
	Nickname  string `json:"nickname"`
	UniqueID  string `json:"unique_id"`
	AvatarURL string `json:"avatar_url"`
}

// RefMessage holds parsed field-18 quote/reply metadata from a ByteDance IM MessageBody.
type RefMessage struct {
	ServerID      string `json:"server_id"`
	Content       string `json:"content,omitempty"`
	Nickname      string `json:"nickname,omitempty"`
	SecUID        string `json:"sec_uid,omitempty"`
	RefMsgContent string `json:"refmsg_content,omitempty"`
}

// PropertyItem represents a single user entry inside MessageBody.f15 (property_list),
// such as an emoji reaction under key "se:[微笑]".
type PropertyItem struct {
	UID          int64  `json:"uid,omitempty"`
	CreateTime   int64  `json:"create_time,omitempty"`
	IdempotentID string `json:"idempotent_id,omitempty"`
	Value        string `json:"value,omitempty"`
}

// RawMessage holds the decoded wire fields of a ByteDance IM MessageBody (cmd=200 or cmd=301).
type RawMessage struct {
	ConvID         string
	ConvType       uint64
	ShortID        uint64
	ServerID       string
	CreatedAtUS    uint64
	TimestampMS    int64
	VersionMS      int64
	Status         uint64
	OrderInConv    uint64
	TypeCode       uint64
	SenderUID      string
	SenderSecUID   string
	RawContent     string
	Ext            map[string]string
	Properties     map[string][]PropertyItem
	RefMsg         *RefMessage
	IsRecalled     bool
	Visible        bool
	TargetServerID string
}

// GetByUserResponse is the decoded response for cmd=200 (v1/message/get_by_user).
type GetByUserResponse struct {
	Signals    []RawMessage
	NextCursor uint64
	HasMore    bool
}

// GetByConversationResponse is the decoded response for cmd=301 (v1/message/get_by_conversation).
type GetByConversationResponse struct {
	Messages   []RawMessage
	NextCursor uint64
	HasMore    bool
}

// ConversationInfoReq identifies a conversation to fetch in cmd=610.
type ConversationInfoReq struct {
	ConvID   string
	ShortID  uint64
	ConvType uint64
}

// Participant represents a member returned in ConversationInfoV2 f6.f1.
type Participant struct {
	UID    string
	SecUID string
}

// ConversationCoreInfo represents ConversationInfoV2 f50.
type ConversationCoreInfo struct {
	Name     string
	Icon     string
	OwnerUID string
}

// ConversationInfo represents a decoded ConversationInfoV2 from cmd=610.
type ConversationInfo struct {
	ConvID         string
	ShortID        uint64
	ConvType       uint64
	Ticket         string
	Participants   []Participant
	MemberCount    int
	MembersHasMore bool
	MembersPartial bool
	CoreInfo       ConversationCoreInfo
}

// ExtractedMediaAsset describes an external media item extracted during normalization
// for persistence in SQLite media_assets and on-demand fetch/decrypt by internal/media.
type ExtractedMediaAsset struct {
	FileID       string
	SourceKey    string
	Kind         string // image | video | poster | voice | sticker | avatar | cover
	OriginURL    string
	TOSKey       string
	SKey         string
	Ext          string
	Width        int
	Height       int
	DurationMs   int64
	ExpectedSize int64 `json:",omitempty"`
}

// NormalizedMessage is a Douyin message normalized to morning's Channel message contract.
type NormalizedMessage struct {
	ServerID       string
	ConvID         string
	SenderUID      string
	SenderSecUID   string
	CreatedAtUS    uint64
	TimestampMS    int64
	VersionMS      int64
	Type           string
	AweType        int
	Visible        bool
	IsRecalled     bool
	TargetServerID string
	Content        string
	TextBytes      int
	ReplyToID      string
	Media          []model.Media
	MediaAssets    []ExtractedMediaAsset
	Submessages    []model.Submessage
	Payload        jsontext.Value
	Ext            map[string]string
	RawJSON        string
}

// FileIDAllocator allocates (or looks up by sourceKey) a canonical morning TypeID with prefix "file".
// When nil, NormalizeMessage generates a fresh id.NewTypeID("file").
type FileIDAllocator func(sourceKey string) string

// IM message type codes for cmd=100 (MessageBody f6).
const (
	IMMsgTypeSticker uint64 = 5
	IMMsgTypeText    uint64 = 7
	IMMsgTypeImage   uint64 = 27
	IMMsgTypeFile    uint64 = 150
)

// SendReference describes the replied-to message encoded as f11 (ReferenceInfo) inside cmd=100.
type SendReference struct {
	ServerMessageID string
	RefMsgType      uint64 // defaults to IMMsgTypeText (7) when 0
	Content         string
	SenderUID       string
	SenderSecUID    string
	Nickname        string
	RawContent      string
}

// SendMessageReq specifies a single text message to send via cmd=100 (POST /v1/message/send).
type SendMessageReq struct {
	ConvID          string
	ConvType        uint64 // 1=DM, 2=Group
	ShortID         uint64 // must be > 0
	Text            string
	ClientMessageID string // optional UUID v4; auto-generated if empty
	Reference       *SendReference
}

// SendMessageInput specifies a rich message (text, image, file, sticker) to send via cmd=100.
type SendMessageInput struct {
	ConvID          string
	ConvType        uint64 // 1=DM, 2=Group
	ShortID         uint64 // must be > 0
	MessageType     uint64 // 7=text, 27=image, 150=file, 5=sticker (default 7)
	ContentJSON     string // canonical JSON body for f4
	ClientMessageID string // optional UUID v4; auto-generated if empty
	Reference       *SendReference
}

// UploadSTSConfig holds temporary STS credentials returned by im/upload/config/v2.
type UploadSTSConfig struct {
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token"`
	SpaceName       string `json:"space_name"`
	ExpireAt        int64  `json:"expire_at"`
}

// UploadConfig holds Douyin IM upload STS configs for encrypted images and files.
type UploadConfig struct {
	InnerImageConfig *UploadSTSConfig `json:"inner_image_config"`
	PublicFileConfig *UploadSTSConfig `json:"public_file_config"`
}

// UploadedAsset holds the committed Volcengine VOD/TOS upload metadata for cmd=100.
type UploadedAsset struct {
	URI      string
	SKey     string
	MD5      string
	DataSize int64
	Width    int
	Height   int
}

// StickerItem represents a Douyin IM sticker returned by aggregation, trending, or search APIs.
type StickerItem struct {
	ID           int64  `json:"id,omitempty"`
	IDStr        string `json:"idStr,omitempty"`
	DisplayName  string `json:"displayName,omitempty"`
	StickerType  int    `json:"stickerType,omitempty"`
	ImageID      int64  `json:"imageId,omitempty"`
	PackageID    int64  `json:"packageId,omitempty"`
	ImageType    string `json:"imageType,omitempty"`
	URL          string `json:"url"`
	URI          string `json:"uri,omitempty"`
	Width        int    `json:"width,omitempty"`
	Height       int    `json:"height,omitempty"`
	ThumbnailURL string `json:"thumbnailUrl,omitempty"`
	Source       string `json:"source,omitempty"`
}

// StickerListResponse is the response returned by ListStickers and SearchStickers.
type StickerListResponse struct {
	Items []StickerItem `json:"items"`
}

// SendMessageResp holds the decoded cmd=100 send response.
type SendMessageResp struct {
	ServerMessageID string
	ClientMessageID string
	ServerTimeMS    int64
	Status          uint64
	CheckCode       uint64
	ExtraInfo       string
}

// SpotlightUser represents a user returned by /aweme/v1/web/im/spotlight/relation/.
type SpotlightUser struct {
	UID            string `json:"uid"`
	SecUID         string `json:"secUid,omitempty"`
	UniqueID       string `json:"uniqueId,omitempty"`
	ShortID        string `json:"shortId,omitempty"`
	Nickname       string `json:"nickname"`
	Signature      string `json:"signature,omitempty"`
	AvatarURL      string `json:"avatarUrl,omitempty"`
	FollowStatus   int    `json:"followStatus"`
	FollowerStatus int    `json:"followerStatus"`
}

// NoticeListParams configures /aweme/v1/web/notice/.
type NoticeListParams struct {
	Count   int   // default 20, cap 50
	MaxTime int64 // 0 for latest
	Group   int   // default 700
}

// NoticeActor describes the user who triggered a notification.
type NoticeActor struct {
	UID       string `json:"uid,omitempty"`
	SecUID    string `json:"secUid,omitempty"`
	Nickname  string `json:"nickname,omitempty"`
	AvatarURL string `json:"avatarUrl,omitempty"`
}

// NoticeItem is a normalized Douyin notification entry.
type NoticeItem struct {
	NoticeID   string       `json:"noticeId"`
	Type       int          `json:"type"`
	Category   string       `json:"category"` // follow | like | comment | at | system | other
	CreateTime int64        `json:"createTime"`
	HasRead    bool         `json:"hasRead"`
	AwemeID    string       `json:"awemeId,omitempty"`
	AwemeDesc  string       `json:"awemeDesc,omitempty"`
	Actor      *NoticeActor `json:"actor,omitempty"`
	Summary    string       `json:"summary,omitempty"`
}

// NoticeGroupCount holds unread count metadata for one notice group.
type NoticeGroupCount struct {
	Group      int   `json:"group"`
	Count      int   `json:"count"`
	DotCount   int   `json:"dotCount"`
	LatestTime int64 `json:"latestTime,omitempty"`
}

// NoticeCountResponse is the decoded /aweme/v1/web/notice/count/ response.
type NoticeCountResponse struct {
	TotalUnread int                `json:"totalUnread"`
	Groups      []NoticeGroupCount `json:"groups"`
}

// NoticeListResponse is the decoded /aweme/v1/web/notice/ response.
type NoticeListResponse struct {
	Items       []NoticeItem         `json:"items"`
	HasMore     bool                 `json:"hasMore"`
	NextMaxTime int64                `json:"nextMaxTime"`
	MinTime     int64                `json:"minTime"`
	Counts      *NoticeCountResponse `json:"counts,omitempty"`
}

// VideoAuthor summarizes the author of a Douyin video.
type VideoAuthor struct {
	UID       string `json:"uid,omitempty"`
	SecUID    string `json:"secUid,omitempty"`
	Nickname  string `json:"nickname,omitempty"`
	UniqueID  string `json:"uniqueId,omitempty"`
	AvatarURL string `json:"avatarUrl,omitempty"`
}

// VideoStats summarizes engagement counters for a Douyin video.
type VideoStats struct {
	PlayCount    int64 `json:"playCount,omitempty"`
	DiggCount    int64 `json:"diggCount,omitempty"`
	CommentCount int64 `json:"commentCount,omitempty"`
	CollectCount int64 `json:"collectCount,omitempty"`
	ShareCount   int64 `json:"shareCount,omitempty"`
	ForwardCount int64 `json:"forwardCount,omitempty"`
}

// VideoItem is a compact normalized Douyin video/pic-word entry shared by history, watch-later, and creator works.
type VideoItem struct {
	AwemeID    string       `json:"awemeId"`
	Desc       string       `json:"desc,omitempty"`
	URL        string       `json:"url"`
	CreateTime int64        `json:"createTime,omitempty"`
	WatchedAt  int64        `json:"watchedAt,omitempty"`
	DurationMS int64        `json:"durationMs,omitempty"`
	IsPicWord  bool         `json:"isPicWord,omitempty"`
	Author     *VideoAuthor `json:"author,omitempty"`
	Stats      *VideoStats  `json:"stats,omitempty"`
}

// VideoListResponse is the paginated response for watch history and watch-later list.
type VideoListResponse struct {
	Items      []VideoItem `json:"items"`
	HasMore    bool        `json:"hasMore"`
	NextCursor int64       `json:"nextCursor"`
	Total      int         `json:"total,omitempty"`
}

// CreatorWorksResponse is the paginated response for creator published works.
type CreatorWorksResponse struct {
	Items      []VideoItem `json:"items"`
	HasMore    bool        `json:"hasMore"`
	NextCursor int64       `json:"nextCursor"`
}

// CreatorMetricPoint is one daily point in a creator overview metric series.
type CreatorMetricPoint struct {
	Date            string  `json:"date"`
	Count           int64   `json:"count"`
	LastDayIncrRate float64 `json:"lastDayIncrRate,omitempty"`
}

// CreatorMetric summarizes one metric in creator overview.
type CreatorMetric struct {
	CurrentCount   int64                `json:"currentCount"`
	LastPeriodIncr int64                `json:"lastPeriodIncr"`
	Series         []CreatorMetricPoint `json:"series"`
}

// CreatorOverviewResponse is the decoded creator data overview response.
type CreatorOverviewResponse struct {
	Metrics map[string]CreatorMetric `json:"metrics"`
}
