package sync

import (
	"context"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

const (
	StateUnconfigured = "unconfigured"
	StateReady        = "ready"
	StateAuthExpired  = "auth_expired"
	StateDegraded     = "degraded"

	DefaultPollInterval             = 5 * time.Second
	DefaultWSFallbackPollInterval   = 30 * time.Second
	MinPollInterval                 = 2 * time.Second
	DefaultActiveWindow             = 7 * 24 * time.Hour
	DefaultActiveSweepInterval      = 60 * time.Second
	FastCheckMaxConversations       = 10
	FastCheckMinSweepInterval       = 3 * time.Second
	DefaultIdleSweepInterval        = 24 * time.Hour
	DefaultGroupMetaRefreshInterval = 24 * time.Hour
	DefaultEmojiRefreshInterval     = 24 * time.Hour
	DefaultOutageThreshold          = 10 * time.Minute
	DefaultAuthProbeInterval        = 30 * time.Minute
	DefaultDegradedInitialBackoff   = 10 * time.Second
	DefaultDegradedMaxBackoff       = 5 * time.Minute
	DefaultHeadCatchUpMaxPages      = 50
)

// DouyinClient defines the upstream Douyin API calls required by the sync engine.
type DouyinClient interface {
	ProfileSelf(ctx context.Context) (*douyin.UserProfile, error)
	GetByUser(ctx context.Context, inbox uint64, cursor uint64, limit int) (*douyin.GetByUserResponse, error)
	GetConversationInfoList(ctx context.Context, reqs []douyin.ConversationInfoReq) ([]douyin.ConversationInfo, error)
	GetByConversation(ctx context.Context, convID string, shortID uint64, cursor uint64, limit int) (*douyin.GetByConversationResponse, error)
	BatchUserInfo(ctx context.Context, secUIDs []string) ([]douyin.UserProfile, error)
	SendMessage(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error)
	SendMessageRich(ctx context.Context, in douyin.SendMessageInput) (*douyin.SendMessageResp, error)
	UploadImage(ctx context.Context, data []byte) (*douyin.UploadedAsset, error)
	UploadFile(ctx context.Context, data []byte) (*douyin.UploadedAsset, error)
	ListStickers(ctx context.Context) (*douyin.StickerListResponse, error)
	SearchStickers(ctx context.Context, keyword string) (*douyin.StickerListResponse, error)
	SpotlightRelations(ctx context.Context, count int) ([]douyin.SpotlightUser, error)
	NoticeList(ctx context.Context, params douyin.NoticeListParams) (*douyin.NoticeListResponse, error)
	NoticeCount(ctx context.Context) (*douyin.NoticeCountResponse, error)
	WatchHistory(ctx context.Context, maxCursor int64, count int) (*douyin.VideoListResponse, error)
	WatchLaterList(ctx context.Context, offset int64, count int) (*douyin.VideoListResponse, error)
	CreatorWorks(ctx context.Context, maxCursor int64, count int, status int) (*douyin.CreatorWorksResponse, error)
	CreatorOverview(ctx context.Context) (*douyin.CreatorOverviewResponse, error)
	EmojiList(ctx context.Context) ([]douyin.EmojiItem, error)
	ResolveFileMeta(ctx context.Context, convShortID int64, msgServerID, uri string) ([]string, error)
	BatchBuildImage(ctx context.Context, uris []string) (map[string][]string, error)
	RecallMessage(ctx context.Context, selfUID string, req douyin.RecallMessageRequest) error
	ModifyMessageProperty(ctx context.Context, selfUID string, req douyin.ModifyPropertyRequest) error
}

// FrontierClient is optionally implemented by DouyinClient to enable real-time Frontier WebSocket push.
type FrontierClient interface {
	FrontierEnabled() bool
	RunFrontier(ctx context.Context, selfUID string, onPush func(convID string), onState func(connected bool))
	ResetFrontier()
}

// EventEmitter delivers channel, directory, and message events to the morning host.
type EventEmitter interface {
	EmitChannelUpdated(ctx context.Context, info model.ChannelInfo) error
	EmitMessagesCreated(ctx context.Context, msgs []store.Message) error
	EmitMessagesUpdated(ctx context.Context, msgs []store.Message) error
	EmitDirectoryChanged(ctx context.Context, seq int64, contacts []store.User, groups []store.Conversation) error
}

// TaskProgressCallback reports long-running bootstrap/sync progress (e.g. POST /api/channel/tasks).
type TaskProgressCallback func(taskID, title, state string, current, total float64, unit, message string)

// Config configures the dual-source Douyin sync engine.
type Config struct {
	Store   *store.Store
	Client  DouyinClient
	Auth    *auth.Manager
	Emitter EventEmitter

	// Optional icon/label for channel.updated notifications.
	ChannelIcon *model.ChannelIcon
	Label       string

	// Task callback for reporting bootstrap/backfill progress.
	OnTaskProgress TaskProgressCallback

	// Optional callback invoked whenever upstream ProfileSelf binds or refreshes the account identity.
	OnIdentityBound func(profile douyin.UserProfile)

	// Intervals (all injectable for fast deterministic unit tests).
	PollInterval             time.Duration
	WSFallbackPollInterval   time.Duration
	ActiveWindow             time.Duration
	ActiveSweepInterval      time.Duration
	IdleSweepInterval        time.Duration
	GroupMetaRefreshInterval time.Duration
	EmojiRefreshInterval     time.Duration
	OutageThreshold          time.Duration
	AuthProbeInterval        time.Duration
	DegradedInitialBackoff   time.Duration
	DegradedMaxBackoff       time.Duration
	HeadCatchUpMaxPages      int

	// Optional shared official inline emoji registry (created from Store if nil).
	EmojiRegistry *EmojiRegistry

	// Clock overrides time.Now() for deterministic tests.
	Now func() time.Time
}

// StatusSnapshot is a safe, redacted view of sync engine runtime health.
type StatusSnapshot struct {
	AuthState     string           `json:"authState"`
	BoundUID      string           `json:"boundUid,omitempty"`
	SecUID        string           `json:"secUid,omitempty"`
	Nickname      string           `json:"nickname,omitempty"`
	UniqueID      string           `json:"uniqueId,omitempty"`
	ExpiresAt     string           `json:"expiresAt,omitempty"`
	RemainingDays *float64         `json:"remainingDays,omitempty"`
	LastSyncAt    string           `json:"lastSyncAt,omitempty"`
	LastError     string           `json:"lastError,omitempty"`
	InboxCursors  map[string]int64 `json:"inboxCursors,omitempty"`
	DegradedDelay time.Duration    `json:"-"`
}

// SyncResult summarizes an explicit sync.now or sync.conversation invocation.
type SyncResult struct {
	ConversationsSynced int   `json:"conversationsSynced"`
	MessagesInserted    int   `json:"messagesInserted"`
	MessagesUpdated     int   `json:"messagesUpdated"`
	PagesFetched        int   `json:"pagesFetched"`
	HistoryExhausted    bool  `json:"historyExhausted,omitempty"`
	DirectorySeq        int64 `json:"directorySeq"`
}
