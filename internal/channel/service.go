package channel

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"time"

	morningchannel "github.com/vibeidle/morning/pkg/channel"
	"github.com/vibeidle/morning/pkg/channel/model"
	merrors "github.com/vibeidle/morning/pkg/errors"
	"github.com/vibeidle/morning/pkg/mediaref"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/media"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

const (
	defaultBackfillBudget       = 8 * time.Second
	maxEventBatchSize           = 100
	defaultWatchOfflineInterval = 25 * time.Millisecond
	defaultWatchOnlineInterval  = 1 * time.Second
	emptyObjectSchema           = `{"type":"object","properties":{},"additionalProperties":false}`
)

// Config configures the morning Channel Tier t3 application service.
type Config struct {
	MorningURL     string
	Key            string
	ChannelType    string
	AccountID      string
	Label          string
	StateDir       string
	DataDir        string
	Store          *store.Store
	Sync           *synceng.Engine
	Media          *media.Service
	EmojiRegistry  *synceng.EmojiRegistry
	BackfillBudget time.Duration
	DeltaBackoff   []time.Duration
}

// FormatDisplayName builds the canonical channel display name:
// label (if non-empty), else nickname (if non-empty), else "抖音".
func FormatDisplayName(label, nickname string) string {
	if l := strings.TrimSpace(label); l != "" {
		return l
	}
	if n := strings.TrimSpace(nickname); n != "" {
		return n
	}
	return "抖音"
}

// App wraps morning's *channel.Service with all Douyin t3 tools, extension tools, resources,
// file handler, N2 DeltaManager, and sync.EventEmitter implementation.
type App struct {
	cfg   Config
	svc   *morningchannel.Service
	delta *DeltaManager

	labelMu sync.RWMutex
	label   string

	onlineOnce sync.Once
	onlineCh   chan struct{}

	watchOfflineInterval time.Duration
	watchOnlineInterval  time.Duration
	stateProvider        func() morningchannel.ConnectionState

	taskMu sync.Mutex
	tasks  map[string]*morningchannel.Task
}

// New constructs and wires a Tier t3 Douyin Channel App (ready to call Run or ServeHTTP).
func New(cfg Config) (*App, error) {
	if cfg.Store == nil {
		return nil, merrors.ErrInvalidArgument.New("Store is required.")
	}
	if cfg.ChannelType == "" {
		cfg.ChannelType = "douyin"
	}
	if cfg.AccountID == "" {
		cfg.AccountID = "default"
	}
	if cfg.BackfillBudget <= 0 {
		cfg.BackfillBudget = defaultBackfillBudget
	}

	var nickname string
	info := model.Info{
		ChannelType: cfg.ChannelType,
		AccountID:   cfg.AccountID,
		DisplayName: FormatDisplayName(cfg.Label, ""),
		Icon:        DouyinIcon(),
	}
	if meta, err := cfg.Store.GetAccountMeta(context.Background()); err == nil && meta != nil {
		info.SelfID = meta.BoundUID
		nickname = meta.Nickname
		if meta.AvatarFileID != "" {
			info.AvatarURL = avatarMediaRef(meta.AvatarFileID)
		}
	}
	info.DisplayName = FormatDisplayName(cfg.Label, nickname)

	svc, err := morningchannel.New(morningchannel.Config{
		MorningURL: cfg.MorningURL,
		Key:        cfg.Key,
		Info:       info,
		StateDir:   cfg.StateDir,
	})
	if err != nil {
		return nil, err
	}

	app := &App{
		cfg:      cfg,
		svc:      svc,
		delta:    NewDeltaManager(svc, cfg.DeltaBackoff),
		label:    strings.TrimSpace(cfg.Label),
		onlineCh: make(chan struct{}),
		tasks:    make(map[string]*morningchannel.Task),
	}

	if err := app.registerAll(); err != nil {
		return nil, err
	}
	return app, nil
}

// SetLabel updates the account label used for channel display names.
func (a *App) SetLabel(label string) {
	a.labelMu.Lock()
	a.label = strings.TrimSpace(label)
	a.labelMu.Unlock()
}

func (a *App) currentLabel() string {
	a.labelMu.RLock()
	defer a.labelMu.RUnlock()
	return a.label
}

// ChannelID returns the registered morning channel ID, if connected.
func (a *App) ChannelID() string {
	if a == nil || a.svc == nil {
		return ""
	}
	return a.svc.ChannelID()
}

// CurrentChannelInfo builds a fresh ChannelInfo snapshot for channel.updated emissions.
func (a *App) CurrentChannelInfo(ctx context.Context) model.ChannelInfo {
	return a.buildChannelInfo(ctx)
}

// Service exposes the underlying *morningchannel.Service (useful for ServeHTTP in tests).
func (a *App) Service() *morningchannel.Service { return a.svc }

// DeltaManager exposes the N2 DeltaManager.
func (a *App) DeltaManager() *DeltaManager { return a.delta }

// AttachSync binds a sync.Engine after construction (when Sync and App share each other).
func (a *App) AttachSync(eng *synceng.Engine) { a.cfg.Sync = eng }

// Run runs the morning Channel reverse tunnel alongside a connection-readiness watcher that
// dispatches initial N2 {seq: currentSeq, fullSyncRequired: true} upon entering PhaseOnline.
func (a *App) Run(ctx context.Context) error {
	defer a.delta.Close()

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	go a.watchConnection(watchCtx)

	return a.svc.Run(ctx)
}

// WaitOnline blocks until the morning reverse tunnel reaches PhaseOnline (and initial channel.updated
// has been published) or ctx is canceled (M4).
func (a *App) WaitOnline(ctx context.Context) error {
	select {
	case <-a.onlineCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// IsOnline reports whether the morning reverse tunnel has completed initial readiness and is currently PhaseOnline (M4).
func (a *App) IsOnline() bool {
	select {
	case <-a.onlineCh:
		return a.svc.State().Phase == morningchannel.PhaseOnline
	default:
		return false
	}
}

func (a *App) watchConnection(ctx context.Context) {
	offlineInterval := a.watchOfflineInterval
	if offlineInterval <= 0 {
		offlineInterval = defaultWatchOfflineInterval
	}
	onlineInterval := a.watchOnlineInterval
	if onlineInterval <= 0 {
		onlineInterval = defaultWatchOnlineInterval
	}
	getState := a.stateProvider
	if getState == nil {
		getState = a.svc.State
	}

	curInterval := offlineInterval
	ticker := time.NewTicker(curInterval)
	defer ticker.Stop()

	var (
		wasOnline           bool
		lastOnlineChangedAt time.Time
	)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			st := getState()
			online := st.Phase == morningchannel.PhaseOnline
			reconnected := online && (!wasOnline || (!st.ChangedAt.IsZero() && !st.ChangedAt.Equal(lastOnlineChangedAt)))
			if reconnected {
				wasOnline = true
				lastOnlineChangedAt = st.ChangedAt
				if curInterval != onlineInterval {
					curInterval = onlineInterval
					ticker.Reset(curInterval)
				}
				a.onPhaseOnline(ctx)
			} else if !online && wasOnline {
				wasOnline = false
				if curInterval != offlineInterval {
					curInterval = offlineInterval
					ticker.Reset(curInterval)
				}
			}
		}
	}
}

func (a *App) onPhaseOnline(ctx context.Context) {
	seq, err := a.cfg.Store.GetDirectorySeq(ctx)
	if err != nil || seq < 1 {
		seq = 1
	}
	if a.cfg.Sync != nil {
		a.cfg.Sync.ResetPublishedSelf()
	}
	if meta, err := a.cfg.Store.GetAccountMeta(ctx); err == nil && meta != nil && meta.BoundUID != "" {
		_ = a.EmitChannelUpdated(ctx, a.buildChannelInfo(ctx))
	}
	a.delta.OnConnected(ctx, seq)
	a.onlineOnce.Do(func() { close(a.onlineCh) })
}

// ReportTaskProgress implements sync.TaskProgressCallback, reporting progress via POST /api/channel/tasks.
func (a *App) ReportTaskProgress(taskID, title, state string, current, total float64, unit, message string) {
	a.taskMu.Lock()
	defer a.taskMu.Unlock()

	var prog *model.TaskProgress
	if current > 0 || total > 0 || unit != "" {
		prog = &model.TaskProgress{Current: current, Unit: unit}
		if total > 0 {
			t := total
			prog.Total = &t
		}
	}

	existing := a.tasks[taskID]
	if existing == nil {
		startState := state
		if startState != "pending" && startState != "running" {
			startState = "running"
		}
		t, err := a.svc.StartTask(model.Task{
			ID:       taskID,
			Type:     "sync",
			Title:    title,
			State:    startState,
			Progress: prog,
			Message:  message,
		})
		if err != nil {
			return
		}
		a.tasks[taskID] = t
		if state != startState {
			_ = t.Update(state, prog, message)
			delete(a.tasks, taskID)
		}
		return
	}

	_ = existing.Update(state, prog, message)
	if state == "succeeded" || state == "failed" || state == "cancelled" {
		delete(a.tasks, taskID)
	}
}

// --- sync.EventEmitter implementation ---

func (a *App) EmitChannelUpdated(ctx context.Context, info model.ChannelInfo) error {
	if a.svc.State().Phase != morningchannel.PhaseOnline {
		return morningchannel.Unavailable("channel is offline")
	}
	ev, err := morningchannel.ChannelUpdated(info)
	if err != nil {
		return err
	}
	_, err = a.svc.ReportEvents(ctx, []model.Event{ev})
	return err
}

func (a *App) EmitMessagesCreated(ctx context.Context, msgs []store.Message) error {
	return a.emitMessageEvents(ctx, msgs, false)
}

func (a *App) EmitMessagesUpdated(ctx context.Context, msgs []store.Message) error {
	return a.emitMessageEvents(ctx, msgs, true)
}

func (a *App) emitMessageEvents(ctx context.Context, msgs []store.Message, isUpdate bool) error {
	if len(msgs) == 0 {
		return nil
	}
	if a.svc.State().Phase != morningchannel.PhaseOnline {
		return morningchannel.Unavailable("channel is offline")
	}
	modelMsgs := a.toModelMessages(ctx, msgs)
	events := make([]model.Event, 0, len(modelMsgs))
	for _, mm := range modelMsgs {
		var (
			ev  model.Event
			err error
		)
		if isUpdate {
			ev, err = morningchannel.MessageUpdated(mm)
		} else {
			ev, err = morningchannel.MessageCreated(mm)
		}
		if err == nil {
			events = append(events, ev)
		}
	}
	for start := 0; start < len(events); start += maxEventBatchSize {
		end := min(start+maxEventBatchSize, len(events))
		if _, err := a.svc.ReportEvents(ctx, events[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func (a *App) EmitDirectoryChanged(ctx context.Context, seq int64, contacts []store.User, groups []store.Conversation) error {
	if a.svc.State().Phase != morningchannel.PhaseOnline {
		return nil
	}
	delta := model.SyncDelta{Seq: seq}
	for _, u := range contacts {
		delta.Contacts = append(delta.Contacts, toModelContact(u))
	}
	if len(groups) > 0 {
		lookup := func(uid string) *store.User {
			u, _ := a.cfg.Store.GetUser(ctx, uid)
			return u
		}
		for _, g := range groups {
			delta.Groups = append(delta.Groups, toModelGroup(g, lookup))
		}
	}
	a.delta.NotifyChange(ctx, delta)
	return nil
}

// --- Declarative 20-tool registration helpers ---

type noArgs struct{}

func jsonTool[Args, Res any](name string, optionalArgs bool, mapErr func(error) error, fn func(context.Context, Args) (Res, error)) morningchannel.Handler {
	return func(ctx context.Context, call *morningchannel.Call) error {
		var req Args
		if len(call.Arguments) > 0 || !optionalArgs {
			if err := json.Unmarshal(call.Arguments, &req); err != nil {
				return merrors.ErrInvalidArgument.New("Invalid " + name + " arguments.")
			}
		}
		res, err := fn(ctx, req)
		if err != nil {
			if mapErr != nil {
				return mapErr(err)
			}
			return err
		}
		return call.JSON(res)
	}
}

func syncJSONTool[Args, Res any](a *App, name string, optionalArgs bool, fn func(context.Context, *synceng.Engine, Args) (Res, error)) morningchannel.Handler {
	return jsonTool(name, optionalArgs, mapSyncErr, func(ctx context.Context, req Args) (Res, error) {
		var zero Res
		if a.cfg.Sync == nil {
			return zero, morningchannel.Unavailable("Sync engine is not configured.")
		}
		return fn(ctx, a.cfg.Sync, req)
	})
}

func (a *App) registerAll() error {
	// 10 standard Tier t3 built-in tools (excluding session.list filter schema and message.send timeout override below).
	builtinTools := []struct {
		name    string
		handler morningchannel.Handler
	}{
		{model.ToolChannelInfo, func(ctx context.Context, call *morningchannel.Call) error {
			return call.JSON(a.buildChannelInfo(ctx))
		}},
		{model.ToolSessionGet, jsonTool(model.ToolSessionGet, false, mapStoreErr, a.execSessionGet)},
		{model.ToolMessageList, jsonTool(model.ToolMessageList, false, nil, a.execMessageList)},
		{model.ToolMessageGet, jsonTool(model.ToolMessageGet, false, mapStoreErr, a.execMessageGet)},
		{model.ToolMessageSearch, jsonTool(model.ToolMessageSearch, false, nil, a.execMessageSearch)},
		{model.ToolMessageEstimate, jsonTool(model.ToolMessageEstimate, false, nil, a.execMessageEstimate)},
		{model.ToolSyncPull, a.handleSyncPull},
		{model.ToolContactGet, jsonTool(model.ToolContactGet, false, mapStoreErr, a.execContactGet)},
		{model.ToolGroupGet, jsonTool(model.ToolGroupGet, false, nil, a.execGroupGet)},
		{model.ToolFileResolve, jsonTool(model.ToolFileResolve, false, nil, a.execFileResolve)},
	}
	for _, bt := range builtinTools {
		if err := a.svc.Handle(bt.name, bt.handler); err != nil {
			return err
		}
	}

	// 14 schema/spec-declared tools (message.send timeout + session.list filter + 12 Douyin extension tools = 24 total).
	type syncConvReq struct {
		SessionID   string `json:"sessionID"`
		MaxPages    int    `json:"maxPages"`
		RefreshMeta bool   `json:"refreshMeta"`
	}
	type noticeListReq struct {
		Count         int   `json:"count"`
		MaxTime       int64 `json:"maxTime"`
		IncludeCounts bool  `json:"includeCounts"`
	}
	type cursorPageReq struct {
		Count     int   `json:"count"`
		MaxCursor int64 `json:"maxCursor"`
	}
	type offsetPageReq struct {
		Count  int   `json:"count"`
		Offset int64 `json:"offset"`
	}
	type creatorWorksReq struct {
		Count     int   `json:"count"`
		MaxCursor int64 `json:"maxCursor"`
		Status    int   `json:"status"`
	}
	type stickerSearchReq struct {
		Keyword string `json:"keyword"`
	}
	type messageRecallReq struct {
		SessionID string `json:"sessionID"`
		MessageID string `json:"messageID"`
	}
	type messageRecallResp struct {
		Recalled  bool   `json:"recalled"`
		SessionID string `json:"sessionID"`
		MessageID string `json:"messageID"`
	}
	type messageReactReq struct {
		SessionID string `json:"sessionID"`
		MessageID string `json:"messageID"`
		Emoji     string `json:"emoji"`
		Remove    bool   `json:"remove"`
	}
	type messageReactResp struct {
		Reacted   bool   `json:"reacted"`
		Removed   bool   `json:"removed"`
		SessionID string `json:"sessionID"`
		MessageID string `json:"messageID"`
		Emoji     string `json:"emoji"`
	}

	customTools := []struct {
		spec    model.ToolSpec
		handler morningchannel.Handler
	}{
		{
			spec: model.ToolSpec{
				Name:           model.ToolMessageSend,
				TimeoutSeconds: 300,
			},
			handler: a.handleMessageSend,
		},
		{
			spec: model.ToolSpec{
				Name: model.ToolSessionList,
				InputSchema: jsontext.Value(`{
					"type": "object",
					"properties": {
						"filter": {
							"type": "object",
							"properties": {
								"contactID": {"type": "string", "minLength": 1},
								"groupID": {"type": "string", "minLength": 1}
							},
							"additionalProperties": false
						}
					}
				}`),
			},
			handler: jsonTool(model.ToolSessionList, false, mapStoreErr, a.execSessionList),
		},
		{
			spec: model.ToolSpec{
				Name:        "account.health",
				Title:       "Account Health",
				Description: "Return Douyin authentication status, Cookie expiry, sync cursors, and local storage statistics.",
				InputSchema: jsontext.Value(emptyObjectSchema),
				ReadOnly:    true,
			},
			handler: func(ctx context.Context, call *morningchannel.Call) error {
				return call.JSON(a.buildAccountHealth(ctx))
			},
		},
		{
			spec: model.ToolSpec{
				Name:        "sync.now",
				Title:       "Sync Now",
				Description: "Trigger an immediate incremental cmd=200 + cmd=301 sync cycle.",
				InputSchema: jsontext.Value(emptyObjectSchema),
				ReadOnly:    false,
			},
			handler: syncJSONTool(a, "sync.now", true, func(ctx context.Context, eng *synceng.Engine, _ noArgs) (synceng.SyncResult, error) {
				return eng.SyncNow(ctx)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "sync.conversation",
				Title:       "Sync Conversation",
				Description: "Backfill older messages via cmd=301 and optionally refresh conversation metadata.",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"required": ["sessionID"],
					"properties": {
						"sessionID": {"type": "string", "minLength": 1},
						"maxPages": {"type": "integer", "minimum": 1, "maximum": 50},
						"refreshMeta": {"type": "boolean"}
					},
					"additionalProperties": false
				}`),
				ReadOnly: false,
			},
			handler: syncJSONTool(a, "sync.conversation", false, func(ctx context.Context, eng *synceng.Engine, req syncConvReq) (synceng.SyncResult, error) {
				return eng.SyncConversation(ctx, req.SessionID, req.MaxPages, req.RefreshMeta)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "notice.list",
				Title:       "Notice List",
				Description: "List Douyin account notifications (follows, likes, comments, mentions, system notices) and optional unread counts.",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"properties": {
						"count": {"type": "integer", "minimum": 1, "maximum": 50},
						"maxTime": {"type": "integer", "minimum": 0},
						"includeCounts": {"type": "boolean"}
					},
					"additionalProperties": false
				}`),
				ReadOnly: true,
			},
			handler: syncJSONTool(a, "notice.list", true, func(ctx context.Context, eng *synceng.Engine, req noticeListReq) (*douyin.NoticeListResponse, error) {
				return eng.NoticeList(ctx, douyin.NoticeListParams{Count: req.Count, MaxTime: req.MaxTime}, req.IncludeCounts)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "history.list",
				Title:       "Watch History",
				Description: "List recently watched Douyin videos with watch timestamps and basic video statistics.",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"properties": {
						"count": {"type": "integer", "minimum": 1, "maximum": 50},
						"maxCursor": {"type": "integer", "minimum": 0}
					},
					"additionalProperties": false
				}`),
				ReadOnly: true,
			},
			handler: syncJSONTool(a, "history.list", true, func(ctx context.Context, eng *synceng.Engine, req cursorPageReq) (*douyin.VideoListResponse, error) {
				return eng.WatchHistory(ctx, req.MaxCursor, req.Count)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "watchlater.list",
				Title:       "Watch Later List",
				Description: "List videos saved to the Douyin account's watch-later queue.",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"properties": {
						"count": {"type": "integer", "minimum": 1, "maximum": 50},
						"offset": {"type": "integer", "minimum": 0}
					},
					"additionalProperties": false
				}`),
				ReadOnly: true,
			},
			handler: syncJSONTool(a, "watchlater.list", true, func(ctx context.Context, eng *synceng.Engine, req offsetPageReq) (*douyin.VideoListResponse, error) {
				return eng.WatchLaterList(ctx, req.Offset, req.Count)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "creator.works",
				Title:       "Creator Works",
				Description: "List works published by the bound Douyin creator account with engagement statistics.",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"properties": {
						"count": {"type": "integer", "minimum": 1, "maximum": 50},
						"maxCursor": {"type": "integer", "minimum": 0},
						"status": {"type": "integer", "minimum": 0}
					},
					"additionalProperties": false
				}`),
				ReadOnly: true,
			},
			handler: syncJSONTool(a, "creator.works", true, func(ctx context.Context, eng *synceng.Engine, req creatorWorksReq) (*douyin.CreatorWorksResponse, error) {
				return eng.CreatorWorks(ctx, req.MaxCursor, req.Count, req.Status)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "creator.overview",
				Title:       "Creator Overview",
				Description: "Return Douyin Creator Center data overview metrics (plays, fans, likes, comments, shares, profile views, search).",
				InputSchema: jsontext.Value(emptyObjectSchema),
				ReadOnly:    true,
			},
			handler: syncJSONTool(a, "creator.overview", true, func(ctx context.Context, eng *synceng.Engine, _ noArgs) (*douyin.CreatorOverviewResponse, error) {
				return eng.CreatorOverview(ctx)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "sticker.list",
				Title:       "Sticker List",
				Description: "List available and trending Douyin IM stickers.",
				InputSchema: jsontext.Value(emptyObjectSchema),
				ReadOnly:    true,
			},
			handler: syncJSONTool(a, "sticker.list", true, func(ctx context.Context, eng *synceng.Engine, _ noArgs) (*douyin.StickerListResponse, error) {
				return eng.ListStickers(ctx)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "sticker.search",
				Title:       "Sticker Search",
				Description: "Search Douyin IM stickers by keyword.",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"required": ["keyword"],
					"properties": {
						"keyword": {"type": "string", "minLength": 1}
					},
					"additionalProperties": false
				}`),
				ReadOnly: true,
			},
			handler: syncJSONTool(a, "sticker.search", false, func(ctx context.Context, eng *synceng.Engine, req stickerSearchReq) (*douyin.StickerListResponse, error) {
				return eng.SearchStickers(ctx, req.Keyword)
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "message.recall",
				Title:       "Recall Message",
				Description: "Recall a previously sent Douyin IM message via Frontier WebSocket (cmd=702).",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"required": ["sessionID", "messageID"],
					"properties": {
						"sessionID": {"type": "string", "minLength": 1},
						"messageID": {"type": "string", "minLength": 1}
					},
					"additionalProperties": false
				}`),
				ReadOnly: false,
			},
			handler: syncJSONTool(a, "message.recall", false, func(ctx context.Context, eng *synceng.Engine, req messageRecallReq) (messageRecallResp, error) {
				if err := eng.RecallMessage(ctx, req.SessionID, req.MessageID); err != nil {
					return messageRecallResp{}, err
				}
				return messageRecallResp{
					Recalled:  true,
					SessionID: strings.TrimSpace(req.SessionID),
					MessageID: strings.TrimSpace(req.MessageID),
				}, nil
			}),
		},
		{
			spec: model.ToolSpec{
				Name:        "message.react",
				Title:       "React to Message",
				Description: "Add or remove an emoji reaction on a Douyin IM message via Frontier WebSocket (cmd=705).",
				InputSchema: jsontext.Value(`{
					"type": "object",
					"required": ["sessionID", "messageID", "emoji"],
					"properties": {
						"sessionID": {"type": "string", "minLength": 1},
						"messageID": {"type": "string", "minLength": 1},
						"emoji": {"type": "string", "minLength": 1, "description": "Douyin emoji name like [微笑] or 微笑 (or Unicode emoji)"},
						"remove": {"type": "boolean", "description": "Set true to remove the reaction instead of adding it"}
					},
					"additionalProperties": false
				}`),
				ReadOnly: false,
			},
			handler: syncJSONTool(a, "message.react", false, func(ctx context.Context, eng *synceng.Engine, req messageReactReq) (messageReactResp, error) {
				key, err := eng.ReactMessage(ctx, req.SessionID, req.MessageID, req.Emoji, req.Remove)
				if err != nil {
					return messageReactResp{}, err
				}
				return messageReactResp{
					Reacted:   !req.Remove,
					Removed:   req.Remove,
					SessionID: strings.TrimSpace(req.SessionID),
					MessageID: strings.TrimSpace(req.MessageID),
					Emoji:     key,
				}, nil
			}),
		},
	}
	for _, ct := range customTools {
		if err := a.svc.Tool(ct.spec, ct.handler); err != nil {
			return err
		}
	}

	if err := a.svc.UI(model.UIManifest{BuiltinView: "conversation"}); err != nil {
		return err
	}
	if err := a.svc.Skill(model.SkillSpec{
		Name:        "douyin",
		Title:       "Douyin Channel Guide",
		Description: "Douyin IM channel usage: reading/sending text messages, contacts sync, notifications, watch history, creator data, and re-authentication.",
		Content:     douyinSkillMarkdown,
	}); err != nil {
		return err
	}
	if a.cfg.Media != nil {
		if err := a.svc.Files(a.cfg.Media); err != nil {
			return err
		}
	}
	return nil
}

// --- Tool Implementations ---

func (a *App) buildChannelInfo(ctx context.Context) model.ChannelInfo {
	info := model.ChannelInfo{Icon: DouyinIcon()}
	snap := a.syncStatus(ctx)

	var nickname string
	if meta, err := a.cfg.Store.GetAccountMeta(ctx); err == nil && meta != nil {
		if meta.BoundUID != "" {
			s := meta.BoundUID
			info.SelfID = &s
		}
		nickname = meta.Nickname
		if meta.AvatarFileID != "" {
			av := avatarMediaRef(meta.AvatarFileID)
			info.AvatarURL = &av
		}
	} else if snap.BoundUID != "" {
		s := snap.BoundUID
		info.SelfID = &s
		nickname = snap.Nickname
	}
	displayName := FormatDisplayName(a.currentLabel(), nickname)
	info.DisplayName = &displayName

	payload := map[string]any{"authState": snap.AuthState}
	if snap.ExpiresAt != "" {
		payload["expiresAt"] = snap.ExpiresAt
	}
	if snap.RemainingDays != nil {
		payload["remainingDays"] = *snap.RemainingDays
	}
	if snap.LastSyncAt != "" {
		payload["lastSyncAt"] = snap.LastSyncAt
	}
	if raw, err := json.Marshal(payload); err == nil {
		info.Payload = raw
	}
	return info
}

func (a *App) buildAccountHealth(ctx context.Context) map[string]any {
	snap := a.syncStatus(ctx)
	stats, _ := a.cfg.Store.Stats(ctx)
	resp := map[string]any{
		"authState":       snap.AuthState,
		"boundUid":        snap.BoundUID,
		"cookieExpiresAt": snap.ExpiresAt,
		"expiresAt":       snap.ExpiresAt,
		"dataDir":         a.cfg.DataDir,
		"lastSyncAt":      snap.LastSyncAt,
		"inboxCursors":    snap.InboxCursors,
		"dbStats":         stats,
		"mediaCacheBytes": stats.MediaCacheBytes,
		"lastError":       snap.LastError,
	}
	if snap.RemainingDays != nil {
		resp["remainingDays"] = *snap.RemainingDays
	}
	return resp
}

func (a *App) execSessionList(ctx context.Context, req model.PageQuery) (model.SessionPage, error) {
	page, err := a.cfg.Store.ListSessions(ctx, store.SessionListQuery{
		After:     req.After,
		Before:    req.Before,
		Limit:     req.Limit,
		RawFilter: []byte(req.Filter),
	})
	if err != nil {
		return model.SessionPage{}, err
	}
	items := make([]model.Session, 0, len(page.Items))
	for _, c := range page.Items {
		items = append(items, a.toModelSession(ctx, c))
	}
	total := page.Total
	return model.SessionPage{
		Items:      items,
		Pagination: toModelPagination(page.Pagination),
		Total:      &total,
	}, nil
}

func (a *App) execSessionGet(ctx context.Context, req model.SessionGet) (model.Session, error) {
	conv, err := a.cfg.Store.GetConversation(ctx, req.SessionID)
	if err != nil {
		return model.Session{}, err
	}
	return a.toModelSession(ctx, *conv), nil
}

func (a *App) execMessageList(ctx context.Context, req model.MessageQuery) (model.MessagePage, error) {
	if req.SubsessionID != "" {
		return model.MessagePage{}, merrors.ErrNotFound.New("Subsessions are not supported by Douyin.")
	}
	start, end, err := req.TimeRange()
	if err != nil {
		return model.MessagePage{}, merrors.ErrInvalidArgument.New(err.Error())
	}

	query := store.MessageListQuery{
		SessionID: req.SessionID,
		After:     req.After,
		Before:    req.Before,
		Limit:     req.Limit,
		Type:      req.Type,
		SenderID:  req.SenderID,
	}
	if !start.IsZero() {
		query.StartMS = start.UnixMilli()
	}
	if !end.IsZero() {
		query.EndMS = end.UnixMilli()
	}

	conv, err := a.cfg.Store.GetConversation(ctx, req.SessionID)
	if err != nil {
		return model.MessagePage{}, mapStoreErr(err)
	}
	page, err := a.cfg.Store.ListMessages(ctx, query)
	if err != nil {
		return model.MessagePage{}, mapStoreErr(err)
	}

	// M5 / N1 on-demand cmd=301 backward backfill within 8s single-request budget.
	deadline := time.Now().Add(a.cfg.BackfillBudget)
	for store.NeedsBackfill(*conv, query, len(page.Items)) {
		if a.isAuthBlocked(ctx) || a.cfg.Sync == nil {
			if len(page.Items) > 0 {
				break
			}
			return model.MessagePage{}, morningchannel.ActionRequired("Douyin credentials expired or not configured; please update Cookie in admin settings.")
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if len(page.Items) == 0 && page.Pagination.HasMoreBefore {
				return model.MessagePage{}, morningchannel.Unavailable("Message backfill timed out before locating matching messages; retry shortly.")
			}
			break
		}

		prevHead, prevOldest, prevCursor := conv.HeadCoveredTimeMS, conv.OldestCoveredTimeMS, conv.OldestCoveredCursor
		bfCtx, cancel := context.WithTimeout(ctx, remaining)
		bfRes, bfErr := a.cfg.Sync.BackfillConversation(bfCtx, req.SessionID, 1)
		cancel()

		if bfErr != nil {
			if errors.Is(bfErr, douyin.ErrAuthExpired) || errors.Is(bfErr, auth.ErrNotConfigured) {
				if len(page.Items) > 0 {
					break
				}
				return model.MessagePage{}, morningchannel.ActionRequired("Douyin credentials expired; please update Cookie in admin settings.")
			}
			if len(page.Items) == 0 {
				return model.MessagePage{}, morningchannel.Unavailable("Failed to backfill messages from Douyin; retry shortly.")
			}
			break
		}

		conv, err = a.cfg.Store.GetConversation(ctx, req.SessionID)
		if err != nil {
			return model.MessagePage{}, mapStoreErr(err)
		}
		page, err = a.cfg.Store.ListMessages(ctx, query)
		if err != nil {
			return model.MessagePage{}, mapStoreErr(err)
		}
		if bfRes.HistoryExhausted || bfRes.PagesFetched == 0 ||
			(conv.HeadCoveredTimeMS == prevHead && conv.OldestCoveredTimeMS == prevOldest && conv.OldestCoveredCursor == prevCursor) {
			break
		}
	}

	// M5/N1 hard invariant: NEVER emit an illegal empty page with has_more_before=true.
	if len(page.Items) == 0 && page.Pagination.HasMoreBefore {
		if a.isAuthBlocked(ctx) {
			return model.MessagePage{}, morningchannel.ActionRequired("Douyin credentials expired; please update Cookie in admin settings.")
		}
		return model.MessagePage{}, morningchannel.Unavailable("Matching messages not yet covered locally; retry shortly.")
	}

	return model.MessagePage{
		Items:      a.toModelMessages(ctx, page.Items),
		Pagination: toModelPagination(page.Pagination),
	}, nil
}

func (a *App) execMessageGet(ctx context.Context, req model.MessageGet) (model.Message, error) {
	msg, err := a.cfg.Store.GetMessage(ctx, req.SessionID, req.MessageID)
	if err != nil {
		return model.Message{}, err
	}
	return a.toModelMessage(ctx, *msg, a.currentSelfUID(ctx), nil, nil), nil
}

func (a *App) execMessageSearch(ctx context.Context, req model.MessageSearchQuery) (model.MessagePage, error) {
	if req.SubsessionID != "" {
		return model.MessagePage{}, merrors.ErrNotFound.New("Subsessions are not supported by Douyin.")
	}
	start, end, err := req.TimeRange()
	if err != nil {
		return model.MessagePage{}, merrors.ErrInvalidArgument.New(err.Error())
	}
	q := store.MessageSearchQuery{
		Keyword:   req.Keyword,
		SessionID: req.SessionID,
		SenderID:  req.SenderID,
		Type:      req.Type,
		After:     req.After,
		Before:    req.Before,
		Limit:     req.Limit,
	}
	if !start.IsZero() {
		q.StartMS = start.UnixMilli()
	}
	if !end.IsZero() {
		q.EndMS = end.UnixMilli()
	}
	page, err := a.cfg.Store.SearchMessages(ctx, q)
	if err != nil {
		return model.MessagePage{}, mapStoreErr(err)
	}
	return model.MessagePage{
		Items:      a.toModelMessages(ctx, page.Items),
		Pagination: toModelPagination(page.Pagination),
	}, nil
}

func (a *App) execMessageEstimate(ctx context.Context, req model.MessageEstimateQuery) (model.MessageEstimate, error) {
	if req.SubsessionID != "" {
		return model.MessageEstimate{}, merrors.ErrNotFound.New("Subsessions are not supported by Douyin.")
	}
	est, err := a.cfg.Store.EstimateMessages(ctx, store.EstimateQuery{
		SessionID: req.SessionID,
		Start:     req.Start,
		End:       req.End,
		G:         req.G,
	})
	if err != nil {
		if errors.Is(err, store.ErrCoverageIncomplete) {
			return model.MessageEstimate{}, morningchannel.Unavailable("Local message history does not fully cover requested estimate range; backfill or retry later.")
		}
		return model.MessageEstimate{}, mapStoreErr(err)
	}
	return toModelEstimate(est), nil
}

func (a *App) handleSyncPull(ctx context.Context, call *morningchannel.Call) error {
	var req model.SyncPull
	if len(call.Arguments) > 0 {
		if err := json.Unmarshal(call.Arguments, &req); err != nil {
			return merrors.ErrInvalidArgument.New("Invalid sync.pull arguments.")
		}
	}
	snap, err := a.cfg.Store.ReadDirectorySnapshot(ctx)
	if err != nil {
		return err
	}
	if snap.Seq < 1 {
		snap.Seq = 1
	}

	userMap := make(map[string]*store.User, len(snap.Contacts))
	for i := range snap.Contacts {
		userMap[snap.Contacts[i].UID] = &snap.Contacts[i]
	}

	stream, err := call.SSE()
	if err != nil {
		return err
	}
	if err := stream.Event("sync.header", model.SyncHeader{Seq: snap.Seq}); err != nil {
		return err
	}
	for _, u := range snap.Contacts {
		if err := stream.Event("sync.contact", toModelContact(u)); err != nil {
			return err
		}
	}
	memberRefs := 0
	lookup := func(uid string) *store.User { return userMap[uid] }
	for _, g := range snap.Groups {
		mg := toModelGroup(g, lookup)
		memberRefs += len(mg.Members)
		if err := stream.Event("sync.group", mg); err != nil {
			return err
		}
	}
	return stream.Event("sync.trailer", model.SyncTrailer{
		Seq:        snap.Seq,
		Contacts:   len(snap.Contacts),
		Groups:     len(snap.Groups),
		MemberRefs: memberRefs,
	})
}

func (a *App) execContactGet(ctx context.Context, req model.ContactGet) (model.Contact, error) {
	u, err := a.cfg.Store.GetUser(ctx, req.ContactID)
	if errors.Is(err, store.ErrNotFound) && a.cfg.Sync != nil && !a.isAuthBlocked(ctx) {
		if secUID, serr := a.cfg.Store.FindSecUIDByUID(ctx, req.ContactID); serr == nil && secUID != "" {
			if fetched, ferr := a.cfg.Sync.EnsureUserBySecUID(ctx, req.ContactID, secUID); ferr == nil && fetched != nil {
				u, err = fetched, nil
			}
		}
	}
	if err != nil {
		return model.Contact{}, err
	}
	return toModelContact(*u), nil
}

func (a *App) execGroupGet(ctx context.Context, req model.GroupGet) (groupDetailsWire, error) {
	conv, err := a.cfg.Store.GetConversation(ctx, req.GroupID)
	if err != nil {
		return groupDetailsWire{}, mapStoreErr(err)
	}
	if conv.ConvType != 2 {
		return groupDetailsWire{}, merrors.ErrNotFound.New("Group not found.")
	}
	mg := toModelGroup(*conv, func(uid string) *store.User {
		u, _ := a.cfg.Store.GetUser(ctx, uid)
		return u
	})
	return toGroupDetailsWire(mg), nil
}

func (a *App) execFileResolve(ctx context.Context, req model.FileResolveRequest) (model.FileResolveResponse, error) {
	if a.cfg.Media == nil {
		items := make([]model.FileResolveItem, 0, len(req.Refs))
		for _, r := range req.Refs {
			items = append(items, model.FileResolveItem{Ref: r, Error: model.FileErrorNotFound})
		}
		return model.FileResolveResponse{Items: items}, nil
	}
	return a.cfg.Media.ResolveFiles(ctx, req), nil
}

func (a *App) handleMessageSend(ctx context.Context, call *morningchannel.Call) error {
	var req model.SendRequest
	if err := json.Unmarshal(call.Arguments, &req); err != nil {
		return merrors.ErrInvalidArgument.New("Invalid message.send arguments.")
	}
	if a.cfg.Sync == nil {
		return morningchannel.Unavailable("Sync engine is not configured.")
	}
	var cacheWarnings []string
	persisted, err := a.cfg.Sync.SendMessageWithOptions(ctx, req, synceng.SendOptions{
		OpenAttachment: a.openAttachmentBytes,
		CacheMedia:     a.cacheOutboundMedia,
		OnCacheWarning: func(fileID string, cerr error) {
			msg := sanitizeToolErrorMessage(cerr.Error())
			if msg == "" {
				msg = "cache write failed"
			}
			cacheWarnings = append(cacheWarnings, fmt.Sprintf("local media cache seed failed for %s: %s", fileID, msg))
		},
	})
	sent := a.toModelMessages(ctx, persisted)
	res := model.SendResult{Messages: sent}
	if len(cacheWarnings) > 0 {
		if b, merr := json.Marshal(map[string]any{
			"cacheSeeded": false,
			"warnings":    cacheWarnings,
		}); merr == nil {
			res.Data = jsontext.Value(b)
		}
	}
	if err != nil {
		mapped := mapSyncErr(err)
		// M3: Preserve already-delivered messages on partial failure or post-send persist error
		// so morning Outbox records known server IDs instead of treating the call as pre-send rejection.
		if len(sent) > 0 {
			return call.Fail(mapped, res)
		}
		return mapped
	}
	return call.Sent(res)
}

func (a *App) openAttachmentBytes(ctx context.Context, rawURL string) ([]byte, string, error) {
	openCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		openCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	rc, mimeType, err := a.svc.OpenFile(openCtx, rawURL, a.openLocalMediaFile)
	if err != nil {
		return nil, "", err
	}
	defer rc.Close()

	data, rerr := io.ReadAll(io.LimitReader(rc, douyin.MaxUploadBytes+1))
	if rerr != nil {
		return nil, "", rerr
	}
	if int64(len(data)) > douyin.MaxUploadBytes {
		return nil, "", fmt.Errorf("%w: attachment exceeds 50 MiB limit", store.ErrInvalidArgument)
	}
	if len(data) == 0 {
		return nil, "", fmt.Errorf("%w: attachment is empty", store.ErrInvalidArgument)
	}
	return data, mimeType, nil
}

func (a *App) openLocalMediaFile(ctx context.Context, rawPath string) (io.ReadCloser, string, error) {
	if a.cfg.Media == nil {
		return nil, "", morningchannel.ErrFileNotFound
	}
	ref, err := mediaref.Parse("media://" + rawPath)
	if err != nil {
		return nil, "", morningchannel.ErrFileNotFound
	}
	f, mimeType, err := a.cfg.Media.OpenLocalFile(ctx, ref.FileID)
	if err != nil {
		switch {
		case errors.Is(err, media.ErrNotFound):
			return nil, "", morningchannel.ErrFileNotFound
		case errors.Is(err, media.ErrAuthRequired):
			return nil, "", douyin.ErrAuthExpired
		case errors.Is(err, media.ErrExpired):
			return nil, "", merrors.ErrNotFound.New("Media asset expired.")
		case errors.Is(err, media.ErrSSRFBlocked):
			return nil, "", merrors.ErrPermissionDenied.New("Media URL blocked by security policy.")
		default:
			// M5: Never propagate raw transport/CDN URLs from local media fetch into tool error responses.
			return nil, "", morningchannel.Unavailable("Failed to load local media attachment.")
		}
	}
	return f, mimeType, nil
}

func (a *App) cacheOutboundMedia(ctx context.Context, fileID, ext, mimeType string, data []byte) error {
	if a.cfg.Media == nil {
		return nil
	}
	return a.cfg.Media.CacheLocalBytes(ctx, fileID, ext, mimeType, data)
}

// --- helpers ---

func (a *App) syncStatus(ctx context.Context) synceng.StatusSnapshot {
	if a.cfg.Sync != nil {
		return a.cfg.Sync.Status(ctx)
	}
	return synceng.StatusSnapshot{AuthState: synceng.StateUnconfigured}
}

func (a *App) toModelMessages(ctx context.Context, msgs []store.Message) []model.Message {
	selfUID := a.currentSelfUID(ctx)
	convCache := make(map[string]*store.Conversation)
	userCache := make(map[string]*store.User)
	out := make([]model.Message, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, a.toModelMessage(ctx, m, selfUID, convCache, userCache))
	}
	return out
}

func (a *App) currentSelfUID(ctx context.Context) string {
	if meta, err := a.cfg.Store.GetAccountMeta(ctx); err == nil && meta != nil {
		return meta.BoundUID
	}
	return ""
}

func (a *App) isAuthBlocked(ctx context.Context) bool {
	if a.cfg.Sync == nil {
		return true
	}
	st := a.cfg.Sync.Status(ctx).AuthState
	return st == synceng.StateAuthExpired || st == synceng.StateUnconfigured
}

func mapStoreErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotFound):
		return merrors.ErrNotFound.New(err.Error())
	case errors.Is(err, store.ErrInvalidArgument):
		return merrors.ErrInvalidArgument.New(err.Error())
	case errors.Is(err, store.ErrAccountMismatch):
		return merrors.ErrConflict.New(err.Error())
	case errors.Is(err, store.ErrCoverageIncomplete):
		return morningchannel.Unavailable(err.Error())
	default:
		return merrors.ErrInternal.Wrap(err, "Storage error.")
	}
}

var (
	toolErrURLRe          = regexp.MustCompile(`(?i)(?:https?|wss?)://[^\s"'<>()]+`)
	toolErrCookieHeaderRe = regexp.MustCompile(`(?i)\bCookie\s*:\s*[^\r\n]+`)
	toolErrAuthHeaderRe   = regexp.MustCompile(`(?i)\bAuthorization\s*:\s*[^\r\n,;]+`)
	toolErrSecretRe       = regexp.MustCompile(`(?i)\b(sessionid|sid_tt|sid_guard|uid_tt|cookie|authorization|token|skey|x-signature|signature|sig|a_bogus|mstoken|access_key)\s*[:=]\s*(?:"[^"]*"|'[^']*'|[^\s,;)"'&]+)`)
)

func sanitizeToolErrorMessage(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	s = toolErrURLRe.ReplaceAllString(s, "<redacted-url>")
	s = toolErrCookieHeaderRe.ReplaceAllString(s, "Cookie: <redacted>")
	s = toolErrAuthHeaderRe.ReplaceAllString(s, "Authorization: <redacted>")
	s = toolErrSecretRe.ReplaceAllString(s, "<redacted>")
	s = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s)
	return strings.Join(strings.Fields(s), " ")
}

func mapSyncErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, douyin.ErrAuthExpired), errors.Is(err, auth.ErrNotConfigured):
		return morningchannel.ActionRequired("Douyin credentials expired or not configured; please update Cookie in admin settings.")
	case errors.Is(err, auth.ErrAccountMismatch):
		return merrors.ErrConflict.New("Douyin account mismatch; please verify bound account credentials.")
	case errors.Is(err, douyin.ErrSendRejected):
		return merrors.ErrPermissionDenied.New(sanitizeToolErrorMessage(err.Error()))
	case errors.Is(err, store.ErrNotFound), errors.Is(err, merrors.ErrNotFound):
		return merrors.ErrNotFound.New(sanitizeToolErrorMessage(err.Error()))
	case errors.Is(err, store.ErrInvalidArgument), errors.Is(err, merrors.ErrInvalidArgument):
		return merrors.ErrInvalidArgument.New(sanitizeToolErrorMessage(err.Error()))
	case errors.Is(err, merrors.ErrUnavailable):
		return morningchannel.Unavailable(sanitizeToolErrorMessage(err.Error()))
	case errors.Is(err, douyin.ErrDegraded):
		return morningchannel.Unavailable("Douyin upstream is temporarily degraded; retry shortly.")
	default:
		msg := sanitizeToolErrorMessage(err.Error())
		if msg == "" {
			msg = "Sync failed."
		}
		return morningchannel.Unavailable(msg)
	}
}
