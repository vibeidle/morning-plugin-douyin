package control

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
	"strings"
	"sync"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
)

const (
	SocketFileName  = "control.sock"
	maxControlBytes = 1 << 20
)

// ErrSocketUnavailable indicates the local control IPC endpoint does not exist or cannot be dialed.
var ErrSocketUnavailable = errors.New("control: ipc unavailable")

// APIError is a structured, secret-free JSON error returned by control IPC endpoints.
type APIError struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"error"`
	Hint    string `json:"hint,omitempty"`
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// AccountSummary is the redacted multi-account status summary shared across status, doctor, and account commands.
type AccountSummary struct {
	ID             string        `json:"id"`
	UID            string        `json:"uid,omitempty"`
	SecUID         string        `json:"secUid,omitempty"`
	Nickname       string        `json:"nickname,omitempty"`
	UniqueID       string        `json:"uniqueId,omitempty"`
	Label          string        `json:"label,omitempty"`
	DisplayName    string        `json:"displayName"`
	Enabled        bool          `json:"enabled"`
	Running        bool          `json:"running"`
	Online         bool          `json:"online"`
	ChannelID      string        `json:"channelId,omitempty"`
	AuthState      string        `json:"authState"`
	ExpiresAt      string        `json:"expiresAt,omitempty"`
	RemainingDays  *float64      `json:"remainingDays,omitempty"`
	LastSyncAt     string        `json:"lastSyncAt,omitempty"`
	LastError      string        `json:"lastError,omitempty"`
	MediaFiles     int64         `json:"mediaFiles"`
	StatsAvailable bool          `json:"statsAvailable"`
	DBStats        store.DBStats `json:"dbStats"`
}

// StatusResponse is the JSON response for `douyin-engine ctl status --json`.
type StatusResponse struct {
	OK                     bool             `json:"ok"`
	Version                string           `json:"version"`
	DataDir                string           `json:"dataDir"`
	ControlSock            string           `json:"controlSock"`
	ServiceRunning         bool             `json:"serviceRunning"`
	ControlSocketReachable bool             `json:"controlSocketReachable"`
	ProxySummary           string           `json:"proxySummary"`
	TotalAccounts          int              `json:"totalAccounts"`
	OnlineAccounts         int              `json:"onlineAccounts"`
	TotalConversations     int64            `json:"totalConversations"`
	TotalMessages          int64            `json:"totalMessages"`
	TotalMediaCacheBytes   int64            `json:"totalMediaCacheBytes"`
	TotalMediaFiles        int64            `json:"totalMediaFiles"`
	StorageStatsAvailable  bool             `json:"storageStatsAvailable"`
	Accounts               []AccountSummary `json:"accounts"`
}

// DoctorCheck is one structured health check item in `ctl doctor --json`.
type DoctorCheck struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Status  string `json:"status"` // "ok" | "warn" | "error"
	Summary string `json:"summary"`
	Detail  string `json:"detail,omitempty"`
}

// DoctorResponse is the JSON response for `douyin-engine ctl doctor --json`.
type DoctorResponse struct {
	OK                     bool             `json:"ok"`
	Overall                string           `json:"overall"` // "ok" | "warn" | "error"
	Version                string           `json:"version"`
	DataDir                string           `json:"dataDir"`
	ControlSock            string           `json:"controlSock"`
	ServiceRunning         bool             `json:"serviceRunning"`
	ControlSocketReachable bool             `json:"controlSocketReachable"`
	ProxySummary           string           `json:"proxySummary"`
	Checks                 []DoctorCheck    `json:"checks"`
	Accounts               []AccountSummary `json:"accounts"`
}

// AccountAddRequest is the IPC payload for `ctl account add`.
type AccountAddRequest struct {
	Raw       string `json:"raw"`
	Label     string `json:"label,omitempty"`
	HasLabel  bool   `json:"hasLabel,omitempty"`
	NoVerify  bool   `json:"noVerify,omitempty"`
	AccountID string `json:"accountId,omitempty"`
}

// AccountAddResponse is the JSON response for `ctl account add --json`.
type AccountAddResponse struct {
	OK       bool           `json:"ok"`
	Created  bool           `json:"created"`
	Account  AccountSummary `json:"account"`
	Warnings []string       `json:"warnings,omitempty"`
}

// AccountUpdateRequest is the IPC payload for `ctl account update`.
type AccountUpdateRequest struct {
	AccountID string `json:"accountId"`
	Label     string `json:"label,omitempty"`
	HasLabel  bool   `json:"hasLabel,omitempty"`
	Raw       string `json:"raw,omitempty"`
	HasRaw    bool   `json:"hasRaw,omitempty"`
	NoVerify  bool   `json:"noVerify,omitempty"`
}

// AccountUpdateResponse is the JSON response for `ctl account update --json`.
type AccountUpdateResponse struct {
	OK      bool           `json:"ok"`
	Account AccountSummary `json:"account"`
}

// AccountActionRequest identifies an account for start/stop/restart/clear-auth.
type AccountActionRequest struct {
	AccountID string `json:"accountId"`
}

// AccountActionResponse is the JSON response for start/stop/restart/clear-auth.
type AccountActionResponse struct {
	OK      bool           `json:"ok"`
	Account AccountSummary `json:"account"`
}

// AccountSyncRequest configures `ctl account sync`.
type AccountSyncRequest struct {
	AccountID   string `json:"accountId,omitempty"`
	SessionID   string `json:"sessionID,omitempty"`
	MaxPages    int    `json:"maxPages,omitempty"`
	RefreshMeta bool   `json:"refreshMeta,omitempty"`
}

// AccountSyncResult summarizes manual sync for one account.
type AccountSyncResult struct {
	AccountID           string `json:"accountId"`
	OK                  bool   `json:"ok"`
	ConversationsSynced int    `json:"conversationsSynced"`
	MessagesInserted    int    `json:"messagesInserted"`
	MessagesUpdated     int    `json:"messagesUpdated"`
	Error               string `json:"error,omitempty"`
}

// AccountSyncResponse is the JSON response for `ctl account sync --json`.
type AccountSyncResponse struct {
	OK      bool                `json:"ok"`
	Results []AccountSyncResult `json:"results"`
}

// AccountRemoveRequest configures `ctl account remove`.
type AccountRemoveRequest struct {
	AccountID string `json:"accountId"`
	Purge     bool   `json:"purge,omitempty"`
}

// AccountRemoveResponse is the JSON response for `ctl account remove --json`.
type AccountRemoveResponse struct {
	OK        bool   `json:"ok"`
	AccountID string `json:"accountId"`
	Purged    bool   `json:"purged"`
}

// AccountStorageStats reports per-account local storage footprint.
type AccountStorageStats struct {
	AccountID       string        `json:"accountId"`
	DisplayName     string        `json:"displayName"`
	DBBytes         int64         `json:"dbBytes"`
	MediaCacheBytes int64         `json:"mediaCacheBytes"`
	MediaFileCount  int64         `json:"mediaFileCount"`
	TotalBytes      int64         `json:"totalBytes"`
	DBStats         store.DBStats `json:"dbStats"`
}

// StorageStatsResponse is the JSON response for `ctl storage stats --json`.
type StorageStatsResponse struct {
	OK              bool                  `json:"ok"`
	DataDir         string                `json:"dataDir"`
	TotalBytes      int64                 `json:"totalBytes"`
	DBBytes         int64                 `json:"dbBytes"`
	MediaCacheBytes int64                 `json:"mediaCacheBytes"`
	MediaFileCount  int64                 `json:"mediaFileCount"`
	Accounts        []AccountStorageStats `json:"accounts"`
}

// StorageCleanRequest configures `ctl storage clean`.
type StorageCleanRequest struct {
	AccountID string `json:"accountId,omitempty"`
	Target    string `json:"target"`
}

// AccountStorageCleanResult summarizes media cache cleanup for one account.
type AccountStorageCleanResult struct {
	AccountID    string `json:"accountId"`
	FilesRemoved int64  `json:"filesRemoved"`
	BytesFreed   int64  `json:"bytesFreed"`
}

// StorageCleanResponse is the JSON response for `ctl storage clean --json`.
type StorageCleanResponse struct {
	OK           bool                        `json:"ok"`
	Target       string                      `json:"target"`
	FilesRemoved int64                       `json:"filesRemoved"`
	BytesFreed   int64                       `json:"bytesFreed"`
	Accounts     []AccountStorageCleanResult `json:"accounts"`
}

// Handler implements the daemon-side multi-account control operations.
type Handler interface {
	Status(ctx context.Context) (*StatusResponse, error)
	Doctor(ctx context.Context) (*DoctorResponse, error)
	AddAccount(ctx context.Context, req AccountAddRequest) (*AccountAddResponse, error)
	UpdateAccount(ctx context.Context, req AccountUpdateRequest) (*AccountUpdateResponse, error)
	StartAccount(ctx context.Context, accountID string) (*AccountActionResponse, error)
	StopAccount(ctx context.Context, accountID string) (*AccountActionResponse, error)
	RestartAccount(ctx context.Context, accountID string) (*AccountActionResponse, error)
	SyncAccounts(ctx context.Context, req AccountSyncRequest) (*AccountSyncResponse, error)
	ClearAccountAuth(ctx context.Context, accountID string) (*AccountActionResponse, error)
	RemoveAccount(ctx context.Context, req AccountRemoveRequest) (*AccountRemoveResponse, error)
	StorageStats(ctx context.Context, accountID string) (*StorageStatsResponse, error)
	StorageClean(ctx context.Context, req StorageCleanRequest) (*StorageCleanResponse, error)
}

// endpoint binds an IPC route's HTTP method, path, query/body codec, and request/response types
// so Server registration and Client invocation stay strictly synchronized.
type endpoint[Req, Res any] struct {
	method       string
	path         string
	optionalBody bool
	encodeQuery  func(Req) string
	decodeQuery  func(*http.Request) Req
}

func (ep endpoint[Req, Res]) register(mux *http.ServeMux, fn func(context.Context, Req) (*Res, error)) {
	mux.HandleFunc(ep.path, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != ep.method {
			writeAPIError(w, &APIError{Status: http.StatusMethodNotAllowed, Code: "method_not_allowed", Message: "method not allowed"})
			return
		}
		var req Req
		if ep.decodeQuery != nil {
			req = ep.decodeQuery(r)
		} else if ep.method == http.MethodPost {
			if ep.optionalBody {
				if r.Body != nil {
					_ = json.NewDecoder(io.LimitReader(r.Body, maxControlBytes)).Decode(&req)
				}
			} else if err := json.NewDecoder(io.LimitReader(r.Body, maxControlBytes)).Decode(&req); err != nil {
				writeAPIError(w, &APIError{Status: http.StatusBadRequest, Code: "invalid_argument", Message: "invalid request body"})
				return
			}
		}
		res, err := fn(r.Context(), req)
		if err != nil {
			writeAPIError(w, ToAPIError(err))
			return
		}
		writeJSON(w, http.StatusOK, res)
	})
}

func (ep endpoint[Req, Res]) call(ctx context.Context, c *Client, req Req) (*Res, error) {
	p := ep.path
	var body any
	if ep.encodeQuery != nil {
		if q := ep.encodeQuery(req); q != "" {
			p += "?" + q
		}
	} else if ep.method == http.MethodPost {
		body = req
	}
	var out Res
	if err := c.doJSON(ctx, ep.method, p, body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

var (
	epStatus           = endpoint[struct{}, StatusResponse]{method: http.MethodGet, path: "/v1/status"}
	epDoctor           = endpoint[struct{}, DoctorResponse]{method: http.MethodGet, path: "/v1/doctor"}
	epAccountAdd       = endpoint[AccountAddRequest, AccountAddResponse]{method: http.MethodPost, path: "/v1/accounts/add"}
	epAccountUpdate    = endpoint[AccountUpdateRequest, AccountUpdateResponse]{method: http.MethodPost, path: "/v1/accounts/update"}
	epAccountStart     = endpoint[AccountActionRequest, AccountActionResponse]{method: http.MethodPost, path: "/v1/accounts/start"}
	epAccountStop      = endpoint[AccountActionRequest, AccountActionResponse]{method: http.MethodPost, path: "/v1/accounts/stop"}
	epAccountRestart   = endpoint[AccountActionRequest, AccountActionResponse]{method: http.MethodPost, path: "/v1/accounts/restart"}
	epAccountClearAuth = endpoint[AccountActionRequest, AccountActionResponse]{method: http.MethodPost, path: "/v1/accounts/clear-auth"}
	epAccountSync      = endpoint[AccountSyncRequest, AccountSyncResponse]{method: http.MethodPost, path: "/v1/accounts/sync", optionalBody: true}
	epAccountRemove    = endpoint[AccountRemoveRequest, AccountRemoveResponse]{method: http.MethodPost, path: "/v1/accounts/remove"}
	epStorageStats     = endpoint[string, StorageStatsResponse]{
		method: http.MethodGet,
		path:   "/v1/storage/stats",
		encodeQuery: func(accountID string) string {
			if accountID == "" {
				return ""
			}
			return "account=" + url.QueryEscape(accountID)
		},
		decodeQuery: func(r *http.Request) string {
			return strings.TrimSpace(r.URL.Query().Get("account"))
		},
	}
	epStorageClean = endpoint[StorageCleanRequest, StorageCleanResponse]{method: http.MethodPost, path: "/v1/storage/clean", optionalBody: true}
)

// Server serves JSON control endpoints over a local Unix socket (0600) or Windows Named Pipe.
type Server struct {
	sockPath string
	ln       net.Listener
	httpSrv  *http.Server

	closeOnce sync.Once
	done      chan struct{}
}

// StartServer binds the platform control IPC endpoint and serves multi-account control endpoints.
// In-flight request contexts derive from ctx via http.Server.BaseContext so daemon shutdown
// cancels blocked IPC handlers promptly within the supervision budget.
func StartServer(ctx context.Context, dataDir string, h Handler) (*Server, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if h == nil {
		return nil, errors.New("control: handler is required")
	}
	if err := auth.EnsureDataDir(dataDir); err != nil {
		return nil, err
	}
	sockPath := SocketPath(dataDir)
	ln, err := listenControl(sockPath)
	if err != nil {
		return nil, err
	}

	action := func(fn func(context.Context, string) (*AccountActionResponse, error)) func(context.Context, AccountActionRequest) (*AccountActionResponse, error) {
		return func(ctx context.Context, req AccountActionRequest) (*AccountActionResponse, error) {
			return fn(ctx, strings.TrimSpace(req.AccountID))
		}
	}

	mux := http.NewServeMux()
	epStatus.register(mux, func(ctx context.Context, _ struct{}) (*StatusResponse, error) { return h.Status(ctx) })
	epDoctor.register(mux, func(ctx context.Context, _ struct{}) (*DoctorResponse, error) { return h.Doctor(ctx) })
	epAccountAdd.register(mux, h.AddAccount)
	epAccountUpdate.register(mux, h.UpdateAccount)
	epAccountStart.register(mux, action(h.StartAccount))
	epAccountStop.register(mux, action(h.StopAccount))
	epAccountRestart.register(mux, action(h.RestartAccount))
	epAccountClearAuth.register(mux, action(h.ClearAccountAuth))
	epAccountSync.register(mux, h.SyncAccounts)
	epAccountRemove.register(mux, h.RemoveAccount)
	epStorageStats.register(mux, h.StorageStats)
	epStorageClean.register(mux, h.StorageClean)

	srv := &Server{
		sockPath: sockPath,
		ln:       ln,
		httpSrv: &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			BaseContext:       func(net.Listener) context.Context { return ctx },
		},
		done: make(chan struct{}),
	}

	go func() {
		defer close(srv.done)
		_ = srv.httpSrv.Serve(ln)
	}()
	return srv, nil
}

// Close shuts down the control server within a tight <=1s grace window and cleans up the IPC endpoint.
func (s *Server) Close() error {
	var err error
	s.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
		defer cancel()
		err = s.httpSrv.Shutdown(ctx)
		if err != nil {
			_ = s.httpSrv.Close()
		}
		_ = s.ln.Close()
		<-s.done
		cleanupControl(s.sockPath)
	})
	return err
}

// Client invokes a running daemon instance over local control IPC.
type Client struct {
	sockPath   string
	httpClient *http.Client
}

// NewClient creates a local control IPC client for dataDir.
func NewClient(dataDir string) *Client {
	sockPath := SocketPath(dataDir)
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialControl(ctx, sockPath)
		},
		DisableKeepAlives: true,
	}
	return &Client{
		sockPath: sockPath,
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   60 * time.Second,
		},
	}
}

var _ Handler = (*Client)(nil)

func (c *Client) Status(ctx context.Context) (*StatusResponse, error) {
	return epStatus.call(ctx, c, struct{}{})
}
func (c *Client) Doctor(ctx context.Context) (*DoctorResponse, error) {
	return epDoctor.call(ctx, c, struct{}{})
}
func (c *Client) AddAccount(ctx context.Context, req AccountAddRequest) (*AccountAddResponse, error) {
	return epAccountAdd.call(ctx, c, req)
}
func (c *Client) UpdateAccount(ctx context.Context, req AccountUpdateRequest) (*AccountUpdateResponse, error) {
	return epAccountUpdate.call(ctx, c, req)
}
func (c *Client) StartAccount(ctx context.Context, accountID string) (*AccountActionResponse, error) {
	return epAccountStart.call(ctx, c, AccountActionRequest{AccountID: accountID})
}
func (c *Client) StopAccount(ctx context.Context, accountID string) (*AccountActionResponse, error) {
	return epAccountStop.call(ctx, c, AccountActionRequest{AccountID: accountID})
}
func (c *Client) RestartAccount(ctx context.Context, accountID string) (*AccountActionResponse, error) {
	return epAccountRestart.call(ctx, c, AccountActionRequest{AccountID: accountID})
}
func (c *Client) SyncAccounts(ctx context.Context, req AccountSyncRequest) (*AccountSyncResponse, error) {
	return epAccountSync.call(ctx, c, req)
}
func (c *Client) ClearAccountAuth(ctx context.Context, accountID string) (*AccountActionResponse, error) {
	return epAccountClearAuth.call(ctx, c, AccountActionRequest{AccountID: accountID})
}
func (c *Client) RemoveAccount(ctx context.Context, req AccountRemoveRequest) (*AccountRemoveResponse, error) {
	return epAccountRemove.call(ctx, c, req)
}
func (c *Client) StorageStats(ctx context.Context, accountID string) (*StorageStatsResponse, error) {
	return epStorageStats.call(ctx, c, accountID)
}
func (c *Client) StorageClean(ctx context.Context, req StorageCleanRequest) (*StorageCleanResponse, error) {
	return epStorageClean.call(ctx, c, req)
}

func (c *Client) doJSON(ctx context.Context, method, reqPath string, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://control.local"+reqPath, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return fmt.Errorf("%w: %v", ErrSocketUnavailable, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxControlBytes))
	if err != nil {
		return err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var apiErr APIError
		if json.Unmarshal(respBytes, &apiErr) == nil && (apiErr.Code != "" || apiErr.Message != "") {
			apiErr.Status = resp.StatusCode
			return &apiErr
		}
		return &APIError{
			Status:  resp.StatusCode,
			Code:    "control_error",
			Message: fmt.Sprintf("control server returned HTTP %d", resp.StatusCode),
		}
	}

	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("control: decode response: %w", err)
		}
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeAPIError(w http.ResponseWriter, err *APIError) {
	status := err.Status
	if status == 0 {
		status = http.StatusInternalServerError
	}
	writeJSON(w, status, err)
}

// ToAPIError maps domain errors into structured, secret-free APIError responses.
func ToAPIError(err error) *APIError {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr
	}
	switch {
	case errors.Is(err, accounts.ErrAccountNotFound):
		return &APIError{
			Status:  http.StatusNotFound,
			Code:    "account_not_found",
			Message: "未找到指定的抖音账号。",
		}
	case errors.Is(err, accounts.ErrInvalidAccountID):
		return &APIError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_argument",
			Message: "无效的账号 ID 格式。",
		}
	case errors.Is(err, auth.ErrAccountMismatch), errors.Is(err, store.ErrAccountMismatch):
		return &APIError{
			Status:  http.StatusConflict,
			Code:    "account_uid_mismatch",
			Message: "登录凭据对应的抖音账号与目标账号不一致。",
		}
	case errors.Is(err, auth.ErrInvalidInput), errors.Is(err, auth.ErrMissingSessionID):
		return &APIError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_argument",
			Message: "无效的登录信息：缺少有效 sessionid 或格式无法解析。",
		}
	case errors.Is(err, douyin.ErrAuthExpired):
		return &APIError{
			Status:  http.StatusUnauthorized,
			Code:    "auth_expired",
			Message: "登录状态已失效或未登录，请重新复制有效登录信息。",
		}
	case errors.Is(err, auth.ErrNotConfigured):
		return &APIError{
			Status:  http.StatusServiceUnavailable,
			Code:    "channel.action_required",
			Message: "尚未配置该账号的登录凭据。",
		}
	case errors.Is(err, auth.ErrServiceUnreachable), errors.Is(err, auth.ErrDaemonLockHeld):
		return &APIError{
			Status:  http.StatusServiceUnavailable,
			Code:    "service_unreachable",
			Message: "服务正在运行但控制通道不可达，禁止离线操作。",
		}
	case errors.Is(err, douyin.ErrDegraded):
		return &APIError{
			Status:  http.StatusServiceUnavailable,
			Code:    "unavailable",
			Message: "抖音上游服务暂时不可用或限流，请稍后重试。",
		}
	default:
		return &APIError{
			Status:  http.StatusInternalServerError,
			Code:    "internal",
			Message: err.Error(),
		}
	}
}
