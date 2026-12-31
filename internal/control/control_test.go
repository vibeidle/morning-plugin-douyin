package control

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

type fakeHandler struct {
	addErr     error
	lastRaw    string
	clearCount int
	syncAcct   string
	status     StatusResponse
	doc        DoctorResponse
}

func (f *fakeHandler) Status(_ context.Context) (*StatusResponse, error) {
	cp := f.status
	return &cp, nil
}

func (f *fakeHandler) Doctor(_ context.Context) (*DoctorResponse, error) {
	cp := f.doc
	return &cp, nil
}

func (f *fakeHandler) AddAccount(_ context.Context, req AccountAddRequest) (*AccountAddResponse, error) {
	f.lastRaw = req.Raw
	if f.addErr != nil {
		return nil, f.addErr
	}
	rem := 59.5
	return &AccountAddResponse{
		OK:      true,
		Created: true,
		Account: AccountSummary{
			ID:            "dy_1001",
			UID:           "1001",
			Nickname:      "Tester",
			Label:         req.Label,
			DisplayName:   "Tester",
			Enabled:       true,
			Running:       true,
			AuthState:     synceng.StateReady,
			ExpiresAt:     "2027-02-25T00:00:00Z",
			RemainingDays: &rem,
		},
	}, nil
}

func (f *fakeHandler) UpdateAccount(_ context.Context, req AccountUpdateRequest) (*AccountUpdateResponse, error) {
	return &AccountUpdateResponse{
		OK: true,
		Account: AccountSummary{
			ID:          req.AccountID,
			Label:       req.Label,
			DisplayName: req.Label,
			Enabled:     true,
			AuthState:   synceng.StateReady,
		},
	}, nil
}

func (f *fakeHandler) StartAccount(_ context.Context, accountID string) (*AccountActionResponse, error) {
	return &AccountActionResponse{OK: true, Account: AccountSummary{ID: accountID, Enabled: true, Running: true, AuthState: synceng.StateReady}}, nil
}

func (f *fakeHandler) StopAccount(_ context.Context, accountID string) (*AccountActionResponse, error) {
	return &AccountActionResponse{OK: true, Account: AccountSummary{ID: accountID, Enabled: false, Running: false, AuthState: synceng.StateReady}}, nil
}

func (f *fakeHandler) RestartAccount(_ context.Context, accountID string) (*AccountActionResponse, error) {
	return &AccountActionResponse{OK: true, Account: AccountSummary{ID: accountID, Enabled: true, Running: true, AuthState: synceng.StateReady}}, nil
}

func (f *fakeHandler) SyncAccounts(_ context.Context, req AccountSyncRequest) (*AccountSyncResponse, error) {
	f.syncAcct = req.AccountID
	return &AccountSyncResponse{
		OK: true,
		Results: []AccountSyncResult{{
			AccountID:           req.AccountID,
			OK:                  true,
			ConversationsSynced: 2,
			MessagesInserted:    5,
		}},
	}, nil
}

func (f *fakeHandler) ClearAccountAuth(_ context.Context, accountID string) (*AccountActionResponse, error) {
	f.clearCount++
	return &AccountActionResponse{OK: true, Account: AccountSummary{ID: accountID, AuthState: synceng.StateUnconfigured}}, nil
}

func (f *fakeHandler) RemoveAccount(_ context.Context, req AccountRemoveRequest) (*AccountRemoveResponse, error) {
	return &AccountRemoveResponse{OK: true, AccountID: req.AccountID, Purged: req.Purge}, nil
}

func (f *fakeHandler) StorageStats(_ context.Context, accountID string) (*StorageStatsResponse, error) {
	return &StorageStatsResponse{
		OK:              true,
		DataDir:         f.doc.DataDir,
		DBBytes:         2048,
		MediaCacheBytes: 4096,
		MediaFileCount:  3,
		TotalBytes:      6144,
		Accounts: []AccountStorageStats{{
			AccountID:       accountID,
			DisplayName:     "Tester",
			DBBytes:         2048,
			MediaCacheBytes: 4096,
			MediaFileCount:  3,
			TotalBytes:      6144,
		}},
	}, nil
}

func (f *fakeHandler) StorageClean(_ context.Context, req StorageCleanRequest) (*StorageCleanResponse, error) {
	return &StorageCleanResponse{
		OK:           true,
		Target:       req.Target,
		FilesRemoved: 3,
		BytesFreed:   4096,
		Accounts: []AccountStorageCleanResult{{
			AccountID:    req.AccountID,
			FilesRemoved: 3,
			BytesFreed:   4096,
		}},
	}, nil
}

func TestControlServerAndClient_RoundTrip_0600_AndZeroSecretLeak(t *testing.T) {
	dir, err := os.MkdirTemp("", "dyctl-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	acct := AccountSummary{
		ID:          "dy_1001",
		UID:         "1001",
		DisplayName: "Tester",
		Enabled:     true,
		Running:     true,
		Online:      true,
		AuthState:   synceng.StateReady,
		DBStats:     store.DBStats{Conversations: 2, Messages: 10, MediaCacheBytes: 4096},
	}
	h := &fakeHandler{
		status: StatusResponse{
			OK:                     true,
			DataDir:                dir,
			ControlSock:            SocketPath(dir),
			ServiceRunning:         true,
			ControlSocketReachable: true,
			TotalAccounts:          1,
			OnlineAccounts:         1,
			TotalConversations:     2,
			TotalMessages:          10,
			TotalMediaCacheBytes:   4096,
			Accounts:               []AccountSummary{acct},
		},
		doc: DoctorResponse{
			OK:                     true,
			Overall:                "ok",
			DataDir:                dir,
			ControlSock:            SocketPath(dir),
			ServiceRunning:         true,
			ControlSocketReachable: true,
			Checks:                 []DoctorCheck{{ID: "service", Name: "服务状态", Status: "ok", Summary: "运行中"}},
			Accounts:               []AccountSummary{acct},
		},
	}

	srv, err := StartServer(context.Background(), dir, h)
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	defer srv.Close()

	st, err := os.Stat(SocketPath(dir))
	if err != nil {
		t.Fatalf("stat control.sock: %v", err)
	}
	if perm := st.Mode().Perm(); perm != 0o600 {
		t.Fatalf("control.sock perm = %o, want 0600", perm)
	}

	cli := NewClient(dir)
	ctx := context.Background()

	// Status & Doctor round-trip
	stat, err := cli.Status(ctx)
	if err != nil || !stat.ServiceRunning || stat.TotalAccounts != 1 || stat.TotalMessages != 10 {
		t.Fatalf("Status failed: stat=%+v err=%v", stat, err)
	}
	doc, err := cli.Doctor(ctx)
	if err != nil || doc.Overall != "ok" || !doc.ServiceRunning || !doc.ControlSocketReachable {
		t.Fatalf("Doctor failed: doc=%+v err=%v", doc, err)
	}

	// AddAccount round-trip
	secret := "sessionid=SUPER_SECRET_TOKEN_XYZ; sid_guard=tok%7C1800000000%7C5184000%7CMon"
	addRes, err := cli.AddAccount(ctx, AccountAddRequest{Raw: secret, Label: "主号"})
	if err != nil || !addRes.OK || !addRes.Created || addRes.Account.UID != "1001" {
		t.Fatalf("AddAccount failed: res=%+v err=%v", addRes, err)
	}

	// Error must NEVER echo secret
	h.addErr = &APIError{Status: 409, Code: "account_uid_mismatch", Message: "account mismatch"}
	_, err = cli.AddAccount(ctx, AccountAddRequest{Raw: secret})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "account_uid_mismatch" {
		t.Fatalf("expected APIError account_uid_mismatch, got %v", err)
	}
	if strings.Contains(err.Error(), "SUPER_SECRET_TOKEN_XYZ") {
		t.Fatalf("secret leaked in error: %v", err)
	}

	// Update / Start / Stop / Restart / Sync / ClearAuth / Remove
	if upd, err := cli.UpdateAccount(ctx, AccountUpdateRequest{AccountID: "dy_1001", Label: "工作号", HasLabel: true}); err != nil || upd.Account.Label != "工作号" {
		t.Fatalf("UpdateAccount failed: %+v %v", upd, err)
	}
	if _, err := cli.StopAccount(ctx, "dy_1001"); err != nil {
		t.Fatalf("StopAccount: %v", err)
	}
	if _, err := cli.StartAccount(ctx, "dy_1001"); err != nil {
		t.Fatalf("StartAccount: %v", err)
	}
	if _, err := cli.RestartAccount(ctx, "dy_1001"); err != nil {
		t.Fatalf("RestartAccount: %v", err)
	}
	if sr, err := cli.SyncAccounts(ctx, AccountSyncRequest{AccountID: "dy_1001"}); err != nil || len(sr.Results) != 1 || sr.Results[0].MessagesInserted != 5 {
		t.Fatalf("SyncAccounts failed: %+v %v", sr, err)
	}
	if cr, err := cli.ClearAccountAuth(ctx, "dy_1001"); err != nil || cr.Account.AuthState != synceng.StateUnconfigured || h.clearCount != 1 {
		t.Fatalf("ClearAccountAuth failed: %+v %v", cr, err)
	}
	if rm, err := cli.RemoveAccount(ctx, AccountRemoveRequest{AccountID: "dy_1001", Purge: true}); err != nil || !rm.Purged {
		t.Fatalf("RemoveAccount failed: %+v %v", rm, err)
	}

	// Storage stats & clean
	if ss, err := cli.StorageStats(ctx, "dy_1001"); err != nil || !ss.OK || ss.TotalBytes != 6144 {
		t.Fatalf("StorageStats failed: %+v %v", ss, err)
	}
	if sc, err := cli.StorageClean(ctx, StorageCleanRequest{AccountID: "dy_1001", Target: "media"}); err != nil || sc.FilesRemoved != 3 || sc.BytesFreed != 4096 {
		t.Fatalf("StorageClean failed: %+v %v", sc, err)
	}

	// sun_path validation & missing socket
	if err := ValidateSocketPath(strings.Repeat("/a", MaxUnixSocketPathLen()+5)); err == nil {
		t.Fatalf("expected error for overlong socket path")
	}
	badCli := NewClient(filepath.Join(dir, "missing"))
	if _, err := badCli.Status(ctx); !errors.Is(err, ErrSocketUnavailable) {
		t.Fatalf("expected ErrSocketUnavailable, got %v", err)
	}
}

type blockingAddHandler struct {
	fakeHandler
	started  chan struct{}
	canceled chan struct{}
}

func (b *blockingAddHandler) AddAccount(ctx context.Context, _ AccountAddRequest) (*AccountAddResponse, error) {
	close(b.started)
	<-ctx.Done()
	close(b.canceled)
	return nil, ctx.Err()
}

func TestM1_ControlServer_BaseContextCancelsInFlightRequest(t *testing.T) {
	dir, err := os.MkdirTemp("", "dyctl-m1-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	rootCtx, cancelRoot := context.WithCancel(context.Background())
	h := &blockingAddHandler{
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
	}
	srv, err := StartServer(rootCtx, dir, h)
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}

	cli := NewClient(dir)
	reqDone := make(chan error, 1)
	go func() {
		_, err := cli.AddAccount(context.Background(), AccountAddRequest{Raw: "sessionid=slow"})
		reqDone <- err
	}()

	select {
	case <-h.started:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight AddAccount")
	}

	cancelRoot()
	select {
	case <-h.canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("M1: in-flight control request context was not canceled on rootCtx cancel")
	}
	_ = srv.Close()
	<-reqDone

	if _, err := os.Stat(SocketPath(dir)); !os.IsNotExist(err) {
		t.Fatalf("M1: expected control.sock removed after Close, err=%v", err)
	}
}

func TestControlIPC_HTTPMethodContracts(t *testing.T) {
	ctx := context.Background()
	dataDir, err := os.MkdirTemp("", "ctlw2-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dataDir) })
	srv, err := StartServer(ctx, dataDir, &fakeHandler{})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	defer srv.Close()

	c := NewClient(dataDir)
	assertStatus := func(method, path string, want int) {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, method, "http://control.local"+path, nil)
		resp, err := c.httpClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s %s status=%d want %d", method, path, resp.StatusCode, want)
		}
	}

	for _, path := range []string{"/v1/status", "/v1/doctor", "/v1/storage/stats", "/v1/storage/stats?account=dy_1001"} {
		assertStatus(http.MethodGet, path, http.StatusOK)
		assertStatus(http.MethodPost, path, http.StatusMethodNotAllowed)
	}
	for _, path := range []string{
		"/v1/accounts/add", "/v1/accounts/update", "/v1/accounts/start",
		"/v1/accounts/stop", "/v1/accounts/restart", "/v1/accounts/clear-auth",
		"/v1/accounts/sync", "/v1/accounts/remove", "/v1/storage/clean",
	} {
		assertStatus(http.MethodGet, path, http.StatusMethodNotAllowed)
	}
}
