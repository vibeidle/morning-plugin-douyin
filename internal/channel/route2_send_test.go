package channel

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/channel/model"
	"github.com/vibeidle/morning/pkg/id"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

func setupRoute2App(t *testing.T, withAuth bool) (*App, *store.Store, *stubSyncClient, *synceng.Engine) {
	t.Helper()
	ctx := context.Background()
	st, err := store.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self", SecUID: "sec_1001"})
	_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{
		{
			ConvID:       "0:1:1001:2002",
			ShortID:      778899,
			ConvType:     1,
			PeerUID:      "2002",
			MetaSyncedAt: time.Now().UnixMilli(),
		},
	})

	stub := &stubSyncClient{}
	authMgr := auth.NewManager(t.TempDir())
	t.Cleanup(func() { _ = authMgr.Close() })
	if withAuth {
		if _, err := authMgr.SavePrepared(ctx, map[string]string{"sessionid": "synth_session_123", "ttwid": "synth_ttwid"}, "", nil); err != nil {
			t.Fatal(err)
		}
	}

	eng := synceng.NewEngine(synceng.Config{
		Store:  st,
		Client: stub,
		Auth:   authMgr,
	})
	app, err := New(Config{
		MorningURL: "http://127.0.0.1:19999",
		Key:        "test-key",
		StateDir:   t.TempDir(),
		DataDir:    t.TempDir(),
		Store:      st,
		Sync:       eng,
	})
	if err != nil {
		t.Fatal(err)
	}
	return app, st, stub, eng
}

func TestChannel_MessageSend_JSON_SSE_AndErrorMappings(t *testing.T) {
	app, _, stub, _ := setupRoute2App(t, true)
	h := app.Service()

	// 1. JSON mode (stream: false)
	code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents": []map[string]any{
			{"type": "text", "content": "hello one"},
			{"type": "text", "content": "hello two"},
		},
	})
	if code != http.StatusOK {
		t.Fatalf("message.send JSON status=%d body=%+v", code, resp)
	}
	data, _ := resp["data"].(map[string]any)
	msgs, _ := data["messages"].([]any)
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages in SendResult, got %+v", resp)
	}
	m0 := msgs[0].(map[string]any)
	if m0["content"] != "hello one" || m0["isSelf"] != true || m0["sessionID"] != "0:1:1001:2002" {
		t.Fatalf("unexpected sent msg[0]: %+v", m0)
	}

	// 2. SSE mode (stream: true) -> must emit `event: sent` followed by `event: done`.
	rawBody, _ := json.Marshal(map[string]any{
		"callID": id.NewTypeID("call"),
		"name":   model.ToolMessageSend,
		"arguments": map[string]any{
			"sessionID": "0:1:1001:2002",
			"contents":  []map[string]any{{"type": "text", "content": "streamed hello"}},
		},
		"stream": true,
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(rawBody))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("message.send SSE status=%d body=%s", rec.Code, rec.Body.String())
	}
	sse := rec.Body.String()
	if !strings.Contains(sse, "event: sent") || !strings.Contains(sse, "streamed hello") || !strings.Contains(sse, "event: done") {
		t.Fatalf("expected SSE sent+done frames, got:\n%s", sse)
	}

	// 3. Error mappings
	// Invalid argument (unsupported non-text block) -> 400
	code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents":  []map[string]any{{"type": "image", "content": "img"}},
	})
	if code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported block type, got %d body=%+v", code, resp)
	}

	// Invalid argument (non-empty options) -> 400
	code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents":  []map[string]any{{"type": "text", "content": "hi"}},
		"options":   map[string]any{"silent": true},
	})
	if code != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-empty options, got %d body=%+v", code, resp)
	}

	// Unknown session -> 404
	code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:999999",
		"contents":  []map[string]any{{"type": "text", "content": "hi"}},
	})
	if code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown session, got %d body=%+v", code, resp)
	}

	// SendRejectedError -> 403 permission denied
	stub.mu.Lock()
	stub.sendErr = &douyin.SendRejectedError{Status: 2, CheckCode: 10042, Detail: "denied"}
	stub.mu.Unlock()
	code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents":  []map[string]any{{"type": "text", "content": "hi"}},
	})
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 for SendRejectedError, got %d body=%+v", code, resp)
	}

	// Degraded -> 503 unavailable
	stub.mu.Lock()
	stub.sendErr = douyin.ErrDegraded
	stub.mu.Unlock()
	code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents":  []map[string]any{{"type": "text", "content": "hi"}},
	})
	if code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for ErrDegraded, got %d body=%+v", code, resp)
	}

	// Non-core SendMessage 403 while ProfileSelf is healthy (Opus R3 G1) -> 503 common.unavailable, channel stays ready!
	stub.mu.Lock()
	stub.sendErr = douyin.ErrAuthExpired
	stub.err = nil
	stub.mu.Unlock()
	code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents":  []map[string]any{{"type": "text", "content": "hi"}},
	})
	if code != http.StatusServiceUnavailable || strings.Contains(mustJSON(resp), "channel.action_required") {
		t.Fatalf("G1: expected 503 common.unavailable (not action_required) when only send 403s, got %d body=%+v", code, resp)
	}

	// Confirmed auth expired (both send and ProfileSelf return ErrAuthExpired) -> 503 channel.action_required
	stub.mu.Lock()
	stub.sendErr = douyin.ErrAuthExpired
	stub.err = douyin.ErrAuthExpired
	stub.mu.Unlock()
	code, resp = callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents":  []map[string]any{{"type": "text", "content": "hi"}},
	})
	if code != http.StatusServiceUnavailable || !strings.Contains(mustJSON(resp), "channel.action_required") {
		t.Fatalf("expected 503 channel.action_required for confirmed ErrAuthExpired, got %d body=%+v", code, resp)
	}
}

func TestChannel_Route2ReadOnlyTools_AndSkill(t *testing.T) {
	app, _, stub, _ := setupRoute2App(t, true)
	h := app.Service()

	// Verify all 5 new read-only tools + message.send appear in /tools with expected flags.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/tools", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /tools status=%d", rec.Code)
	}
	var toolList struct {
		Data struct {
			Items []model.ToolSpec `json:"items"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &toolList); err != nil {
		t.Fatalf("decode /tools: %v", err)
	}
	byName := make(map[string]model.ToolSpec, len(toolList.Data.Items))
	for _, ts := range toolList.Data.Items {
		byName[ts.Name] = ts
	}
	if _, ok := byName[model.ToolMessageSend]; !ok {
		t.Fatalf("message.send missing from /tools")
	}
	for _, name := range []string{"notice.list", "history.list", "watchlater.list", "creator.works", "creator.overview"} {
		ts, ok := byName[name]
		if !ok {
			t.Fatalf("missing tool %q in /tools", name)
		}
		if !ts.ReadOnly {
			t.Fatalf("tool %q must declare ReadOnly=true", name)
		}
	}

	// Invoke all 5 read-only tools successfully.
	code, resp := callToolJSON(t, h, "notice.list", map[string]any{"count": 10, "includeCounts": true})
	data, _ := resp["data"].(map[string]any)
	if code != http.StatusOK || data["counts"] == nil {
		t.Fatalf("notice.list failed: code=%d body=%+v", code, resp)
	}
	code, resp = callToolJSON(t, h, "history.list", map[string]any{"count": 10})
	data, _ = resp["data"].(map[string]any)
	if code != http.StatusOK || len(data["items"].([]any)) != 1 {
		t.Fatalf("history.list failed: code=%d body=%+v", code, resp)
	}
	code, resp = callToolJSON(t, h, "watchlater.list", map[string]any{"count": 10})
	data, _ = resp["data"].(map[string]any)
	if code != http.StatusOK || len(data["items"].([]any)) != 1 {
		t.Fatalf("watchlater.list failed: code=%d body=%+v", code, resp)
	}
	code, resp = callToolJSON(t, h, "creator.works", map[string]any{"count": 10, "status": 0})
	data, _ = resp["data"].(map[string]any)
	if code != http.StatusOK || len(data["items"].([]any)) != 1 {
		t.Fatalf("creator.works failed: code=%d body=%+v", code, resp)
	}
	code, resp = callToolJSON(t, h, "creator.overview", map[string]any{})
	data, _ = resp["data"].(map[string]any)
	if code != http.StatusOK || data["metrics"] == nil {
		t.Fatalf("creator.overview failed: code=%d body=%+v", code, resp)
	}

	// Unknown field rejected by additionalProperties: false.
	code, _ = callToolJSON(t, h, "creator.overview", map[string]any{"unexpected": true})
	if code != http.StatusBadRequest {
		t.Fatalf("expected 400 for additionalProperties violation, got %d", code)
	}

	// Non-core read-only tool 403 while ProfileSelf is healthy (Opus R3 G1) -> 503 common.unavailable, account.health stays ready!
	onlyOverview403 := &overview403Stub{stubSyncClient: stub}
	engG1 := synceng.NewEngine(synceng.Config{Store: app.cfg.Store, Client: onlyOverview403, Auth: func() *auth.Manager {
		m := auth.NewManager(t.TempDir())
		t.Cleanup(func() { _ = m.Close() })
		_, _ = m.SavePrepared(context.Background(), map[string]string{"sessionid": "synth_g1", "ttwid": "synth"}, "", nil)
		return m
	}()})
	appG1, err := New(Config{
		MorningURL: "http://127.0.0.1:19999", Key: "test-key",
		StateDir: t.TempDir(), DataDir: t.TempDir(), Store: app.cfg.Store, Sync: engG1,
	})
	if err != nil {
		t.Fatal(err)
	}
	code, resp = callToolJSON(t, appG1.Service(), "creator.overview", map[string]any{})
	if code != http.StatusServiceUnavailable || !strings.Contains(mustJSON(resp), "common.unavailable") {
		t.Fatalf("G1: expected 503 common.unavailable for creator.overview 403 with healthy session, got %d body=%+v", code, resp)
	}
	code, healthResp := callToolJSON(t, appG1.Service(), "account.health", map[string]any{})
	healthData, _ := healthResp["data"].(map[string]any)
	if code != http.StatusOK || healthData["authState"] != synceng.StateReady {
		t.Fatalf("G1: expected account.health authState=ready, got code=%d data=%+v", code, healthData)
	}

	// Confirmed auth expired (both history.list and ProfileSelf fail) -> 503 channel.action_required.
	stub.mu.Lock()
	stub.err = douyin.ErrAuthExpired
	stub.mu.Unlock()
	code, resp = callToolJSON(t, h, "history.list", map[string]any{})
	if code != http.StatusServiceUnavailable || !strings.Contains(mustJSON(resp), "channel.action_required") {
		t.Fatalf("expected 503 channel.action_required on history.list, got %d body=%+v", code, resp)
	}

	// Skill document updated for message.send & Route 2 read-only tools.
	rec = httptest.NewRecorder()
	skillReq := httptest.NewRequest(http.MethodPost, "/resources/read", strings.NewReader(`{"uri":"skill://douyin/SKILL.md"}`))
	skillReq.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, skillReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("read skill status=%d body=%s", rec.Code, rec.Body.String())
	}
	skillBody := rec.Body.String()
	for _, want := range []string{"message.send", "im/spotlight/relation", "notice.list", "history.list", "watchlater.list", "creator.works", "creator.overview"} {
		if !strings.Contains(skillBody, want) {
			t.Fatalf("skill markdown missing %q", want)
		}
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

type overview403Stub struct{ *stubSyncClient }

func (o *overview403Stub) CreatorOverview(_ context.Context) (*douyin.CreatorOverviewResponse, error) {
	return nil, douyin.ErrAuthExpired
}

func TestM1_UnsyncedSessionStaysIndexingAfterSend(t *testing.T) {
	app, st, _, _ := setupRoute2App(t, true)
	h := app.Service()

	code, resp := callToolJSON(t, h, model.ToolMessageSend, map[string]any{
		"sessionID": "0:1:1001:2002",
		"contents":  []map[string]any{{"type": "text", "content": "sent before first 301"}},
	})
	if code != http.StatusOK {
		t.Fatalf("send status=%d body=%+v", code, resp)
	}

	conv, err := st.GetConversation(context.Background(), "0:1:1001:2002")
	if err != nil {
		t.Fatal(err)
	}
	if conv.HeadCoveredTimeMS != 0 || conv.HeadCoveredServerID != "" || conv.LastSweptAt != 0 {
		t.Fatalf("M1: send into unsynced session must not touch coverage: head=%d/%q swept=%d",
			conv.HeadCoveredTimeMS, conv.HeadCoveredServerID, conv.LastSweptAt)
	}

	code, sessResp := callToolJSON(t, h, model.ToolSessionGet, map[string]any{"sessionID": "0:1:1001:2002"})
	if code != http.StatusOK {
		t.Fatalf("session.get status=%d body=%+v", code, sessResp)
	}
	data, _ := sessResp["data"].(map[string]any)
	if data["indexingState"] != "indexing" {
		t.Fatalf("M1: unsynced session after send must stay indexing until page 1 synced, got %+v", data)
	}
}

type failNthSendClient struct {
	*stubSyncClient
	failOn int
	count  int
}

func (c *failNthSendClient) SendMessage(ctx context.Context, req douyin.SendMessageReq) (*douyin.SendMessageResp, error) {
	c.count++
	if c.count == c.failOn {
		return nil, &douyin.SendRejectedError{Status: 2, CheckCode: 99, Detail: "second block rejected"}
	}
	return c.stubSyncClient.SendMessage(ctx, req)
}

func TestM3_MessageSendPartialFailurePreservesDeliveredMessages(t *testing.T) {
	ctx := context.Background()
	for _, stream := range []bool{false, true} {
		name := "json"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			st, err := store.OpenMemory()
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			_, _ = st.BindAccount(ctx, "1001", store.AccountProfile{Nickname: "Self", SecUID: "sec_1001"})
			_, _, _ = st.UpsertConversationMeta(ctx, []store.Conversation{{
				ConvID: "0:1:1001:2002", ShortID: 778899, ConvType: 1, PeerUID: "2002", MetaSyncedAt: time.Now().UnixMilli(),
			}})

			authMgr := auth.NewManager(t.TempDir())
			defer authMgr.Close()
			_, _ = authMgr.SavePrepared(ctx, map[string]string{"sessionid": "synth_session_123", "ttwid": "synth_ttwid"}, "", nil)

			fc := &failNthSendClient{stubSyncClient: &stubSyncClient{}, failOn: 2}
			eng := synceng.NewEngine(synceng.Config{Store: st, Client: fc, Auth: authMgr})
			app, err := New(Config{
				MorningURL: "http://127.0.0.1:19999", Key: "test-key",
				StateDir: t.TempDir(), DataDir: t.TempDir(), Store: st, Sync: eng,
			})
			if err != nil {
				t.Fatal(err)
			}

			rawBody, _ := json.Marshal(map[string]any{
				"callID": id.NewTypeID("call"),
				"name":   model.ToolMessageSend,
				"arguments": map[string]any{
					"sessionID": "0:1:1001:2002",
					"contents": []map[string]any{
						{"type": "text", "content": "block one"},
						{"type": "text", "content": "block two rejected"},
					},
				},
				"stream": stream,
			})
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/call", bytes.NewReader(rawBody))
			req.Header.Set("Content-Type", "application/json")
			app.Service().ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("M3 (%s): expected 403, got %d body=%s", name, rec.Code, rec.Body.String())
			}
			var out struct {
				Code string `json:"code"`
				Data struct {
					Messages []model.Message `json:"messages"`
				} `json:"data"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
				t.Fatalf("M3 (%s): decode failed: %v body=%s", name, err, rec.Body.String())
			}
			if out.Code != "common.permission_denied" {
				t.Fatalf("M3 (%s): code=%q want common.permission_denied", name, out.Code)
			}
			if len(out.Data.Messages) != 1 || out.Data.Messages[0].ID != "stub_sent_1" || out.Data.Messages[0].Content != "block one" {
				t.Fatalf("M3 (%s): expected 1 delivered message in error data.messages, got %+v", name, out.Data.Messages)
			}
		})
	}
}
