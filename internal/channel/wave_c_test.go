package channel

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"

	"github.com/vibeidle/morning-plugin-douyin/internal/douyin"
)

func TestWaveC_RecallAndReactTools_RegistrationValidationAndEndToEnd(t *testing.T) {
	app, _, _, rc := setupWaveBApp(t)
	h := app.Service()

	// 1. /tools declares 24 tools including message.recall and message.react (ReadOnly: false).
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
		t.Fatal(err)
	}
	if len(toolList.Data.Items) != 24 {
		t.Fatalf("expected 24 declared tools, got %d", len(toolList.Data.Items))
	}
	byName := make(map[string]model.ToolSpec, len(toolList.Data.Items))
	for _, ts := range toolList.Data.Items {
		byName[ts.Name] = ts
	}
	for _, name := range []string{"message.recall", "message.react"} {
		ts, ok := byName[name]
		if !ok || ts.ReadOnly {
			t.Fatalf("expected write tool %q (ReadOnly=false), got %+v ok=%v", name, ts, ok)
		}
	}

	// 2. message.recall success.
	code, resp := callToolJSON(t, h, "message.recall", map[string]any{
		"sessionID": "0:1:1001:2002",
		"messageID": "7600001001",
	})
	if code != http.StatusOK {
		t.Fatalf("message.recall status=%d body=%+v", code, resp)
	}
	data := unwrapToolData(t, resp)
	if data["recalled"] != true || data["sessionID"] != "0:1:1001:2002" || data["messageID"] != "7600001001" {
		t.Fatalf("unexpected message.recall response: %+v", data)
	}

	// 3. message.react add & remove success.
	code, resp = callToolJSON(t, h, "message.react", map[string]any{
		"sessionID": "0:1:1001:2002",
		"messageID": "7600001001",
		"emoji":     "[微笑]",
	})
	if code != http.StatusOK {
		t.Fatalf("message.react(add) status=%d body=%+v", code, resp)
	}
	data = unwrapToolData(t, resp)
	if data["reacted"] != true || data["removed"] != false || data["emoji"] != "se:[微笑]" {
		t.Fatalf("unexpected message.react(add) response: %+v", data)
	}

	code, resp = callToolJSON(t, h, "message.react", map[string]any{
		"sessionID": "0:1:1001:2002",
		"messageID": "7600001001",
		"emoji":     "[微笑]",
		"remove":    true,
	})
	if code != http.StatusOK {
		t.Fatalf("message.react(remove) status=%d body=%+v", code, resp)
	}
	data = unwrapToolData(t, resp)
	if data["reacted"] != false || data["removed"] != true || data["emoji"] != "se:[微笑]" {
		t.Fatalf("unexpected message.react(remove) response: %+v", data)
	}

	// 4. Input validation & error mappings.
	if code, _ := callToolJSON(t, h, "message.recall", map[string]any{"sessionID": "0:1:1001:2002", "messageID": "bad_id"}); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-numeric recall messageID, got %d", code)
	}
	if code, _ := callToolJSON(t, h, "message.recall", map[string]any{"sessionID": "0:1:1001:9999", "messageID": "7600001001"}); code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown session recall, got %d", code)
	}
	if code, _ := callToolJSON(t, h, "message.react", map[string]any{"sessionID": "0:1:1001:2002", "messageID": "7600001001", "emoji": ""}); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty emoji, got %d", code)
	}
	if code, _ := callToolJSON(t, h, "message.react", map[string]any{"sessionID": "0:1:1001:2002", "messageID": "7600001001", "emoji": "[微笑]", "extra": true}); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for additionalProperties violation, got %d", code)
	}

	// Confirmed auth expired -> 503 channel.action_required.
	rc.stubSyncClient.mu.Lock()
	rc.stubSyncClient.sendErr = douyin.ErrAuthExpired
	rc.stubSyncClient.err = douyin.ErrAuthExpired
	rc.stubSyncClient.mu.Unlock()
	code, resp = callToolJSON(t, h, "message.recall", map[string]any{
		"sessionID": "0:1:1001:2002",
		"messageID": "7600001001",
	})
	if code != http.StatusServiceUnavailable || !strings.Contains(mustJSON(resp), "channel.action_required") {
		t.Fatalf("expected 503 channel.action_required, got %d body=%+v", code, resp)
	}

	// 5. ChannelSkill documents message.recall, message.react, and Frontier WebSocket.
	skillRec := httptest.NewRecorder()
	skillReq := httptest.NewRequest(http.MethodPost, "/resources/read", strings.NewReader(`{"uri":"skill://douyin/SKILL.md"}`))
	skillReq.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(skillRec, skillReq)
	if skillRec.Code != http.StatusOK {
		t.Fatalf("read skill status=%d", skillRec.Code)
	}
	for _, kw := range []string{"message.recall", "message.react", "Frontier WebSocket"} {
		if !strings.Contains(skillRec.Body.String(), kw) {
			t.Fatalf("ChannelSkill missing %q", kw)
		}
	}
}
