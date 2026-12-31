package douyin

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Item 1 + Opus S1: CommitUploadInner must request Functions:[{Name:"Encryption", Input:{PolicyParams:{Version:"v2"}}}]
// and upload HTTP client must NOT inherit the 20s default timeout.
func TestLiveParity_VODCommitEncryptionFunctionAndUploadTimeout(t *testing.T) {
	var (
		commitBodyMu sync.Mutex
		commitBody   []byte
		srvURL       string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/aweme/v1/web/im/upload/config/v2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"inner_image_config": map[string]any{
					"access_key_id":     "AK",
					"secret_access_key": "SK",
					"session_token":     "TOK",
					"space_name":        "im_img",
				},
				"public_file_config": map[string]any{
					"access_key_id":     "AK",
					"secret_access_key": "SK",
					"session_token":     "TOK",
					"space_name":        "im_file",
				},
			})
		case r.URL.Path == "/" && r.URL.Query().Get("Action") == "ApplyUploadInner":
			host := strings.TrimPrefix(srvURL, "http://")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Result": map[string]any{
					"UploadAddress": map[string]any{
						"SessionKey":  "sk_live",
						"UploadHosts": []string{host},
						"StoreInfos":  []map[string]any{{"StoreUri": "tos-cn-o/item", "Auth": "auth"}},
					},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/upload/v1/"):
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 2000})
		case r.URL.Path == "/" && r.URL.Query().Get("Action") == "CommitUploadInner":
			b, _ := io.ReadAll(r.Body)
			commitBodyMu.Lock()
			commitBody = b
			commitBodyMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Result": map[string]any{
					"Results": []map[string]any{{
						"Uri":       "tos-cn-o/plain",
						"UriStatus": 2000,
						"Encryption": map[string]any{
							"Uri":       "tos-cn-o/enc",
							"SecretKey": strings.Repeat("ab", 32),
						},
					}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	c := NewClient(Config{
		BaseURL:                   srv.URL,
		VODBaseURL:                srv.URL,
		CookieHeader:              "sessionid=test",
		DisableThrottleOnLoopback: true,
	})

	// Opus S1: Verify upload HTTP client timeout is not capped at 20s.
	hc := c.vodHTTPClient()
	if hc.Timeout > 0 && hc.Timeout < 5*time.Minute {
		t.Fatalf("vodHTTPClient Timeout=%v is too short for 50 MiB uploads (want 0 or >=5m)", hc.Timeout)
	}

	if _, err := c.UploadFile(context.Background(), []byte("live-wire-payload")); err != nil {
		t.Fatalf("UploadFile failed: %v", err)
	}

	commitBodyMu.Lock()
	raw := append([]byte(nil), commitBody...)
	commitBodyMu.Unlock()

	var parsed struct {
		SessionKey string `json:"SessionKey"`
		Functions  []struct {
			Name  string `json:"Name"`
			Input struct {
				PolicyParams struct {
					Version string `json:"Version"`
				} `json:"PolicyParams"`
			} `json:"Input"`
		} `json:"Functions"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal CommitUploadInner body: %v (raw=%s)", err, string(raw))
	}
	if len(parsed.Functions) != 1 || parsed.Functions[0].Name != "Encryption" || parsed.Functions[0].Input.PolicyParams.Version != "v2" {
		t.Fatalf("CommitUploadInner missing Encryption v2 function, got body=%s", string(raw))
	}
}

// Item 3: ListStickers must parse emoticon_data.stickers (used by real Douyin aggregation/trending)
// and SearchStickers must include source=0&cursor=0 query params.
func TestLiveParity_StickerEmoticonDataStickersAndSearchParams(t *testing.T) {
	var searchSource, searchCursor atomic.Value

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/aweme/v1/web/im/resource/list/aggregation/":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"emoticon_data": map[string]any{
					"stickers": []map[string]any{{
						"id_str":       "10001",
						"display_name": "聚合表情",
						"origin": map[string]any{
							"url_list": []string{"https://p3-sign.douyinpic.com/agg/10001.webp"},
							"uri":      "tos-cn-o/agg-10001",
							"width":    240,
							"height":   240,
						},
					}},
				},
			})
		case "/aweme/v1/web/im/resources/emoticon/trending":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"emoticon_data": map[string]any{
					"stickers": []map[string]any{{
						"id_str":       "20002",
						"display_name": "热门表情",
						"origin": map[string]any{
							"url_list": []string{"https://p3-sign.douyinpic.com/trend/20002.webp"},
							"uri":      "tos-cn-o/trend-20002",
							"width":    240,
							"height":   240,
						},
					}},
				},
			})
		case "/aweme/v1/web/im/resource/emoticon/search/":
			searchSource.Store(r.URL.Query().Get("source"))
			searchCursor.Store(r.URL.Query().Get("cursor"))
			if r.URL.Query().Get("source") != "0" || r.URL.Query().Get("cursor") != "0" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"status_code":   0,
					"emoticon_data": map[string]any{"sticker_list": nil},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status_code": 0,
				"emoticon_data": map[string]any{
					"sticker_list": []map[string]any{{
						"id_str":       "30003",
						"display_name": "比心",
						"origin": map[string]any{
							"url_list": []string{"https://p3-sign.douyinpic.com/search/30003.webp"},
							"uri":      "tos-cn-o/search-30003",
						},
					}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(Config{
		BaseURL:                   srv.URL,
		WebHJBaseURL:              srv.URL,
		CookieHeader:              "sessionid=test",
		DisableThrottleOnLoopback: true,
	})

	listResp, err := c.ListStickers(context.Background())
	if err != nil {
		t.Fatalf("ListStickers failed: %v", err)
	}
	if len(listResp.Items) != 2 {
		t.Fatalf("ListStickers expected 2 items from emoticon_data.stickers, got %d (%+v)", len(listResp.Items), listResp.Items)
	}

	searchResp, err := c.SearchStickers(context.Background(), "比心")
	if err != nil {
		t.Fatalf("SearchStickers failed: %v", err)
	}
	if got, _ := searchSource.Load().(string); got != "0" {
		t.Fatalf("SearchStickers query source=%q, want 0", got)
	}
	if got, _ := searchCursor.Load().(string); got != "0" {
		t.Fatalf("SearchStickers query cursor=%q, want 0", got)
	}
	if len(searchResp.Items) != 1 || searchResp.Items[0].IDStr != "30003" {
		t.Fatalf("SearchStickers expected 1 result, got %+v", searchResp.Items)
	}
}

// Item 4 (Opus S2): Immediate server kick after WS accept must back off exponentially
// instead of resetting reconnect delay to base every time.
func TestLiveParity_OpusS2_FrontierImmediateKickBacksOffExponentially(t *testing.T) {
	var (
		mu         sync.Mutex
		dialTimes  []time.Time
		fourthDial = make(chan struct{})
		closedOnce sync.Once
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"www.douyin.com"}})
		if err != nil {
			return
		}
		mu.Lock()
		dialTimes = append(dialTimes, time.Now())
		n := len(dialTimes)
		mu.Unlock()
		// Immediately kick the connection!
		_ = ws.Close(websocket.StatusNormalClosure, "immediate kick")
		if n >= 4 {
			closedOnce.Do(func() { close(fourthDial) })
		}
	}))
	defer srv.Close()

	c := NewClient(Config{
		FrontierWSURL:             "ws" + strings.TrimPrefix(srv.URL, "http"),
		FrontierReconnectBase:     30 * time.Millisecond,
		CookieHeader:              "sessionid=test",
		DisableThrottleOnLoopback: true,
	})
	defer c.CloseFrontier()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.RunFrontier(ctx, "1001", nil, nil)
	}()

	select {
	case <-fourthDial:
	case <-time.After(5 * time.Second):
		cancel()
		c.CloseFrontier()
		<-done
		t.Fatalf("timed out waiting for 4 frontier reconnect attempts")
	}

	cancel()
	c.CloseFrontier()
	<-done

	mu.Lock()
	ts := append([]time.Time(nil), dialTimes...)
	mu.Unlock()

	gap1 := ts[1].Sub(ts[0])
	gap3 := ts[3].Sub(ts[2])
	// With exponential backoff (30ms -> 60ms -> 120ms), gap3 MUST be substantially larger than gap1
	// (if delay erroneously reset to 30ms on every accept, gap3 would stay ~30ms!).
	if gap3 < 2*gap1 {
		t.Fatalf("expected exponential backoff on immediate server kick: gap1=%v gap2=%v gap3=%v",
			gap1, ts[2].Sub(ts[1]), gap3)
	}
}
