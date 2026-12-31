package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vibeidle/morning/pkg/id"
	"github.com/vibeidle/morning/pkg/tunnel"

	"github.com/vibeidle/morning-plugin-douyin/internal/control"
)

type fakeMorningHost struct {
	srv            *httptest.Server
	rejectRegister atomic.Bool
	registerCount  atomic.Int32

	mu         sync.Mutex
	createdIDs []string
	tunnelGate chan struct{}
	sessions   []*tunnel.Session
}

func startFakeMorningHost(t *testing.T) *fakeMorningHost {
	t.Helper()
	h := &fakeMorningHost{}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/channel", func(w http.ResponseWriter, _ *http.Request) {
		h.registerCount.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if h.rejectRegister.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"unauthorized","message":"invalid key"}`))
			return
		}
		_, _ = w.Write([]byte(`{"code":"ok","data":{"channelID":"` + id.NewTypeID("ch") + `","heartbeatIntervalSeconds":30,"heartbeatTimeoutSeconds":90}}`))
	})
	mux.HandleFunc("/api/channel/heartbeat", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":"ok","data":{"alive":true}}`))
	})
	mux.HandleFunc("/api/channel/events", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []struct {
				Type string          `json:"type"`
				Data json.RawMessage `json:"data"`
			} `json:"events"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		results := make([]map[string]string, 0, len(req.Events))
		h.mu.Lock()
		for _, ev := range req.Events {
			if ev.Type == "message.created" {
				var m struct {
					ID string `json:"id"`
				}
				_ = json.Unmarshal(ev.Data, &m)
				if m.ID != "" {
					h.createdIDs = append(h.createdIDs, m.ID)
				}
			}
			results = append(results, map[string]string{"notification": "accepted"})
		}
		h.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"code": "ok", "data": map[string]any{"events": results}})
	})
	mux.HandleFunc("/api/channel/tasks", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":"ok"}`))
	})
	mux.HandleFunc("/api/channel/tunnel", func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		gate := h.tunnelGate
		h.mu.Unlock()
		if gate != nil {
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
		}
		sess, err := tunnel.Upgrade(w, r)
		if err != nil {
			return
		}
		h.mu.Lock()
		h.sessions = append(h.sessions, sess)
		h.mu.Unlock()
		rev := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = sess.Serve(rev) }()
		<-sess.Done()
		_ = rev.Close()
	})
	h.srv = httptest.NewServer(mux)
	t.Cleanup(func() {
		h.CloseSessions()
		h.srv.Close()
	})
	return h
}

func (h *fakeMorningHost) BlockTunnel() {
	h.mu.Lock()
	h.tunnelGate = make(chan struct{})
	h.mu.Unlock()
}

func (h *fakeMorningHost) ReleaseTunnel() {
	h.mu.Lock()
	g := h.tunnelGate
	h.tunnelGate = nil
	h.mu.Unlock()
	if g != nil {
		close(g)
	}
}

func (h *fakeMorningHost) CloseSessions() {
	h.mu.Lock()
	ss := append([]*tunnel.Session(nil), h.sessions...)
	h.sessions = nil
	h.mu.Unlock()
	for _, s := range ss {
		_ = s.Close()
	}
}

func (h *fakeMorningHost) CreatedMsgIDs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.createdIDs...)
}

func (h *fakeMorningHost) ResetEvents() {
	h.mu.Lock()
	h.createdIDs = nil
	h.mu.Unlock()
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func waitForIPC(t *testing.T, ctx context.Context, ctl *control.Client) {
	t.Helper()
	waitUntil(t, 5*time.Second, "daemon control IPC", func() bool {
		_, err := ctl.Status(ctx)
		return err == nil
	})
}

func startTestDaemon(t *testing.T, dataDir, hostURL string) (context.Context, func(), *control.Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runDaemon(ctx, globalOpts{DataDir: dataDir, MorningURL: hostURL, Key: "k", ChannelType: "douyin"})
	}()
	var stopped atomic.Bool
	stop := func() {
		if stopped.CompareAndSwap(false, true) {
			cancel()
			<-done
		}
	}
	t.Cleanup(stop)
	ctl := control.NewClient(dataDir)
	waitForIPC(t, ctx, ctl)
	return ctx, stop, ctl
}

func mustRunCLI(t *testing.T, args []string, stdin string) string {
	t.Helper()
	var out, errBuf bytes.Buffer
	var code int
	if stdin != "" {
		code = runCLI(args, strings.NewReader(stdin), &out, &errBuf)
	} else {
		code = runCLI(args, nil, &out, &errBuf)
	}
	if code != 0 {
		t.Fatalf("CLI %v failed code=%d stdout=%s stderr=%s", args, code, out.String(), errBuf.String())
	}
	return out.String()
}
