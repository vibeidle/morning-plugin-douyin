package douyin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const (
	defaultFrontierHeartbeat     = 20 * time.Second
	defaultFrontierReconnectBase = 1 * time.Second
	maxFrontierReconnectDelay    = 30 * time.Second
	frontierWriteTimeout         = 10 * time.Second
	frontierDialTimeout          = 15 * time.Second
)

type pendingRPC struct {
	cmd uint64
	ch  chan *IMEnvelope
}

type frontierDialFlight struct {
	gen               uint64
	selfUID           string
	cookie            string
	cancel            context.CancelFunc
	done              chan struct{}
	aborted           chan struct{}
	abortOnce         sync.Once
	waiters           int
	canceledByWaiters bool
	conn              *frontierConn
	err               error
}

func (f *frontierDialFlight) abort() {
	f.abortOnce.Do(func() {
		if f.cancel != nil {
			f.cancel()
		}
		close(f.aborted)
	})
}

type frontierConn struct {
	ws        *websocket.Conn
	selfUID   string
	cookie    string
	cancel    context.CancelFunc
	writeMu   sync.Mutex
	pendMu    sync.Mutex
	pending   map[uint64]pendingRPC
	closed    chan struct{}
	closeOnce sync.Once
	closeErr  error
	wg        sync.WaitGroup
}

func newFrontierConn(ws *websocket.Conn, selfUID, cookie string, heartbeatInterval time.Duration, onPush func(convID string)) *frontierConn {
	connCtx, cancel := context.WithCancel(context.Background())
	fc := &frontierConn{
		ws:      ws,
		selfUID: selfUID,
		cookie:  cookie,
		cancel:  cancel,
		pending: make(map[uint64]pendingRPC),
		closed:  make(chan struct{}),
	}
	fc.wg.Add(2)
	go fc.readLoop(connCtx, onPush)
	go fc.heartbeatLoop(connCtx, heartbeatInterval)
	return fc
}

func (fc *frontierConn) isClosed() bool {
	select {
	case <-fc.closed:
		return true
	default:
		return false
	}
}

func (fc *frontierConn) closeWithErr(err error) {
	fc.closeOnce.Do(func() {
		if err == nil {
			err = fmt.Errorf("%w: frontier websocket closed", ErrDegraded)
		}
		fc.pendMu.Lock()
		fc.closeErr = err
		fc.pendMu.Unlock()
		fc.cancel()
		_ = fc.ws.Close(websocket.StatusNormalClosure, "")
		close(fc.closed)
	})
}

func (fc *frontierConn) closeAndWait() {
	fc.closeWithErr(fmt.Errorf("%w: frontier websocket closed", ErrDegraded))
	fc.wg.Wait()
}

func (fc *frontierConn) getCloseErr() error {
	fc.pendMu.Lock()
	defer fc.pendMu.Unlock()
	if fc.closeErr != nil {
		return fc.closeErr
	}
	return fmt.Errorf("%w: frontier websocket closed", ErrDegraded)
}

func (fc *frontierConn) writeMessage(ctx context.Context, typ websocket.MessageType, data []byte) error {
	writeCtx, cancel := context.WithTimeout(ctx, frontierWriteTimeout)
	defer cancel()
	fc.writeMu.Lock()
	defer fc.writeMu.Unlock()
	return fc.ws.Write(writeCtx, typ, data)
}

func (fc *frontierConn) readLoop(ctx context.Context, onPush func(convID string)) {
	defer fc.wg.Done()
	for {
		msgType, data, err := fc.ws.Read(ctx)
		if err != nil {
			fc.closeWithErr(fmt.Errorf("%w: frontier websocket read failed", ErrDegraded))
			return
		}
		if msgType == websocket.MessageText {
			// Server echoes "hi" keepalive text frames; ignore cleanly.
			continue
		}
		if msgType != websocket.MessageBinary || len(data) == 0 {
			continue
		}
		frame, ok := DecodeFrontierFrame(data)
		if !ok || frame.Service != frontierServiceIM || len(frame.Payload) == 0 {
			continue
		}
		env, err := DecodeIMResponse(frame.Payload, 0)
		if err != nil {
			continue
		}
		if env.Cmd == IMCmdNewMsgNotify {
			if onPush != nil {
				convID := DecodeNewMsgNotifyConvID(env.Payload)
				onPush(convID)
			}
			continue
		}
		fc.pendMu.Lock()
		waiter, ok := fc.pending[env.Seq]
		matched := ok && env.Seq > 0 && env.Cmd == waiter.cmd
		fc.pendMu.Unlock()
		if matched {
			select {
			case waiter.ch <- env:
			default:
			}
		}
	}
}

func (fc *frontierConn) heartbeatLoop(ctx context.Context, interval time.Duration) {
	defer fc.wg.Done()
	if interval <= 0 {
		interval = defaultFrontierHeartbeat
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-fc.closed:
			return
		case <-ticker.C:
			if err := fc.writeMessage(ctx, websocket.MessageText, []byte("hi")); err != nil {
				fc.closeWithErr(fmt.Errorf("%w: frontier heartbeat write failed", ErrDegraded))
				return
			}
		}
	}
}

func (fc *frontierConn) call(ctx context.Context, cmd, seq uint64, frameBytes []byte) (*IMEnvelope, error) {
	ch := make(chan *IMEnvelope, 1)
	fc.pendMu.Lock()
	if fc.isClosed() {
		err := fc.closeErr
		fc.pendMu.Unlock()
		if err == nil {
			err = fmt.Errorf("%w: frontier websocket closed", ErrDegraded)
		}
		return nil, err
	}
	fc.pending[seq] = pendingRPC{cmd: cmd, ch: ch}
	fc.pendMu.Unlock()

	defer func() {
		fc.pendMu.Lock()
		delete(fc.pending, seq)
		fc.pendMu.Unlock()
	}()

	if err := fc.writeMessage(ctx, websocket.MessageBinary, frameBytes); err != nil {
		fc.closeWithErr(fmt.Errorf("%w: frontier rpc write failed", ErrDegraded))
		return nil, fmt.Errorf("%w: frontier rpc write failed", ErrDegraded)
	}

	select {
	case env := <-ch:
		return env, nil
	case <-fc.closed:
		return nil, fc.getCloseErr()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// FrontierEnabled reports whether Frontier WebSocket is enabled on this Client.
func (c *Client) FrontierEnabled() bool {
	return c != nil && !c.frontierDisabled && strings.TrimSpace(c.frontierWSURL) != ""
}

func (c *Client) resolveFrontierCookie(target *url.URL) string {
	if target == nil {
		return ""
	}
	host := target.Hostname()
	if !IsLoopbackHost(host) && !isDouyinHost(host) {
		return ""
	}
	if c.cookieProv != nil {
		if ck := strings.TrimSpace(c.cookieProv()); ck != "" {
			return ck
		}
	}
	if ck := strings.TrimSpace(c.cookieHeader); ck != "" {
		return ck
	}
	if c.httpClient != nil && c.httpClient.Jar != nil {
		jarURL := &url.URL{Scheme: "https", Host: "frontier-im.douyin.com", Path: "/ws/v2"}
		if isDouyinHost(host) {
			jarURL.Host = host
		}
		cookies := c.httpClient.Jar.Cookies(jarURL)
		if len(cookies) > 0 {
			parts := make([]string, 0, len(cookies))
			for _, ck := range cookies {
				if ck != nil && ck.Name != "" {
					parts = append(parts, ck.Name+"="+ck.Value)
				}
			}
			return strings.Join(parts, "; ")
		}
	}
	return ""
}

func (c *Client) dialFrontierConn(ctx context.Context, selfUID string, onPush func(convID string)) (*frontierConn, error) {
	if !c.FrontierEnabled() {
		return nil, fmt.Errorf("%w: frontier websocket disabled", ErrDegraded)
	}
	wsURL, err := BuildFrontierWSURL(c.frontierWSURL, selfUID)
	if err != nil {
		return nil, err
	}
	parsed, err := url.Parse(wsURL)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid frontier ws url", ErrDegraded)
	}

	cookie := c.resolveFrontierCookie(parsed)
	hdrs := http.Header{}
	hdrs.Set("Origin", douyinOrigin)
	hdrs.Set("User-Agent", c.userAgent)
	if cookie != "" {
		hdrs.Set("Cookie", cookie)
	}

	// Reuse the proxy-aware transport without a total request timeout so the WS stream stays open,
	// and block all HTTP redirects so handshake query params (device_id, access_key) never leak via Referer (M3).
	wsHTTPClient := &http.Client{
		Transport: c.httpClient.Transport,
		Timeout:   0,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return fmt.Errorf("douyin: frontier handshake redirect blocked")
		},
	}

	dialCtx, cancel := context.WithTimeout(ctx, frontierDialTimeout)
	defer cancel()

	ws, resp, err := websocket.Dial(dialCtx, wsURL, &websocket.DialOptions{
		HTTPClient: wsHTTPClient,
		HTTPHeader: hdrs,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, context.Canceled
		}
		if resp != nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
			return nil, fmt.Errorf("%w: frontier handshake HTTP %d", ErrAuthExpired, resp.StatusCode)
		}
		return nil, fmt.Errorf("%w: frontier handshake failed", ErrDegraded)
	}
	ws.SetReadLimit(4 << 20)

	return newFrontierConn(ws, selfUID, cookie, c.frontierHeartbeatInterval, onPush), nil
}

func (c *Client) dispatchFrontierPush(convID string) {
	c.frontierMu.Lock()
	cb := c.frontierPushCb
	c.frontierMu.Unlock()
	if cb != nil {
		cb(convID)
	}
}

const defaultFrontierStableReset = 30 * time.Second

func (c *Client) frontierStableThreshold() time.Duration {
	if c.frontierReconnectBase >= defaultFrontierReconnectBase {
		return defaultFrontierStableReset
	}
	return min(defaultFrontierStableReset, max(c.frontierReconnectBase*10, 50*time.Millisecond))
}

// RunFrontier maintains a resilient background Frontier WebSocket connection for selfUID,
// dispatching cmd=500 pushes via onPush and reporting connection state transitions via onState,
// while sharing the live connection with CallFrontierIMAPI (cmd=702 / cmd=705) via single-flight dialing (M11).
func (c *Client) RunFrontier(ctx context.Context, selfUID string, onPush func(convID string), onState func(connected bool)) {
	if !c.FrontierEnabled() || strings.TrimSpace(selfUID) == "" {
		return
	}
	c.frontierMu.Lock()
	c.frontierPushCb = onPush
	c.frontierMu.Unlock()

	delay := c.frontierReconnectBase
	minStable := c.frontierStableThreshold()
	for {
		if ctx.Err() != nil {
			return
		}
		fc, err := c.acquireFrontierConn(ctx, selfUID)
		if err != nil {
			if onState != nil {
				onState(false)
			}
			if ctx.Err() != nil {
				return
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			delay = min(delay*2, maxFrontierReconnectDelay)
			continue
		}

		connectedAt := time.Now()
		if onState != nil {
			onState(true)
		}

		select {
		case <-ctx.Done():
			c.clearAndCloseFrontier(fc)
			if onState != nil {
				onState(false)
			}
			return
		case <-fc.closed:
			alive := time.Since(connectedAt)
			c.clearAndCloseFrontier(fc)
			if onState != nil {
				onState(false)
			}
			// Opus S2: Only reset reconnect backoff after the connection remained healthy
			// for at least minStable; immediate server kicks continue exponential backoff.
			if alive >= minStable {
				delay = c.frontierReconnectBase
			}
		}

		if ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, maxFrontierReconnectDelay)
	}
}

func (c *Client) clearAndCloseFrontier(fc *frontierConn) {
	if fc == nil {
		return
	}
	c.frontierMu.Lock()
	if c.activeFrontier == fc {
		c.activeFrontier = nil
	}
	c.frontierMu.Unlock()
	fc.closeAndWait()
}

// ResetFrontier tears down the active Frontier WebSocket connection, cancels any in-flight dial,
// and advances the connection generation so stale dials can never publish an old-cookie connection (M12).
func (c *Client) ResetFrontier() {
	if c == nil {
		return
	}
	c.frontierMu.Lock()
	c.frontierGen++
	fc := c.activeFrontier
	c.activeFrontier = nil
	flight := c.frontierDialInProg
	c.frontierDialInProg = nil
	if flight != nil {
		flight.abort()
	}
	c.frontierMu.Unlock()
	if fc != nil {
		fc.closeAndWait()
	}
}

// CloseFrontier closes any active Frontier WebSocket connection, cancels in-flight dials,
// and waits for active connection goroutines to exit.
func (c *Client) CloseFrontier() {
	c.ResetFrontier()
}

func (c *Client) acquireFrontierConn(ctx context.Context, selfUID string) (*frontierConn, error) {
	wsURL, err := BuildFrontierWSURL(c.frontierWSURL, selfUID)
	if err != nil {
		return nil, err
	}
	parsed, _ := url.Parse(wsURL)
	wantCookie := c.resolveFrontierCookie(parsed)

	for {
		c.frontierMu.Lock()
		fc := c.activeFrontier
		if fc != nil && !fc.isClosed() && fc.selfUID == selfUID && fc.cookie == wantCookie {
			c.frontierMu.Unlock()
			return fc, nil
		}

		var flight *frontierDialFlight
		if c.frontierDialInProg != nil {
			if c.frontierDialInProg.selfUID == selfUID && c.frontierDialInProg.cookie == wantCookie {
				flight = c.frontierDialInProg
				flight.waiters++
			} else {
				// Identity or cookie changed: abort the stale in-flight dial and start a fresh one.
				oldFlight := c.frontierDialInProg
				c.frontierDialInProg = nil
				c.frontierGen++
				oldFlight.abort()
			}
		}

		if flight == nil {
			dialCtx, dialCancel := context.WithCancel(context.Background())
			flight = &frontierDialFlight{
				gen:     c.frontierGen,
				selfUID: selfUID,
				cookie:  wantCookie,
				cancel:  dialCancel,
				done:    make(chan struct{}),
				aborted: make(chan struct{}),
				waiters: 1,
			}
			c.frontierDialInProg = flight
			go func(fl *frontierDialFlight) {
				defer dialCancel()
				fresh, derr := c.dialFrontierConn(dialCtx, selfUID, c.dispatchFrontierPush)
				c.frontierMu.Lock()
				if c.frontierDialInProg == fl {
					c.frontierDialInProg = nil
				}
				stale := c.frontierGen != fl.gen || fl.canceledByWaiters
				if derr == nil && !stale {
					old := c.activeFrontier
					c.activeFrontier = fresh
					fl.conn = fresh
					c.frontierMu.Unlock()
					if old != nil && old != fresh {
						old.closeAndWait()
					}
				} else {
					if derr == nil {
						derr = fmt.Errorf("%w: frontier reset during dial", ErrDegraded)
					}
					fl.err = derr
					c.frontierMu.Unlock()
					if fresh != nil {
						fresh.closeAndWait()
					}
				}
				close(fl.done)
			}(flight)
		}
		c.frontierMu.Unlock()

		select {
		case <-flight.done:
			if flight.err != nil {
				return nil, flight.err
			}
			if flight.conn == nil || flight.conn.isClosed() {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, fmt.Errorf("%w: frontier websocket closed", ErrDegraded)
			}
			return flight.conn, nil
		case <-flight.aborted:
			return nil, fmt.Errorf("%w: frontier reset during dial", ErrDegraded)
		case <-ctx.Done():
			c.frontierMu.Lock()
			flight.waiters--
			if flight.waiters <= 0 {
				flight.canceledByWaiters = true
				if c.frontierDialInProg == flight {
					c.frontierDialInProg = nil
				}
				flight.cancel()
			}
			c.frontierMu.Unlock()
			return nil, ctx.Err()
		}
	}
}

// CallFrontierIMAPI sends a correlated binary IM command frame over Frontier WebSocket
// and awaits the matching cmd and inner seq response envelope.
func (c *Client) CallFrontierIMAPI(ctx context.Context, selfUID string, cmd uint64, bodyInner []byte) (*IMEnvelope, error) {
	if !c.FrontierEnabled() {
		return nil, fmt.Errorf("%w: frontier websocket disabled", ErrDegraded)
	}
	fc, err := c.acquireFrontierConn(ctx, selfUID)
	if err != nil {
		return nil, err
	}
	seq := c.seq.Add(1)
	imReq := BuildIMWebRequest(cmd, seq, bodyInner)
	frameBytes := EncodeFrontierFrame(FrontierFrame{
		SeqID:       seq,
		LogID:       uint64(time.Now().UnixMilli()),
		Service:     frontierServiceIM,
		Method:      frontierMethodReq,
		PayloadType: "pb",
		Payload:     imReq,
	})
	env, err := fc.call(ctx, cmd, seq, frameBytes)
	if err != nil {
		return nil, err
	}
	if err := classifyIMStatus(env.StatusCode, env.ErrorDesc); err != nil {
		return env, err
	}
	return env, nil
}

// RecallMessage recalls an existing message via Frontier WebSocket cmd=702.
func (c *Client) RecallMessage(ctx context.Context, selfUID string, req RecallMessageRequest) error {
	req.ConvID = strings.TrimSpace(req.ConvID)
	if req.ConvID == "" || req.ConvShortID == 0 || req.ServerMessageID == 0 {
		return fmt.Errorf("douyin: recall requires conv_id, conv_short_id, and server_message_id")
	}
	bodyInner := EncodeRecallMessageRequest(req)
	_, err := c.CallFrontierIMAPI(ctx, selfUID, IMCmdRecallMessage, bodyInner)
	return err
}

// ModifyMessageProperty adds or removes an emoji reaction via Frontier WebSocket cmd=705.
func (c *Client) ModifyMessageProperty(ctx context.Context, selfUID string, req ModifyPropertyRequest) error {
	req.ConvID = strings.TrimSpace(req.ConvID)
	req.Key = strings.TrimSpace(req.Key)
	req.IdempotentID = strings.TrimSpace(req.IdempotentID)
	if req.ConvID == "" || req.ConvShortID == 0 || req.ServerMessageID == 0 || req.Key == "" || req.IdempotentID == "" {
		return fmt.Errorf("douyin: modify property requires conv_id, conv_short_id, server_message_id, key, and idempotent_id")
	}
	if strings.TrimSpace(req.ClientMessageID) == "" {
		id, err := newUUIDv4()
		if err != nil {
			return err
		}
		req.ClientMessageID = id
	}
	bodyInner := EncodeModifyPropertyRequest(req)
	env, err := c.CallFrontierIMAPI(ctx, selfUID, IMCmdModifyProp, bodyInner)
	if err != nil {
		return err
	}
	if st, hasStatus := ParseModifyPropertyStatus(env.Payload); hasStatus && st != 0 {
		if cerr := classifyIMStatus(st, ""); cerr != nil {
			return cerr
		}
		return fmt.Errorf("%w: imapi cmd=705 status=%d", ErrDegraded, st)
	}
	return nil
}
