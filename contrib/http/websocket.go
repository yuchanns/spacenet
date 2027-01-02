package http

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/yuchanns/moelua"
)

type wsRuntimeConfig struct {
	maxMessageBytes int64
	heartbeatDur    time.Duration
	pongTimeoutDur  time.Duration
	recvQueueSize   int
}

type wsAcceptConfig struct {
	subprotocols       []string
	originPatterns     []string
	insecureSkipOrigin bool
	compression        websocket.CompressionMode
	runtime            wsRuntimeConfig
}

type wsOpenInfo struct {
	id          uint64
	subprotocol string
}

type wsFrame struct {
	data   []byte
	binary bool
}

type wsRecvResult struct {
	data      []byte
	binary    bool
	closed    bool
	timeout   bool
	closeCode int
	reason    string
}

type wsConn struct {
	id          uint64
	mgr         *httpManager
	owner       uint32
	serverID    uint64
	conn        *websocket.Conn
	subprotocol string
	onClose     func()
	stopActor   func() bool

	lifeCtx    context.Context
	lifeCancel context.CancelFunc
	doneCh     chan struct{}
	recvCh     chan wsFrame

	startTime    time.Time
	lastActivity atomic.Int64

	closeOnce sync.Once
	mu        sync.Mutex
	receiving bool
	closed    bool
	closeCode int
	reason    string
}

func (m *httpManager) registerWS(conn *websocket.Conn, owner uint32, srv *httpServer, actorCtx context.Context, cfg wsRuntimeConfig) *wsConn {
	maxMsg := cfg.maxMessageBytes
	if maxMsg == 0 {
		maxMsg = defaultWSMaxMsgBytes
	}
	conn.SetReadLimit(maxMsg)

	qSize := cfg.recvQueueSize
	if qSize <= 0 {
		qSize = defaultWSRecvQueueSize
	}

	var serverID uint64
	if srv != nil {
		serverID = srv.id
	}

	lifeCtx, lifeCancel := context.WithCancel(actorCtx)
	stopClose := context.AfterFunc(m.closeCtx, lifeCancel)

	ws := &wsConn{
		id:          m.allocID(),
		mgr:         m,
		owner:       owner,
		serverID:    serverID,
		conn:        conn,
		subprotocol: conn.Subprotocol(),
		lifeCtx:     lifeCtx,
		lifeCancel:  lifeCancel,
		doneCh:      make(chan struct{}),
		recvCh:      make(chan wsFrame, qSize),
		startTime:   time.Now(),
	}
	ws.stopActor = context.AfterFunc(actorCtx, func() {
		ws.closeNow()
		m.removeWS(ws.id)
	})
	ws.onClose = func() {
		stopClose()
	}
	ws.recordActivity()

	m.mu.Lock()
	if m.closed || (srv != nil && srv.closed) {
		m.mu.Unlock()
		stopClose()
		ws.stopActor()
		lifeCancel()
		return nil
	}
	m.wsConns[ws.id] = ws
	m.mu.Unlock()

	go ws.readLoop()
	if cfg.heartbeatDur > 0 {
		go ws.heartbeatLoop(cfg.heartbeatDur, cfg.pongTimeoutDur)
	}
	return ws
}

func (ws *wsConn) recordActivity() {
	ws.lastActivity.Store(time.Since(ws.startTime).Nanoseconds())
}

func (ws *wsConn) readLoop() {
	defer func() {
		ws.closeNow()
		close(ws.recvCh)
		close(ws.doneCh)
		if ws.onClose != nil {
			ws.onClose()
		}
	}()
	for {
		msgType, data, err := ws.conn.Read(ws.lifeCtx)
		if err != nil {
			code, reason := classifyWSCloseErr(err)
			ws.mu.Lock()
			if !ws.closed {
				ws.closed = true
				ws.closeCode = code
				ws.reason = reason
			}
			ws.mu.Unlock()
			return
		}
		ws.recordActivity()
		frame := wsFrame{
			data:   data,
			binary: msgType == websocket.MessageBinary,
		}
		select {
		case ws.recvCh <- frame:
		case <-ws.lifeCtx.Done():
			ws.mu.Lock()
			if !ws.closed {
				ws.closed = true
				ws.reason = "closed"
			}
			ws.mu.Unlock()
			return
		}
	}
}

func (ws *wsConn) heartbeatLoop(interval, pongTimeout time.Duration) {
	if pongTimeout <= 0 {
		pongTimeout = max(time.Millisecond, interval/2)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ws.lifeCtx.Done():
			return
		case <-ticker.C:
			lastNS := ws.lastActivity.Load()
			idle := time.Since(ws.startTime) - time.Duration(lastNS)
			if idle < interval {
				continue
			}
			pingCtx, cancel := context.WithTimeout(ws.lifeCtx, pongTimeout)
			err := ws.conn.Ping(pingCtx)
			cancel()
			if err != nil {
				ws.mu.Lock()
				if !ws.closed {
					ws.closed = true
					ws.reason = "heartbeat timeout"
				}
				ws.mu.Unlock()
				ws.closeNow()
				return
			}
			ws.recordActivity()
		}
	}
}

func (ws *wsConn) closeNow() {
	ws.closeOnce.Do(func() {
		ws.mu.Lock()
		if !ws.closed {
			ws.closed = true
			if ws.reason == "" {
				ws.reason = "closed"
			}
		}
		ws.mu.Unlock()
		ws.lifeCancel()
		_ = ws.conn.CloseNow()
	})
}

func (ws *wsConn) closeGraceful(code websocket.StatusCode, reason string) error {
	ws.mu.Lock()
	if !ws.closed {
		ws.closed = true
		ws.closeCode = int(code)
		if reason != "" {
			ws.reason = reason
		} else {
			ws.reason = code.String()
		}
	}
	ws.mu.Unlock()

	err := ws.conn.Close(code, reason)
	ws.closeNow()
	return err
}

func (ws *wsConn) terminalState() (int, string) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	if ws.reason == "" {
		return ws.closeCode, "closed"
	}
	return ws.closeCode, ws.reason
}

func classifyWSCloseErr(err error) (int, string) {
	var ce websocket.CloseError
	if errors.As(err, &ce) {
		reason := ce.Reason
		if reason == "" {
			reason = ce.Code.String()
		}
		return int(ce.Code), reason
	}
	if errors.Is(err, context.Canceled) {
		return 0, "closed"
	}
	return 0, err.Error()
}

func (m *httpManager) getWS(id uint64) *wsConn {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.wsConns[id]
}

func (m *httpManager) takeWS(id uint64) *wsConn {
	m.mu.Lock()
	ws := m.wsConns[id]
	delete(m.wsConns, id)
	m.mu.Unlock()
	if ws != nil && ws.stopActor != nil {
		ws.stopActor()
	}
	return ws
}

func (m *httpManager) removeWS(id uint64) {
	m.mu.Lock()
	ws := m.wsConns[id]
	delete(m.wsConns, id)
	m.mu.Unlock()
	if ws != nil && ws.stopActor != nil {
		ws.stopActor()
	}
}

func parseCompressionMode(s *moelua.State, tbl *moelua.Table) (websocket.CompressionMode, error) {
	mode, err := optStringField(s, tbl, "compression")
	if err != nil {
		return 0, err
	}
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "disabled", "off", "none":
		return websocket.CompressionDisabled, nil
	case "context_takeover":
		return websocket.CompressionContextTakeover, nil
	case "no_context_takeover":
		return websocket.CompressionNoContextTakeover, nil
	default:
		return 0, fmt.Errorf("invalid compression mode %q", mode)
	}
}

func parseWSRuntimeConfig(tbl *moelua.Table) (wsRuntimeConfig, error) {
	var cfg wsRuntimeConfig
	var err error
	if v, ok, ferr := optInt64Field(tbl, "max_message_bytes", defaultWSMaxMsgBytes); ferr != nil {
		return cfg, ferr
	} else if ok {
		if v == 0 || v < -1 {
			return cfg, errors.New("max_message_bytes must be > 0 or -1")
		}
		cfg.maxMessageBytes = v
	}
	if v, ok, ferr := optInt64Field(tbl, "heartbeat_ms", 0); ferr != nil || (ok && v < 0) {
		if ferr == nil {
			ferr = errors.New("heartbeat_ms must be >= 0")
		}
		return cfg, ferr
	} else if ok {
		cfg.heartbeatDur = time.Duration(v) * time.Millisecond
	}
	if v, ok, ferr := optInt64Field(tbl, "pong_timeout_ms", 0); ferr != nil || (ok && v < 0) {
		if ferr == nil {
			ferr = errors.New("pong_timeout_ms must be >= 0")
		}
		return cfg, ferr
	} else if ok {
		cfg.pongTimeoutDur = time.Duration(v) * time.Millisecond
	}
	if v, ok, ferr := optInt64Field(tbl, "recv_queue_size", defaultWSRecvQueueSize); ferr != nil || (ok && v <= 0) {
		if ferr == nil {
			ferr = errors.New("recv_queue_size must be > 0")
		}
		return cfg, ferr
	} else if ok {
		cfg.recvQueueSize = int(v)
	}
	return cfg, err
}

func parseWSAcceptConfig(s *moelua.State, val moelua.Value) (*wsAcceptConfig, error) {
	cfg := &wsAcceptConfig{
		compression: websocket.CompressionDisabled,
	}
	if val.IsNil() {
		return cfg, nil
	}
	if !val.IsTable() {
		return nil, errors.New("websocket upgrade opts must be a table")
	}
	tbl := s.TableOf(val)
	var err error
	if cfg.subprotocols, err = parseStringSlice(s, tbl.GetString("subprotocols"), "subprotocols"); err != nil {
		return nil, err
	}
	if cfg.originPatterns, err = parseStringSlice(s, tbl.GetString("origin_patterns"), "origin_patterns"); err != nil {
		return nil, err
	}
	if cfg.insecureSkipOrigin, err = optBoolField(tbl, "insecure_skip_origin_verify", false); err != nil {
		return nil, err
	}
	if cfg.compression, err = parseCompressionMode(s, tbl); err != nil {
		return nil, err
	}
	if cfg.runtime, err = parseWSRuntimeConfig(tbl); err != nil {
		return nil, err
	}
	return cfg, nil
}

func encodeWSOpenInfo(s *moelua.State, info *wsOpenInfo) (moelua.Value, error) {
	if info == nil {
		return moelua.Nil(), nil
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("id", moelua.Int(int64(info.id))); err != nil {
		return moelua.Nil(), err
	}
	spVal, err := s.NewString(info.subprotocol)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("subprotocol", spVal); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

func encodeWSRecvResult(s *moelua.State, res *wsRecvResult) (moelua.Value, error) {
	if res == nil {
		return moelua.Nil(), nil
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 5)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	if res.timeout {
		if err := tbl.SetString("timeout", moelua.Bool(true)); err != nil {
			return moelua.Nil(), err
		}
		return tbl.Value(), nil
	}
	if res.closed {
		if err := tbl.SetString("closed", moelua.Bool(true)); err != nil {
			return moelua.Nil(), err
		}
		rv, err := s.NewString(res.reason)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString("reason", rv); err != nil {
			return moelua.Nil(), err
		}
		if res.closeCode != 0 {
			if err := tbl.SetString("code", moelua.Int(int64(res.closeCode))); err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	}
	dv, err := s.NewString(string(res.data))
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("data", dv); err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("binary", moelua.Bool(res.binary)); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

// lWSConnect(op_id, url[, opts]) opens a WebSocket client connection asynchronously.
func (m *httpManager) lWSConnect(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("ws_connect requires (op_id, url[, opts])")
	}
	opID, err := s.CheckInteger(args, 1)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	rawURL, err := s.CheckString(args, 2)
	if err != nil {
		return nil, err
	}
	parsedURL, uerr := url.Parse(rawURL)
	if uerr != nil || (parsedURL.Scheme != "ws" && parsedURL.Scheme != "wss" && parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Host == "" {
		msg := "invalid ws/wss url"
		if uerr != nil {
			msg = fmt.Sprintf("invalid url: %v", uerr)
		}
		return []moelua.Value{moelua.Bool(false), mustString(s, msg)}, nil
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	if m.isClosed() {
		return []moelua.Value{moelua.Bool(false), mustString(s, "http manager closed")}, nil
	}

	var headers stdhttp.Header
	var subprotocols []string
	timeoutMs := int64(defaultClientTimeout / time.Millisecond)
	compression := websocket.CompressionDisabled
	var rtCfg wsRuntimeConfig
	var tlsO *tlsOpts

	if len(args) >= 3 && !args[2].IsNil() {
		if !args[2].IsTable() {
			return []moelua.Value{moelua.Bool(false), mustString(s, "ws connect opts must be a table")}, nil
		}
		tbl := s.TableOf(args[2])
		if headers, err = parseHeadersTable(s, tbl.GetString("headers")); err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
		if subprotocols, err = parseStringSlice(s, tbl.GetString("subprotocols"), "subprotocols"); err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
		if v, ok, ferr := optInt64Field(tbl, "timeout_ms", timeoutMs); ferr != nil || (ok && v < 0) {
			if ferr == nil {
				ferr = errors.New("timeout_ms must be >= 0")
			}
			return []moelua.Value{moelua.Bool(false), mustString(s, ferr.Error())}, nil
		} else if ok {
			timeoutMs = v
		}
		if compression, err = parseCompressionMode(s, tbl); err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
		if rtCfg, err = parseWSRuntimeConfig(tbl); err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
		if tlsO, err = parseTLSOpts(s, tbl.GetString("tls")); err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
	}

	var customClient *tlsConfigWrapper
	if tlsO != nil {
		tlsCfg, terr := buildClientTLSConfig(m.baseTLS, m.node, tlsO)
		if terr != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, terr.Error())}, nil
		}
		tr := stdhttp.DefaultTransport.(*stdhttp.Transport).Clone()
		tr.TLSClientConfig = tlsCfg
		// WebSocket upgrade over HTTP/1.1 avoids h2 extended CONNECT incompatibilities.
		tr.ForceAttemptHTTP2 = false
		tr.TLSNextProto = make(map[string]func(string, *tls.Conn) stdhttp.RoundTripper)
		customClient = &tlsConfigWrapper{
			client: &stdhttp.Client{Transport: tr},
			tr:     tr,
		}
	}

	owner := actor.Handle()
	actorCtx := actor.Context()
	reqOpID := uint64(opID)

	go func() {
		ctx, cancel := context.WithCancel(actorCtx)
		stopClose := context.AfterFunc(m.closeCtx, cancel)
		defer stopClose()
		defer cancel()
		if timeoutMs > 0 {
			var tCancel context.CancelFunc
			ctx, tCancel = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
			defer tCancel()
		}

		// Use an HTTP/1.1 transport derived from baseTLS when no custom TLS override was given,
		// so WebSocket Dial works cleanly with HTTPS servers advertising HTTP/2 ALPN.
		var httpClient *stdhttp.Client
		var closeTransport func()
		if customClient != nil {
			httpClient = customClient.client
			closeTransport = customClient.tr.CloseIdleConnections
		} else {
			tr := stdhttp.DefaultTransport.(*stdhttp.Transport).Clone()
			if m.baseTLS != nil {
				tr.TLSClientConfig = m.baseTLS.Clone()
			} else {
				tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			tr.ForceAttemptHTTP2 = false
			tr.TLSNextProto = make(map[string]func(string, *tls.Conn) stdhttp.RoundTripper)
			httpClient = &stdhttp.Client{Transport: tr}
			closeTransport = tr.CloseIdleConnections
		}
		defer func() {
			if closeTransport != nil {
				closeTransport()
			}
		}()

		dialOpts := &websocket.DialOptions{
			HTTPClient:      httpClient,
			HTTPHeader:      headers,
			Subprotocols:    subprotocols,
			CompressionMode: compression,
		}
		var wsPtr atomic.Pointer[wsConn]
		dialOpts.OnPingReceived = func(context.Context, []byte) bool {
			if ws := wsPtr.Load(); ws != nil {
				ws.recordActivity()
			}
			return true
		}
		dialOpts.OnPongReceived = func(context.Context, []byte) {
			if ws := wsPtr.Load(); ws != nil {
				ws.recordActivity()
			}
		}
		conn, resp, derr := websocket.Dial(ctx, rawURL, dialOpts)
		if derr != nil {
			var respInfo *clientResponse
			if resp != nil {
				var snippet []byte
				if resp.Body != nil {
					// coder/websocket.Dial already exposes a bounded body prefix (first 1024 bytes in v1.8.15)
					// on non-101 handshake rejections; read it verbatim without imposing a misleading extra cap.
					snippet, _ = io.ReadAll(resp.Body)
					_ = resp.Body.Close()
				}
				respInfo = &clientResponse{
					status:     resp.StatusCode,
					statusText: resp.Status,
					proto:      resp.Proto,
					headers:    resp.Header.Clone(),
					body:       snippet,
				}
			}
			m.pushOpResult(owner, reqOpID, false, nil, derr.Error(), respInfo)
			return
		}
		ws := m.registerWS(conn, owner, nil, actorCtx, rtCfg)
		if ws == nil {
			_ = conn.CloseNow()
			m.pushOpResult(owner, reqOpID, false, nil, "http manager closed", nil)
			return
		}
		wsPtr.Store(ws)
		m.pushOpResult(owner, reqOpID, true, &wsOpenInfo{
			id:          ws.id,
			subprotocol: ws.subprotocol,
		}, "", nil)
	}()

	return []moelua.Value{moelua.Bool(true)}, nil
}

func (m *httpManager) checkWSOwner(s *moelua.State, wsID int64) (*wsConn, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	ws := m.getWS(uint64(wsID))
	if ws == nil {
		return nil, errors.New("websocket closed")
	}
	if ws.owner != actor.Handle() {
		return nil, errors.New("websocket belongs to another actor")
	}
	return ws, nil
}

// lWSRecv(ws_id, op_id[, timeout_ms]) receives the next frame.
// Returns (ok, immediate, result_or_err):
// - (true, true, result_table) when a frame/close is immediately available without yielding.
// - (true, false) when waiting asynchronously for op_id.
// - (false, true, err_str) on immediate misuse error (e.g. concurrent receive).
func (m *httpManager) lWSRecv(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("ws_recv requires (ws_id, op_id[, timeout_ms])")
	}
	wsID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	timeoutMs := int64(0)
	if len(args) >= 3 && !args[2].IsNil() {
		t, err := s.CheckInteger(args, 3)
		if err != nil || t < 0 {
			return nil, errors.New("timeout_ms must be >= 0")
		}
		timeoutMs = t
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	ws := m.getWS(uint64(wsID))
	if ws == nil {
		resTbl, err := encodeWSRecvResult(s, &wsRecvResult{closed: true, reason: "closed"})
		if err != nil {
			return nil, err
		}
		return []moelua.Value{moelua.Bool(true), moelua.Bool(true), resTbl}, nil
	}
	if ws.owner != actor.Handle() {
		return []moelua.Value{moelua.Bool(false), moelua.Bool(true), mustString(s, "websocket belongs to another actor")}, nil
	}

	ws.mu.Lock()
	if ws.receiving {
		ws.mu.Unlock()
		return []moelua.Value{moelua.Bool(false), moelua.Bool(true), mustString(s, "concurrent receive on websocket")}, nil
	}
	// Fast non-blocking path when a frame or close is already buffered.
	select {
	case frame, ok := <-ws.recvCh:
		ws.mu.Unlock()
		if !ok {
			code, reason := ws.terminalState()
			m.removeWS(ws.id)
			resTbl, err := encodeWSRecvResult(s, &wsRecvResult{closed: true, closeCode: code, reason: reason})
			if err != nil {
				return nil, err
			}
			return []moelua.Value{moelua.Bool(true), moelua.Bool(true), resTbl}, nil
		}
		resTbl, err := encodeWSRecvResult(s, &wsRecvResult{data: frame.data, binary: frame.binary})
		if err != nil {
			return nil, err
		}
		return []moelua.Value{moelua.Bool(true), moelua.Bool(true), resTbl}, nil
	default:
		ws.receiving = true
		ws.mu.Unlock()
	}

	owner := actor.Handle()
	reqOpID := uint64(opID)
	go func() {
		clearReceiving := func() {
			ws.mu.Lock()
			ws.receiving = false
			ws.mu.Unlock()
		}

		var timerCh <-chan struct{}
		var fallbackTimer <-chan time.Time
		if timeoutMs > 0 {
			tCtx, stop, err := m.node.Timer().WithTimeout(context.Background(), time.Duration(timeoutMs)*time.Millisecond)
			if err == nil {
				defer stop()
				timerCh = tCtx.Done()
			} else {
				t := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
				defer t.Stop()
				fallbackTimer = t.C
			}
		}

		select {
		case frame, ok := <-ws.recvCh:
			// Clear ws.receiving before pushing the result so the waking Lua
			// coroutine can immediately issue the next receive() on another worker.
			clearReceiving()
			if !ok {
				code, reason := ws.terminalState()
				m.removeWS(ws.id)
				m.pushOpResult(owner, reqOpID, true, &wsRecvResult{closed: true, closeCode: code, reason: reason}, "", nil)
				return
			}
			m.pushOpResult(owner, reqOpID, true, &wsRecvResult{data: frame.data, binary: frame.binary}, "", nil)
		case <-timerCh:
			clearReceiving()
			m.pushOpResult(owner, reqOpID, true, &wsRecvResult{timeout: true}, "", nil)
		case <-fallbackTimer:
			clearReceiving()
			m.pushOpResult(owner, reqOpID, true, &wsRecvResult{timeout: true}, "", nil)
		}
	}()

	return []moelua.Value{moelua.Bool(true), moelua.Bool(false)}, nil
}

// lWSSend(ws_id, op_id, data[, binary[, timeout_ms]]) writes a WebSocket message asynchronously.
func (m *httpManager) lWSSend(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 3 {
		return nil, errors.New("ws_send requires (ws_id, op_id, data[, binary[, timeout_ms]])")
	}
	wsID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	dataStr, err := s.CheckString(args, 3)
	if err != nil {
		return nil, err
	}
	binary := false
	if len(args) >= 4 && !args[3].IsNil() {
		binary = args[3].IsTrue()
	}
	timeoutMs := int64(0)
	if len(args) >= 5 && !args[4].IsNil() {
		t, err := s.CheckInteger(args, 5)
		if err != nil || t < 0 {
			return nil, errors.New("timeout_ms must be >= 0")
		}
		timeoutMs = t
	}
	ws, err := m.checkWSOwner(s, wsID)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}

	payload := []byte(dataStr)
	msgType := websocket.MessageText
	if binary {
		msgType = websocket.MessageBinary
	}
	owner := ws.owner
	reqOpID := uint64(opID)

	go func() {
		ctx := ws.lifeCtx
		var cancel context.CancelFunc
		if timeoutMs > 0 {
			ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
			defer cancel()
		}
		ws.recordActivity()
		if werr := ws.conn.Write(ctx, msgType, payload); werr != nil {
			m.pushOpResult(owner, reqOpID, false, nil, werr.Error(), nil)
			return
		}
		ws.recordActivity()
		m.pushOpResult(owner, reqOpID, true, nil, "", nil)
	}()

	return []moelua.Value{moelua.Bool(true)}, nil
}

// lWSPing(ws_id, op_id[, timeout_ms]) sends an RFC 6455 Ping and waits for Pong.
func (m *httpManager) lWSPing(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("ws_ping requires (ws_id, op_id[, timeout_ms])")
	}
	wsID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	timeoutMs := int64(5000)
	if len(args) >= 3 && !args[2].IsNil() {
		t, err := s.CheckInteger(args, 3)
		if err != nil || t < 0 {
			return nil, errors.New("timeout_ms must be >= 0")
		}
		timeoutMs = t
	}
	ws, err := m.checkWSOwner(s, wsID)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}

	owner := ws.owner
	reqOpID := uint64(opID)
	go func() {
		ctx := ws.lifeCtx
		var cancel context.CancelFunc
		if timeoutMs > 0 {
			ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
			defer cancel()
		}
		if perr := ws.conn.Ping(ctx); perr != nil {
			m.pushOpResult(owner, reqOpID, false, nil, perr.Error(), nil)
			return
		}
		ws.recordActivity()
		m.pushOpResult(owner, reqOpID, true, nil, "", nil)
	}()

	return []moelua.Value{moelua.Bool(true)}, nil
}

// lWSClose(ws_id, op_id[, code[, reason]]) performs an RFC 6455 close handshake asynchronously.
func (m *httpManager) lWSClose(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("ws_close requires (ws_id, op_id[, code[, reason]])")
	}
	wsID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	code := int64(websocket.StatusNormalClosure)
	if len(args) >= 3 && !args[2].IsNil() {
		code, err = s.CheckInteger(args, 3)
		if err != nil || code < 1000 || code > 4999 {
			return []moelua.Value{moelua.Bool(false), mustString(s, "invalid websocket close status code")}, nil
		}
	}
	reason := ""
	if len(args) >= 4 && !args[3].IsNil() {
		reason, err = s.CheckString(args, 4)
		if err != nil {
			return nil, err
		}
	}
	ws, err := m.checkWSOwner(s, wsID)
	if err != nil {
		return []moelua.Value{moelua.Bool(true), moelua.Bool(true)}, nil
	}
	owner := ws.owner
	reqOpID := uint64(opID)
	go func() {
		cerr := ws.closeGraceful(websocket.StatusCode(code), reason)
		m.removeWS(ws.id)
		if cerr != nil {
			m.pushOpResult(owner, reqOpID, false, nil, cerr.Error(), nil)
		} else {
			m.pushOpResult(owner, reqOpID, true, nil, "", nil)
		}
	}()
	return []moelua.Value{moelua.Bool(true), moelua.Bool(false)}, nil
}

// lWSCloseNow(ws_id) immediately closes a WebSocket without yielding (safe from __gc).
func (m *httpManager) lWSCloseNow(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, nil
	}
	wsID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	if ws := m.getWS(uint64(wsID)); ws != nil && ws.owner == actor.Handle() {
		ws.closeNow()
		m.removeWS(ws.id)
	}
	return nil, nil
}
