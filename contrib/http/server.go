package http

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	stdhttp "net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/yuchanns/moelua"
)

type onceListener struct {
	net.Listener
	once sync.Once
	err  error
}

func (l *onceListener) Close() error {
	l.once.Do(func() {
		l.err = l.Listener.Close()
	})
	return l.err
}

type httpServer struct {
	id                uint64
	mgr               *httpManager
	owner             uint32
	actorCtx          context.Context
	ln                net.Listener
	addr              string
	httpSrv           *stdhttp.Server
	tlsCfg            *tls.Config
	maxBodyBytes      int64
	streamRequestBody bool

	closeOnce sync.Once
	closed    bool // guarded by mgr.mu
	closedCh  chan struct{}
}

func (srv *httpServer) serve() {
	if srv.tlsCfg != nil {
		_ = srv.httpSrv.ServeTLS(srv.ln, "", "")
	} else {
		_ = srv.httpSrv.Serve(srv.ln)
	}
}

func (srv *httpServer) detachAndCloseWebSocketsAsync() <-chan struct{} {
	srv.mgr.mu.Lock()
	srv.closed = true
	delete(srv.mgr.servers, srv.id)
	var conns []*wsConn
	for id, ws := range srv.mgr.wsConns {
		if ws.serverID == srv.id {
			conns = append(conns, ws)
			delete(srv.mgr.wsConns, id)
		}
	}
	srv.mgr.mu.Unlock()

	done := make(chan struct{})
	if len(conns) == 0 {
		close(done)
		return done
	}

	var wg sync.WaitGroup
	wg.Add(len(conns))
	for _, ws := range conns {
		if ws.stopActor != nil {
			ws.stopActor()
		}
		ws.lifeCancel()
		go func(c *wsConn) {
			defer wg.Done()
			c.closeNow()
			<-c.doneCh
		}(ws)
	}
	go func() {
		wg.Wait()
		close(done)
	}()
	return done
}

func (srv *httpServer) closeImmediate() {
	srv.closeOnce.Do(func() {
		close(srv.closedCh)
		_ = srv.ln.Close()
		srv.detachAndCloseWebSocketsAsync()
		srv.abortExchanges(stdhttp.StatusServiceUnavailable, "server closed")
		_ = srv.httpSrv.Close()
	})
}

func (srv *httpServer) shutdown(timeout time.Duration) error {
	var err error
	srv.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		close(srv.closedCh)
		_ = srv.ln.Close()
		wsDone := srv.detachAndCloseWebSocketsAsync()

		if serr := srv.httpSrv.Shutdown(ctx); serr != nil {
			err = serr
			srv.abortExchanges(stdhttp.StatusServiceUnavailable, "server closed")
			_ = srv.httpSrv.Close()
		}

		select {
		case <-wsDone:
		case <-ctx.Done():
			if err == nil {
				err = ctx.Err()
			}
		}
	})
	return err
}

func (srv *httpServer) abortExchanges(status int, msg string) {
	srv.mgr.mu.Lock()
	var list []*httpExchange
	for _, ex := range srv.mgr.exchanges {
		if ex.serverID == srv.id {
			list = append(list, ex)
		}
	}
	srv.mgr.mu.Unlock()
	for _, ex := range list {
		ex.abort(status, msg)
	}
}

type serverRequestData struct {
	method        string
	path          string
	rawPath       string
	query         string
	queryParams   url.Values
	host          string
	remoteAddr    string
	proto         string
	isTLS         bool
	tlsServerName string
	headers       stdhttp.Header
	body          []byte
	streamBody    bool
}

func encodeServerRequest(s *moelua.State, req *serverRequestData) (moelua.Value, error) {
	if req == nil {
		return moelua.Nil(), nil
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 14)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	setStr := func(k, v string) error {
		sv, serr := s.NewString(v)
		if serr != nil {
			return serr
		}
		return tbl.SetString(k, sv)
	}
	if err := setStr("method", req.method); err != nil {
		return moelua.Nil(), err
	}
	if err := setStr("path", req.path); err != nil {
		return moelua.Nil(), err
	}
	if err := setStr("raw_path", req.rawPath); err != nil {
		return moelua.Nil(), err
	}
	if err := setStr("query", req.query); err != nil {
		return moelua.Nil(), err
	}
	qpVal, err := encodeQueryValues(s, req.queryParams)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("query_params", qpVal); err != nil {
		return moelua.Nil(), err
	}
	if err := setStr("host", req.host); err != nil {
		return moelua.Nil(), err
	}
	if err := setStr("remote_addr", req.remoteAddr); err != nil {
		return moelua.Nil(), err
	}
	if err := setStr("proto", req.proto); err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("tls", moelua.Bool(req.isTLS)); err != nil {
		return moelua.Nil(), err
	}
	if req.tlsServerName != "" {
		if err := setStr("tls_server_name", req.tlsServerName); err != nil {
			return moelua.Nil(), err
		}
	}
	hdrVal, err := encodeHTTPHeaders(s, req.headers, true)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("headers", hdrVal); err != nil {
		return moelua.Nil(), err
	}
	if !req.streamBody {
		bv, berr := s.NewString(string(req.body))
		if berr != nil {
			return moelua.Nil(), berr
		}
		if err := tbl.SetString("body", bv); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

type exchangeCmdKind uint8

const (
	cmdResSend exchangeCmdKind = iota + 1
	cmdResStreamStart
	cmdResStreamWrite
	cmdResClose
	cmdResAbort
	cmdResUpgradeWS
)

type exchangeCmd struct {
	kind    exchangeCmdKind
	opID    uint64
	status  int
	headers stdhttp.Header
	body    []byte
	flush   bool
	wsOpts  *wsAcceptConfig
}

type httpExchange struct {
	id       uint64
	mgr      *httpManager
	serverID uint64
	owner    uint32
	actorCtx context.Context

	mu          sync.Mutex
	closed      bool
	aborted     bool
	abortStatus int
	abortMsg    string
	writing     bool
	rc          *stdhttp.ResponseController
	abortWG     sync.WaitGroup
	queue       []exchangeCmd
	notifyCh    chan struct{}
	reqBody     io.Reader
	reqReading  bool
	reqEOF      bool
	reqErr      error
	reqReadWG   sync.WaitGroup
}

func newHTTPExchange(mgr *httpManager, srv *httpServer, reqBody io.Reader, rc *stdhttp.ResponseController) *httpExchange {
	return &httpExchange{
		id:       mgr.allocID(),
		mgr:      mgr,
		serverID: srv.id,
		owner:    srv.owner,
		actorCtx: srv.actorCtx,
		rc:       rc,
		notifyCh: make(chan struct{}, 1),
		reqBody:  reqBody,
		reqEOF:   reqBody == nil,
	}
}

func (ex *httpExchange) enqueue(cmd exchangeCmd) bool {
	ex.mu.Lock()
	if ex.closed || ex.aborted {
		ex.mu.Unlock()
		return false
	}
	ex.queue = append(ex.queue, cmd)
	ex.mu.Unlock()
	select {
	case ex.notifyCh <- struct{}{}:
	default:
	}
	return true
}

func (ex *httpExchange) abort(status int, msg string) {
	ex.mu.Lock()
	if ex.closed {
		ex.mu.Unlock()
		return
	}
	if !ex.aborted {
		ex.aborted = true
		ex.abortStatus = status
		ex.abortMsg = msg
	}
	var interruptRC *stdhttp.ResponseController
	if ex.writing && ex.rc != nil {
		interruptRC = ex.rc
		ex.abortWG.Add(1)
	}
	ex.mu.Unlock()

	if interruptRC != nil {
		// Unblock any in-flight Write/Flush without holding ex.mu. abortWG ensures
		// ServeHTTP cannot return (or recycle ResponseWriter) until SetWriteDeadline finishes.
		_ = interruptRC.SetWriteDeadline(time.Unix(1, 0))
		ex.abortWG.Done()
	}

	select {
	case ex.notifyCh <- struct{}{}:
	default:
	}
}

func (ex *httpExchange) abortInfo() (bool, int, string) {
	ex.mu.Lock()
	aborted, status, msg := ex.aborted, ex.abortStatus, ex.abortMsg
	ex.mu.Unlock()
	return aborted, status, msg
}

func (ex *httpExchange) beginWrite() bool {
	ex.mu.Lock()
	if ex.aborted {
		ex.mu.Unlock()
		return false
	}
	ex.writing = true
	ex.mu.Unlock()
	return true
}

func (ex *httpExchange) endWrite() {
	ex.mu.Lock()
	ex.writing = false
	ex.mu.Unlock()
}

func (ex *httpExchange) popAll() []exchangeCmd {
	ex.mu.Lock()
	if len(ex.queue) == 0 {
		ex.mu.Unlock()
		return nil
	}
	cmds := ex.queue
	ex.queue = nil
	ex.mu.Unlock()
	return cmds
}

func (ex *httpExchange) finish(rc *stdhttp.ResponseController) {
	ex.mu.Lock()
	ex.closed = true
	reading := ex.reqReading
	rem := ex.queue
	ex.queue = nil
	ex.mu.Unlock()

	if reading && rc != nil {
		// Unblock any active request-body read before ServeHTTP returns so r.Body
		// is never touched after ServeHTTP exits.
		_ = rc.SetReadDeadline(time.Now())
	}
	ex.reqReadWG.Wait()
	ex.abortWG.Wait()

	ex.mgr.removeExchange(ex.id)
	for _, cmd := range rem {
		if cmd.opID != 0 {
			ex.mgr.pushOpResult(ex.owner, cmd.opID, false, nil, "http exchange closed", nil)
		}
	}
}

func failExchangeOps(mgr *httpManager, owner uint32, cmds []exchangeCmd, reason string) {
	for _, cmd := range cmds {
		if cmd.opID != 0 {
			mgr.pushOpResult(owner, cmd.opID, false, nil, reason, nil)
		}
	}
}

func applyHeaders(dst, src stdhttp.Header) {
	for k, vals := range src {
		dst.Del(k)
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func (srv *httpServer) ServeHTTP(w stdhttp.ResponseWriter, r *stdhttp.Request) {
	isWSUpgrade := strings.EqualFold(r.Header.Get("Upgrade"), "websocket")

	var bodyBytes []byte
	var reqBodyReader io.Reader
	if srv.streamRequestBody && !isWSUpgrade {
		if r.Body != nil {
			reqBodyReader = r.Body
			if srv.maxBodyBytes > 0 {
				// Pass nil ResponseWriter so concurrent req:read() goroutines never touch w.
				reqBodyReader = stdhttp.MaxBytesReader(nil, r.Body, srv.maxBodyBytes)
			}
		}
	} else if r.Body != nil && !isWSUpgrade {
		reader := io.Reader(r.Body)
		if srv.maxBodyBytes > 0 {
			reader = stdhttp.MaxBytesReader(w, r.Body, srv.maxBodyBytes)
		}
		var err error
		bodyBytes, err = io.ReadAll(reader)
		if err != nil {
			var maxErr *stdhttp.MaxBytesError
			if errors.As(err, &maxErr) {
				stdhttp.Error(w, "request body too large", stdhttp.StatusRequestEntityTooLarge)
				return
			}
			stdhttp.Error(w, "failed to read request body", stdhttp.StatusBadRequest)
			return
		}
	}

	reqData := &serverRequestData{
		method:      r.Method,
		path:        r.URL.Path,
		rawPath:     r.URL.EscapedPath(),
		query:       r.URL.RawQuery,
		queryParams: r.URL.Query(),
		host:        r.Host,
		remoteAddr:  r.RemoteAddr,
		proto:       r.Proto,
		isTLS:       r.TLS != nil,
		headers:     r.Header.Clone(),
		body:        bodyBytes,
		streamBody:  srv.streamRequestBody && !isWSUpgrade,
	}
	if r.TLS != nil {
		reqData.tlsServerName = r.TLS.ServerName
	}

	rc := stdhttp.NewResponseController(w)
	if srv.streamRequestBody && !isWSUpgrade {
		// Enable full-duplex before exposing reqBodyReader to Lua so concurrent
		// req:read() and res:write() never race on response writer flags.
		_ = rc.EnableFullDuplex()
	}
	ex := newHTTPExchange(srv.mgr, srv, reqBodyReader, rc)
	if !srv.mgr.addExchange(ex) {
		stdhttp.Error(w, "server closed", stdhttp.StatusServiceUnavailable)
		return
	}
	defer ex.finish(rc)

	if !srv.mgr.pushEvent(srv.owner, &httpEvent{
		kind:       evServerRequest,
		serverID:   srv.id,
		exchangeID: ex.id,
		val:        reqData,
	}) {
		stdhttp.Error(w, "service unavailable", stdhttp.StatusServiceUnavailable)
		return
	}

	headersSent := false
	streaming := false

	handleAbort := func(status int, msg string, pending []exchangeCmd) {
		if !headersSent {
			if status >= 100 && status <= 599 {
				stdhttp.Error(w, msg, status)
			}
			headersSent = true
		}
		srv.mgr.pushEvent(srv.owner, &httpEvent{
			kind:       evExchangeClosed,
			exchangeID: ex.id,
		})
		failExchangeOps(srv.mgr, srv.owner, pending, "http exchange aborted")
	}

	for {
		cmds := ex.popAll()
		if aborted, status, msg := ex.abortInfo(); aborted {
			handleAbort(status, msg, cmds)
			return
		}
		for i, cmd := range cmds {
			if aborted, status, msg := ex.abortInfo(); aborted {
				handleAbort(status, msg, cmds[i:])
				return
			}
			switch cmd.kind {
			case cmdResSend:
				if headersSent {
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, "response headers already sent", nil)
					}
					continue
				}
				status := cmd.status
				if status < 100 || status > 599 {
					status = stdhttp.StatusOK
				}
				if !ex.beginWrite() {
					_, aStatus, aMsg := ex.abortInfo()
					handleAbort(aStatus, aMsg, cmds[i:])
					return
				}
				applyHeaders(w.Header(), cmd.headers)
				w.WriteHeader(status)
				headersSent = true
				var werr error
				if len(cmd.body) > 0 {
					_, werr = w.Write(cmd.body)
				}
				ex.endWrite()
				if cmd.opID != 0 {
					if werr != nil {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, werr.Error(), nil)
					} else {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, true, nil, "", nil)
					}
				}
				failExchangeOps(srv.mgr, srv.owner, cmds[i+1:], "http exchange closed")
				return

			case cmdResStreamStart:
				if headersSent {
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, "response headers already sent", nil)
					}
					continue
				}
				status := cmd.status
				if status < 100 || status > 599 {
					status = stdhttp.StatusOK
				}
				if !ex.beginWrite() {
					_, aStatus, aMsg := ex.abortInfo()
					handleAbort(aStatus, aMsg, cmds[i:])
					return
				}
				applyHeaders(w.Header(), cmd.headers)
				w.WriteHeader(status)
				ferr := rc.Flush()
				ex.endWrite()
				if errors.Is(ferr, stdhttp.ErrNotSupported) {
					ferr = nil
				}
				headersSent = true
				if ferr != nil {
					srv.mgr.pushEvent(srv.owner, &httpEvent{
						kind:       evExchangeClosed,
						exchangeID: ex.id,
					})
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, ferr.Error(), nil)
					}
					failExchangeOps(srv.mgr, srv.owner, cmds[i+1:], "http exchange closed")
					return
				}
				streaming = true
				if cmd.opID != 0 {
					srv.mgr.pushOpResult(srv.owner, cmd.opID, true, nil, "", nil)
				}

			case cmdResStreamWrite:
				if !streaming {
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, "response stream not started", nil)
					}
					continue
				}
				if !ex.beginWrite() {
					_, aStatus, aMsg := ex.abortInfo()
					handleAbort(aStatus, aMsg, cmds[i:])
					return
				}
				var werr error
				if len(cmd.body) > 0 {
					_, werr = w.Write(cmd.body)
				}
				if werr == nil && cmd.flush {
					werr = rc.Flush()
					if errors.Is(werr, stdhttp.ErrNotSupported) {
						werr = nil
					}
				}
				ex.endWrite()
				if werr != nil {
					srv.mgr.pushEvent(srv.owner, &httpEvent{
						kind:       evExchangeClosed,
						exchangeID: ex.id,
					})
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, werr.Error(), nil)
					}
					failExchangeOps(srv.mgr, srv.owner, cmds[i+1:], "http exchange closed")
					return
				}
				if cmd.opID != 0 {
					srv.mgr.pushOpResult(srv.owner, cmd.opID, true, nil, "", nil)
				}

			case cmdResUpgradeWS:
				if headersSent {
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, "response headers already sent", nil)
					}
					continue
				}
				headersSent = true
				wsCfg := cmd.wsOpts
				if wsCfg == nil {
					wsCfg = &wsAcceptConfig{}
				}
				var wsPtr atomic.Pointer[wsConn]
				acceptOpts := &websocket.AcceptOptions{
					Subprotocols:       wsCfg.subprotocols,
					InsecureSkipVerify: wsCfg.insecureSkipOrigin,
					OriginPatterns:     wsCfg.originPatterns,
					CompressionMode:    wsCfg.compression,
					OnPingReceived: func(context.Context, []byte) bool {
						if ws := wsPtr.Load(); ws != nil {
							ws.recordActivity()
						}
						return true
					},
					OnPongReceived: func(context.Context, []byte) {
						if ws := wsPtr.Load(); ws != nil {
							ws.recordActivity()
						}
					},
				}
				if len(cmd.headers) > 0 {
					applyHeaders(w.Header(), cmd.headers)
				}
				conn, aerr := websocket.Accept(w, r, acceptOpts)
				if aerr != nil {
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, aerr.Error(), nil)
					}
					for _, rest := range cmds[i+1:] {
						if rest.opID != 0 {
							srv.mgr.pushOpResult(srv.owner, rest.opID, false, nil, "http exchange closed", nil)
						}
					}
					return
				}
				ws := srv.mgr.registerWS(conn, srv.owner, srv, srv.actorCtx, wsCfg.runtime)
				if ws == nil {
					_ = conn.CloseNow()
					if cmd.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, cmd.opID, false, nil, "server closed", nil)
					}
					for _, rest := range cmds[i+1:] {
						if rest.opID != 0 {
							srv.mgr.pushOpResult(srv.owner, rest.opID, false, nil, "http exchange closed", nil)
						}
					}
					return
				}
				wsPtr.Store(ws)
				if cmd.opID != 0 {
					srv.mgr.pushOpResult(srv.owner, cmd.opID, true, &wsOpenInfo{
						id:          ws.id,
						subprotocol: ws.subprotocol,
					}, "", nil)
				}
				// Finish exchange immediately so no further HTTP commands target it,
				// while holding ServeHTTP open until the WebSocket finishes (required for HTTP/2).
				for _, rest := range cmds[i+1:] {
					if rest.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, rest.opID, false, nil, "http exchange upgraded to websocket", nil)
					}
				}
				ex.finish(rc)
				select {
				case <-ws.doneCh:
				case <-srv.closedCh:
					go ws.closeNow()
				case <-srv.actorCtx.Done():
					go ws.closeNow()
				case <-srv.mgr.closeCtx.Done():
					go ws.closeNow()
				}
				return

			case cmdResClose:
				if !headersSent {
					w.WriteHeader(stdhttp.StatusNoContent)
					headersSent = true
				}
				if cmd.opID != 0 {
					srv.mgr.pushOpResult(srv.owner, cmd.opID, true, nil, "", nil)
				}
				for _, rest := range cmds[i+1:] {
					if rest.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, rest.opID, false, nil, "http exchange closed", nil)
					}
				}
				return

			case cmdResAbort:
				if !headersSent {
					status := cmd.status
					if status >= 100 && status <= 599 {
						stdhttp.Error(w, string(cmd.body), status)
					}
					headersSent = true
				}
				srv.mgr.pushEvent(srv.owner, &httpEvent{
					kind:       evExchangeClosed,
					exchangeID: ex.id,
				})
				for _, rest := range cmds[i+1:] {
					if rest.opID != 0 {
						srv.mgr.pushOpResult(srv.owner, rest.opID, false, nil, "http exchange aborted", nil)
					}
				}
				return
			}
		}

		select {
		case <-ex.notifyCh:
		case <-r.Context().Done():
			srv.mgr.pushEvent(srv.owner, &httpEvent{
				kind:       evExchangeClosed,
				exchangeID: ex.id,
			})
			return
		case <-srv.actorCtx.Done():
			if !headersSent {
				stdhttp.Error(w, "service unavailable", stdhttp.StatusServiceUnavailable)
			}
			return
		case <-srv.mgr.closeCtx.Done():
			if !headersSent {
				stdhttp.Error(w, "server closed", stdhttp.StatusServiceUnavailable)
			}
			srv.mgr.pushEvent(srv.owner, &httpEvent{
				kind:       evExchangeClosed,
				exchangeID: ex.id,
			})
			return
		}
	}
}

func (m *httpManager) addServer(srv *httpServer) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.servers[srv.id] = srv
	return true
}

func (m *httpManager) getServer(id uint64) *httpServer {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.servers[id]
}

func (m *httpManager) addExchange(ex *httpExchange) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.exchanges[ex.id] = ex
	return true
}

func (m *httpManager) getExchange(id uint64) *httpExchange {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.exchanges[id]
}

func (m *httpManager) removeExchange(id uint64) {
	m.mu.Lock()
	delete(m.exchanges, id)
	m.mu.Unlock()
}

// lListen(addr[, opts]) binds a TCP listener and starts a Go net/http.Server.
// Returns (server_id, bound_addr) or (nil, err).
func (m *httpManager) lListen(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	addr, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	if m.isClosed() {
		return []moelua.Value{moelua.Nil(), mustString(s, "http manager closed")}, nil
	}

	maxBody := m.defaultMaxBodyBytes
	streamReqBody := false
	readHeaderTimeout := defaultReadHeaderTime
	idleTimeout := defaultIdleTimeout
	enableH2C := false
	var tlsO *tlsOpts

	if len(args) >= 2 && !args[1].IsNil() {
		if !args[1].IsTable() {
			return nil, errors.New("listen opts must be a table")
		}
		tbl := s.TableOf(args[1])
		if v, ok, ferr := optInt64Field(tbl, "max_body_bytes", maxBody); ferr != nil {
			return []moelua.Value{moelua.Nil(), mustString(s, ferr.Error())}, nil
		} else if ok {
			maxBody = v
		}
		if v, ferr := optBoolField(tbl, "stream_request_body", false); ferr != nil {
			return []moelua.Value{moelua.Nil(), mustString(s, ferr.Error())}, nil
		} else {
			streamReqBody = v
		}
		if v, ok, ferr := optInt64Field(tbl, "read_header_timeout_ms", int64(readHeaderTimeout/time.Millisecond)); ferr != nil || (ok && v < 0) {
			if ferr == nil {
				ferr = errors.New("read_header_timeout_ms must be >= 0")
			}
			return []moelua.Value{moelua.Nil(), mustString(s, ferr.Error())}, nil
		} else if ok {
			readHeaderTimeout = time.Duration(v) * time.Millisecond
		}
		if v, ok, ferr := optInt64Field(tbl, "idle_timeout_ms", int64(idleTimeout/time.Millisecond)); ferr != nil || (ok && v < 0) {
			if ferr == nil {
				ferr = errors.New("idle_timeout_ms must be >= 0")
			}
			return []moelua.Value{moelua.Nil(), mustString(s, ferr.Error())}, nil
		} else if ok {
			idleTimeout = time.Duration(v) * time.Millisecond
		}
		if v, ferr := optBoolField(tbl, "h2c", false); ferr != nil {
			return []moelua.Value{moelua.Nil(), mustString(s, ferr.Error())}, nil
		} else {
			enableH2C = v
		}
		var terr error
		tlsO, terr = parseTLSOpts(s, tbl.GetString("tls"))
		if terr != nil {
			return []moelua.Value{moelua.Nil(), mustString(s, terr.Error())}, nil
		}
	}

	var tlsCfg *tls.Config
	if tlsO != nil {
		tlsCfg, err = buildServerTLSConfig(m.baseTLS, m.node, tlsO)
		if err != nil {
			return []moelua.Value{moelua.Nil(), mustString(s, err.Error())}, nil
		}
	}

	rawLn, lerr := net.Listen("tcp", addr)
	if lerr != nil {
		return []moelua.Value{moelua.Nil(), mustString(s, lerr.Error())}, nil
	}
	ln := &onceListener{Listener: rawLn}

	srv := &httpServer{
		id:                m.allocID(),
		mgr:               m,
		owner:             actor.Handle(),
		actorCtx:          actor.Context(),
		ln:                ln,
		addr:              ln.Addr().String(),
		tlsCfg:            tlsCfg,
		maxBodyBytes:      maxBody,
		streamRequestBody: streamReqBody,
		closedCh:          make(chan struct{}),
	}
	httpSrv := &stdhttp.Server{
		Handler:           srv,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
	}
	if enableH2C && tlsCfg == nil {
		var protos stdhttp.Protocols
		protos.SetHTTP1(true)
		protos.SetUnencryptedHTTP2(true)
		httpSrv.Protocols = &protos
	}
	srv.httpSrv = httpSrv

	if !m.addServer(srv) {
		_ = ln.Close()
		return []moelua.Value{moelua.Nil(), mustString(s, "http manager closed")}, nil
	}

	go func() {
		select {
		case <-srv.actorCtx.Done():
			srv.closeImmediate()
		case <-m.closeCtx.Done():
			srv.closeImmediate()
		case <-srv.closedCh:
		}
	}()
	go srv.serve()

	addrVal, serr := s.NewString(srv.addr)
	if serr != nil {
		srv.closeImmediate()
		return nil, serr
	}
	return []moelua.Value{moelua.Int(int64(srv.id)), addrVal}, nil
}

// lServerClose(server_id, op_id[, timeout_ms]) gracefully shuts down an HTTP server.
func (m *httpManager) lServerClose(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("server_close requires (server_id, op_id[, timeout_ms])")
	}
	srvID, err := s.CheckInteger(args, 1)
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
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	srv := m.getServer(uint64(srvID))
	if srv == nil {
		return []moelua.Value{moelua.Bool(true), moelua.Bool(true)}, nil
	}
	if srv.owner != actor.Handle() {
		return []moelua.Value{moelua.Bool(false), mustString(s, "server belongs to another actor")}, nil
	}
	owner := actor.Handle()
	reqOpID := uint64(opID)
	go func() {
		err := srv.shutdown(time.Duration(timeoutMs) * time.Millisecond)
		if err != nil {
			m.pushOpResult(owner, reqOpID, false, nil, err.Error(), nil)
		} else {
			m.pushOpResult(owner, reqOpID, true, nil, "", nil)
		}
	}()
	return []moelua.Value{moelua.Bool(true), moelua.Bool(false)}, nil
}

// lServerCloseNow(server_id) immediately closes an HTTP server (safe from __gc).
func (m *httpManager) lServerCloseNow(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, nil
	}
	srvID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	if srv := m.getServer(uint64(srvID)); srv != nil && srv.owner == actor.Handle() {
		srv.closeImmediate()
	}
	return nil, nil
}

func (m *httpManager) checkExchangeOwner(s *moelua.State, exID int64) (*httpExchange, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	ex := m.getExchange(uint64(exID))
	if ex == nil {
		return nil, errors.New("http exchange closed")
	}
	if ex.owner != actor.Handle() {
		return nil, errors.New("http exchange belongs to another actor")
	}
	return ex, nil
}

// lReqRead(exchange_id, op_id[, max_bytes]) reads one chunk from a streamed request body
// independently of the response command loop so full-duplex handlers can read and write concurrently.
func (m *httpManager) lReqRead(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("req_read requires (exchange_id, op_id[, max_bytes])")
	}
	exID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	maxBytes := 32 * 1024
	if len(args) >= 3 && !args[2].IsNil() {
		n, err := s.CheckInteger(args, 3)
		if err != nil || n <= 0 {
			return nil, errors.New("max_bytes must be positive")
		}
		if n > 4<<20 {
			n = 4 << 20
		}
		maxBytes = int(n)
	}
	ex, err := m.checkExchangeOwner(s, exID)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}

	ex.mu.Lock()
	if ex.closed {
		ex.mu.Unlock()
		return []moelua.Value{moelua.Bool(false), mustString(s, "http exchange closed")}, nil
	}
	if ex.reqErr != nil {
		rerr := ex.reqErr
		ex.reqErr = nil
		ex.reqEOF = true
		ex.mu.Unlock()
		m.pushOpResult(ex.owner, uint64(opID), false, nil, rerr.Error(), nil)
		return []moelua.Value{moelua.Bool(true)}, nil
	}
	if ex.reqEOF {
		ex.mu.Unlock()
		m.pushOpResult(ex.owner, uint64(opID), true, nil, "", nil)
		return []moelua.Value{moelua.Bool(true)}, nil
	}
	if ex.reqReading {
		ex.mu.Unlock()
		return []moelua.Value{moelua.Bool(false), mustString(s, "concurrent read on request body")}, nil
	}
	ex.reqReading = true
	reader := ex.reqBody
	ex.reqReadWG.Add(1)
	ex.mu.Unlock()

	owner := ex.owner
	reqOpID := uint64(opID)
	go func() {
		defer ex.reqReadWG.Done()
		buf := make([]byte, maxBytes)
		n, rerr := readChunk(reader, buf)

		ex.mu.Lock()
		ex.reqReading = false
		if errors.Is(rerr, io.EOF) {
			ex.reqEOF = true
		} else if rerr != nil {
			if n > 0 {
				ex.reqErr = rerr
			} else {
				ex.reqEOF = true
			}
		}
		ex.mu.Unlock()

		if n > 0 {
			m.pushOpResult(owner, reqOpID, true, buf[:n], "", nil)
			return
		}
		if errors.Is(rerr, io.EOF) {
			m.pushOpResult(owner, reqOpID, true, nil, "", nil)
			return
		}
		m.pushOpResult(owner, reqOpID, false, nil, rerr.Error(), nil)
	}()
	return []moelua.Value{moelua.Bool(true)}, nil
}

// lResSend(exchange_id, op_id, status, body, headers) sends a full HTTP response.
func (m *httpManager) lResSend(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 3 {
		return nil, errors.New("res_send requires (exchange_id, op_id, status[, body[, headers]])")
	}
	exID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	status, err := s.CheckInteger(args, 3)
	if err != nil {
		return nil, err
	}
	var body []byte
	if len(args) >= 4 && !args[3].IsNil() {
		if !args[3].IsString() {
			return []moelua.Value{moelua.Bool(false), mustString(s, "response body must be a string")}, nil
		}
		if sv, ok := s.StringView(args[3]); ok {
			body = []byte(sv)
		} else {
			bs, _ := s.ToString(args[3])
			body = []byte(bs)
		}
	}
	var hdrs stdhttp.Header
	if len(args) >= 5 && !args[4].IsNil() {
		hdrs, err = parseHeadersTable(s, args[4])
		if err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
	}
	ex, err := m.checkExchangeOwner(s, exID)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	if !ex.enqueue(exchangeCmd{
		kind:    cmdResSend,
		opID:    uint64(opID),
		status:  int(status),
		headers: hdrs,
		body:    body,
	}) {
		return []moelua.Value{moelua.Bool(false), mustString(s, "http exchange closed")}, nil
	}
	return []moelua.Value{moelua.Bool(true)}, nil
}

// lResStreamStart(exchange_id, op_id, status, headers) writes status + headers and flushes immediately.
func (m *httpManager) lResStreamStart(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 3 {
		return nil, errors.New("res_stream_start requires (exchange_id, op_id, status[, headers])")
	}
	exID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	status, err := s.CheckInteger(args, 3)
	if err != nil {
		return nil, err
	}
	var hdrs stdhttp.Header
	if len(args) >= 4 && !args[3].IsNil() {
		hdrs, err = parseHeadersTable(s, args[3])
		if err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
	}
	ex, err := m.checkExchangeOwner(s, exID)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	if !ex.enqueue(exchangeCmd{
		kind:    cmdResStreamStart,
		opID:    uint64(opID),
		status:  int(status),
		headers: hdrs,
	}) {
		return []moelua.Value{moelua.Bool(false), mustString(s, "http exchange closed")}, nil
	}
	return []moelua.Value{moelua.Bool(true)}, nil
}

// lResStreamWrite(exchange_id, op_id, chunk[, flush]) writes a chunk to a streaming HTTP/SSE response.
func (m *httpManager) lResStreamWrite(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 3 {
		return nil, errors.New("res_stream_write requires (exchange_id, op_id, chunk[, flush])")
	}
	exID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	chunkBytes, err := checkBytes(s, args, 3)
	if err != nil {
		return nil, err
	}
	flush := true
	if len(args) >= 4 && !args[3].IsNil() {
		flush = args[3].IsTrue()
	}
	ex, err := m.checkExchangeOwner(s, exID)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	if !ex.enqueue(exchangeCmd{
		kind:  cmdResStreamWrite,
		opID:  uint64(opID),
		body:  chunkBytes,
		flush: flush,
	}) {
		return []moelua.Value{moelua.Bool(false), mustString(s, "http exchange closed")}, nil
	}
	return []moelua.Value{moelua.Bool(true)}, nil
}

// lResClose(exchange_id, op_id) finishes a streaming HTTP response cleanly.
func (m *httpManager) lResClose(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("res_close requires (exchange_id, op_id)")
	}
	exID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	ex, err := m.checkExchangeOwner(s, exID)
	if err != nil {
		return []moelua.Value{moelua.Bool(true), moelua.Bool(true)}, nil
	}
	if !ex.enqueue(exchangeCmd{kind: cmdResClose, opID: uint64(opID)}) {
		return []moelua.Value{moelua.Bool(true), moelua.Bool(true)}, nil
	}
	return []moelua.Value{moelua.Bool(true), moelua.Bool(false)}, nil
}

// lResAbort(exchange_id, status, msg) aborts an HTTP exchange without yielding (safe from __gc/error cleanup).
func (m *httpManager) lResAbort(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, nil
	}
	exID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	status := int64(0)
	if len(args) >= 2 && !args[1].IsNil() {
		status, _ = s.CheckInteger(args, 2)
	}
	msg := ""
	if len(args) >= 3 && !args[2].IsNil() {
		msg, _ = s.OptString(args, 3, "")
	}
	if ex := m.getExchange(uint64(exID)); ex != nil && ex.owner == actor.Handle() {
		ex.abort(int(status), msg)
	}
	return nil, nil
}

// lResUpgradeWS(exchange_id, op_id[, opts[, headers]]) upgrades an HTTP request to a WebSocket on the same port.
func (m *httpManager) lResUpgradeWS(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("res_upgrade_ws requires (exchange_id, op_id[, opts[, headers]])")
	}
	exID, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	opID, err := s.CheckInteger(args, 2)
	if err != nil || opID <= 0 {
		return nil, errors.New("invalid op_id")
	}
	var optsVal moelua.Value = moelua.Nil()
	if len(args) >= 3 {
		optsVal = args[2]
	}
	wsCfg, err := parseWSAcceptConfig(s, optsVal)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	var hdrs stdhttp.Header
	if len(args) >= 4 && !args[3].IsNil() {
		hdrs, err = parseHeadersTable(s, args[3])
		if err != nil {
			return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
		}
	}
	ex, err := m.checkExchangeOwner(s, exID)
	if err != nil {
		return []moelua.Value{moelua.Bool(false), mustString(s, err.Error())}, nil
	}
	if !ex.enqueue(exchangeCmd{
		kind:    cmdResUpgradeWS,
		opID:    uint64(opID),
		headers: hdrs,
		wsOpts:  wsCfg,
	}) {
		return []moelua.Value{moelua.Bool(false), mustString(s, "http exchange closed")}, nil
	}
	return []moelua.Value{moelua.Bool(true)}, nil
}
