// Package http provides a Go-native HTTP/1.1, HTTP/2, HTTPS, SSE, and WebSocket
// contrib module for spacenet backed by net/http, crypto/tls, and coder/websocket,
// plus a net/http.Handler bridge for dispatching Go HTTP requests to Lua actors.
package http

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	stdhttp "net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

const (
	// PTypeHTTP is the spacenet protocol ID used to deliver asynchronous HTTP
	// and WebSocket events from Go goroutines to Lua actors.
	PTypeHTTP uint8 = 240

	extKey                 = "contrib.http.manager"
	defaultMaxBodyBytes    = 10 << 20 // 10 MiB
	defaultWSMaxMsgBytes   = 4 << 20  // 4 MiB
	defaultClientTimeout   = 30 * time.Second
	defaultReadHeaderTime  = 10 * time.Second
	defaultIdleTimeout     = 120 * time.Second
	defaultWSRecvQueueSize = 64
)

// Option configures the HTTP contrib constructed with New.
type Option func(*contribConfig)

type contribConfig struct {
	baseTLS      *tls.Config
	httpClient   *stdhttp.Client
	maxBodyBytes int64
	maxBodySet   bool
}

// WithBaseTLSConfig sets a base *tls.Config cloned for outbound HTTP/WebSocket
// clients and HTTPS servers when not overridden by per-call Lua options.
// By default Go's standard certificate verification is enabled with TLS 1.2+.
func WithBaseTLSConfig(cfg *tls.Config) Option {
	return func(c *contribConfig) { c.baseTLS = cfg }
}

// WithHTTPClient sets a custom base *http.Client for outbound Lua HTTP requests
// that do not specify per-request TLS overrides.
func WithHTTPClient(client *stdhttp.Client) Option {
	return func(c *contribConfig) { c.httpClient = client }
}

// WithDefaultMaxBodyBytes sets the default maximum request/response body size
// used by Lua HTTP servers and clients when not specified per call.
// A negative value disables the default limit; 0 uses the built-in 10 MiB default.
func WithDefaultMaxBodyBytes(n int64) Option {
	return func(c *contribConfig) {
		c.maxBodyBytes = n
		c.maxBodySet = true
	}
}

// New returns the Go-native HTTP/HTTPS/HTTP2/SSE/WebSocket contrib module.
func New(opts ...Option) *contrib.Contrib {
	var cfg contribConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	var baseTLS *tls.Config
	if cfg.baseTLS != nil {
		baseTLS = cfg.baseTLS.Clone()
	}
	maxBody := int64(defaultMaxBodyBytes)
	if cfg.maxBodySet && cfg.maxBodyBytes != 0 {
		maxBody = cfg.maxBodyBytes
	}
	customClient := cfg.httpClient

	return contrib.New("http",
		contrib.WithInit(func(n *runtime.Node) (io.Closer, error) {
			mgr := newHTTPManager(n, baseTLS, customClient, maxBody)
			n.SetExt(extKey, mgr)
			n.RegisterDropHandler(PTypeHTTP, mgr.onDrop)
			return mgr, nil
		}),
		contrib.WithFS(subFS),
		contrib.WithPreload("spacenet.http.driver", preloadDriver),
	)
}

type eventKind uint8

const (
	evOpResult eventKind = iota + 1
	evServerRequest
	evExchangeClosed
)

type httpEvent struct {
	kind       eventKind
	opID       uint64
	serverID   uint64
	exchangeID uint64
	ok         bool
	errMsg     string
	val        any
	extra      any
}

type httpManager struct {
	node                *runtime.Node
	baseTLS             *tls.Config
	defaultClient       *stdhttp.Client
	defaultTransport    *stdhttp.Transport
	defaultMaxBodyBytes int64

	nextID      atomic.Uint64
	closeCtx    context.Context
	closeCancel context.CancelFunc
	closeOnce   sync.Once

	mu          sync.Mutex
	closed      bool
	servers     map[uint64]*httpServer
	exchanges   map[uint64]*httpExchange
	respStreams map[uint64]*httpRespStream
	wsConns     map[uint64]*wsConn
}

type noRedirectKey struct{}

func checkRedirectFunc(req *stdhttp.Request, via []*stdhttp.Request) error {
	if noRedir, _ := req.Context().Value(noRedirectKey{}).(bool); noRedir {
		return stdhttp.ErrUseLastResponse
	}
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

func newHTTPManager(node *runtime.Node, baseTLS *tls.Config, customClient *stdhttp.Client, maxBody int64) *httpManager {
	var tr *stdhttp.Transport
	var client *stdhttp.Client
	if customClient != nil {
		cp := *customClient
		if cp.CheckRedirect == nil {
			cp.CheckRedirect = checkRedirectFunc
		} else {
			orig := cp.CheckRedirect
			cp.CheckRedirect = func(req *stdhttp.Request, via []*stdhttp.Request) error {
				if noRedir, _ := req.Context().Value(noRedirectKey{}).(bool); noRedir {
					return stdhttp.ErrUseLastResponse
				}
				return orig(req, via)
			}
		}
		client = &cp
	} else {
		var tlsCfg *tls.Config
		if baseTLS != nil {
			tlsCfg = baseTLS.Clone()
		} else {
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tr = stdhttp.DefaultTransport.(*stdhttp.Transport).Clone()
		tr.TLSClientConfig = tlsCfg
		tr.ForceAttemptHTTP2 = true
		client = &stdhttp.Client{
			Transport:     tr,
			CheckRedirect: checkRedirectFunc,
		}
	}

	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &httpManager{
		node:                node,
		baseTLS:             baseTLS,
		defaultClient:       client,
		defaultTransport:    tr,
		defaultMaxBodyBytes: maxBody,
		closeCtx:            closeCtx,
		closeCancel:         closeCancel,
		servers:             make(map[uint64]*httpServer),
		exchanges:           make(map[uint64]*httpExchange),
		respStreams:         make(map[uint64]*httpRespStream),
		wsConns:             make(map[uint64]*wsConn),
	}
}

func (m *httpManager) allocID() uint64 {
	return m.nextID.Add(1)
}

func (m *httpManager) isClosed() bool {
	return m.closeCtx.Err() != nil
}

func (m *httpManager) Close() error {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		m.closeCancel()

		servers := make([]*httpServer, 0, len(m.servers))
		for _, srv := range m.servers {
			servers = append(servers, srv)
		}
		clear(m.servers)

		exchanges := make([]*httpExchange, 0, len(m.exchanges))
		for _, ex := range m.exchanges {
			exchanges = append(exchanges, ex)
		}
		clear(m.exchanges)

		streams := make([]*httpRespStream, 0, len(m.respStreams))
		for _, st := range m.respStreams {
			streams = append(streams, st)
		}
		clear(m.respStreams)

		conns := make([]*wsConn, 0, len(m.wsConns))
		for _, ws := range m.wsConns {
			conns = append(conns, ws)
		}
		clear(m.wsConns)
		m.mu.Unlock()

		for _, ws := range conns {
			ws.lifeCancel()
			go ws.closeNow()
		}
		for _, ex := range exchanges {
			ex.abort(stdhttp.StatusServiceUnavailable, "node closed")
		}
		for _, st := range streams {
			st.close()
		}
		for _, srv := range servers {
			srv.closeImmediate()
		}
		if m.defaultTransport != nil {
			m.defaultTransport.CloseIdleConnections()
		}
	})
	return nil
}

func (m *httpManager) pushEvent(owner uint32, ev *httpEvent) bool {
	return m.node.PushTypedMessage(owner, runtime.Message{
		Type:    PTypeHTTP,
		Payload: ev,
	})
}

func (m *httpManager) pushOpResult(owner uint32, opID uint64, ok bool, val any, errMsg string, extra any) bool {
	ev := &httpEvent{
		kind:   evOpResult,
		opID:   opID,
		ok:     ok,
		val:    val,
		errMsg: errMsg,
		extra:  extra,
	}
	if m.pushEvent(owner, ev) {
		return true
	}
	m.cleanupDroppedEvent(ev)
	return false
}

func (m *httpManager) onDrop(msg *runtime.Message) {
	if msg == nil {
		return
	}
	if ev, ok := msg.Payload.(*httpEvent); ok && ev != nil {
		m.cleanupDroppedEvent(ev)
	}
}

func (m *httpManager) cleanupDroppedEvent(ev *httpEvent) {
	switch ev.kind {
	case evServerRequest:
		if ex := m.getExchange(ev.exchangeID); ex != nil {
			ex.abort(stdhttp.StatusServiceUnavailable, "service unavailable")
		}
	case evOpResult:
		if !ev.ok || ev.val == nil {
			return
		}
		switch v := ev.val.(type) {
		case *clientResponse:
			if v.streamID != 0 {
				if st := m.takeRespStream(v.streamID); st != nil {
					st.close()
				}
			}
		case *wsOpenInfo:
			if v.id != 0 {
				if ws := m.takeWS(v.id); ws != nil {
					ws.lifeCancel()
					go ws.closeNow()
				}
			}
		}
	}
}

func managerFromState(s *moelua.State) (*httpManager, *runtime.Actor, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, nil, err
	}
	mgr, ok := actor.Node().Ext[*httpManager](extKey)
	if !ok || mgr == nil {
		return nil, nil, errors.New("http contrib not initialized on node")
	}
	return mgr, actor, nil
}

func preloadDriver(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mgr, _, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 28)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	if err := tbl.SetString("PTYPE", moelua.Int(int64(PTypeHTTP))); err != nil {
		return nil, err
	}

	funcs := []struct {
		name string
		fn   moelua.GoFunc
	}{
		{"unpack", mgr.lUnpack},
		// HTTP client
		{"request", mgr.lRequest},
		{"resp_read", mgr.lRespRead},
		{"resp_close", mgr.lRespClose},
		// HTTP server
		{"listen", mgr.lListen},
		{"server_close", mgr.lServerClose},
		{"server_close_now", mgr.lServerCloseNow},
		{"req_read", mgr.lReqRead},
		{"res_send", mgr.lResSend},
		{"res_stream_start", mgr.lResStreamStart},
		{"res_stream_write", mgr.lResStreamWrite},
		{"res_close", mgr.lResClose},
		{"res_abort", mgr.lResAbort},
		{"res_upgrade_ws", mgr.lResUpgradeWS},
		// WebSocket
		{"ws_connect", mgr.lWSConnect},
		{"ws_recv", mgr.lWSRecv},
		{"ws_send", mgr.lWSSend},
		{"ws_ping", mgr.lWSPing},
		{"ws_close", mgr.lWSClose},
		{"ws_close_now", mgr.lWSCloseNow},
		// URL helpers (backed by Go net/url)
		{"url_parse", lURLParse},
		{"url_parse_query", lURLParseQuery},
		{"url_encode_query", lURLEncodeQuery},
		{"url_escape", lURLEscape},
		{"url_unescape", lURLUnescape},
		{"url_path_escape", lURLPathEscape},
		{"url_path_unescape", lURLPathUnescape},
	}
	for _, f := range funcs {
		fv, ferr := s.NewFunc("http.driver."+f.name, f.fn)
		if ferr != nil {
			return nil, ferr
		}
		if err := tbl.SetString(f.name, fv); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{tbl.Value()}, nil
}

func extractHTTPEvent(node *runtime.Node, actor *runtime.Actor, v moelua.Value) (*httpEvent, error) {
	tok, ok := runtime.ExtractToken(v)
	if !ok || tok == 0 {
		return nil, errors.New("invalid http message token")
	}
	kind, _, _ := runtime.SplitToken(tok)
	switch kind {
	case runtime.KindDispatchSlot:
		if _, payload, ok := actor.Borrow().Read(tok); ok {
			if ev, ok := payload.(*httpEvent); ok {
				return ev, nil
			}
		}
	case runtime.KindSocketEvt:
		if ev, ok := node.Objs().Get[*httpEvent](runtime.KindSocketEvt, tok); ok {
			return ev, nil
		}
	}
	return nil, errors.New("not an http event")
}

func (m *httpManager) lUnpack(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, errors.New("unpack requires (msg, sz)")
	}
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	ev, err := extractHTTPEvent(m.node, actor, args[0])
	if err != nil {
		return nil, err
	}

	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	switch ev.kind {
	case evOpResult:
		kindVal, err := s.NewString("op")
		if err != nil {
			return nil, err
		}
		if err := s.PinTemp(kindVal); err != nil {
			return nil, err
		}
		valLua, err := encodeEventValue(s, ev.val)
		if err != nil {
			return nil, err
		}
		if err := s.PinTemp(valLua); err != nil {
			return nil, err
		}
		var errVal moelua.Value = moelua.Nil()
		if ev.errMsg != "" {
			errVal, err = s.NewString(ev.errMsg)
			if err != nil {
				return nil, err
			}
			if err := s.PinTemp(errVal); err != nil {
				return nil, err
			}
		}
		extraLua, err := encodeEventValue(s, ev.extra)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{
			kindVal,
			moelua.Int(int64(ev.opID)),
			moelua.Bool(ev.ok),
			valLua,
			errVal,
			extraLua,
		}, nil

	case evServerRequest:
		kindVal, err := s.NewString("req")
		if err != nil {
			return nil, err
		}
		if err := s.PinTemp(kindVal); err != nil {
			return nil, err
		}
		reqData, _ := ev.val.(*serverRequestData)
		reqTbl, err := encodeServerRequest(s, reqData)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{
			kindVal,
			moelua.Int(int64(ev.serverID)),
			moelua.Int(int64(ev.exchangeID)),
			reqTbl,
		}, nil

	case evExchangeClosed:
		kindVal, err := s.NewString("ex_closed")
		if err != nil {
			return nil, err
		}
		return []moelua.Value{
			kindVal,
			moelua.Int(int64(ev.exchangeID)),
		}, nil

	default:
		return nil, fmt.Errorf("unknown http event kind %d", ev.kind)
	}
}

func encodeEventValue(s *moelua.State, v any) (moelua.Value, error) {
	if v == nil {
		return moelua.Nil(), nil
	}
	switch x := v.(type) {
	case *clientResponse:
		return encodeClientResponse(s, x)
	case []byte:
		return s.NewString(string(x))
	case string:
		return s.NewString(x)
	case *wsOpenInfo:
		return encodeWSOpenInfo(s, x)
	case *wsRecvResult:
		return encodeWSRecvResult(s, x)
	default:
		return moelua.Nil(), fmt.Errorf("unsupported http event payload %T", v)
	}
}

// HandlerOption configures a net/http.Handler created by NewHandler.
type HandlerOption func(*handlerConfig)

type handlerConfig struct {
	maxBodyBytes int64
	targetFunc   func(*stdhttp.Request) string
	errorHandler func(stdhttp.ResponseWriter, *stdhttp.Request, error)
}

// WithMaxBodyBytes limits the maximum request body size read by NewHandler.
// A non-positive value disables the HTTP body reader cap, though serialized
// actor RPC payloads remain bounded by runtime.MaxMessageSize (16 MiB - 1).
// Defaults to 10 MiB.
func WithMaxBodyBytes(n int64) HandlerOption {
	return func(c *handlerConfig) { c.maxBodyBytes = n }
}

// WithTargetFunc dynamically selects the target Lua service address per request
// (for example, round-robin dispatch across a pool of worker actors). When set,
// it overrides the static target argument passed to NewHandler.
func WithTargetFunc(fn func(*stdhttp.Request) string) HandlerOption {
	return func(c *handlerConfig) { c.targetFunc = fn }
}

// WithErrorHandler installs a custom handler invoked when node.Call fails
// (except when the request context was canceled by the client).
func WithErrorHandler(fn func(stdhttp.ResponseWriter, *stdhttp.Request, error)) HandlerOption {
	return func(c *handlerConfig) { c.errorHandler = fn }
}

// NewHandler returns a standard Go net/http.Handler that bridges incoming Go
// HTTP/1.1, HTTP/2, and TLS requests to a spacenet Lua service via PTYPE_LUA RPC.
//
// The target Lua service receives a single request table argument:
//
//	{ method = "GET", path = "/hello", raw_path = "/hello", query = "a=1", host = "...", remote_addr = "...", proto = "HTTP/1.1", tls = false, headers = { ... }, body = "..." }
//
// and returns (status_code, body [, response_headers_table]).
// Header values may be either a string or an array of strings.
func NewHandler(node *spacenet.Node, target string, opts ...HandlerOption) stdhttp.Handler {
	cfg := handlerConfig{maxBodyBytes: defaultMaxBodyBytes}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		dest := target
		if cfg.targetFunc != nil {
			dest = cfg.targetFunc(r)
		}
		if node == nil || dest == "" {
			stdhttp.Error(w, "spacenet http handler is not configured", stdhttp.StatusServiceUnavailable)
			return
		}
		var bodyBytes []byte
		if r.Body != nil {
			reader := io.Reader(r.Body)
			if cfg.maxBodyBytes > 0 {
				reader = stdhttp.MaxBytesReader(w, r.Body, cfg.maxBodyBytes)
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
		hdrs := make(map[string]any, len(r.Header))
		for k, vals := range r.Header {
			lk := strings.ToLower(k)
			if lk == "cookie" {
				hdrs[lk] = strings.Join(vals, "; ")
			} else {
				hdrs[lk] = strings.Join(vals, ", ")
			}
		}
		req := map[string]any{
			"method":      r.Method,
			"path":        r.URL.Path,
			"raw_path":    r.URL.EscapedPath(),
			"query":       r.URL.RawQuery,
			"host":        r.Host,
			"remote_addr": r.RemoteAddr,
			"proto":       r.Proto,
			"tls":         r.TLS != nil,
			"headers":     hdrs,
			"body":        string(bodyBytes),
		}
		if r.TLS != nil && r.TLS.ServerName != "" {
			req["tls_server_name"] = r.TLS.ServerName
		}

		res, err := node.Call(r.Context(), dest, req)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			if cfg.errorHandler != nil {
				cfg.errorHandler(w, r, err)
				return
			}
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				stdhttp.Error(w, "upstream timeout", stdhttp.StatusGatewayTimeout)
			case errors.Is(err, runtime.ErrMessageTooLarge):
				stdhttp.Error(w, "request body too large", stdhttp.StatusRequestEntityTooLarge)
			default:
				stdhttp.Error(w, "bad gateway", stdhttp.StatusBadGateway)
			}
			return
		}

		status := stdhttp.StatusOK
		if len(res) >= 1 {
			switch code := res[0].(type) {
			case int64:
				if code >= 100 && code <= 599 {
					status = int(code)
				}
			case float64:
				if !math.IsNaN(code) && !math.IsInf(code, 0) && math.Trunc(code) == code && code >= 100 && code <= 599 {
					status = int(code)
				}
			}
		}
		if len(res) >= 3 {
			if respHdrs, ok := res[2].(map[any]any); ok {
				for k, v := range respHdrs {
					ks, ok1 := k.(string)
					if !ok1 || ks == "" {
						continue
					}
					switch val := v.(type) {
					case string:
						w.Header().Set(ks, val)
					case []any:
						for _, elem := range val {
							if s, ok := elem.(string); ok {
								w.Header().Add(ks, s)
							}
						}
					case map[any]any:
						// Lua array tables decode to map[any]any with 1-based int64 keys.
						for i := int64(1); ; i++ {
							elem, exists := val[i]
							if !exists {
								break
							}
							if s, ok := elem.(string); ok {
								w.Header().Add(ks, s)
							}
						}
					}
				}
			}
		}
		w.WriteHeader(status)
		if len(res) >= 2 {
			if body, ok := res[1].(string); ok {
				_, _ = io.WriteString(w, body)
			}
		}
	})
}
