// Package tls provides crypto/tls bindings compatible with Skynet's ltls.c
// and ltls.init.c modules.
package tls

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

const (
	extKey     = "contrib.tls.manager"
	metaSSLCtx = "_TLS_SSLCTX_METATABLE_"
	metaTLSCtx = "_TLS_CONTEXT_METATABLE_"
)

// Option configures the TLS contrib.
type Option func(*options)

type options struct {
	baseCfg *tls.Config
}

// WithBaseConfig sets a base *tls.Config template cloned for every new TLS context.
// By default InsecureSkipVerify is true to match Skynet's upstream ltls.c (SSL_VERIFY_NONE).
func WithBaseConfig(cfg *tls.Config) Option {
	return func(o *options) { o.baseCfg = cfg }
}

type tlsManager struct {
	baseCfg *tls.Config
	inited  atomic.Bool

	mu       sync.Mutex
	closed   bool
	sessions map[*tlsSession]struct{}
}

func newTLSManager(baseCfg *tls.Config) *tlsManager {
	var cfg *tls.Config
	if baseCfg != nil {
		cfg = baseCfg.Clone()
	}
	m := &tlsManager{
		baseCfg:  cfg,
		sessions: make(map[*tlsSession]struct{}),
	}
	// Mark ready automatically when the tls contrib is installed (and also allow
	// bootstrap's ltls.init.c constructor/destructor to toggle cleanly per Node).
	m.inited.Store(true)
	return m
}

func (m *tlsManager) track(sess *tlsSession) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	m.sessions[sess] = struct{}{}
	return true
}

func (m *tlsManager) untrack(sess *tlsSession) {
	m.mu.Lock()
	delete(m.sessions, sess)
	m.mu.Unlock()
}

func (m *tlsManager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	active := make([]*tlsSession, 0, len(m.sessions))
	for sess := range m.sessions {
		active = append(active, sess)
	}
	clear(m.sessions)
	m.mu.Unlock()

	for _, sess := range active {
		sess.close()
	}
	return nil
}

// New returns the TLS contrib providing ltls.c and ltls.init.c.
func New(opts ...Option) *contrib.Contrib {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	var baseCfg *tls.Config
	if o.baseCfg != nil {
		baseCfg = o.baseCfg.Clone()
	}
	return contrib.New("tls",
		contrib.WithInit(func(n *runtime.Node) (io.Closer, error) {
			mgr := newTLSManager(baseCfg)
			n.SetExt(extKey, mgr)
			return mgr, nil
		}),
		contrib.WithPreload("ltls.c", preloadLTLS),
		contrib.WithPreload("ltls.init.c", preloadLTLSInit),
	)
}

func managerFromState(s *moelua.State) (*tlsManager, *runtime.Actor, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, nil, err
	}
	mgr, ok := actor.Node().Ext[*tlsManager](extKey)
	if !ok || mgr == nil {
		return nil, nil, errors.New("tls contrib not initialized on node")
	}
	return mgr, actor, nil
}

func preloadLTLSInit(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mgr, _, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 2)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	ctor, err := s.NewFunc("ltls.init.constructor", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		mgr.inited.Store(true)
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("constructor", ctor); err != nil {
		return nil, err
	}
	dtor, err := s.NewFunc("ltls.init.destructor", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		mgr.inited.Store(false)
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("destructor", dtor); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

func preloadLTLS(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mgr, _, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	if !mgr.inited.Load() {
		return nil, errors.New("ltls need init, Put enablessl = true in you config file.")
	}
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 2)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	newCtxFn, err := s.NewFunc("ltls.newctx", mgr.lNewCtx)
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("newctx", newCtxFn); err != nil {
		return nil, err
	}
	newTLSFn, err := s.NewFunc("ltls.newtls", mgr.lNewTLS)
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("newtls", newTLSFn); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

type sslCtx struct {
	mu   sync.Mutex
	cfg  *tls.Config
	cert []tls.Certificate
}

func rollbackMetatable(s *moelua.State, name string) {
	if reg := s.Registry(); reg != nil {
		_ = reg.SetString(name, moelua.Nil())
	}
}

func (m *tlsManager) lNewCtx(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	var cfg *tls.Config
	if m.baseCfg != nil {
		cfg = m.baseCfg.Clone()
	} else {
		cfg = &tls.Config{
			InsecureSkipVerify: true, // matches upstream Skynet ltls.c default (SSL_VERIFY_NONE)
			MinVersion:         tls.VersionTLS12,
		}
	}
	ctx := &sslCtx{cfg: cfg}

	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	mt, created, err := s.NewMetatable(metaSSLCtx)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(mt.Value()); err != nil {
		if created {
			rollbackMetatable(s, metaSSLCtx)
		}
		return nil, err
	}
	if created {
		if err := initSSLCtxMetatable(s, mt); err != nil {
			rollbackMetatable(s, metaSSLCtx)
			return nil, err
		}
	}
	// ssl_ctx uses 0 uservalue slots (matching ltls.c:336 lua_newuserdatauv(..., 0)).
	ud, err := s.NewUserdataWithMeta(ctx, mt)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{ud}, nil
}

func initSSLCtxMetatable(s *moelua.State, mt *moelua.Table) error {
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	idx, err := s.NewTable(0, 2)
	if err != nil {
		return err
	}
	if err := raw.PinTemp(idx.Value()); err != nil {
		return err
	}
	setCertFn, err := s.NewFunc("sslctx.set_cert", lCtxSetCert)
	if err != nil {
		return err
	}
	if err := idx.SetString("set_cert", setCertFn); err != nil {
		return err
	}
	setCiphersFn, err := s.NewFunc("sslctx.set_ciphers", lCtxSetCiphers)
	if err != nil {
		return err
	}
	if err := idx.SetString("set_ciphers", setCiphersFn); err != nil {
		return err
	}
	if err := mt.SetString("__index", idx.Value()); err != nil {
		return err
	}
	gcFn, err := s.NewFunc("sslctx.__gc", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		return nil, nil
	})
	if err != nil {
		return err
	}
	return mt.SetString("__gc", gcFn)
}

func checkSSLCtx(s *moelua.State, args []moelua.Value, arg int) (*sslCtx, error) {
	ctx, err := s.CheckUserdata[*sslCtx](args, arg, metaSSLCtx)
	if err != nil || ctx == nil {
		return nil, errors.New("need sslctx")
	}
	return ctx, nil
}

// tlsRawToString converts a Lua string or number to a Go string matching
// PUC-Rio Lua 5.5's lua_tolstring/lua_tostring (without invoking __tostring).
func tlsRawToString(s *moelua.State, v moelua.Value) (string, bool) {
	if v.IsString() || v.IsNumber() {
		return s.FormatValue(v), true
	}
	return "", false
}

func lCtxSetCert(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	ctx, err := checkSSLCtx(s, args, 1)
	if err != nil {
		return nil, err
	}
	if len(args) < 3 {
		return nil, errors.New("need certfile and private key")
	}
	certFile, ok := tlsRawToString(s, args[1])
	if !ok || certFile == "" {
		return nil, errors.New("need certfile")
	}
	keyFile, ok := tlsRawToString(s, args[2])
	if !ok || keyFile == "" {
		return nil, errors.New("need private key")
	}
	var cert tls.Certificate
	if actor, aerr := runtime.ActorFromState(s); aerr == nil && actor.Node().VFS() != nil {
		certPEM, _, cerr := actor.Node().VFS().ReadFile(certFile)
		if cerr != nil {
			return nil, fmt.Errorf("load cert failed: %w", cerr)
		}
		keyPEM, _, kerr := actor.Node().VFS().ReadFile(keyFile)
		if kerr != nil {
			return nil, fmt.Errorf("load key failed: %w", kerr)
		}
		cert, err = tls.X509KeyPair(certPEM, keyPEM)
	} else {
		cert, err = tls.LoadX509KeyPair(certFile, keyFile)
	}
	if err != nil {
		return nil, fmt.Errorf("load cert/key failed: %w", err)
	}
	ctx.mu.Lock()
	ctx.cert = []tls.Certificate{cert}
	ctx.cfg.Certificates = ctx.cert
	ctx.mu.Unlock()
	return nil, nil
}

var opensslCipherAliases = map[string]uint16{
	"ECDHE-RSA-AES128-GCM-SHA256":   tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
	"ECDHE-ECDSA-AES128-GCM-SHA256": tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
	"ECDHE-RSA-AES256-GCM-SHA384":   tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
	"ECDHE-ECDSA-AES256-GCM-SHA384": tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
	"ECDHE-RSA-CHACHA20-POLY1305":   tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
	"ECDHE-ECDSA-CHACHA20-POLY1305": tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
	"AES128-GCM-SHA256":             tls.TLS_RSA_WITH_AES_128_GCM_SHA256,
	"AES256-GCM-SHA384":             tls.TLS_RSA_WITH_AES_256_GCM_SHA384,
	"ECDHE-RSA-AES128-SHA":          tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,
	"ECDHE-ECDSA-AES128-SHA":        tls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA,
	"ECDHE-RSA-AES256-SHA":          tls.TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,
	"ECDHE-ECDSA-AES256-SHA":        tls.TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA,
	"AES128-SHA":                    tls.TLS_RSA_WITH_AES_128_CBC_SHA,
	"AES256-SHA":                    tls.TLS_RSA_WITH_AES_256_CBC_SHA,
}

func parseCipherList(spec string) ([]uint16, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, errors.New("empty cipher list")
	}
	if strings.EqualFold(spec, "DEFAULT") {
		return nil, nil
	}
	iana := make(map[string]uint16, 32)
	tls13Only := make(map[string]struct{}, 4)
	registerSuite := func(cs *tls.CipherSuite) {
		hasPreTLS13 := false
		for _, v := range cs.SupportedVersions {
			if v < tls.VersionTLS13 {
				hasPreTLS13 = true
				break
			}
		}
		if !hasPreTLS13 {
			tls13Only[cs.Name] = struct{}{}
			return
		}
		iana[cs.Name] = cs.ID
	}
	for _, cs := range tls.CipherSuites() {
		registerSuite(cs)
	}
	for _, cs := range tls.InsecureCipherSuites() {
		registerSuite(cs)
	}
	parts := strings.Split(spec, ":")
	ids := make([]uint16, 0, len(parts))
	seen := make(map[uint16]struct{}, len(parts))
	for _, raw := range parts {
		name := strings.TrimSpace(raw)
		if name == "" {
			return nil, fmt.Errorf("invalid cipher list %q", spec)
		}
		if _, isTLS13 := tls13Only[name]; isTLS13 {
			return nil, fmt.Errorf("TLS 1.3 cipher suite %s is not configurable in Go crypto/tls", name)
		}
		id, ok := iana[name]
		if !ok {
			id, ok = opensslCipherAliases[name]
		}
		if !ok {
			return nil, fmt.Errorf("unsupported cipher suite: %s", name)
		}
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("no valid cipher suites in %q", spec)
	}
	return ids, nil
}

func lCtxSetCiphers(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	ctx, err := checkSSLCtx(s, args, 1)
	if err != nil {
		return nil, err
	}
	if len(args) < 2 {
		return nil, errors.New("need cipher list")
	}
	spec, ok := tlsRawToString(s, args[1])
	if !ok {
		return nil, errors.New("need cipher list")
	}
	suites, err := parseCipherList(spec)
	if err != nil {
		return nil, err
	}
	ctx.mu.Lock()
	ctx.cfg.CipherSuites = suites
	ctx.mu.Unlock()
	return nil, nil
}

// bioConn is an in-memory net.Conn that never returns temporary errors on Read
// (preventing crypto/tls.Conn permanent error poisoning) and coordinates exact
// handshake/record step boundaries with Lua's non-blocking BIO API.
type bioConn struct {
	mu          sync.Mutex
	cond        *sync.Cond
	inBuf       []byte
	outBuf      []byte
	waitingRead bool
	closed      bool
}

func newBioConn() *bioConn {
	b := &bioConn{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *bioConn) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.inBuf) == 0 && !b.closed {
		b.waitingRead = true
		b.cond.Broadcast()
		b.cond.Wait()
	}
	b.waitingRead = false
	if len(b.inBuf) == 0 && b.closed {
		return 0, io.EOF
	}
	n := copy(p, b.inBuf)
	if n == len(b.inBuf) {
		b.inBuf = b.inBuf[:0]
	} else {
		b.inBuf = append(b.inBuf[:0], b.inBuf[n:]...)
	}
	return n, nil
}

func (b *bioConn) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, net.ErrClosed
	}
	b.outBuf = append(b.outBuf, p...)
	b.cond.Broadcast()
	return len(p), nil
}

func (b *bioConn) Close() error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		b.cond.Broadcast()
	}
	b.mu.Unlock()
	return nil
}

func (b *bioConn) feed(data []byte) {
	b.mu.Lock()
	if len(data) > 0 {
		b.inBuf = append(b.inBuf, data...)
		b.waitingRead = false
	}
	b.cond.Broadcast()
	b.mu.Unlock()
}

func (b *bioConn) drainOut() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.outBuf) == 0 {
		return nil
	}
	out := make([]byte, len(b.outBuf))
	copy(out, b.outBuf)
	b.outBuf = b.outBuf[:0]
	return out
}

type dummyAddr struct{}

func (dummyAddr) Network() string { return "bio" }
func (dummyAddr) String() string  { return "bio" }

func (b *bioConn) LocalAddr() net.Addr                { return dummyAddr{} }
func (b *bioConn) RemoteAddr() net.Addr               { return dummyAddr{} }
func (b *bioConn) SetDeadline(_ time.Time) error      { return nil }
func (b *bioConn) SetReadDeadline(_ time.Time) error  { return nil }
func (b *bioConn) SetWriteDeadline(_ time.Time) error { return nil }

type tlsSession struct {
	mgr      *tlsManager
	isServer bool
	cfg      *tls.Config
	bio      *bioConn
	conn     *tls.Conn

	mu            sync.Mutex
	closed        bool
	hsStarted     bool
	hsDone        bool
	hsErr         error
	readerStarted bool
	plainBuf      []byte
	readErr       error
}

func (sess *tlsSession) close() {
	sess.mu.Lock()
	already := sess.closed
	sess.closed = true
	sess.mu.Unlock()
	if !already {
		_ = sess.bio.Close()
		if sess.mgr != nil {
			sess.mgr.untrack(sess)
		}
	}
}

func (m *tlsManager) lNewTLS(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	method, err := s.OptString(args, 1, "nil")
	if err != nil {
		return nil, err
	}
	ctx, err := checkSSLCtx(s, args, 2)
	if err != nil {
		return nil, err
	}
	ctx.mu.Lock()
	cfg := ctx.cfg.Clone()
	ctx.mu.Unlock()

	var isServer bool
	switch method {
	case "client":
		isServer = false
		if len(args) >= 3 && !args[2].IsNil() {
			host, err := s.CheckString(args, 3)
			if err != nil {
				return nil, err
			}
			cfg.ServerName = host
		}
	case "server":
		isServer = true
	default:
		return nil, fmt.Errorf("invalid method:%s e.g[server, client]", method)
	}

	sess := &tlsSession{
		mgr:      m,
		isServer: isServer,
		cfg:      cfg,
		bio:      newBioConn(),
	}
	if !m.track(sess) {
		return nil, errors.New("tls manager is closed")
	}

	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	// Allocate 1 uservalue slot to strongly retain the Lua ssl_ctx userdata
	// (matching ltls.c:364-369 lua_newuserdatauv(..., 1) + lua_setiuservalue(..., 1)).
	ud, err := s.NewUserdata(sess, 1)
	if err != nil {
		sess.close()
		return nil, err
	}
	if err := raw.PinTemp(ud); err != nil {
		sess.close()
		return nil, err
	}
	if !s.SetUserValue(ud, 1, args[1]) {
		sess.close()
		return nil, errors.New("failed to bind ssl_ctx uservalue")
	}

	mt, created, err := s.NewMetatable(metaTLSCtx)
	if err != nil {
		sess.close()
		return nil, err
	}
	if err := raw.PinTemp(mt.Value()); err != nil {
		if created {
			rollbackMetatable(s, metaTLSCtx)
		}
		sess.close()
		return nil, err
	}
	if created {
		if err := initTLSCtxMetatable(s, mt); err != nil {
			rollbackMetatable(s, metaTLSCtx)
			sess.close()
			return nil, err
		}
	}
	if err := s.SetMetatable(ud, mt); err != nil {
		sess.close()
		return nil, err
	}
	return []moelua.Value{ud}, nil
}

func initTLSCtxMetatable(s *moelua.State, mt *moelua.Table) error {
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	idx, err := s.NewTable(0, 6)
	if err != nil {
		return err
	}
	if err := raw.PinTemp(idx.Value()); err != nil {
		return err
	}
	methods := []struct {
		name string
		fn   moelua.GoFunc
	}{
		{"close", lTLSClose},
		{"finished", lTLSFinished},
		{"handshake", lTLSHandshake},
		{"read", lTLSRead},
		{"write", lTLSWrite},
		{"set_ext_host_name", lTLSSetHost},
	}
	for _, m := range methods {
		fv, ferr := s.NewFunc("tls."+m.name, m.fn)
		if ferr != nil {
			return ferr
		}
		if err := idx.SetString(m.name, fv); err != nil {
			return err
		}
	}
	if err := mt.SetString("__index", idx.Value()); err != nil {
		return err
	}
	gcFn, err := s.NewFunc("tls.__gc", lTLSClose)
	if err != nil {
		return err
	}
	return mt.SetString("__gc", gcFn)
}

func checkTLSSession(s *moelua.State, args []moelua.Value, allowClosed bool) (*tlsSession, error) {
	sess, err := s.CheckUserdata[*tlsSession](args, 1, metaTLSCtx)
	if err != nil || sess == nil {
		return nil, errors.New("need tls context")
	}
	sess.mu.Lock()
	closed := sess.closed
	sess.mu.Unlock()
	if closed && !allowClosed {
		return nil, errors.New("context is closed")
	}
	return sess, nil
}

func (sess *tlsSession) ensureConnLocked() {
	if sess.conn != nil {
		return
	}
	if sess.isServer {
		sess.conn = tls.Server(sess.bio, sess.cfg)
	} else {
		sess.conn = tls.Client(sess.bio, sess.cfg)
	}
}

func (sess *tlsSession) startReaderLocked() {
	if sess.readerStarted {
		return
	}
	sess.readerStarted = true
	conn := sess.conn
	go func() {
		buf := make([]byte, 16*1024)
		for {
			n, err := conn.Read(buf)
			sess.bio.mu.Lock()
			if n > 0 {
				sess.plainBuf = append(sess.plainBuf, buf[:n]...)
			}
			if err != nil {
				sess.readErr = err
				sess.bio.cond.Broadcast()
				sess.bio.mu.Unlock()
				return
			}
			sess.bio.cond.Broadcast()
			sess.bio.mu.Unlock()
		}
	}()
}

func lTLSSetHost(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sess, err := checkTLSSession(s, args, false)
	if err != nil {
		return nil, err
	}
	host := ""
	if len(args) >= 2 && !args[1].IsNil() {
		host, _ = tlsRawToString(s, args[1])
	}
	sess.mu.Lock()
	if !sess.hsStarted {
		sess.cfg.ServerName = host
	}
	sess.mu.Unlock()
	return []moelua.Value{moelua.Int(1)}, nil
}

func lTLSFinished(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sess, err := checkTLSSession(s, args, false)
	if err != nil {
		return nil, err
	}
	sess.bio.mu.Lock()
	done := sess.hsDone && sess.hsErr == nil
	sess.bio.mu.Unlock()
	return []moelua.Value{moelua.Bool(done)}, nil
}

func lTLSHandshake(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sess, err := checkTLSSession(s, args, false)
	if err != nil {
		return nil, err
	}

	sess.bio.mu.Lock()
	if sess.hsDone && sess.hsErr == nil {
		sess.bio.mu.Unlock()
		return nil, errors.New("handshake is finished")
	}
	sess.bio.mu.Unlock()

	if len(args) >= 2 && !args[1].IsNil() {
		if str, ok := tlsRawToString(s, args[1]); ok && len(str) > 0 {
			sess.bio.feed([]byte(str))
		}
	}

	sess.mu.Lock()
	if !sess.hsStarted {
		sess.hsStarted = true
		sess.ensureConnLocked()
		conn := sess.conn
		go func() {
			herr := conn.Handshake()
			sess.bio.mu.Lock()
			sess.hsDone = true
			sess.hsErr = herr
			sess.bio.cond.Broadcast()
			sess.bio.mu.Unlock()
		}()
	}
	sess.mu.Unlock()

	sess.bio.mu.Lock()
	for !sess.hsDone && !(sess.bio.waitingRead && len(sess.bio.inBuf) == 0) && !sess.bio.closed {
		sess.bio.cond.Wait()
	}
	herr := sess.hsErr
	done := sess.hsDone
	sess.bio.mu.Unlock()

	if done && herr != nil {
		return nil, fmt.Errorf("SSL_do_handshake error: %w", herr)
	}
	out := sess.bio.drainOut()
	if len(out) > 0 {
		sv, serr := s.NewString(string(out))
		if serr != nil {
			return nil, serr
		}
		return []moelua.Value{sv}, nil
	}
	return nil, nil
}

func lTLSRead(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sess, err := checkTLSSession(s, args, false)
	if err != nil {
		return nil, err
	}
	sess.bio.mu.Lock()
	hsDone := sess.hsDone
	hsErr := sess.hsErr
	sess.bio.mu.Unlock()
	if !hsDone {
		return nil, errors.New("tls handshake not completed")
	}
	if hsErr != nil {
		return nil, fmt.Errorf("SSL_read error: %w", hsErr)
	}

	if len(args) >= 2 && !args[1].IsNil() {
		if str, ok := tlsRawToString(s, args[1]); ok && len(str) > 0 {
			sess.bio.feed([]byte(str))
		}
	}

	sess.mu.Lock()
	sess.ensureConnLocked()
	sess.startReaderLocked()
	sess.mu.Unlock()

	sess.bio.mu.Lock()
	for sess.readErr == nil && !sess.bio.closed && !(len(sess.bio.inBuf) == 0 && sess.bio.waitingRead) {
		sess.bio.cond.Wait()
	}
	var out []byte
	if len(sess.plainBuf) > 0 {
		out = make([]byte, len(sess.plainBuf))
		copy(out, sess.plainBuf)
		sess.plainBuf = sess.plainBuf[:0]
	}
	rerr := sess.readErr
	sess.bio.mu.Unlock()

	if len(out) == 0 && rerr != nil && !errors.Is(rerr, io.EOF) {
		return nil, fmt.Errorf("SSL_read error: %w", rerr)
	}
	sv, serr := s.NewString(string(out))
	if serr != nil {
		return nil, serr
	}
	return []moelua.Value{sv}, nil
}

func lTLSWrite(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sess, err := checkTLSSession(s, args, false)
	if err != nil {
		return nil, err
	}
	var plain string
	if len(args) >= 2 && !args[1].IsNil() {
		plain, _ = tlsRawToString(s, args[1])
	}
	if len(plain) > 0 {
		sess.bio.mu.Lock()
		hsDone := sess.hsDone
		hsErr := sess.hsErr
		sess.bio.mu.Unlock()
		if !hsDone {
			return nil, errors.New("tls handshake not completed")
		}
		if hsErr != nil {
			return nil, fmt.Errorf("SSL_write error: %w", hsErr)
		}
		sess.mu.Lock()
		conn := sess.conn
		sess.mu.Unlock()
		if conn == nil {
			return nil, errors.New("tls handshake not completed")
		}
		if _, err := conn.Write([]byte(plain)); err != nil {
			return nil, fmt.Errorf("SSL_write error: %w", err)
		}
	}
	out := sess.bio.drainOut()
	sv, serr := s.NewString(string(out))
	if serr != nil {
		return nil, serr
	}
	return []moelua.Value{sv}, nil
}

func lTLSClose(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 {
		return nil, nil
	}
	sess, ok, err := s.TestUserdata[*tlsSession](args[0], metaTLSCtx)
	if err != nil {
		return nil, err
	}
	if !ok || sess == nil {
		return nil, nil
	}
	sess.close()
	return nil, nil
}
