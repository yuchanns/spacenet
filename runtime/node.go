package runtime

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	stdruntime "runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	coreassets "github.com/yuchanns/spacenet/assets/core"
)

// Default worker scheduling weights mirroring skynet-src/skynet_start.c.
var workerWeights = []int{
	-1, -1, -1, -1, 0, 0, 0, 0,
	1, 1, 1, 1, 1, 1, 1, 1,
	2, 2, 2, 2, 2, 2, 2, 2,
	3, 3, 3, 3, 3, 3, 3, 3,
}

// InitHook registers a per-Node initialization callback (typically supplied by a contrib).
type InitHook struct {
	Name string
	Fn   func(*Node) (io.Closer, error)
}

// SocketLogFormatter optionally formats PTYPE_SOCKET payloads for LOGON output,
// matching skynet-src/skynet_log.c:log_socket.
type SocketLogFormatter interface {
	FormatSocketLog() (msgType, id, ud int, data []byte, text string)
}

// Config configures a spacenet Node.
type Config struct {
	Threads         int
	ThreadsSet      bool
	MonitorInterval time.Duration
	Harbor          uint8
	HarborSet       bool
	JIT             bool
	BaseDir         string
	DisableOSFS     bool
	Output          io.Writer
	LogOutput       io.Writer
	LoggerFile      string
	Bootstrap       string
	BootstrapSet    bool
	Env             map[string]string
	FS              []fs.FS
	ContribFS       []fs.FS
	Preloads        map[string]moelua.GoFunc
	Services        map[string]ServiceFactory
	InitHooks       []InitHook
}

// Actor represents an isolated Skynet service context scheduled on the Node's worker pool.
type Actor struct {
	node    *Node
	handle  uint32
	handler ServiceHandler
	queue   *Mailbox
	borrow  DispatchBorrow

	ref          atomic.Int32
	reserved     bool
	initDone     atomic.Bool
	retired      atomic.Bool
	endless      atomic.Bool
	profile      atomic.Bool
	sessionSeq   atomic.Int32
	messageCount atomic.Uint64
	cpuCostNS    atomic.Int64
	cpuStartNS   atomic.Int64
	memUsage     atomic.Int64

	hasLog  atomic.Bool
	logMu   sync.Mutex
	logfile *os.File

	killCtx    context.Context
	killCancel context.CancelFunc
	sig0Flag   atomic.Bool
}

func (a *Actor) Handle() uint32              { return a.handle }
func (a *Actor) Node() *Node                 { return a.node }
func (a *Actor) Borrow() *DispatchBorrow     { return &a.borrow }
func (a *Actor) Context() context.Context    { return a.killCtx }
func (a *Actor) InterruptFlag() *atomic.Bool { return &a.sig0Flag }
func (a *Actor) MemoryUsage() int64          { return a.memUsage.Load() }
func (a *Actor) SetMemoryUsage(bytes int64)  { a.memUsage.Store(bytes) }

func (a *Actor) tryGrab() bool {
	for {
		cur := a.ref.Load()
		if cur <= 0 {
			return false
		}
		if a.ref.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Release decrements the actor's reference count and tears it down when reaching 0.
func (a *Actor) Release() {
	if a.ref.Add(-1) == 0 {
		a.destroy()
	}
}

func (a *Actor) destroy() {
	a.killCancel()
	if a.hasLog.Swap(false) {
		a.logMu.Lock()
		if a.logfile != nil {
			_, _ = fmt.Fprintf(a.logfile, "close time: %d\n", uint32(a.node.timer.Now()))
			_ = a.logfile.Close()
			a.logfile = nil
		}
		a.logMu.Unlock()
	}

	if a.handler != nil {
		a.handler.Close(a)
	}
	if a.node != nil && a.node.timer != nil {
		a.node.timer.CancelActor(a.handle)
	}
	a.queue.MarkRelease(a.node.globalQ)
	a.queue.DrainIfReleased(nil, func(m Message) {
		a.node.dropMessage(a.handle, m)
	})
	if !a.reserved {
		a.node.liveMu.Lock()
		delete(a.node.liveActors, a)
		a.node.liveMu.Unlock()
		a.node.decActiveActors()
	}
}

func (a *Actor) NewSession() int32 {
	for {
		cur := a.sessionSeq.Load()
		next := cur + 1
		if next <= 0 {
			next = 1
		}
		if a.sessionSeq.CompareAndSwap(cur, next) {
			return next
		}
	}
}

func (a *Actor) writeServiceLog(msg *Message) {
	if !a.hasLog.Load() {
		return
	}
	a.logMu.Lock()
	f := a.logfile
	if f != nil {
		var line bytes.Buffer
		if msg.Type == PTypeSocket {
			if sf, ok := msg.Payload.(SocketLogFormatter); ok {
				mtype, id, ud, data, text := sf.FormatSocketLog()
				fmt.Fprintf(&line, "[socket] %d %d %d ", mtype, id, ud)
				if data == nil {
					if idx := strings.IndexByte(text, 0); idx >= 0 {
						text = text[:idx]
					}
					fmt.Fprintf(&line, "[%s]\n", text)
				} else {
					line.WriteString(hex.EncodeToString(data))
					line.WriteByte('\n')
				}
			} else {
				fmt.Fprintf(&line, "[socket] 0 0 %d %s\n", len(msg.Data), hex.EncodeToString(msg.Data))
			}
		} else {
			ti := uint32(a.node.timer.Now())
			fmt.Fprintf(&line, ":%08x %d %d %d ", msg.Source, msg.Type, msg.Session, ti)
			if len(msg.Data) > 0 {
				line.WriteString(hex.EncodeToString(msg.Data))
			}
			line.WriteByte('\n')
		}
		_, _ = f.Write(line.Bytes())
	}
	a.logMu.Unlock()
}

type workerMonitor struct {
	version      atomic.Int64
	checkVersion int64
	source       atomic.Uint32
	dest         atomic.Uint32
}

func (m *workerMonitor) trigger(source, dest uint32) {
	m.source.Store(source)
	m.dest.Store(dest)
	m.version.Add(1)
}

// Node is an isolated, self-contained spacenet runtime instance. Multiple Nodes
// may run concurrently inside the same Go process with zero shared global state.
type Node struct {
	cfg Config

	handles *HandleRegistry
	globalQ *GlobalQueue
	timer   *TimerManager
	msgs    *MsgRegistry
	objs    *ObjRegistry
	vfs     *LayeredFS
	cache   *CodeCache
	tmpl    *moelua.Template

	envMu sync.RWMutex
	env   map[string]string

	svcMu    sync.RWMutex
	services map[string]ServiceFactory

	extMu sync.RWMutex
	ext   map[string]any

	dropMu       sync.RWMutex
	dropHandlers map[uint8]func(*Message)

	contribClosers []io.Closer

	logOutput   io.Writer
	loggerActor *Actor
	bridgeMu    sync.Mutex
	bridgeActor *Actor
	bridgeSvc   *goBridgeService
	harborMu    sync.RWMutex
	localHarbor *localHarborService
	monitorExit atomic.Uint32
	profileDef  bool

	activeActors atomic.Int64
	liveMu       sync.Mutex
	liveActors   map[*Actor]struct{}
	zeroMu       sync.Mutex
	zeroCh       chan struct{}
	zeroClosed   bool

	monitors   []*workerMonitor
	monStarted atomic.Bool
	stopMonCh  chan struct{}
	monDoneCh  chan struct{}
	workerWG   sync.WaitGroup
	lifeMu     sync.RWMutex
	closeOnce  sync.Once
	closed     atomic.Bool
	closeCh    chan struct{}
}

const maxSkynetThreads = 1024

// parseDecimalPrefixInt matches C strtol(str, NULL, 10) used by Skynet's optint
// and cmd_timeout (skynet_main.c:20-30, skynet_server.c:394-400): skip leading
// ASCII whitespace, accept an optional sign followed by base-10 digits (stopping
// at NUL or any non-digit), and return 0 when no digits are present (clamping
// overflow to int64 bounds).
func parseDecimalPrefixInt(s string) int {
	s = strings.TrimLeft(s, " \t\n\v\f\r")
	if len(s) == 0 {
		return 0
	}
	i := 0
	if s[0] == '+' || s[0] == '-' {
		i = 1
	}
	startDigits := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == startDigits {
		return 0
	}
	v, err := strconv.ParseInt(s[:i], 10, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0
	}
	return int(v)
}

func defaultWorkerThreads() int {
	n := stdruntime.GOMAXPROCS(0)
	if n < 4 {
		return 4
	}
	return n
}

// NewNode constructs and starts a spacenet Node (logger, timer, worker pool,
// monitor, and opt-in plugins) without launching bootstrap yet. Call Start or
// Launch to start services.
func NewNode(cfg Config) (*Node, error) {
	if cfg.MonitorInterval <= 0 {
		cfg.MonitorInterval = 5 * time.Second
	}
	if cfg.LogOutput == nil {
		cfg.LogOutput = os.Stdout
	}
	if cfg.Bootstrap == "" {
		cfg.Bootstrap = "snlua bootstrap"
	}

	// Build LayeredFS: user FS > contrib FS > core embedded FS.
	layers := make([]fs.FS, 0, len(cfg.FS)+len(cfg.ContribFS)+1)
	layers = append(layers, cfg.FS...)
	layers = append(layers, cfg.ContribFS...)
	layers = append(layers, coreassets.FS())

	vfs := NewLayeredFS(cfg.BaseDir, cfg.DisableOSFS, layers...)
	cache := NewCodeCache(vfs)

	envMap := map[string]string{
		"lualoader":  "./lualib/loader.lua",
		"luaservice": "./service/?.lua;./test/?.lua;./examples/?.lua",
		"lua_path":   "./lualib/?.lua;./lualib/?/init.lua",
		"lua_cpath":  "./luaclib/?.so",
	}
	for k, v := range cfg.Env {
		envMap[k] = v
	}

	// Resolve thread & harbor matching Skynet optint (skynet_main.c:20-30, 160-167):
	// explicit WithThreads / WithHarbor override env and write canonical text;
	// otherwise env values are parsed as base-10 prefixes while keeping original
	// GETENV text intact (e.g. "2.0", "007", " 2").
	if tStr, ok := envMap["thread"]; ok && !cfg.ThreadsSet {
		th := parseDecimalPrefixInt(tStr)
		if th < 1 || th > maxSkynetThreads {
			return nil, fmt.Errorf("Invalid thread %d , should be in [1,%d]", th, maxSkynetThreads)
		}
		cfg.Threads = th
	} else {
		if cfg.Threads <= 0 {
			cfg.Threads = defaultWorkerThreads()
		}
		envMap["thread"] = strconv.Itoa(cfg.Threads)
	}

	if hStr, ok := envMap["harbor"]; ok && !cfg.HarborSet {
		cfg.Harbor = uint8(parseDecimalPrefixInt(hStr))
	} else {
		envMap["harbor"] = strconv.Itoa(int(cfg.Harbor))
	}

	if cfg.BootstrapSet || envMap["bootstrap"] == "" {
		envMap["bootstrap"] = cfg.Bootstrap
	}
	// Match Skynet optboolean("profile", 1) (skynet_main.c:32-40, 171):
	// unset defaults to "true" (enabled); explicit values enable only exact "true".
	profileDef := true
	if v, ok := envMap["profile"]; ok {
		profileDef = trimCString(v) == "true"
	} else {
		envMap["profile"] = "true"
	}

	n := &Node{
		cfg:          cfg,
		handles:      NewHandleRegistry(cfg.Harbor),
		globalQ:      NewGlobalQueue(),
		msgs:         NewMsgRegistry(),
		objs:         NewObjRegistry(),
		vfs:          vfs,
		cache:        cache,
		env:          envMap,
		services:     make(map[string]ServiceFactory),
		ext:          make(map[string]any),
		dropHandlers: make(map[uint8]func(*Message)),
		logOutput:    cfg.LogOutput,
		profileDef:   profileDef,
		liveActors:   make(map[*Actor]struct{}),
		zeroCh:       make(chan struct{}),
		stopMonCh:    make(chan struct{}),
		monDoneCh:    make(chan struct{}),
		closeCh:      make(chan struct{}),
	}

	n.services["logger"] = newLoggerService
	n.services["snlua"] = newSnluaService
	n.services["harbor"] = newLocalHarborService

	// Collect configured services and preloads.
	for name, factory := range cfg.Services {
		if name != "" && factory != nil {
			n.services[name] = factory
		}
	}
	preloads := make(map[string]moelua.GoFunc, len(cfg.Preloads))
	for name, loader := range cfg.Preloads {
		if name != "" && loader != nil {
			preloads[name] = loader
		}
	}

	// Build shared compacted MoeLua Template ONCE for fast actor cloning.
	tmpl, err := n.buildLuaTemplate(preloads)
	if err != nil {
		return nil, fmt.Errorf("spacenet: build lua template: %w", err)
	}
	n.tmpl = tmpl

	// Initialize TimerManager.
	n.timer = NewTimerManager(func(handle uint32, session int32) {
		n.pushMessage(handle, Message{
			Source:  0,
			Session: session,
			Type:    PTypeResponse,
		})
	})

	// Launch reserved built-in logger service first so all subsequent logs work.
	loggerHandle, err := n.launchInternal("logger", cfg.LoggerFile, true)
	if err != nil {
		n.timer.Close()
		return nil, fmt.Errorf("spacenet: launch logger: %w", err)
	}
	n.handles.NameHandle(loggerHandle, "logger")
	n.loggerActor = n.handles.Grab(loggerHandle)

	// Run per-Node initialization hooks in dependency order.
	for _, hook := range cfg.InitHooks {
		if hook.Fn == nil {
			continue
		}
		closer, err := hook.Fn(n)
		if err != nil {
			n.Close()
			return nil, fmt.Errorf("spacenet: init contrib %q: %w", hook.Name, err)
		}
		if closer != nil {
			n.contribClosers = append(n.contribClosers, closer)
		}
	}

	// Start bounded worker pool and monitor goroutine.
	n.monitors = make([]*workerMonitor, cfg.Threads)
	for i := 0; i < cfg.Threads; i++ {
		mon := &workerMonitor{}
		n.monitors[i] = mon
		w := 0
		if i < len(workerWeights) {
			w = workerWeights[i]
		}
		n.workerWG.Add(1)
		go n.workerLoop(mon, w)
	}
	n.monStarted.Store(true)
	go n.monitorLoop()

	return n, nil
}

func (n *Node) Handles() *HandleRegistry { return n.handles }
func (n *Node) Timer() *TimerManager     { return n.timer }
func (n *Node) Msgs() *MsgRegistry       { return n.msgs }
func (n *Node) Objs() *ObjRegistry       { return n.objs }
func (n *Node) VFS() *LayeredFS          { return n.vfs }
func (n *Node) CodeCache() *CodeCache    { return n.cache }
func (n *Node) LogOutput() io.Writer     { return n.logOutput }
func (n *Node) Output() io.Writer {
	if n.cfg.Output != nil {
		return n.cfg.Output
	}
	return os.Stdout
}
func (n *Node) ActiveActors() int64 { return n.activeActors.Load() }

// MemoryInfo returns the last recorded Lua VM memory usage (in bytes) for every
// live actor in the Node that has reported memory usage.
func (n *Node) MemoryInfo() map[uint32]int64 {
	actors := n.handles.SnapshotAll()
	out := make(map[uint32]int64, len(actors))
	for _, a := range actors {
		if mem := a.MemoryUsage(); mem > 0 {
			out[a.Handle()] = mem
		}
		a.Release()
	}
	return out
}

// Ext retrieves per-Node plugin state by key and asserts it to T.
func (n *Node) Ext[T any](key string) (T, bool) {
	n.extMu.RLock()
	raw, exists := n.ext[key]
	n.extMu.RUnlock()
	if !exists {
		var zero T
		return zero, false
	}
	v, ok := raw.(T)
	return v, ok
}

// SetExt stores per-Node plugin state by key.
func (n *Node) SetExt(key string, val any) {
	n.extMu.Lock()
	n.ext[key] = val
	n.extMu.Unlock()
}

// RegisterDropHandler registers a per-protocol callback invoked when an
// undelivered or mailbox-dropped message of type ptype is discarded.
func (n *Node) RegisterDropHandler(ptype uint8, fn func(*Message)) {
	n.dropMu.Lock()
	if fn == nil {
		delete(n.dropHandlers, ptype)
	} else {
		n.dropHandlers[ptype] = fn
	}
	n.dropMu.Unlock()
}

func (n *Node) invokeDropHandler(msg *Message) {
	n.dropMu.RLock()
	fn := n.dropHandlers[msg.Type]
	n.dropMu.RUnlock()
	if fn != nil {
		fn(msg)
	}
}

func (n *Node) GetEnv(key string) (string, bool) {
	n.envMu.RLock()
	v, ok := n.env[key]
	n.envMu.RUnlock()
	return v, ok
}

func (n *Node) SetEnv(key, val string) {
	n.envMu.Lock()
	n.env[key] = val
	n.envMu.Unlock()
}

func (n *Node) incActiveActors() {
	n.zeroMu.Lock()
	if n.activeActors.Add(1) == 1 && n.zeroClosed {
		n.zeroCh = make(chan struct{})
		n.zeroClosed = false
	}
	n.zeroMu.Unlock()
}

func (n *Node) decActiveActors() {
	n.zeroMu.Lock()
	if n.activeActors.Add(-1) == 0 && !n.zeroClosed {
		close(n.zeroCh)
		n.zeroClosed = true
	}
	n.zeroMu.Unlock()
}

func (n *Node) signalZeroIfEmpty() {
	n.zeroMu.Lock()
	if n.activeActors.Load() == 0 && !n.zeroClosed {
		close(n.zeroCh)
		n.zeroClosed = true
	}
	n.zeroMu.Unlock()
}

// Start launches the configured bootstrap service (default "snlua bootstrap").
func (n *Node) Start() error {
	boot, _ := n.GetEnv("bootstrap")
	boot = strings.TrimSpace(boot)
	if boot == "" {
		boot = "snlua bootstrap"
	}
	fields := strings.Fields(boot)
	if len(fields) == 0 {
		return errors.New("spacenet: empty bootstrap command")
	}
	svc := fields[0]
	param := strings.TrimSpace(strings.TrimPrefix(boot, svc))
	h, err := n.Launch(svc, param)
	if err != nil {
		return err
	}
	if h == 0 {
		return fmt.Errorf("spacenet: failed to launch bootstrap %q", boot)
	}
	return nil
}

// ReopenLogger sends a PTYPE_SYSTEM signal to the built-in logger service
// to reopen its log file (matching Skynet's SIGHUP log rotation handler).
func (n *Node) ReopenLogger() {
	n.SendName(nil, 0, ".logger", PTypeSystem, 0, nil)
}

// Wait blocks until all non-reserved actors exit (or ctx is canceled).
func (n *Node) Wait(ctx context.Context) error {
	n.zeroMu.Lock()
	ch := n.zeroCh
	n.zeroMu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Abort retires all non-reserved actors, looping until no actors spawned during
// teardown remain (matching skynet_handle_retireall). It does not send SIG0.
func (n *Node) Abort() {
	for {
		actors := n.handles.RetireAll(false)
		if len(actors) == 0 {
			break
		}
		for _, a := range actors {
			a.retired.Store(true)
			a.killCancel()
			a.Release()
		}
	}
	n.signalZeroIfEmpty()
}

// Close shuts down the Node, terminating all actors, plugins, workers, monitor, and timer.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.lifeMu.Lock()
		n.closed.Store(true)
		close(n.closeCh)
		n.lifeMu.Unlock()

		// Stop monitor loop first (if started).
		if n.monStarted.Load() {
			close(n.stopMonCh)
			<-n.monDoneCh
		}

		// Stop timer manager before tearing down workers.
		n.timer.Close()

		// Retire all non-reserved actors and cancel their contexts.
		n.Abort()

		// Deliver a single SIG0 interrupt to every still-live non-reserved actor,
		// including actors already retired by a prior Abort() call whose Lua VM or
		// sharetable.matrix child VM is still executing in a worker goroutine.
		n.liveMu.Lock()
		for a := range n.liveActors {
			a.sig0Flag.Store(true)
			a.killCancel()
		}
		n.liveMu.Unlock()

		// Close contribs in reverse dependency order so sockets/IO unblock.
		for i := len(n.contribClosers) - 1; i >= 0; i-- {
			_ = n.contribClosers[i].Close()
		}

		// Stop worker pool (rejects further pushes and wakes idle workers).
		n.globalQ.Close()
		n.workerWG.Wait()

		// Retire and release the persistent Go->Lua bridge actor if initialized.
		n.bridgeMu.Lock()
		bridge := n.bridgeActor
		n.bridgeActor = nil
		n.bridgeSvc = nil
		n.bridgeMu.Unlock()
		if bridge != nil {
			if retired := n.handles.Retire(bridge.handle); retired != nil {
				retired.retired.Store(true)
				retired.Release()
			}
			bridge.Release()
		}

		// Retire, drain, and release the reserved logger actor now that all workers stopped.
		if n.loggerActor != nil {
			if retired := n.handles.Retire(n.loggerActor.handle); retired != nil {
				retired.retired.Store(true)
				retired.Release()
			}
			for {
				msg, ok := n.loggerActor.queue.Pop()
				if !ok {
					break
				}
				_ = n.loggerActor.handler.Dispatch(n.loggerActor, &msg)
			}
			n.loggerActor.Release()
			n.loggerActor = nil
		}
	})
	return nil
}

// Launch creates and initializes a service by registered module name (e.g. "snlua").
func (n *Node) Launch(serviceName, param string) (uint32, error) {
	return n.launchInternal(serviceName, param, false)
}

func (n *Node) launchInternal(serviceName, param string, reserved bool) (uint32, error) {
	if n.closed.Load() {
		return 0, errors.New("spacenet: node is closed")
	}
	n.svcMu.RLock()
	factory, ok := n.services[serviceName]
	n.svcMu.RUnlock()
	if !ok {
		return 0, fmt.Errorf("spacenet: unknown service %q", serviceName)
	}

	handler := factory()
	if handler == nil {
		return 0, fmt.Errorf("spacenet: service %q factory returned nil", serviceName)
	}

	killCtx, killCancel := context.WithCancel(context.Background())
	actor := &Actor{
		node:       n,
		handler:    handler,
		reserved:   reserved,
		killCtx:    killCtx,
		killCancel: killCancel,
	}
	actor.ref.Store(2) // 1 for HandleRegistry + 1 for this launch call
	actor.cpuStartNS.Store(-1)
	actor.profile.Store(n.profileDef)

	n.lifeMu.RLock()
	if n.closed.Load() {
		n.lifeMu.RUnlock()
		killCancel()
		return 0, errors.New("spacenet: node is closed")
	}
	handle := n.handles.Register(actor)
	actor.queue = NewMailbox(handle)
	if !reserved {
		n.incActiveActors()
		n.liveMu.Lock()
		n.liveActors[actor] = struct{}{}
		n.liveMu.Unlock()
	}
	n.lifeMu.RUnlock()

	if err := handler.Init(actor, param); err != nil {
		n.Error(handle, "error: launch %s FAILED: %v", serviceName, err)
		actor.Release()
		if retired := n.handles.Retire(handle); retired != nil {
			retired.retired.Store(true)
			retired.Release()
		}
		actor.queue.DrainIfReleased(n.globalQ, func(m Message) {
			n.dropMessage(handle, m)
		})
		return 0, err
	}

	if n.closed.Load() || actor.retired.Load() {
		if retired := n.handles.Retire(handle); retired != nil {
			retired.retired.Store(true)
			retired.Release()
		}
		actor.Release()
		actor.queue.DrainIfReleased(nil, func(m Message) {
			n.dropMessage(handle, m)
		})
		return 0, errors.New("spacenet: node is closed")
	}

	actor.initDone.Store(true)
	n.globalQ.Push(actor.queue)
	if !reserved {
		n.Error(handle, "LAUNCH %s %s", serviceName, param)
	}
	actor.Release()
	return handle, nil
}

// Kill retires an actor by handle and notifies monitor_exit if configured.
func (n *Node) Kill(caller *Actor, target uint32) {
	if target == 0 && caller != nil {
		target = caller.handle
		n.Error(caller.handle, "KILL self")
	} else if caller != nil {
		n.Error(caller.handle, "KILL :%0x", target)
	}
	if mon := n.monitorExit.Load(); mon != 0 {
		_ = n.Send(caller, target, mon, PTypeClient, 0, nil)
	}
	if retired := n.handles.Retire(target); retired != nil {
		retired.retired.Store(true)
		retired.Release()
	}
}

// Error sends a PTYPE_TEXT log message to the built-in logger service.
func (n *Node) Error(source uint32, format string, args ...any) {
	text := format
	if len(args) > 0 {
		text = fmt.Sprintf(format, args...)
	}
	logger := n.handles.FindName("logger")
	if logger == 0 {
		if n.logOutput != nil {
			_, _ = fmt.Fprintf(n.logOutput, "[:%08x] %s\n", source, text)
		}
		return
	}
	n.pushMessage(logger, Message{
		Source: source,
		Type:   PTypeText,
		Data:   []byte(text),
	})
}

func (n *Node) pushMessage(dest uint32, msg Message) bool {
	actor := n.handles.Grab(dest)
	if actor == nil {
		return false
	}
	actor.queue.Push(msg, n.globalQ)
	actor.Release()
	return true
}

// PushTypedMessage delivers a Message with a Go Payload (e.g. SocketEvent) directly
// to dest's mailbox. Returns false if dest does not exist.
func (n *Node) PushTypedMessage(dest uint32, msg Message) bool {
	return n.pushMessage(dest, msg)
}

func (n *Node) dropMessage(handle uint32, msg Message) {
	n.invokeDropHandler(&msg)
	if msg.OwnedToken != 0 {
		n.msgs.Free(msg.OwnedToken)
	}
	if msg.Source != 0 && msg.Session != 0 {
		n.pushMessage(msg.Source, Message{
			Source:  handle,
			Session: msg.Session,
			Type:    PTypeError,
		})
	}
}

// Send delivers a message to destination handle, mirroring skynet_send.
// Returns session (>= 0), -1 on invalid destination, or -2 on oversized payload.
func (n *Node) Send(ctx *Actor, source, dest uint32, msgType int, session int32, data []byte) int32 {
	return n.SendWithPayload(ctx, source, dest, msgType, session, data, nil)
}

// emptyMsgData distinguishes an owned/non-NULL 0-byte payload (such as
// skynet.pack() with 0 args) from a nil/NULL message pointer (NULL, 0),
// matching Skynet's skynet_malloc(0) semantics across forwarded sends.
var emptyMsgData = []byte{}

// SendWithPayload delivers a message with an optional typed Go payload (e.g. forwarded
// socket event) to destination handle.
func (n *Node) SendWithPayload(ctx *Actor, source, dest uint32, msgType int, session int32, data []byte, typedPayload any) int32 {
	ptype := uint8(msgType & PTypeMask)
	if len(data) > MaxMessageSize {
		src := source
		if src == 0 && ctx != nil {
			src = ctx.handle
		}
		n.Error(src, "error: The message to %x is too large", dest)
		n.invokeDropHandler(&Message{Source: src, Session: session, Type: ptype, Data: data, Payload: typedPayload})
		return -2
	}
	allocSession := (msgType & PTypeTagAllocSession) != 0
	needCopy := (msgType & PTypeTagDontCopy) == 0

	if allocSession && ctx != nil {
		session = ctx.NewSession()
	}
	if source == 0 && ctx != nil {
		source = ctx.handle
	}
	if dest == 0 {
		if data != nil || typedPayload != nil {
			n.Error(source, "error: Destination address can't be 0")
			n.invokeDropHandler(&Message{Source: source, Session: session, Type: ptype, Data: data, Payload: typedPayload})
			return -1
		}
		return session
	}
	var payload []byte
	if data != nil {
		if len(data) == 0 {
			payload = emptyMsgData
		} else if needCopy {
			payload = make([]byte, len(data))
			copy(payload, data)
		} else {
			payload = data
		}
	}
	msg := Message{
		Source:  source,
		Session: session,
		Type:    ptype,
		Data:    payload,
		Payload: typedPayload,
	}
	if !n.pushMessage(dest, msg) {
		n.invokeDropHandler(&msg)
		return -1
	}
	return session
}

func (n *Node) setHarbor(h *localHarborService) {
	n.harborMu.Lock()
	n.localHarbor = h
	n.harborMu.Unlock()
}

func (n *Node) clearHarbor(h *localHarborService) {
	n.harborMu.Lock()
	if n.localHarbor == h {
		n.localHarbor = nil
	}
	n.harborMu.Unlock()
}

// SendName resolves addr (":hex", ".localname", or standalone global name) and sends a message.
func (n *Node) SendName(ctx *Actor, source uint32, addr string, msgType int, session int32, data []byte) int32 {
	return n.SendNameWithPayload(ctx, source, addr, msgType, session, data, nil)
}

// SendNameWithPayload resolves addr and delivers a message with an optional typed Go payload.
func (n *Node) SendNameWithPayload(ctx *Actor, source uint32, addr string, msgType int, session int32, data []byte, typedPayload any) int32 {
	ptype := uint8(msgType & PTypeMask)
	if len(addr) == 0 {
		src := source
		if src == 0 && ctx != nil {
			src = ctx.handle
		}
		n.invokeDropHandler(&Message{Source: src, Session: session, Type: ptype, Data: data, Payload: typedPayload})
		return -1
	}
	if addr[0] == ':' || addr[0] == '.' {
		dest := n.handles.ParseHandle(addr)
		if dest == 0 {
			src := source
			if src == 0 && ctx != nil {
				src = ctx.handle
			}
			n.invokeDropHandler(&Message{Source: src, Session: session, Type: ptype, Data: data, Payload: typedPayload})
			return -1
		}
		return n.SendWithPayload(ctx, source, dest, msgType, session, data, typedPayload)
	}

	// Global name (standalone local harbor routing).
	if len(data) > MaxMessageSize {
		src := source
		if src == 0 && ctx != nil {
			src = ctx.handle
		}
		n.Error(src, "error: The message to %s is too large", addr)
		n.invokeDropHandler(&Message{Source: src, Session: session, Type: ptype, Data: data, Payload: typedPayload})
		return -2
	}
	allocSession := (msgType & PTypeTagAllocSession) != 0
	needCopy := (msgType & PTypeTagDontCopy) == 0
	if allocSession && ctx != nil {
		session = ctx.NewSession()
	}
	if source == 0 && ctx != nil {
		source = ctx.handle
	}
	var payload []byte
	if data != nil {
		if len(data) == 0 {
			payload = emptyMsgData
		} else if needCopy {
			payload = make([]byte, len(data))
			copy(payload, data)
		} else {
			payload = data
		}
	}
	msg := Message{
		Source:  source,
		Session: session,
		Type:    ptype,
		Data:    payload,
		Payload: typedPayload,
	}
	n.harborMu.RLock()
	h := n.localHarbor
	n.harborMu.RUnlock()
	if h == nil {
		n.invokeDropHandler(&msg)
		return -1
	}
	if !h.routeGlobal(n, addr, msg) {
		n.invokeDropHandler(&msg)
		return -1
	}
	return session
}

// Command executes one of Skynet's 16 built-in skynet_command verbs.
func (n *Node) Command(actor *Actor, cmd, param string) (string, bool) {
	switch cmd {
	case "TIMEOUT":
		ti := int(int32(parseDecimalPrefixInt(param)))
		session := actor.NewSession()
		n.timer.Timeout(actor.handle, session, ti)
		return strconv.Itoa(int(session)), true

	case "CANCEL_TIMEOUT":
		sess, err := strconv.ParseInt(strings.TrimSpace(param), 10, 32)
		if err != nil || sess <= 0 {
			return "0", true
		}
		if n.timer.CancelTimeout(actor.handle, int32(sess)) {
			return "1", true
		}
		return "0", true

	case "REG":
		if param == "" {
			return fmt.Sprintf(":%x", actor.handle), true
		}
		if strings.HasPrefix(param, ".") {
			if name, ok := n.handles.NameHandle(actor.handle, param[1:]); ok {
				return name, true
			}
			return "", false
		}
		n.Error(actor.handle, "error: Can't register global name %s in Go", param)
		return "", false

	case "QUERY":
		if strings.HasPrefix(param, ".") {
			if h := n.handles.FindName(param[1:]); h != 0 {
				return fmt.Sprintf(":%x", h), true
			}
		}
		return "", false

	case "NAME":
		fields := strings.Fields(param)
		if len(fields) < 2 || !strings.HasPrefix(fields[1], ":") {
			return "", false
		}
		h := n.handles.ParseHandle(fields[1])
		if h == 0 {
			return "", false
		}
		if strings.HasPrefix(fields[0], ".") {
			if name, ok := n.handles.NameHandle(h, fields[0][1:]); ok {
				return name, true
			}
		} else {
			n.Error(actor.handle, "error: Can't set global name %s in Go", fields[0])
		}
		return "", false

	case "EXIT":
		n.Kill(actor, 0)
		return "", false

	case "KILL":
		h := n.handles.ParseHandle(strings.TrimSpace(param))
		if h != 0 {
			n.Kill(actor, h)
		}
		return "", false

	case "LAUNCH":
		trimmed := strings.TrimSpace(param)
		if trimmed == "" {
			return "", false
		}
		var svc, args string
		if idx := strings.IndexAny(trimmed, " \t\r\n"); idx >= 0 {
			svc = trimmed[:idx]
			args = strings.TrimLeft(trimmed[idx+1:], " \t")
			if nl := strings.IndexAny(args, "\r\n"); nl >= 0 {
				args = args[:nl]
			}
		} else {
			svc = trimmed
		}
		h, err := n.Launch(svc, args)
		if err != nil || h == 0 {
			return "", false
		}
		return FormatHandle(h), true

	case "GETENV":
		v, ok := n.GetEnv(param)
		return v, ok

	case "SETENV":
		idx := strings.IndexByte(param, ' ')
		if idx <= 0 {
			return "", false
		}
		n.SetEnv(param[:idx], param[idx+1:])
		return "", false

	case "STARTTIME":
		return strconv.FormatUint(n.timer.StartTime(), 10), true

	case "ABORT":
		n.Abort()
		return "", false

	case "MONITOR":
		if param == "" {
			if mon := n.monitorExit.Load(); mon != 0 {
				return fmt.Sprintf(":%x", mon), true
			}
			return "", false
		}
		h := n.handles.ParseHandle(strings.TrimSpace(param))
		n.monitorExit.Store(h)
		return "", false

	case "STAT":
		switch param {
		case "mqlen":
			return strconv.Itoa(actor.queue.Len()), true
		case "endless":
			if actor.endless.Swap(false) {
				return "1", true
			}
			return "0", true
		case "cpu":
			return fmt.Sprintf("%f", float64(actor.cpuCostNS.Load())/1e9), true
		case "time":
			if actor.profile.Load() {
				start := actor.cpuStartNS.Load()
				if start >= 0 {
					diff := threadCPUTimeNS() - start
					if diff < 0 {
						diff = 0
					}
					return fmt.Sprintf("%f", float64(diff)/1e9), true
				}
			}
			return "0", true
		case "message":
			return strconv.FormatUint(actor.messageCount.Load(), 10), true
		default:
			return "", true
		}

	case "LOGON":
		h := n.handles.ParseHandle(strings.TrimSpace(param))
		if h == 0 {
			return "", false
		}
		target := n.handles.Grab(h)
		if target == nil {
			return "", false
		}
		defer target.Release()
		logpath, ok := n.GetEnv("logpath")
		if !ok || logpath == "" {
			return "", false
		}
		_ = os.MkdirAll(logpath, 0o755)
		fname := filepath.Join(logpath, fmt.Sprintf("%08x.log", h))
		target.logMu.Lock()
		if target.logfile == nil {
			if f, err := os.OpenFile(fname, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
				nowCS := n.timer.Now()
				ti := time.Unix(int64(n.timer.StartTime()+nowCS/100), 0)
				n.Error(actor.handle, "Open log file %s", fname)
				_, _ = fmt.Fprintf(f, "open time: %d %s\n", uint32(nowCS), ti.Format(time.ANSIC))
				target.logfile = f
				target.hasLog.Store(true)
			} else {
				n.Error(actor.handle, "Open log file %s fail", fname)
			}
		}
		target.logMu.Unlock()
		return "", false

	case "LOGOFF":
		h := n.handles.ParseHandle(strings.TrimSpace(param))
		if h == 0 {
			return "", false
		}
		target := n.handles.Grab(h)
		if target == nil {
			return "", false
		}
		defer target.Release()
		target.logMu.Lock()
		if target.logfile != nil {
			target.hasLog.Store(false)
			n.Error(actor.handle, "Close log file :%08x", h)
			_, _ = fmt.Fprintf(target.logfile, "close time: %d\n", uint32(n.timer.Now()))
			_ = target.logfile.Close()
			target.logfile = nil
		}
		target.logMu.Unlock()
		return "", false

	case "SIGNAL":
		fields := strings.Fields(param)
		if len(fields) == 0 {
			return "", false
		}
		h := n.handles.ParseHandle(fields[0])
		if h == 0 {
			return "", false
		}
		target := n.handles.Grab(h)
		if target == nil {
			return "", false
		}
		defer target.Release()
		sig := 0
		if len(fields) >= 2 {
			if v, err := strconv.ParseInt(fields[1], 0, 32); err == nil {
				sig = int(v)
			}
		}
		target.handler.Signal(target, sig)
		return "", false
	}
	return "", false
}

func (n *Node) workerLoop(mon *workerMonitor, weight int) {
	defer n.workerWG.Done()

	var q *Mailbox
	for {
		if q == nil {
			q = n.globalQ.PopWait()
			if q == nil {
				return
			}
		}
		q = n.dispatchQueue(mon, q, weight)
	}
}

func (n *Node) dispatchQueue(mon *workerMonitor, q *Mailbox, weight int) *Mailbox {
	handle := q.Handle()
	actor := n.handles.Grab(handle)
	if actor == nil {
		requeue := n.globalQ
		if n.closed.Load() {
			requeue = nil
		}
		q.DrainIfReleased(requeue, func(m Message) {
			n.dropMessage(handle, m)
		})
		return n.globalQ.Pop()
	}

	batch := 1
	for i := 0; i < batch; i++ {
		if actor.retired.Load() {
			break
		}
		msg, rem, ov, ok := q.PopWithStats()
		if !ok {
			actor.Release()
			return n.globalQ.Pop()
		}
		if i == 0 && weight >= 0 {
			batch = rem >> uint(weight)
			if batch < 1 {
				batch = 1
			}
		}
		if ov > 0 {
			n.Error(handle, "error: May overload, message queue length = %d", ov)
		}

		mon.trigger(msg.Source, handle)

		actor.writeServiceLog(&msg)
		actor.messageCount.Add(1)
		if actor.profile.Load() {
			// Pin to the current OS thread only for the active dispatch slice so
			// threadCPUTimeNS() stays monotonic without forcing kernel thread
			// wakeups when workers park in globalQ.PopWait().
			stdruntime.LockOSThread()
			start := threadCPUTimeNS()
			actor.cpuStartNS.Store(start)
			_ = actor.handler.Dispatch(actor, &msg)
			cost := threadCPUTimeNS() - start
			stdruntime.UnlockOSThread()
			if cost > 0 {
				actor.cpuCostNS.Add(cost)
			}
			actor.cpuStartNS.Store(-1)
		} else {
			_ = actor.handler.Dispatch(actor, &msg)
		}

		mon.trigger(0, 0)
	}

	nq := n.globalQ.Pop()
	if nq != nil {
		n.globalQ.Push(q)
		q = nq
	}
	actor.Release()
	return q
}

func (n *Node) monitorLoop() {
	defer close(n.monDoneCh)
	ticker := time.NewTicker(n.cfg.MonitorInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopMonCh:
			return
		case <-ticker.C:
			for _, mon := range n.monitors {
				v := mon.version.Load()
				if v == mon.checkVersion {
					if dest := mon.dest.Load(); dest != 0 {
						if actor := n.handles.Grab(dest); actor != nil {
							actor.endless.Store(true)
							actor.Release()
						}
						n.Error(0, "error: A message from [ :%08x ] to [ :%08x ] maybe in an endless loop (version = %d)", mon.source.Load(), dest, v)
					}
				} else {
					mon.checkVersion = v
				}
			}
		}
	}
}

type goCallResult struct {
	vals []any
	err  error
}

type goBridgeService struct {
	mu      sync.Mutex
	pending map[int32]chan goCallResult
	closed  bool
}

func (b *goBridgeService) Init(_ *Actor, _ string) error { return nil }

func (b *goBridgeService) register(sess int32, ch chan goCallResult) bool {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return false
	}
	b.pending[sess] = ch
	b.mu.Unlock()
	return true
}

func (b *goBridgeService) cancel(sess int32) {
	b.mu.Lock()
	delete(b.pending, sess)
	b.mu.Unlock()
}

func (b *goBridgeService) Dispatch(_ *Actor, msg *Message) error {
	b.mu.Lock()
	ch, ok := b.pending[msg.Session]
	if ok {
		delete(b.pending, msg.Session)
	}
	b.mu.Unlock()
	if !ok {
		return nil
	}
	if msg.Type == PTypeError {
		ch <- goCallResult{err: errors.New("spacenet: remote service returned PTYPE_ERROR")}
		return nil
	}
	vals, uerr := UnpackGoValues(msg.Data)
	ch <- goCallResult{vals: vals, err: uerr}
	return nil
}

func (b *goBridgeService) Signal(_ *Actor, _ int) {}

func (b *goBridgeService) Close(_ *Actor) {
	b.mu.Lock()
	b.closed = true
	for sess, ch := range b.pending {
		delete(b.pending, sess)
		select {
		case ch <- goCallResult{err: errors.New("spacenet: node is closed")}:
		default:
		}
	}
	b.mu.Unlock()
}

func (n *Node) getBridgeActor() (*Actor, *goBridgeService, error) {
	n.bridgeMu.Lock()
	defer n.bridgeMu.Unlock()
	if n.bridgeActor != nil {
		return n.bridgeActor, n.bridgeSvc, nil
	}
	n.lifeMu.RLock()
	if n.closed.Load() {
		n.lifeMu.RUnlock()
		return nil, nil, errors.New("spacenet: node is closed")
	}
	svc := &goBridgeService{pending: make(map[int32]chan goCallResult)}
	killCtx, killCancel := context.WithCancel(context.Background())
	actor := &Actor{
		node:       n,
		handler:    svc,
		reserved:   true,
		killCtx:    killCtx,
		killCancel: killCancel,
	}
	actor.ref.Store(2) // 1 for HandleRegistry + 1 for n.bridgeActor
	actor.cpuStartNS.Store(-1)
	handle := n.handles.Register(actor)
	actor.queue = NewMailbox(handle)
	actor.initDone.Store(true)
	n.globalQ.Push(actor.queue)
	n.bridgeActor = actor
	n.bridgeSvc = svc
	n.lifeMu.RUnlock()
	return actor, svc, nil
}

// CallLua sends a PTYPE_LUA call from Go code to a Lua service (identified by
// handle or ".name") and waits for its response or ctx cancellation.
// Reuses a single persistent reserved bridge actor multiplexed by session ID.
func (n *Node) CallLua(ctx context.Context, target string, args ...any) ([]any, error) {
	dest := n.handles.ParseHandle(target)
	if dest == 0 {
		return nil, fmt.Errorf("spacenet: unknown service address %q", target)
	}
	payload, err := PackGoValues(args...)
	if err != nil {
		return nil, err
	}

	actor, svc, err := n.getBridgeActor()
	if err != nil {
		return nil, err
	}

	sess := actor.NewSession()
	resCh := make(chan goCallResult, 1)
	if !svc.register(sess, resCh) {
		return nil, errors.New("spacenet: node is closed")
	}

	if ret := n.Send(actor, actor.handle, dest, PTypeLua|PTypeTagDontCopy, sess, payload); ret < 0 {
		svc.cancel(sess)
		if ret == -2 {
			return nil, fmt.Errorf("spacenet: failed to send to %q (code %d): %w", target, ret, ErrMessageTooLarge)
		}
		return nil, fmt.Errorf("spacenet: failed to send to %q (code %d)", target, ret)
	}

	select {
	case r := <-resCh:
		return r.vals, r.err
	case <-n.closeCh:
		svc.cancel(sess)
		return nil, errors.New("spacenet: node is closed")
	case <-ctx.Done():
		svc.cancel(sess)
		return nil, ctx.Err()
	}
}

// SendLua sends a one-way PTYPE_LUA message from Go code to a Lua service.
func (n *Node) SendLua(target string, args ...any) error {
	dest := n.handles.ParseHandle(target)
	if dest == 0 {
		return fmt.Errorf("spacenet: unknown service address %q", target)
	}
	payload, err := PackGoValues(args...)
	if err != nil {
		return err
	}
	if s := n.Send(nil, 0, dest, PTypeLua|PTypeTagDontCopy, 0, payload); s < 0 {
		if s == -2 {
			return fmt.Errorf("spacenet: failed to send to %q (code %d): %w", target, s, ErrMessageTooLarge)
		}
		return fmt.Errorf("spacenet: failed to send to %q (code %d)", target, s)
	}
	return nil
}
