package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	stdruntime "runtime"
	"strconv"
	"strings"
	"sync"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/moelua/vm"
)

const (
	memWarningReportStart = 32 * 1024 * 1024 // 32 MiB, matching service_snlua.c
	ansiRed               = "\x1B[31m"
	ansiNormal            = "\x1B[0m"

	regCodeCacheModeKey   = "_spacenet_codecache_mode"
	regDebugSetupvalueKey = "_spacenet_debug_setupvalue"
	regDebugGetInfoKey    = "_spacenet_debug_getinfo"
)

var (
	wrapFactoryOnce  sync.Once
	wrapFactoryChunk *moelua.Chunk
	wrapFactoryErr   error
)

func getWrapFactoryChunk() (*moelua.Chunk, error) {
	wrapFactoryOnce.Do(func() {
		wrapFactoryChunk, wrapFactoryErr = moelua.Compile("=spacenet.profile.wrap", `
local make_co, auxwrap = ...
return function(f)
	local co = make_co(f)
	return function(...)
		return auxwrap(co, ...)
	end
end
`)
	})
	return wrapFactoryChunk, wrapFactoryErr
}

// ActorFromState retrieves the *Actor bound to a MoeLua State via LUA_REGISTRYINDEX["spacenet_context"].
func ActorFromState(s *moelua.State) (*Actor, error) {
	reg := s.Registry()
	if reg == nil {
		return nil, errors.New("Init spacenet context first")
	}
	v := reg.GetString("spacenet_context")
	if !v.IsUserdata() {
		return nil, errors.New("Init spacenet context first")
	}
	raw := s.Raw()
	if raw == nil {
		return nil, errors.New("Init spacenet context first")
	}
	a, ok := raw.UserdataData[*Actor](raw.AsUserdata(v))
	if !ok || a == nil {
		return nil, errors.New("Init spacenet context first")
	}
	return a, nil
}

// snluaService implements Skynet's "snlua" service backed by a per-actor MoeLua VM
// cloned from Node's shared compacted *moelua.Template.
type snluaService struct {
	actor *Actor
	state *moelua.State

	launched bool
	cbFn     *moelua.Handle
	tbFn     *moelua.Handle
	forward  bool
	warnOn   bool

	memReport int64

	// profile stores per-coroutine timing tables on this actor's Lua State.
	profStart        *moelua.Handle
	profTotal        *moelua.Handle
	profThreadLocked bool // true iff current Dispatch/Init slice holds LockOSThread for Lua profile timing
}

func (l *snluaService) lockProfileThread() {
	if !l.profThreadLocked {
		stdruntime.LockOSThread()
		l.profThreadLocked = true
	}
}

func (l *snluaService) unlockProfileThread() {
	if l.profThreadLocked {
		l.profThreadLocked = false
		stdruntime.UnlockOSThread()
	}
}

func newSnluaService() ServiceHandler {
	return &snluaService{
		memReport: memWarningReportStart,
		warnOn:    true,
	}
}

// buildLuaTemplate builds the single immutable MoeLua Template shared by all
// snlua actors in this Node.
func (n *Node) buildLuaTemplate(pluginPreloads map[string]moelua.GoFunc) (*moelua.Template, error) {
	opts := []moelua.Option{
		moelua.WithNoEnv(),
		moelua.WithLibs(moelua.LibAll),
		moelua.WithPreload("spacenet.core", n.preloadCore),
		moelua.WithPreload("spacenet.codecache", n.preloadCodeCache),
		moelua.WithPreload("spacenet.profile", n.preloadProfile),
	}
	for name, loader := range pluginPreloads {
		opts = append(opts, moelua.WithPreload(name, loader))
	}

	return moelua.NewTemplate(func(s *moelua.State) error {
		// Stash genuine debug builtins in the private Registry before any user
		// script can mutate or remove _G.debug.
		if reg := s.Registry(); reg != nil {
			if dbg := s.TableOf(s.GetGlobal("debug")); dbg != nil {
				if fn := dbg.GetString("setupvalue"); !fn.IsNil() {
					_ = reg.SetString(regDebugSetupvalueKey, fn)
				}
				if fn := dbg.GetString("getinfo"); !fn.IsNil() {
					_ = reg.SetString(regDebugGetInfoKey, fn)
				}
			}
		}
		n.InstallVFSLoaders(s)
		return nil
	}, opts...)
}

// InstallVFSLoaders overrides loadfile, dofile, package.searchpath, and
// package.searchers[2] on s so Lua code resolves modules and scripts through
// the Node's LayeredFS and CodeCache.
func (n *Node) InstallVFSLoaders(s *moelua.State) {
	n.installVFSLoaders(s, false)
}

// InstallFreshVFSLoaders installs LayeredFS-backed loadfile, dofile,
// package.searchpath, and package.searchers[2] on s that bypass CodeCache so
// explicit config reloads always observe updated files on disk.
func (n *Node) InstallFreshVFSLoaders(s *moelua.State) {
	n.installVFSLoaders(s, true)
}

func (n *Node) installVFSLoaders(s *moelua.State, bypassCache bool) {
	loadFileFn := n.luaLoadFile
	doFileFn := n.luaDoFile
	searchPathFn := n.luaSearchPath
	searcherFn := n.luaSearcher
	if bypassCache {
		loadFileFn = n.luaLoadFileUncached
		doFileFn = n.luaDoFileUncached
		searchPathFn = n.luaSearchPathUncached
		searcherFn = n.luaSearcherUncached
	}

	s.RegisterFunc("loadfile", loadFileFn)
	s.RegisterFunc("dofile", doFileFn)

	pkg := s.TableOf(s.GetGlobal("package"))
	if pkg != nil {
		_ = pkg.SetString("searchpath", s.NewFunc("package.searchpath", searchPathFn))
		searchers := s.TableOf(pkg.GetString("searchers"))
		if searchers != nil {
			// Replace Lua file searcher (index 2) with LayeredFS searcher.
			_ = searchers.SetInt(2, s.NewFunc("spacenet.lua_searcher", searcherFn))
		}
	}
}

func codeCacheModeOf(s *moelua.State) CodeCacheMode {
	if reg := s.Registry(); reg != nil {
		if v := reg.GetString(regCodeCacheModeKey); v.IsInt() {
			m := CodeCacheMode(v.Int())
			if m >= CodeCacheOFF && m <= CodeCacheON {
				return m
			}
		}
	}
	return CodeCacheON
}

func setCodeCacheModeOf(s *moelua.State, m CodeCacheMode) {
	if reg := s.Registry(); reg != nil {
		_ = reg.SetString(regCodeCacheModeKey, moelua.Int(int64(m)))
	}
}

// fastStringArg converts a Lua string or number to an owned Go string matching
// Lua 5.5's lua_tolstring formatting. Copying via strings.Clone enforces the
// MoeLua Arena lifetime boundary so callers may safely retain the result across
// Lua GC or State.Close (e.g. Node.SetEnv, HandleRegistry.NameHandle, CodeCache).
func fastStringArg(raw *vm.State, v moelua.Value) (string, bool) {
	if v.IsString() {
		return strings.Clone(raw.AsString(v).Str()), true
	}
	if v.IsInt() {
		return strconv.FormatInt(v.Int(), 10), true
	}
	if v.IsFloat() {
		return vm.FormatFloat(v.Float()), true
	}
	return "", false
}

func (n *Node) luaSearchPath(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaSearchPathImpl(s, args)
}

func (n *Node) luaSearchPathUncached(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaSearchPathImpl(s, args)
}

func (n *Node) luaSearchPathImpl(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("bad argument to 'searchpath' (string expected)")
	}
	raw := s.Raw()
	name, ok := fastStringArg(raw, args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to 'searchpath' (string expected)")
	}
	pathStr, ok := fastStringArg(raw, args[1])
	if !ok {
		return nil, errors.New("bad argument #2 to 'searchpath' (string expected)")
	}
	sep := "."
	if len(args) >= 3 && !args[2].IsNil() {
		sep, ok = fastStringArg(raw, args[2])
		if !ok {
			return nil, errors.New("bad argument #3 to 'searchpath' (string expected)")
		}
	}
	rep := "/"
	if len(args) >= 4 && !args[3].IsNil() {
		rep, ok = fastStringArg(raw, args[3])
		if !ok {
			return nil, errors.New("bad argument #4 to 'searchpath' (string expected)")
		}
	}
	found, errMsg := n.vfs.SearchPath(name, pathStr, sep, rep)
	if found == "" {
		return []moelua.Value{moelua.Nil(), s.String(errMsg)}, nil
	}
	return []moelua.Value{s.String(found)}, nil
}

func (n *Node) luaLoadFile(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaLoadFileImpl(s, args, false)
}

func (n *Node) luaLoadFileUncached(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaLoadFileImpl(s, args, true)
}

func (n *Node) luaLoadFileImpl(s *moelua.State, args []moelua.Value, bypassCache bool) ([]moelua.Value, error) {
	if len(args) == 0 || args[0].IsNil() {
		return []moelua.Value{moelua.Nil(), s.String("loadfile without filename is not supported")}, nil
	}
	raw := s.Raw()
	filename, ok := fastStringArg(raw, args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to 'loadfile' (string expected)")
	}
	mode := "bt"
	if len(args) >= 2 && !args[1].IsNil() {
		mode, ok = fastStringArg(raw, args[1])
		if !ok {
			return nil, errors.New("bad argument #2 to 'loadfile' (string expected)")
		}
	}
	hasEnv := len(args) >= 3
	var envVal moelua.Value
	if hasEnv {
		envVal = args[2]
	}

	var ch *moelua.Chunk
	var err error
	if bypassCache {
		ch, err = n.vfs.LoadChunkUncachedMode(filename, mode)
	} else {
		ch, err = n.cache.LoadChunk(filename, mode, codeCacheModeOf(s))
	}
	if err != nil {
		return []moelua.Value{moelua.Nil(), s.String(err.Error())}, nil
	}
	fn, err := s.Load(ch)
	if err != nil {
		return []moelua.Value{moelua.Nil(), s.String(err.Error())}, nil
	}
	if hasEnv {
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)
		raw.PinTemp(fn)
		raw.PinTemp(envVal)

		var setupFn moelua.Value
		if reg := s.Registry(); reg != nil {
			setupFn = reg.GetString(regDebugSetupvalueKey)
		}
		if setupFn.IsNil() {
			if dbg := s.TableOf(s.GetGlobal("debug")); dbg != nil {
				setupFn = dbg.GetString("setupvalue")
			}
		}
		if setupFn.IsNil() {
			return nil, errors.New("spacenet: internal debug.setupvalue unavailable for loadfile env")
		}
		if _, err := s.Call(setupFn, fn, moelua.Int(1), envVal); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{fn}, nil
}

func (n *Node) luaDoFile(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaDoFileImpl(s, args, false)
}

func (n *Node) luaDoFileUncached(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaDoFileImpl(s, args, true)
}

func (n *Node) luaDoFileImpl(s *moelua.State, args []moelua.Value, bypassCache bool) ([]moelua.Value, error) {
	res, err := n.luaLoadFileImpl(s, args, bypassCache)
	if err != nil {
		return nil, err
	}
	if len(res) == 0 || res[0].IsNil() {
		msg := "dofile failed"
		if len(res) > 1 {
			if str, ok := fastStringArg(s.Raw(), res[1]); ok {
				msg = str
			}
		}
		return nil, errors.New(msg)
	}
	return s.Call(res[0])
}

func (n *Node) luaSearcher(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaSearcherImpl(s, args, false)
}

func (n *Node) luaSearcherUncached(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaSearcherImpl(s, args, true)
}

func (n *Node) luaSearcherImpl(s *moelua.State, args []moelua.Value, bypassCache bool) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, errors.New("bad argument #1 to searcher (string expected)")
	}
	raw := s.Raw()
	modName, ok := fastStringArg(raw, args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to searcher (string expected)")
	}
	pkg := s.TableOf(s.GetGlobal("package"))
	if pkg == nil {
		return []moelua.Value{s.String("\n\tno 'package' table")}, nil
	}
	pathStr, ok := fastStringArg(raw, pkg.GetString("path"))
	if !ok {
		return nil, errors.New("'package.path' must be a string")
	}
	filename, errMsg := n.vfs.SearchPath(modName, pathStr, ".", "/")
	if filename == "" {
		return []moelua.Value{s.String(errMsg)}, nil
	}
	var ch *moelua.Chunk
	var err error
	if bypassCache {
		ch, err = n.vfs.LoadChunkUncachedMode(filename, "bt")
	} else {
		ch, err = n.cache.LoadChunk(filename, "bt", codeCacheModeOf(s))
	}
	if err != nil {
		return nil, fmt.Errorf("error loading module '%s' from file '%s':\n\t%v", modName, filename, err)
	}
	fn, err := s.Load(ch)
	if err != nil {
		return nil, fmt.Errorf("error loading module '%s' from file '%s':\n\t%v", modName, filename, err)
	}
	return []moelua.Value{fn, s.String(filename)}, nil
}

func (l *snluaService) Init(actor *Actor, param string) error {
	defer l.unlockProfileThread()
	l.actor = actor
	l.warnOn = true
	n := actor.node

	opts := []moelua.Option{
		moelua.WithNoEnv(),
		moelua.WithContext(actor.killCtx),
		moelua.WithErrorOutput(&actorWarnWriter{actor: actor}),
	}
	if n.cfg.Output != nil {
		opts = append(opts, moelua.WithOutput(n.cfg.Output))
	}
	if n.cfg.JIT {
		opts = append(opts, moelua.WithJIT())
	}
	s := n.tmpl.NewState(opts...)
	l.state = s

	raw := s.Raw()
	raw.SetWarnings(true)
	raw.SetInterruptFlag(&actor.sig0Flag)
	raw.SetGCGenerational()

	// Bind *Actor and *snluaService in registry (never overwrite raw.Host!).
	reg := s.Registry()
	_ = reg.SetString("spacenet_context", s.NewUserdata(actor))
	_ = reg.SetString("spacenet_snlua", s.NewUserdata(l))

	// Override global warn() with Skynet's exact multi-part warnf state machine
	// (matching service_snlua.c:391-437) so message content like "\n" or
	// "Lua warning: " is never confused with framing boundaries.
	s.RegisterFunc("warn", l.luaWarn)

	// Pin traceback helper once.
	tbFn := s.NewFunc1("spacenet.traceback", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		msg := "(no error message)"
		if len(args) > 0 && !args[0].IsNil() {
			if str, ok := fastStringArg(st.Raw(), args[0]); ok {
				msg = str
			} else if str, err := st.Raw().ToStringValue(args[0]); err == nil {
				msg = str
			}
		}
		return st.String(st.Traceback(nil, msg, 1)), nil
	})
	l.tbFn = s.Pin(tbFn)

	// Open spacenet.profile and replace coroutine.resume / coroutine.wrap (matching service_snlua.c:448-458).
	profMod, err := s.RequireLib("spacenet.profile", n.preloadProfile, false)
	if err != nil {
		s.Close()
		return err
	}
	profTbl := s.TableOf(profMod)
	coroTbl := s.TableOf(s.GetGlobal("coroutine"))
	if profTbl != nil && coroTbl != nil {
		_ = coroTbl.SetString("resume", profTbl.GetString("resume"))
		_ = coroTbl.SetString("wrap", profTbl.GetString("wrap"))
	}

	// Register spacenet.codecache in package.loaded.
	if _, err := s.RequireLib("spacenet.codecache", n.preloadCodeCache, false); err != nil {
		s.Close()
		return err
	}

	// Queue the initial launch message to self (must be the first message, matching snlua_init).
	actor.SetMemoryUsage(s.MemoryUsage())
	actor.queue.Push(Message{
		Source:  0,
		Session: 0,
		Type:    PTypeText,
		Data:    []byte(param),
	}, nil)
	return nil
}

func (l *snluaService) luaWarn(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 {
		return nil, errors.New("bad argument #1 to 'warn' (string expected, got no value)")
	}
	raw := st.Raw()
	parts := make([]string, len(args))
	for i, a := range args {
		s, ok := fastStringArg(raw, a)
		if !ok {
			return nil, fmt.Errorf("bad argument #%d to 'warn' (string expected, got %s)", i+1, a.TypeName())
		}
		parts[i] = s
	}
	// Single-part control messages starting with '@' (matching service_snlua.c:391-403).
	if len(parts) == 1 && args[0].IsString() && strings.HasPrefix(parts[0], "@") {
		switch parts[0] {
		case "@off":
			l.warnOn = false
			raw.SetWarnings(false)
		case "@on":
			l.warnOn = true
			raw.SetWarnings(true)
		}
		return nil, nil
	}
	if !l.warnOn {
		return nil, nil
	}
	if len(parts) == 1 {
		l.actor.node.Error(l.actor.handle, "Lua warning: %s", parts[0])
		return nil, nil
	}
	for i, part := range parts {
		switch {
		case i == 0:
			l.actor.node.Error(l.actor.handle, "Lua warning< %s", part)
		case i == len(parts)-1:
			l.actor.node.Error(l.actor.handle, "Lua warning> %s", part)
		default:
			l.actor.node.Error(l.actor.handle, "Lua warning+ %s", part)
		}
	}
	return nil, nil
}

func (l *snluaService) launch(args string) {
	s := l.state
	n := l.actor.node

	optEnv := func(key, def string) string {
		if v, ok := n.GetEnv(key); ok {
			return v
		}
		return def
	}

	s.SetGlobal("LUA_PATH", s.String(optEnv("lua_path", "./lualib/?.lua;./lualib/?/init.lua")))
	s.SetGlobal("LUA_CPATH", s.String(optEnv("lua_cpath", "./luaclib/?.so")))
	s.SetGlobal("LUA_SERVICE", s.String(optEnv("luaservice", "./service/?.lua")))
	if preload, ok := n.GetEnv("preload"); ok && preload != "" {
		s.SetGlobal("LUA_PRELOAD", s.String(preload))
	} else {
		s.SetGlobal("LUA_PRELOAD", moelua.Nil())
	}

	loaderPath := optEnv("lualoader", "./lualib/loader.lua")
	ch, err := n.cache.LoadChunk(loaderPath, "bt", codeCacheModeOf(s))
	if err != nil {
		n.Error(l.actor.handle, "Can't load %s : %v", loaderPath, err)
		l.reportLauncherError()
		n.Kill(l.actor, 0)
		return
	}
	fn, err := s.Load(ch)
	if err != nil {
		n.Error(l.actor.handle, "Can't load %s : %v", loaderPath, err)
		l.reportLauncherError()
		n.Kill(l.actor, 0)
		return
	}

	_, errVal, ok, uerr := s.Raw().CallProtected(fn, l.tbFn.Value(), s.String(args))
	if uerr != nil || !ok {
		errMsg := formatProtectedError(s, errVal, uerr)
		n.Error(l.actor.handle, "lua loader error : %s", errMsg)
		l.reportLauncherError()
		n.Kill(l.actor, 0)
		return
	}

	// Honor skynet.memlimit(bytes) set during top-level script evaluation (service_snlua.c:499-505).
	reg := s.Registry()
	if reg != nil {
		if mv := reg.GetString("memlimit"); mv.IsNumber() {
			limit := int64(0)
			if mv.IsInt() {
				limit = mv.Int()
			} else {
				limit = int64(mv.Float())
			}
			if limit > 0 {
				s.SetMemoryLimit(limit)
				n.Error(l.actor.handle, "Set memory limit to %.2f M", float64(limit)/(1024*1024))
			}
			_ = reg.SetString("memlimit", moelua.Nil())
		}
	}
	l.checkMemWarning()
}

func (l *snluaService) reportLauncherError() {
	l.actor.node.SendName(l.actor, 0, ".launcher", PTypeText, 0, []byte("ERROR"))
}

func (l *snluaService) Dispatch(actor *Actor, msg *Message) error {
	defer l.unlockProfileThread()
	if !l.launched {
		l.launched = true
		l.launch(string(msg.Data))
		return nil
	}
	if l.cbFn == nil || l.state == nil {
		actor.node.dropMessage(actor.handle, *msg)
		return nil
	}

	var tok uint64
	sz := len(msg.Data)

	if msg.OwnedToken != 0 {
		tok = msg.OwnedToken
		if !l.forward {
			defer actor.node.msgs.Free(tok)
		}
	} else if len(msg.Data) > 0 || msg.Payload != nil {
		if l.forward {
			if msg.Payload != nil {
				tok = actor.node.objs.Put(KindSocketEvt, msg.Payload)
			} else {
				tok = actor.node.msgs.Alloc(msg.Data)
			}
		} else {
			tok = actor.borrow.Bind(actor.handle, msg.Data, msg.Payload)
			defer actor.borrow.Clear()
		}
	}

	var msgVal moelua.Value
	if tok != 0 {
		msgVal = LightUDToken(tok)
	} else {
		msgVal = LightUDToken(0)
	}

	_, errVal, ok, uerr := l.state.Raw().CallProtected(
		l.cbFn.Value(),
		l.tbFn.Value(),
		moelua.Int(int64(msg.Type)),
		msgVal,
		moelua.Int(int64(sz)),
		moelua.Int(int64(msg.Session)),
		moelua.Int(int64(msg.Source)),
	)

	if uerr != nil || !ok {
		if !errors.Is(uerr, context.Canceled) {
			errMsg := formatProtectedError(l.state, errVal, uerr)
			actor.node.Error(actor.handle, "lua call [%x to :%x : %d msgsz = %d] error : %s%s%s",
				msg.Source, actor.handle, msg.Session, sz, ansiRed, errMsg, ansiNormal)
		}
	}
	l.checkMemWarning()
	return nil
}

func (l *snluaService) checkMemWarning() {
	if l.state == nil {
		return
	}
	used := l.state.MemoryUsage()
	l.actor.SetMemoryUsage(used)
	if used > l.memReport {
		for l.memReport < used {
			l.memReport *= 2
		}
		l.actor.node.Error(l.actor.handle, "Memory warning %.2f M", float64(used)/(1024*1024))
	}
}

func (l *snluaService) Signal(actor *Actor, sig int) {
	actor.node.Error(actor.handle, "recv a signal %d", sig)
	switch sig {
	case 0:
		actor.sig0Flag.Store(true)
	case 1:
		// Read the atomic memory snapshot published by the actor's own worker
		// (never read l.state.MemoryUsage() cross-goroutine).
		used := actor.MemoryUsage()
		actor.node.Error(actor.handle, "Current Memory %.3fK", float64(used)/1024.0)
	}
}

func (l *snluaService) Close(_ *Actor) {
	if l.cbFn != nil {
		l.cbFn.Release()
		l.cbFn = nil
	}
	if l.tbFn != nil {
		l.tbFn.Release()
		l.tbFn = nil
	}
	if l.profStart != nil {
		l.profStart.Release()
		l.profStart = nil
	}
	if l.profTotal != nil {
		l.profTotal.Release()
		l.profTotal = nil
	}
	if l.state != nil {
		// Clear the actor's canceled killCtx before Close so Lua/userdata __gc
		// finalizers (e.g. datasheet cleanup) run during teardown.
		l.state.SetContext(nil)
		l.state.Close()
		l.state = nil
	}
}

func formatProtectedError(s *moelua.State, errVal moelua.Value, uerr error) string {
	if uerr != nil {
		return uerr.Error()
	}
	if str, ok := fastStringArg(s.Raw(), errVal); ok {
		return str
	}
	return s.FormatValue(errVal)
}

func snluaFromState(s *moelua.State) (*snluaService, error) {
	reg := s.Registry()
	if reg == nil {
		return nil, errors.New("Init spacenet context first")
	}
	v := reg.GetString("spacenet_snlua")
	if !v.IsUserdata() {
		return nil, errors.New("Init spacenet context first")
	}
	raw := s.Raw()
	l, ok := raw.UserdataData[*snluaService](raw.AsUserdata(v))
	if !ok || l == nil {
		return nil, errors.New("Init spacenet context first")
	}
	return l, nil
}

// ---------- spacenet.codecache ----------

func (n *Node) preloadCodeCache(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	tbl := s.NewTable(0, 4)
	_ = tbl.SetString("clear", s.NewFunc("codecache.clear", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		n.cache.Clear()
		return nil, nil
	}))
	// Per-service codecache.mode stored in Lua State Registry (matching lauxlib.c:1314-1339).
	// Calling mode() returns current mode string; calling mode(newMode) updates this
	// service's mode and returns 0 values.
	_ = tbl.SetString("mode", s.NewFunc("codecache.mode", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) == 0 || args[0].IsNil() {
			return []moelua.Value{st.String(codeCacheModeOf(st).String())}, nil
		}
		modeStr, ok := fastStringArg(st.Raw(), args[0])
		if !ok {
			return nil, errors.New("bad argument #1 to 'mode' (string expected)")
		}
		m, err := ParseCodeCacheMode(modeStr)
		if err != nil {
			return nil, err
		}
		setCodeCacheModeOf(st, m)
		return nil, nil
	}))
	_ = tbl.SetString("loadfile", s.NewFunc("codecache.loadfile", n.luaLoadFile))
	return []moelua.Value{tbl.Value()}, nil
}

// ---------- spacenet.profile ----------

func (n *Node) preloadProfile(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	l, err := snluaFromState(s)
	if err != nil {
		return nil, err
	}

	makeWeakTable := func() *moelua.Table {
		t := s.NewTable(0, 8)
		mt := s.NewTable(0, 1)
		_ = mt.SetString("__mode", s.String("kv"))
		_ = t.SetMetatable(mt)
		return t
	}
	startTbl := makeWeakTable()
	totalTbl := makeWeakTable()
	l.profStart = s.Pin(startTbl.Value())
	l.profTotal = s.Pin(totalTbl.Value())

	coroTbl := s.TableOf(s.GetGlobal("coroutine"))
	origResume := coroTbl.GetString("resume")
	origCreate := coroTbl.GetString("create")
	origRunning := coroTbl.GetString("running")
	origClose := coroTbl.GetString("close")
	origStatus := coroTbl.GetString("status")

	// Use real OS thread CPU time in seconds (matching service_snlua.c:100-131).
	profNow := func() float64 {
		ns := threadCPUTimeNS()
		sec := (ns / 1e9) & 0xffff
		rem := ns % 1e9
		return float64(sec) + float64(rem)/1e9
	}
	profDiff := func(start float64) float64 {
		now := profNow()
		if now < start {
			// Handle 16-bit second wraparound matching service_snlua.c:124-130.
			d := now + 0x10000 - start
			if d > 0x8000 {
				return 0
			}
			return d
		}
		return now - start
	}

	getThreadArg := func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if len(args) > 0 && !args[0].IsNil() {
			if !args[0].IsThread() {
				return moelua.Nil(), fmt.Errorf("bad argument #1 (thread expected, got %s)", args[0].TypeName())
			}
			return args[0], nil
		}
		res, err := st.Call(origRunning)
		if err != nil || len(res) == 0 {
			return moelua.Nil(), err
		}
		return res[0], nil
	}

	recordProfilePause := func(raw *vm.State, stTbl *vm.Table, coVal moelua.Value) {
		if sv := stTbl.RawGet(raw, coVal); sv.IsNumber() {
			diff := profDiff(sv.Float())
			totTbl := raw.AsTable(l.profTotal.Value())
			prev := 0.0
			if tv := totTbl.RawGet(raw, coVal); tv.IsNumber() {
				prev = tv.Float()
			}
			_ = totTbl.RawSet(raw, coVal, moelua.Float(prev+diff))
		}
	}

	// timingResumeSlice takes args where args[0] is the target coroutine thread,
	// avoiding any slice allocation on both resume and wrap hot paths.
	timingResumeSlice := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		raw := st.Raw()
		coVal := args[0]
		stTbl := raw.AsTable(l.profStart.Value())
		if !stTbl.RawGet(raw, coVal).IsNil() {
			l.lockProfileThread()
			_ = stTbl.RawSet(raw, coVal, moelua.Float(profNow()))
		}
		res, err := raw.Call(origResume, args...)
		if !stTbl.RawGet(raw, coVal).IsNil() {
			recordProfilePause(raw, stTbl, coVal)
		}
		return res, err
	}

	lstart := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		coVal, err := getThreadArg(st, args)
		if err != nil {
			return nil, err
		}
		raw := st.Raw()
		stTbl := raw.AsTable(l.profStart.Value())
		totTbl := raw.AsTable(l.profTotal.Value())
		if !stTbl.RawGet(raw, coVal).IsNil() {
			return nil, fmt.Errorf("Thread %s start profile more than once", st.FormatValue(coVal))
		}
		l.lockProfileThread()
		_ = totTbl.RawSet(raw, coVal, moelua.Float(0))
		_ = stTbl.RawSet(raw, coVal, moelua.Float(profNow()))
		return nil, nil
	}

	lstop := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		coVal, err := getThreadArg(st, args)
		if err != nil {
			return nil, err
		}
		raw := st.Raw()
		stTbl := raw.AsTable(l.profStart.Value())
		totTbl := raw.AsTable(l.profTotal.Value())
		sv := stTbl.RawGet(raw, coVal)
		if sv.IsNil() {
			return nil, errors.New("Call profile.start() before profile.stop()")
		}
		diff := profDiff(sv.Float())
		total := 0.0
		if tv := totTbl.RawGet(raw, coVal); tv.IsNumber() {
			total = tv.Float()
		}
		_ = stTbl.RawSet(raw, coVal, moelua.Nil())
		_ = totTbl.RawSet(raw, coVal, moelua.Nil())
		return []moelua.Value{moelua.Float(total + diff)}, nil
	}

	lresume := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) == 0 || !args[0].IsThread() {
			return nil, errors.New("bad argument #1 to 'resume' (thread expected)")
		}
		return timingResumeSlice(st, args)
	}

	// Build Lua-closure-backed coroutine.wrap so the wrapped coroutine is held as
	// a GC-managed Lua upvalue (matching service_snlua.c:luaB_cowrap) with ZERO
	// st.Pin leak.
	makeCoFn := s.NewFunc1("profile.wrap.create", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if len(args) == 0 || !args[0].IsFunction() {
			return moelua.Nil(), errors.New("bad argument #1 to 'wrap' (function expected)")
		}
		coRes, err := st.Call(origCreate, args[0])
		if err != nil || len(coRes) == 0 {
			return moelua.Nil(), err
		}
		return coRes[0], nil
	})
	auxWrapFn := s.NewFunc("profile.wrap.aux", func(wst *moelua.State, wargs []moelua.Value) ([]moelua.Value, error) {
		coVal := wargs[0]
		res, err := timingResumeSlice(wst, wargs)
		if err != nil {
			return nil, err
		}
		if len(res) == 0 {
			return nil, nil
		}
		if res[0].IsFalsy() {
			errObj := moelua.Nil()
			if len(res) > 1 {
				errObj = res[1]
			}
			raw := wst.Raw()
			mark := raw.PinTempMark()
			defer raw.UnpinTemp(mark)
			raw.PinTemp(errObj)
			// Close errored coroutine and propagate error (matching luaB_auxwrap).
			if stRes, serr := wst.Call(origStatus, coVal); serr == nil && len(stRes) > 0 {
				if ss, ok := fastStringArg(raw, stRes[0]); ok && ss == "dead" {
					_, _ = wst.Call(origClose, coVal)
				}
			}
			if str, ok := fastStringArg(raw, errObj); ok {
				return nil, errors.New(str)
			}
			return nil, &vm.LuaError{Val: errObj}
		}
		return res[1:], nil
	})

	wfChunk, err := getWrapFactoryChunk()
	if err != nil {
		return nil, err
	}
	wfLoader, err := s.Load(wfChunk)
	if err != nil {
		return nil, err
	}
	wfRes, err := s.Call(wfLoader, makeCoFn, auxWrapFn)
	if err != nil || len(wfRes) == 0 {
		return nil, fmt.Errorf("spacenet: init profile.wrap: %w", err)
	}
	lwrapVal := wfRes[0]

	mod := s.NewTable(0, 4)
	_ = mod.SetString("start", s.NewFunc("profile.start", lstart))
	_ = mod.SetString("stop", s.NewFunc("profile.stop", lstop))
	_ = mod.SetString("resume", s.NewFunc("profile.resume", lresume))
	_ = mod.SetString("wrap", lwrapVal)
	return []moelua.Value{mod.Value()}, nil
}

// ---------- spacenet.core ----------

func (n *Node) preloadCore(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	actor, err := ActorFromState(s)
	if err != nil {
		return nil, err
	}
	l, err := snluaFromState(s)
	if err != nil {
		return nil, err
	}
	tbl := s.NewTable(0, 18)
	setFn := func(name string, fn moelua.GoFunc) {
		_ = tbl.SetString(name, s.NewFunc("spacenet.core."+name, fn))
	}
	setFn1 := func(name string, fn moelua.GoFunc1) {
		_ = tbl.SetString(name, s.NewFunc1("spacenet.core."+name, fn))
	}
	setFn("send", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.sendLuaMessage(st, actor, args, 0, 1)
	})
	setFn1("genid", func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
		return moelua.Int(int64(actor.NewSession())), nil
	})
	setFn("redirect", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("redirect requires source address")
		}
		src, ok := toIntArg(args[1])
		if !ok {
			return nil, errors.New("bad argument #2 to 'redirect' (number expected)")
		}
		return n.sendLuaMessage(st, actor, args, uint32(src), 2)
	})
	setFn("command", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreCommand(st, actor, args)
	})
	setFn("intcommand", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreIntCommand(st, actor, args)
	})
	setFn("addresscommand", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreAddressCommand(st, actor, args)
	})
	setFn("error", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreError(st, actor, args)
	})
	setFn("harbor", n.coreHarbor)
	setFn("callback", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreCallback(st, l, args)
	})
	setFn("trace", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreTrace(st, actor, args)
	})
	setFn("tostring", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreToString(st, actor, args)
	})
	setFn("pack", n.corePack)
	setFn("unpack", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreUnpack(st, actor, args)
	})
	setFn("unpackn", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreUnpackN(st, actor, args)
	})
	setFn1("packstring", n.corePackString1)
	setFn("trash", n.coreTrash)
	setFn1("now", n.coreNow1)
	setFn1("hpc", n.coreHPC1)
	return []moelua.Value{tbl.Value()}, nil
}

func (n *Node) coreCallback(s *moelua.State, l *snluaService, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 || !args[0].IsFunction() {
		return nil, errors.New("bad argument #1 to 'callback' (function expected)")
	}
	forward := len(args) >= 2 && !args[1].IsFalsy()
	if l.cbFn != nil {
		l.cbFn.Release()
	}
	l.cbFn = s.Pin(args[0])
	l.forward = forward
	return nil, nil
}

func (n *Node) coreCommand(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, errors.New("bad argument #1 to 'command' (string expected)")
	}
	raw := s.Raw()
	cmd, ok := fastStringArg(raw, args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to 'command' (string expected)")
	}
	var param string
	if len(args) >= 2 && !args[1].IsNil() {
		param, ok = fastStringArg(raw, args[1])
		if !ok {
			return nil, errors.New("bad argument #2 to 'command' (string expected)")
		}
	}
	res, has := n.Command(actor, cmd, param)
	if !has {
		return nil, nil
	}
	return []moelua.Value{s.String(res)}, nil
}

func (n *Node) coreAddressCommand(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, errors.New("bad argument #1 to 'addresscommand' (string expected)")
	}
	raw := s.Raw()
	cmd, ok := fastStringArg(raw, args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to 'addresscommand' (string expected)")
	}
	var param string
	if len(args) >= 2 && !args[1].IsNil() {
		param, ok = fastStringArg(raw, args[1])
		if !ok {
			return nil, errors.New("bad argument #2 to 'addresscommand' (string expected)")
		}
	}
	res, has := n.Command(actor, cmd, param)
	if !has || !strings.HasPrefix(res, ":") {
		return nil, nil
	}
	v, err := strconv.ParseUint(res[1:], 16, 32)
	if err != nil {
		return nil, nil
	}
	return []moelua.Value{moelua.Int(int64(v))}, nil
}

func (n *Node) coreIntCommand(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, errors.New("bad argument #1 to 'intcommand' (string expected)")
	}
	raw := s.Raw()
	cmd, ok := fastStringArg(raw, args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to 'intcommand' (string expected)")
	}
	var param string
	if len(args) >= 2 && !args[1].IsNil() {
		if args[1].IsNumber() {
			iv, ok := toIntArg(args[1])
			if !ok {
				return nil, errors.New("bad argument #2 to 'intcommand' (number has no integer representation)")
			}
			param = strconv.FormatInt(int64(int32(iv)), 10)
		} else {
			param, ok = fastStringArg(raw, args[1])
			if !ok {
				return nil, errors.New("bad argument #2 to 'intcommand' (string or number expected)")
			}
		}
	}
	res, has := n.Command(actor, cmd, param)
	if !has {
		return nil, nil
	}
	if iv, err := strconv.ParseInt(res, 0, 64); err == nil {
		return []moelua.Value{moelua.Int(iv)}, nil
	}
	if fv, err := strconv.ParseFloat(res, 64); err == nil {
		return []moelua.Value{moelua.Float(fv)}, nil
	}
	return nil, fmt.Errorf("Invalid result %s", res)
}

func toIntArg(v moelua.Value) (int64, bool) {
	if v.IsInt() {
		return v.Int(), true
	}
	if v.IsFloat() {
		f := v.Float()
		if !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) && f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			return int64(f), true
		}
	}
	return 0, false
}

func (n *Node) sendLuaMessage(s *moelua.State, actor *Actor, args []moelua.Value, source uint32, idxType int) ([]moelua.Value, error) {
	if len(args) < idxType+3 {
		return nil, errors.New("too few arguments to send")
	}

	raw := s.Raw()
	var dest uint32
	var destStr string
	if args[0].IsNumber() {
		iv, _ := toIntArg(args[0])
		dest = uint32(iv)
		if dest == 0 {
			return nil, errors.New("Invalid service address 0")
		}
	} else {
		str, ok := fastStringArg(raw, args[0])
		if !ok {
			return nil, fmt.Errorf("dest address type (%s) must be a string or number.", args[0].TypeName())
		}
		// Match lua-skynet.c:248 lua_tointeger coercion for numeric strings (e.g. "8").
		if iv, err := strconv.ParseInt(strings.TrimSpace(str), 0, 64); err == nil && iv != 0 {
			dest = uint32(iv)
		} else {
			destStr = str
		}
	}

	typeInt, ok := toIntArg(args[idxType])
	if !ok {
		return nil, errors.New("invalid message type")
	}
	msgType := int(typeInt)
	var session int32
	if args[idxType+1].IsNil() {
		msgType |= PTypeTagAllocSession
	} else {
		sv, ok := toIntArg(args[idxType+1])
		if !ok {
			return nil, errors.New("invalid session")
		}
		session = int32(sv)
	}

	msgArg := args[idxType+2]
	var data []byte
	var typedPayload any
	switch {
	case msgArg.IsString():
		str := raw.AsString(msgArg).Str()
		if len(str) > 0 {
			data = []byte(str)
			msgType |= PTypeTagDontCopy // already freshly copied into owned []byte
		}
	case msgArg.IsLightUD():
		if len(args) <= idxType+3 {
			return nil, errors.New("lightuserdata send requires size argument")
		}
		szVal, ok := toIntArg(args[idxType+3])
		if !ok || szVal < 0 {
			return nil, errors.New("invalid message size")
		}
		tok, _ := ExtractToken(msgArg)
		msgType |= PTypeTagDontCopy
		if tok != 0 {
			kind, _, _ := SplitToken(tok)
			switch kind {
			case KindMsgBuf:
				buf, ok := n.msgs.Take(tok)
				if ok {
					if int(szVal) <= len(buf) {
						data = buf[:szVal]
					} else {
						data = buf
					}
				}
			case KindSocketEvt:
				if evt, ok := n.objs.Take[any](KindSocketEvt, tok); ok {
					typedPayload = evt
				}
			case KindDispatchSlot:
				if borrowed, payload, ok := actor.borrow.Read(tok); ok {
					if len(borrowed) > 0 {
						cp := make([]byte, min(int(szVal), len(borrowed)))
						copy(cp, borrowed)
						data = cp
					}
					typedPayload = payload
				}
			}
		}
	default:
		return nil, fmt.Errorf("invalid param %s", msgArg.TypeName())
	}

	var ret int32
	if destStr != "" {
		ret = n.SendNameWithPayload(actor, source, destStr, msgType, session, data, typedPayload)
	} else {
		ret = n.SendWithPayload(actor, source, dest, msgType, session, data, typedPayload)
	}
	if ret < 0 {
		if ret == -2 {
			return []moelua.Value{moelua.Bool(false)}, nil
		}
		return nil, nil
	}
	return []moelua.Value{moelua.Int(int64(ret))}, nil
}

func (n *Node) coreError(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 {
		n.Error(actor.handle, "nil")
		return nil, nil
	}
	var sb strings.Builder
	for i, a := range args {
		if i > 0 {
			sb.WriteByte(' ')
		}
		str, err := s.Raw().ToStringValue(a)
		if err != nil {
			sb.WriteString(s.FormatValue(a))
		} else {
			sb.WriteString(str)
		}
	}
	n.Error(actor.handle, "%s", sb.String())
	return nil, nil
}

func (n *Node) coreHarbor(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, errors.New("bad argument #1 to 'harbor' (number expected)")
	}
	h, ok := toIntArg(args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to 'harbor' (number expected)")
	}
	hb, remote := n.handles.IsRemote(uint32(h))
	return []moelua.Value{moelua.Int(int64(hb)), moelua.Bool(remote)}, nil
}

func (n *Node) resolveMsgSlice(s *moelua.State, actor *Actor, v moelua.Value, sz int) ([]byte, error) {
	if v.IsString() {
		return []byte(s.Raw().AsString(v).Str()), nil
	}
	if v.IsLightUD() {
		tok, _ := ExtractToken(v)
		if tok == 0 {
			return nil, nil
		}
		kind, _, _ := SplitToken(tok)
		switch kind {
		case KindDispatchSlot:
			if actor != nil {
				if data, _, ok := actor.borrow.Read(tok); ok {
					if sz >= 0 && sz <= len(data) {
						return data[:sz], nil
					}
					return data, nil
				}
			}
		case KindMsgBuf:
			if data, ok := n.msgs.Borrow(tok); ok {
				if sz >= 0 && sz <= len(data) {
					return data[:sz], nil
				}
				return data, nil
			}
		}
		return nil, fmt.Errorf("invalid or freed message buffer token 0x%x", tok)
	}
	return nil, fmt.Errorf("expected string or lightuserdata, got %s", v.TypeName())
}

func (n *Node) coreToString(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 || args[0].IsNil() {
		return nil, nil
	}
	if len(args) < 2 {
		return nil, errors.New("bad argument #2 to 'tostring' (number expected)")
	}
	sz, ok := toIntArg(args[1])
	if !ok || sz < 0 {
		return nil, errors.New("bad argument #2 to 'tostring' (non-negative integer expected)")
	}
	data, err := n.resolveMsgSlice(s, actor, args[0], int(sz))
	if err != nil {
		return nil, err
	}
	if int(sz) <= len(data) {
		data = data[:sz]
	}
	strVal, err := s.TryString(string(data))
	if err != nil {
		return nil, err
	}
	return []moelua.Value{strVal}, nil
}

func (n *Node) corePack(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	buf, err := PackLuaValues(s, args)
	if err != nil {
		return nil, err
	}
	tok := n.msgs.Alloc(buf)
	return []moelua.Value{LightUDToken(tok), moelua.Int(int64(len(buf)))}, nil
}

func (n *Node) corePackString1(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	buf, err := PackLuaValues(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(string(buf))
}

func (n *Node) coreUnpack(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 || args[0].IsNil() {
		return nil, nil
	}
	if args[0].IsString() {
		str := s.Raw().AsString(args[0]).Str()
		if len(str) == 0 {
			return nil, nil
		}
		return UnpackLuaValues(s, []byte(str))
	}
	if len(args) < 2 {
		return nil, errors.New("bad argument #2 to 'unpack' (number expected)")
	}
	v, ok := toIntArg(args[1])
	if !ok || v < 0 {
		return nil, errors.New("bad argument #2 to 'unpack' (non-negative integer expected)")
	}
	sz := int(v)
	if sz == 0 {
		return nil, nil
	}
	if !args[0].IsLightUD() {
		return nil, errors.New("deserialize null pointer")
	}
	tok, _ := ExtractToken(args[0])
	if tok == 0 {
		return nil, errors.New("deserialize null pointer")
	}
	data, err := n.resolveMsgSlice(s, actor, args[0], sz)
	if err != nil {
		return nil, err
	}
	return UnpackLuaValues(s, data)
}

func (n *Node) coreUnpackN(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 || args[0].IsNil() {
		return nil, errors.New("deserialize null pointer")
	}
	var data []byte
	var offIdx int
	if args[0].IsString() {
		data = []byte(s.Raw().AsString(args[0]).Str())
		offIdx = 1
	} else {
		if len(args) < 2 {
			return nil, errors.New("bad argument #2 to 'unpackn' (number expected)")
		}
		sz, ok := toIntArg(args[1])
		if !ok || sz < 0 {
			return nil, errors.New("invalid size for unpackn")
		}
		if !args[0].IsLightUD() {
			return nil, errors.New("deserialize null pointer")
		}
		tok, _ := ExtractToken(args[0])
		if tok == 0 {
			return nil, errors.New("deserialize null pointer")
		}
		var err error
		data, err = n.resolveMsgSlice(s, actor, args[0], int(sz))
		if err != nil {
			return nil, err
		}
		offIdx = 2
	}
	if len(args) <= offIdx {
		return nil, errors.New("unpackn requires offset")
	}
	offset, ok := toIntArg(args[offIdx])
	if !ok {
		return nil, errors.New("invalid offset for unpackn")
	}
	// Match lua-seri.c:637: limit defaults to -1 (unpack until end) when omitted or nil.
	limit := int64(-1)
	if len(args) > offIdx+1 && !args[offIdx+1].IsNil() {
		limit, ok = toIntArg(args[offIdx+1])
		if !ok {
			return nil, errors.New("invalid limit for unpackn")
		}
	}
	nextOff, vals, err := UnpackLuaValuesN(s, data, int(offset), int(limit))
	if err != nil {
		return nil, err
	}
	out := make([]moelua.Value, 1+len(vals))
	out[0] = moelua.Int(int64(nextOff))
	copy(out[1:], vals)
	return out, nil
}

func (n *Node) coreTrash(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 {
		return nil, errors.New("spacenet.trash invalid param no value")
	}
	switch {
	case args[0].IsString():
		return nil, nil
	case args[0].IsLightUD():
		if len(args) < 2 {
			return nil, errors.New("bad argument #2 to 'trash' (number expected)")
		}
		if _, ok := toIntArg(args[1]); !ok {
			return nil, errors.New("bad argument #2 to 'trash' (number expected)")
		}
		tok, _ := ExtractToken(args[0])
		if tok != 0 {
			kind, _, _ := SplitToken(tok)
			switch kind {
			case KindMsgBuf:
				n.msgs.Free(tok)
			case KindSocketEvt:
				n.objs.Delete(KindSocketEvt, tok)
			}
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("spacenet.trash invalid param %s", args[0].TypeName())
	}
}

func (n *Node) coreNow1(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return moelua.Int(int64(n.timer.Now())), nil
}

func (n *Node) coreHPC1(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return moelua.Int(n.timer.HPC()), nil
}

// coreTrace matches lualib-src/lua-skynet.c:ltrace (lines 445-496) using the
// stashed genuine debug.getinfo(co, level, "Sl") builtin so Windows drive-letter
// paths and '@' source prefixes are preserved accurately.
func (n *Node) coreTrace(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 2 {
		return nil, errors.New("trace requires tag and userstring")
	}
	raw := s.Raw()
	tag, ok := fastStringArg(raw, args[0])
	if !ok {
		return nil, errors.New("bad argument #1 to 'trace' (string expected)")
	}
	user, ok := fastStringArg(raw, args[1])
	if !ok {
		return nil, errors.New("bad argument #2 to 'trace' (string expected)")
	}
	if len(args) >= 3 && !args[2].IsNil() {
		var coVal moelua.Value
		hasCo := false
		level := 1
		if args[2].IsThread() {
			coVal = args[2]
			hasCo = true
			if len(args) >= 4 && !args[3].IsNil() {
				lv, ok := toIntArg(args[3])
				if !ok {
					return nil, errors.New("bad argument #4 to 'trace' (number expected)")
				}
				level = int(lv)
			}
		} else {
			lv, ok := toIntArg(args[2])
			if !ok {
				return nil, errors.New("bad argument #3 to 'trace' (number expected)")
			}
			level = int(lv)
		}

		var getInfoFn moelua.Value
		if reg := s.Registry(); reg != nil {
			getInfoFn = reg.GetString(regDebugGetInfoKey)
		}
		if getInfoFn.IsNil() {
			if dbg := s.TableOf(s.GetGlobal("debug")); dbg != nil {
				getInfoFn = dbg.GetString("getinfo")
			}
		}

		var locs [3]string
		count := 0
		if !getInfoFn.IsNil() {
			whatVal := s.String("Sl")
			mark := raw.PinTempMark()
			defer raw.UnpinTemp(mark)
			raw.PinTemp(whatVal)
			if hasCo {
				raw.PinTemp(coVal)
			}
			for count < len(locs) {
				var res []moelua.Value
				var err error
				if hasCo {
					res, err = s.Call(getInfoFn, coVal, moelua.Int(int64(level)), whatVal)
				} else {
					res, err = s.Call(getInfoFn, moelua.Int(int64(level)), whatVal)
				}
				if err != nil || len(res) == 0 || !res[0].IsTable() {
					break
				}
				level++
				infoTbl := s.TableOf(res[0])
				lineVal := infoTbl.GetString("currentline")
				if lineVal.IsInt() && lineVal.Int() >= 0 {
					src := "?"
					if sv := infoTbl.GetString("source"); sv.IsString() {
						src = raw.AsString(sv).Str()
					}
					locs[count] = fmt.Sprintf("%s:%d", src, lineVal.Int())
					count++
				}
			}
		}

		hpc := n.timer.HPC()
		switch count {
		case 1:
			n.Error(actor.handle, "<TRACE %s> %d %s : %s", tag, hpc, user, locs[0])
		case 2:
			n.Error(actor.handle, "<TRACE %s> %d %s : %s %s", tag, hpc, user, locs[0], locs[1])
		case 3:
			n.Error(actor.handle, "<TRACE %s> %d %s : %s %s %s", tag, hpc, user, locs[0], locs[1], locs[2])
		default:
			n.Error(actor.handle, "<TRACE %s> %d %s", tag, hpc, user)
		}
		return nil, nil
	}
	n.Error(actor.handle, "<TRACE %s> %d %s", tag, n.timer.HPC(), user)
	return nil, nil
}

// actorWarnWriter translates VM-internal emitWarning / emitWarningParts output
// (such as errors raised inside __gc finalizers) into Skynet's logger format.
// User Lua warn() calls go directly through snluaService.luaWarn without byte sniffing.
type actorWarnWriter struct {
	mu    sync.Mutex
	actor *Actor
	buf   bytes.Buffer
}

func (w *actorWarnWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.buf.Write(p)
	for {
		data := w.buf.Bytes()
		idx := bytes.IndexByte(data, '\n')
		if idx < 0 {
			break
		}
		line := string(data[:idx])
		w.buf.Next(idx + 1)
		if msg, ok := strings.CutPrefix(line, "Lua warning: "); ok {
			w.actor.node.Error(w.actor.handle, "Lua warning: %s", msg)
		} else {
			w.actor.node.Error(w.actor.handle, "Lua warning: %s", line)
		}
	}
	return len(p), nil
}
