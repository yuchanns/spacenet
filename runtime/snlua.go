package runtime

import (
	"errors"
	"fmt"
	stdruntime "runtime"
	"strconv"
	"strings"

	"github.com/yuchanns/moelua"
)

const (
	memWarningReportStart = 32 * 1024 * 1024 // 32 MiB, matching service_snlua.c
	ansiRed               = "\x1B[31m"
	ansiNormal            = "\x1B[0m"

	regCodeCacheModeKey = "_spacenet_codecache_mode"
	regCallbackLoopKey  = "_spacenet_cb_loop"
)

// ActorFromState retrieves the *Actor bound to a MoeLua State via LUA_REGISTRYINDEX["spacenet_context"].
func ActorFromState(s *moelua.State) (*Actor, error) {
	reg := s.Registry()
	if reg == nil {
		return nil, errors.New("Init spacenet context first")
	}
	v := reg.GetString("spacenet_context")
	a, ok := s.UserdataData[*Actor](v)
	if !ok || a == nil {
		return nil, errors.New("Init spacenet context first")
	}
	return a, nil
}

// actorWarnState implements Skynet's per-service lua_WarnFunction state machine
// (matching service-src/service_snlua.c:383-437).
type actorWarnState struct {
	actor *Actor
	on    bool
	cont  bool
}

func (w *actorWarnState) warn(msg string, toCont bool) {
	if w.cont {
		if toCont {
			w.actor.node.Error(w.actor.handle, "Lua warning+ %s", msg)
		} else {
			w.actor.node.Error(w.actor.handle, "Lua warning> %s", msg)
			w.cont = false
		}
		return
	}
	// Control messages apply only when not continuing and starting with '@'
	// (matching service_snlua.c:392-403 checkcontrol).
	if !toCont && strings.HasPrefix(msg, "@") {
		switch msg {
		case "@off":
			w.on = false
		case "@on":
			w.on = true
		}
		return
	}
	if !w.on {
		return
	}
	if toCont {
		w.actor.node.Error(w.actor.handle, "Lua warning< %s", msg)
		w.cont = true
	} else {
		w.actor.node.Error(w.actor.handle, "Lua warning: %s", msg)
	}
}

// cbContext holds a service's reusable dedicated callback coroutine (matching
// lua-skynet.c:128-137 cb_ctx->L = lua_newthread(L)) so coroutine.running()
// reports ismain == false during message dispatch (e.g., skynet.require inside
// protocol unpack/filter callbacks) without allocating a thread per message.
type cbContext struct {
	co      *moelua.Thread
	coPin   *moelua.Handle
	fnPin   *moelua.Handle
	forward bool

	armed      bool
	hasErr     bool
	errKind    moelua.ErrorKind
	hasErrKind bool
	errMsg     string
}

func (c *cbContext) closeThread() {
	if c.co != nil {
		_ = c.co.Close()
		c.co = nil
	}
	if c.coPin != nil {
		c.coPin.Release()
		c.coPin = nil
	}
}

func (c *cbContext) close() {
	c.closeThread()
	if c.fnPin != nil {
		c.fnPin.Release()
		c.fnPin = nil
	}
}

func initCallbackThread(s *moelua.State, entry *cbContext, fnVal moelua.Value) error {
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	if err := raw.PinTemp(fnVal); err != nil {
		return err
	}
	loopFn := s.Registry().GetString(regCallbackLoopKey)
	if !loopFn.IsFunction() {
		return errors.New("spacenet: callback loop not initialized")
	}
	runFn, err := s.NewFunc("spacenet.callback_runner", func(st *moelua.State, rargs []moelua.Value) ([]moelua.Value, error) {
		if !entry.armed {
			return nil, nil
		}
		entry.armed = false
		cbFnVal, _ := st.Upvalue(1)
		if _, callErr := st.CallProtectedWithHandler(cbFnVal, snluaTracebackHandler, rargs...); callErr != nil {
			entry.hasErr = true
			entry.errKind, entry.hasErrKind = moelua.ErrorKindOf(callErr)
			entry.errMsg = formatProtectedLuaError(st, callErr)
		}
		return nil, nil
	}, fnVal)
	if err != nil {
		return err
	}
	if err := raw.PinTemp(runFn); err != nil {
		return err
	}
	co, err := s.NewThread(loopFn)
	if err != nil {
		return err
	}
	coPin, err := s.Pin(co.Value())
	if err != nil {
		_ = co.Close()
		return err
	}
	_, yielded, err := co.Resume(runFn)
	if err != nil {
		_ = co.Close()
		coPin.Release()
		return err
	}
	if !yielded {
		_ = co.Close()
		coPin.Release()
		return errors.New("spacenet: callback thread failed to suspend")
	}
	entry.co = co
	entry.coPin = coPin
	return nil
}

// snluaService implements Skynet's "snlua" service backed by a per-actor MoeLua VM
// cloned from Node's shared compacted *moelua.Template.
type snluaService struct {
	actor *Actor
	state *moelua.State

	launched   bool
	cb         *cbContext
	activeCB   *cbContext
	coreUnpack *moelua.Handle
	warn       actorWarnState

	memReport        int64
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
	}
}

// buildLuaTemplate builds the single immutable MoeLua Template shared by all
// snlua actors in this Node.
func (n *Node) buildLuaTemplate(pluginPreloads map[string]moelua.GoFunc) (*moelua.Template, error) {
	opts := []moelua.Option{
		moelua.WithNoEnv(),
		moelua.WithLibs(moelua.LibAll),
		moelua.WithPreload("spacenet.core", n.preloadCore),
	}
	for name, loader := range pluginPreloads {
		opts = append(opts, moelua.WithPreload(name, loader))
	}

	return moelua.NewTemplate(func(s *moelua.State) error {
		if err := n.InstallVFSLoaders(s); err != nil {
			return err
		}
		// Precompile the reusable callback coroutine loop once per Node while
		// coroutine.yield is untampered, storing it in LUA_REGISTRYINDEX.
		res, err := s.DoStringNamed("=(spacenet.callback)", `
local yield = coroutine.yield
return function(run)
	while true do
		run(yield())
	end
end`)
		if err != nil {
			return err
		}
		if len(res) == 0 || !res[0].IsFunction() {
			return errors.New("spacenet: failed to initialize callback loop")
		}
		return s.Registry().SetString(regCallbackLoopKey, res[0])
	}, opts...)
}

// InstallVFSLoaders overrides loadfile, dofile, package.searchpath, and
// package.searchers[2] on s so Lua code resolves modules and scripts through
// the Node's LayeredFS and CodeCache.
func (n *Node) InstallVFSLoaders(s *moelua.State) error {
	return n.installVFSLoaders(s, false)
}

// InstallFreshVFSLoaders installs LayeredFS-backed loadfile, dofile,
// package.searchpath, and package.searchers[2] on s that bypass CodeCache so
// explicit config reloads always observe updated files on disk.
func (n *Node) InstallFreshVFSLoaders(s *moelua.State) error {
	return n.installVFSLoaders(s, true)
}

func (n *Node) installVFSLoaders(s *moelua.State, bypassCache bool) error {
	loadFileFn := n.luaLoadFile
	doFileFn := n.luaDoFile
	searcherFn := n.luaSearcher
	if bypassCache {
		loadFileFn = n.luaLoadFileUncached
		doFileFn = n.luaDoFileUncached
		searcherFn = n.luaSearcherUncached
	}

	if err := s.RegisterFunc("loadfile", loadFileFn); err != nil {
		return err
	}
	if err := s.RegisterFunc("dofile", doFileFn); err != nil {
		return err
	}

	pkgVal, err := s.GetGlobal("package")
	if err != nil {
		return err
	}
	pkg := s.TableOf(pkgVal)
	if pkg == nil {
		return nil
	}

	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)
	if err := raw.PinTemp(pkgVal); err != nil {
		return err
	}

	spFn, err := s.NewFunc("package.searchpath", n.luaSearchPath)
	if err != nil {
		return err
	}
	if err := raw.PinTemp(spFn); err != nil {
		return err
	}
	if err := pkg.SetString("searchpath", spFn); err != nil {
		return err
	}

	searchersVal := pkg.GetString("searchers")
	searchers := s.TableOf(searchersVal)
	if searchers != nil {
		if err := raw.PinTemp(searchersVal); err != nil {
			return err
		}
		// Bind pkgVal as upvalue 1 matching 3rd/lua/loadlib.c:520 findfile
		// (lua_getfield(L, lua_upvalueindex(1), "path")), so replacing _G.package
		// does not redirect a saved searcher closure.
		scFn, err := s.NewFunc("spacenet.lua_searcher", searcherFn, pkgVal)
		if err != nil {
			return err
		}
		if err := raw.PinTemp(scFn); err != nil {
			return err
		}
		// Replace Lua file searcher (index 2) with LayeredFS searcher.
		if err := searchers.SetInt(2, scFn); err != nil {
			return err
		}
	}
	return nil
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

func setCodeCacheModeOf(s *moelua.State, m CodeCacheMode) error {
	reg := s.Registry()
	if reg == nil {
		return moelua.ErrStateClosed
	}
	return reg.SetString(regCodeCacheModeKey, moelua.Int(int64(m)))
}

// luaRawToString converts a Lua string or number to an owned Go string matching
// PUC-Rio Lua 5.5's lua_tostring (without invoking __tostring metamethods).
func luaRawToString(s *moelua.State, v moelua.Value) (string, bool) {
	if v.IsString() || v.IsNumber() {
		return s.FormatValue(v), true
	}
	return "", false
}

func (n *Node) luaSearchPath(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	name, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	pathStr, err := s.CheckString(args, 2)
	if err != nil {
		return nil, err
	}
	sep, err := s.OptString(args, 3, ".")
	if err != nil {
		return nil, err
	}
	rep, err := s.OptString(args, 4, "/")
	if err != nil {
		return nil, err
	}
	found, errMsg := n.vfs.SearchPath(name, pathStr, sep, rep)
	if found == "" {
		ev, serr := s.NewString(errMsg)
		if serr != nil {
			return nil, serr
		}
		return []moelua.Value{moelua.Nil(), ev}, nil
	}
	fv, serr := s.NewString(found)
	if serr != nil {
		return nil, serr
	}
	return []moelua.Value{fv}, nil
}

func (n *Node) luaLoadFile(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaLoadFileImpl(s, args, false)
}

func (n *Node) luaLoadFileUncached(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return n.luaLoadFileImpl(s, args, true)
}

func (n *Node) luaLoadFileImpl(s *moelua.State, args []moelua.Value, bypassCache bool) ([]moelua.Value, error) {
	if len(args) == 0 || args[0].IsNil() {
		ev, err := s.NewString("loadfile without filename is not supported")
		if err != nil {
			return nil, err
		}
		return []moelua.Value{moelua.Nil(), ev}, nil
	}
	filename, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	// Match 3rd/lua/lauxlib.c:luaL_loadfilex and 3rd/lua/lbaselib.c:getMode:
	// both filename and mode cross C-string boundaries and stop at the first NUL.
	filename = trimCString(filename)
	// Match 3rd/lua/lbaselib.c:342-349 getMode: Lua code cannot use fixed buffers ('B').
	hasMode := false
	mode := ""
	if len(args) >= 2 && !args[1].IsNil() {
		mode, err = s.CheckString(args, 2)
		if err != nil {
			return nil, err
		}
		mode = trimCString(mode)
		if strings.ContainsRune(mode, 'B') {
			return nil, s.ArgError(2, "invalid mode")
		}
		hasMode = true
	}
	// Match 3rd/lua/lbaselib.c:355: pass WithLoadEnv whenever 3rd arg is present (including explicit nil).
	hasEnv := len(args) >= 3
	var envVal moelua.Value
	if hasEnv {
		envVal = args[2]
	}

	var fn moelua.Value
	if bypassCache {
		fn, err = n.vfs.loadBytesIntoState(s, filename, mode, hasMode, envVal, hasEnv)
	} else {
		fn, err = n.cache.loadIntoState(s, filename, mode, hasMode, envVal, hasEnv, codeCacheModeOf(s))
	}
	if err != nil {
		if kind, ok := moelua.ErrorKindOf(err); ok && kind == moelua.ErrorMemory {
			return nil, err
		}
		ev, serr := s.NewString(err.Error())
		if serr != nil {
			return nil, serr
		}
		return []moelua.Value{moelua.Nil(), ev}, nil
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
	// Match 3rd/lua/lbaselib.c:418-426: dofile takes only the optional filename argument.
	loadArgs := args
	if len(loadArgs) > 1 {
		loadArgs = loadArgs[:1]
	}
	res, err := n.luaLoadFileImpl(s, loadArgs, bypassCache)
	if err != nil {
		return nil, err
	}
	if len(res) == 0 || res[0].IsNil() {
		if len(res) > 1 && !res[1].IsNil() {
			return nil, s.Error(res[1])
		}
		return nil, errors.New("dofile failed")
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
	modName, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	pkgVal, ok := s.Upvalue(1)
	if !ok || pkgVal.IsNil() || !pkgVal.IsTable() {
		ev, serr := s.NewString("no 'package' table")
		if serr != nil {
			return nil, serr
		}
		return []moelua.Value{ev}, nil
	}
	pathVal, err := s.GetField(pkgVal, "path")
	if err != nil {
		return nil, err
	}
	pathStr, ok := luaRawToString(s, pathVal)
	if !ok {
		return nil, s.Errorf("'package.path' must be a string")
	}
	filename, errMsg := n.vfs.SearchPath(modName, pathStr, ".", "/")
	if filename == "" {
		ev, serr := s.NewString(errMsg)
		if serr != nil {
			return nil, serr
		}
		return []moelua.Value{ev}, nil
	}
	var fn moelua.Value
	if bypassCache {
		fn, err = n.vfs.loadBytesIntoState(s, filename, "", false, moelua.Nil(), false)
	} else {
		fn, err = n.cache.loadIntoState(s, filename, "", false, moelua.Nil(), false, codeCacheModeOf(s))
	}
	if err != nil {
		return nil, s.Errorf("error loading module '%s' from file '%s':\n\t%v", trimCString(modName), filename, err)
	}
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)
	if err := raw.PinTemp(fn); err != nil {
		return nil, err
	}
	fnameVal, err := s.NewString(filename)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{fn, fnameVal}, nil
}

func (l *snluaService) Init(actor *Actor, param string) error {
	defer l.unlockProfileThread()
	l.actor = actor
	l.warn = actorWarnState{actor: actor, on: true}
	n := actor.node

	opts := []moelua.Option{
		moelua.WithNoEnv(),
		moelua.WithWarnFunc(l.warn.warn),
	}
	if n.cfg.Output != nil {
		opts = append(opts, moelua.WithOutput(n.cfg.Output))
	}
	if n.cfg.JIT {
		opts = append(opts, moelua.WithJIT())
	}
	s, err := n.tmpl.NewState(opts...)
	if err != nil {
		return err
	}
	l.state = s

	failInit := func(initErr error) error {
		s.Raw().SetInterruptFlag(nil)
		s.Close()
		l.state = nil
		return initErr
	}

	raw := s.Raw()
	raw.SetInterruptFlag(&actor.sig0Flag)

	// Match service_snlua.c:444: pause GC across service initialization and loader execution.
	if err := s.StopGC(); err != nil {
		return failInit(err)
	}

	// Bind *Actor and *snluaService in registry (never overwrite raw.Host!).
	reg := s.Registry()
	if reg == nil {
		return failInit(moelua.ErrStateClosed)
	}
	actorUD, err := s.NewUserdata(actor, 0)
	if err != nil {
		return failInit(err)
	}
	if err := reg.SetString("spacenet_context", actorUD); err != nil {
		return failInit(err)
	}
	snluaUD, err := s.NewUserdata(l, 0)
	if err != nil {
		return failInit(err)
	}
	if err := reg.SetString("spacenet_snlua", snluaUD); err != nil {
		return failInit(err)
	}

	// Open spacenet.profile and replace coroutine.resume / coroutine.wrap (matching service_snlua.c:448-458).
	profMod, err := s.RequireLib("spacenet.profile", n.preloadProfile, false)
	if err != nil {
		return failInit(err)
	}
	mark := raw.PinTempMark()
	if err := raw.PinTemp(profMod); err != nil {
		raw.UnpinTemp(mark)
		return failInit(err)
	}
	coroVal, err := s.GetGlobal("coroutine")
	if err != nil {
		raw.UnpinTemp(mark)
		return failInit(err)
	}
	if !coroVal.IsNil() {
		if err := raw.PinTemp(coroVal); err != nil {
			raw.UnpinTemp(mark)
			return failInit(err)
		}
		resumeFn, err := s.GetField(profMod, "resume")
		if err != nil {
			raw.UnpinTemp(mark)
			return failInit(err)
		}
		if err := s.SetField(coroVal, "resume", resumeFn); err != nil {
			raw.UnpinTemp(mark)
			return failInit(err)
		}
		wrapFn, err := s.GetField(profMod, "wrap")
		if err != nil {
			raw.UnpinTemp(mark)
			return failInit(err)
		}
		if err := s.SetField(coroVal, "wrap", wrapFn); err != nil {
			raw.UnpinTemp(mark)
			return failInit(err)
		}
	}
	raw.UnpinTemp(mark)

	// Register spacenet.codecache in package.loaded (matching service_snlua.c:462).
	if _, err := s.RequireLib("spacenet.codecache", n.preloadCodeCache, false); err != nil {
		return failInit(err)
	}

	// Switch to generational GC (matching service_snlua.c:465; GC stays stopped until launch finishes).
	if _, err := s.SetGCMode(moelua.GCGenerational); err != nil {
		return failInit(err)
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

// snluaTracebackHandler matches service_snlua.c:358 and lua-skynet.c:39 traceback():
// accepts ONLY string/number via lua_tostring semantics (no __tostring), otherwise
// returns "(no error message)".
func snluaTracebackHandler(s *moelua.State, errVal moelua.Value) (moelua.Value, error) {
	msg, ok := luaRawToString(s, errVal)
	if !ok {
		return s.NewString("(no error message)")
	}
	tb, err := s.Traceback(nil, msg, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(tb)
}

func formatProtectedLuaError(s *moelua.State, err error) string {
	var le *moelua.LuaError
	if errors.As(err, &le) {
		if str, ok := luaRawToString(s, le.Value()); ok {
			return str
		}
		return le.Error()
	}
	return err.Error()
}

func (l *snluaService) launch(args string) {
	s := l.state
	n := l.actor.node
	if s == nil {
		l.reportLauncherError()
		n.Kill(l.actor, 0)
		return
	}

	failLaunch := func(format string, a ...any) {
		n.Error(l.actor.handle, format, a...)
		l.reportLauncherError()
		n.Kill(l.actor, 0)
	}

	optEnv := func(key, def string) string {
		if v, ok := n.GetEnv(key); ok {
			return trimCString(v)
		}
		return def
	}

	setGlobalStr := func(name, val string) error {
		sv, err := s.NewString(val)
		if err != nil {
			return err
		}
		return s.SetGlobal(name, sv)
	}

	if err := setGlobalStr("LUA_PATH", optEnv("lua_path", "./lualib/?.lua;./lualib/?/init.lua")); err != nil {
		failLaunch("lua loader error : %v", err)
		return
	}
	if err := setGlobalStr("LUA_CPATH", optEnv("lua_cpath", "./luaclib/?.so")); err != nil {
		failLaunch("lua loader error : %v", err)
		return
	}
	if err := setGlobalStr("LUA_SERVICE", optEnv("luaservice", "./service/?.lua")); err != nil {
		failLaunch("lua loader error : %v", err)
		return
	}
	if preload, ok := n.GetEnv("preload"); ok {
		if err := setGlobalStr("LUA_PRELOAD", trimCString(preload)); err != nil {
			failLaunch("lua loader error : %v", err)
			return
		}
	} else if err := s.SetGlobal("LUA_PRELOAD", moelua.Nil()); err != nil {
		failLaunch("lua loader error : %v", err)
		return
	}

	loaderPath := optEnv("lualoader", "./lualib/loader.lua")
	fn, err := n.cache.loadIntoState(s, loaderPath, "", false, moelua.Nil(), false, codeCacheModeOf(s))
	if err != nil {
		failLaunch("Can't load %s : %v", loaderPath, err)
		return
	}

	raw := s.Raw()
	mark := raw.PinTempMark()
	if err := raw.PinTemp(fn); err != nil {
		raw.UnpinTemp(mark)
		failLaunch("lua loader error : %v", err)
		return
	}
	argsVal, err := s.NewString(args)
	if err != nil {
		raw.UnpinTemp(mark)
		failLaunch("lua loader error : %v", err)
		return
	}
	if err := raw.PinTemp(argsVal); err != nil {
		raw.UnpinTemp(mark)
		failLaunch("lua loader error : %v", err)
		return
	}
	_, err = s.CallProtectedWithHandler(fn, snluaTracebackHandler, argsVal)
	raw.UnpinTemp(mark)
	if err != nil {
		failLaunch("lua loader error : %s", formatProtectedLuaError(s, err))
		return
	}

	// Honor skynet.memlimit(bytes) set during top-level script evaluation (service_snlua.c:499-506).
	if reg := s.Registry(); reg != nil {
		mv, gerr := s.GetField(reg.Value(), "memlimit")
		if gerr != nil {
			failLaunch("lua loader error : %v", gerr)
			return
		}
		if mv.Type() == moelua.TypeNumber {
			limit, _ := s.ToInteger(mv)
			if limit > 0 {
				s.SetMemoryLimit(limit)
				n.Error(l.actor.handle, "Set memory limit to %.2f M", float64(limit)/(1024*1024))
			}
			if serr := s.SetField(reg.Value(), "memlimit", moelua.Nil()); serr != nil {
				failLaunch("lua loader error : %v", serr)
				return
			}
		}
	}

	// Resume GC after loader completes (matching service_snlua.c:508).
	if err := s.RestartGC(); err != nil {
		failLaunch("lua loader error : %v", err)
		return
	}
	l.checkMemWarning()
}

func (l *snluaService) reportLauncherError() {
	l.actor.node.SendName(l.actor, 0, ".launcher", PTypeText, 0, []byte("ERROR"))
}

func logDispatchError(actor *Actor, msg *Message, sz int, kind moelua.ErrorKind, hasKind bool, errMsg string) {
	switch {
	case hasKind && kind == moelua.ErrorMemory:
		actor.node.Error(actor.handle, "lua memory error : [%x to :%x : %d]",
			msg.Source, actor.handle, msg.Session)
	case hasKind && kind == moelua.ErrorHandler:
		actor.node.Error(actor.handle, "lua error in error : [%x to :%x : %d]",
			msg.Source, actor.handle, msg.Session)
	default:
		actor.node.Error(actor.handle, "lua call [%x to :%x : %d msgsz = %d] error : %s%s%s",
			msg.Source, actor.handle, msg.Session, sz, ansiRed, errMsg, ansiNormal)
	}
}

func (l *snluaService) Dispatch(actor *Actor, msg *Message) error {
	defer l.unlockProfileThread()
	if !l.launched {
		l.launched = true
		l.launch(string(msg.Data))
		return nil
	}
	entry := l.cb
	if entry == nil || l.state == nil {
		actor.node.dropMessage(actor.handle, *msg)
		return nil
	}

	if entry.co == nil || entry.co.Status() == moelua.ThreadDead {
		entry.closeThread()
		if err := initCallbackThread(l.state, entry, entry.fnPin.Value()); err != nil {
			kind, hasKind := moelua.ErrorKindOf(err)
			logDispatchError(actor, msg, len(msg.Data), kind, hasKind, formatProtectedLuaError(l.state, err))
			actor.node.dropMessage(actor.handle, *msg)
			l.checkMemWarning()
			return nil
		}
	}

	var tok uint64
	var newMsgTok bool
	var newEvtTok bool
	var deferFreeOwned bool
	sz := len(msg.Data)

	if msg.OwnedToken != 0 {
		tok = msg.OwnedToken
		if !entry.forward {
			deferFreeOwned = true
			defer func() {
				if deferFreeOwned {
					actor.node.msgs.Free(tok)
				}
			}()
		}
	} else if msg.Data != nil || msg.Payload != nil {
		if entry.forward {
			if msg.Payload != nil {
				tok = actor.node.objs.Put(KindSocketEvt, msg.Payload)
				newEvtTok = true
			} else {
				tok = actor.node.msgs.Alloc(msg.Data)
				newMsgTok = true
			}
		} else {
			tok = actor.borrow.Bind(actor.handle, msg.Data, msg.Payload)
			defer actor.borrow.Clear()
		}
	}

	msgVal := LightUDToken(tok)

	l.activeCB = entry
	defer func() {
		entry.armed = false
		l.activeCB = nil
		if entry != l.cb {
			entry.close()
		}
	}()

	entry.armed = true
	entry.hasErr = false
	entry.errKind = 0
	entry.hasErrKind = false
	entry.errMsg = ""

	_, yielded, rerr := entry.co.Resume(
		moelua.Int(int64(msg.Type)),
		msgVal,
		moelua.Int(int64(sz)),
		moelua.Int(int64(msg.Session)),
		moelua.Int(int64(msg.Source)),
	)
	if rerr != nil {
		kind, hasKind := moelua.ErrorKindOf(rerr)
		logDispatchError(actor, msg, sz, kind, hasKind, formatProtectedLuaError(l.state, rerr))
		entry.closeThread()
	} else if entry.hasErr {
		logDispatchError(actor, msg, sz, entry.errKind, entry.hasErrKind, entry.errMsg)
	}
	if entry.armed {
		// Resume aborted (e.g. idle SIGNAL 0 interrupt or OOM) before
		// callback_runner ever invoked the Lua callback, so Lua never
		// received ownership of the message or any newly allocated token.
		entry.armed = false
		if newEvtTok {
			actor.node.objs.Delete(KindSocketEvt, tok)
		} else if newMsgTok {
			actor.node.msgs.Free(tok)
		}
		deferFreeOwned = false
		actor.node.dropMessage(actor.handle, *msg)
	}
	if !yielded && entry.co != nil {
		entry.closeThread()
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
	if l.cb != nil {
		l.cb.close()
		l.cb = nil
	}
	if l.activeCB != nil {
		l.activeCB.close()
		l.activeCB = nil
	}
	if l.coreUnpack != nil {
		l.coreUnpack.Release()
		l.coreUnpack = nil
	}
	if l.state != nil {
		// Unbind this VM's interrupt flag on its owning thread before Close so
		// Lua/userdata __gc finalizers run during teardown without clearing
		// actor.sig0Flag for any other active VM.
		l.state.Raw().SetInterruptFlag(nil)
		l.state.Close()
		l.state = nil
	}
}

func snluaFromState(s *moelua.State) (*snluaService, error) {
	reg := s.Registry()
	if reg == nil {
		return nil, errors.New("Init spacenet context first")
	}
	v := reg.GetString("spacenet_snlua")
	l, ok := s.UserdataData[*snluaService](v)
	if !ok || l == nil {
		return nil, errors.New("Init spacenet context first")
	}
	return l, nil
}

// ---------- spacenet.codecache ----------

func (n *Node) preloadCodeCache(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 4)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}

	clearFn, err := s.NewFunc("codecache.clear", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		n.cache.Clear()
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("clear", clearFn); err != nil {
		return nil, err
	}

	// Per-service codecache.mode stored in Lua State Registry (matching lauxlib.c:1314-1339).
	// Calling mode() returns current mode string; calling mode(newMode) updates this
	// service's mode and returns 0 values.
	modeOpts := []string{"OFF", "EXIST", "ON"}
	modeFn, err := s.NewFunc("codecache.mode", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) == 0 || args[0].IsNil() {
			sv, serr := st.NewString(codeCacheModeOf(st).String())
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{sv}, nil
		}
		idx, oerr := st.CheckOption(args, 1, modeOpts)
		if oerr != nil {
			return nil, oerr
		}
		if err := setCodeCacheModeOf(st, CodeCacheMode(idx)); err != nil {
			return nil, err
		}
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("mode", modeFn); err != nil {
		return nil, err
	}

	// Match 3rd/lua/lauxlib.c:1393-1403 luaopen_cache: reuse the already-installed
	// global loadfile function so rawequal(codecache.loadfile, loadfile) is true.
	loadFn, err := s.GetGlobal("loadfile")
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("loadfile", loadFn); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

// ---------- spacenet.profile ----------

func (n *Node) preloadProfile(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	l, err := snluaFromState(s)
	if err != nil {
		return nil, err
	}

	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	// Shared weak-key/weak-value metatable matching service_snlua.c:339-349.
	weakMT, err := s.NewTable(0, 1)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(weakMT.Value()); err != nil {
		return nil, err
	}
	kvMode, err := s.NewString("kv")
	if err != nil {
		return nil, err
	}
	if err := weakMT.SetString("__mode", kvMode); err != nil {
		return nil, err
	}

	startTbl, err := s.NewTable(0, 8)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(startTbl.Value()); err != nil {
		return nil, err
	}
	if err := startTbl.SetMetatable(weakMT); err != nil {
		return nil, err
	}

	totalTbl, err := s.NewTable(0, 8)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(totalTbl.Value()); err != nil {
		return nil, err
	}
	if err := totalTbl.SetMetatable(weakMT); err != nil {
		return nil, err
	}

	// Capture native coroutine.running as an upvalue for 0-arg profile.start/stop
	// because MoeLua does not expose a direct public current-thread accessor.
	coroVal, err := s.GetGlobal("coroutine")
	if err != nil {
		return nil, err
	}
	origRunning := moelua.Nil()
	if coroTbl := s.TableOf(coroVal); coroTbl != nil {
		origRunning = coroTbl.GetString("running")
	}
	if err := raw.PinTemp(origRunning); err != nil {
		return nil, err
	}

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
		if len(args) > 0 {
			return st.CheckType(args, 1, moelua.TypeThread)
		}
		runningFn, ok := st.Upvalue(3)
		if !ok || runningFn.IsNil() {
			return moelua.Nil(), errors.New("coroutine.running unavailable")
		}
		res, err := st.Call(runningFn)
		if err != nil || len(res) == 0 {
			return moelua.Nil(), err
		}
		return res[0], nil
	}

	// timingResume mirrors service_snlua.c:185-214 using upvalues 1 (startTbl) and 2 (totalTbl).
	timingResume := func(st *moelua.State, coVal moelua.Value, resumeArgs []moelua.Value) ([]moelua.Value, error) {
		co := st.ThreadOf(coVal)
		if co == nil {
			return nil, st.TypeError([]moelua.Value{coVal}, 1, "thread")
		}
		u1, _ := st.Upvalue(1)
		u2, _ := st.Upvalue(2)
		stTbl := st.TableOf(u1)
		totTbl := st.TableOf(u2)

		if stTbl != nil && !stTbl.Get(coVal).IsNil() {
			l.lockProfileThread()
			if err := stTbl.Set(coVal, moelua.Float(profNow())); err != nil {
				return nil, err
			}
		}

		res, _, rerr := co.Resume(resumeArgs...)

		// Pin return values (or Lua error object) before mutating totalTbl so GC
		// cannot sweep freshly returned values during table writes.
		stRaw := st.Raw()
		rmark := stRaw.PinTempMark()
		defer stRaw.UnpinTemp(rmark)
		if len(res) > 0 {
			if perr := stRaw.PinTemp(res...); perr != nil {
				return nil, perr
			}
		}
		if rerr != nil {
			var le *moelua.LuaError
			if errors.As(rerr, &le) && le.Value().IsGCObject() {
				if perr := stRaw.PinTemp(le.Value()); perr != nil {
					return nil, perr
				}
			}
		}

		if stTbl != nil && totTbl != nil {
			if sv := stTbl.Get(coVal); !sv.IsNil() {
				startTime, _ := st.ToNumber(sv)
				diff := profDiff(startTime)
				prev, _ := st.ToNumber(totTbl.Get(coVal))
				if serr := totTbl.Set(coVal, moelua.Float(prev+diff)); serr != nil && rerr == nil {
					return nil, serr
				}
			}
		}
		return res, rerr
	}

	lstart := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		coVal, err := getThreadArg(st, args)
		if err != nil {
			return nil, err
		}
		u1, _ := st.Upvalue(1)
		u2, _ := st.Upvalue(2)
		stTbl := st.TableOf(u1)
		totTbl := st.TableOf(u2)
		if !stTbl.Get(coVal).IsNil() {
			return nil, st.Errorf("Thread %s start profile more than once", st.FormatValue(coVal))
		}
		l.lockProfileThread()
		if err := totTbl.Set(coVal, moelua.Float(0)); err != nil {
			return nil, err
		}
		if err := stTbl.Set(coVal, moelua.Float(profNow())); err != nil {
			return nil, err
		}
		return nil, nil
	}

	lstop := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		coVal, err := getThreadArg(st, args)
		if err != nil {
			return nil, err
		}
		u1, _ := st.Upvalue(1)
		u2, _ := st.Upvalue(2)
		stTbl := st.TableOf(u1)
		totTbl := st.TableOf(u2)
		sv := stTbl.Get(coVal)
		if sv.IsNil() {
			return nil, st.Errorf("Call profile.start() before profile.stop()")
		}
		startTime, _ := st.ToNumber(sv)
		diff := profDiff(startTime)
		total, _ := st.ToNumber(totTbl.Get(coVal))
		if err := stTbl.Set(coVal, moelua.Nil()); err != nil {
			return nil, err
		}
		if err := totTbl.Set(coVal, moelua.Nil()); err != nil {
			return nil, err
		}
		return []moelua.Value{moelua.Float(total + diff)}, nil
	}

	lresume := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		coVal, err := st.CheckType(args, 1, moelua.TypeThread)
		if err != nil {
			return nil, err
		}
		res, rerr := timingResume(st, coVal, args[1:])
		if rerr != nil {
			var errObj moelua.Value
			var le *moelua.LuaError
			if errors.As(rerr, &le) {
				errObj = le.Value()
			} else {
				var serr error
				errObj, serr = st.NewString(rerr.Error())
				if serr != nil {
					return nil, serr
				}
			}
			return []moelua.Value{moelua.Bool(false), errObj}, nil
		}
		out := make([]moelua.Value, 1+len(res))
		out[0] = moelua.Bool(true)
		copy(out[1:], res)
		return out, nil
	}

	// auxWrap matches service_snlua.c:231-246 luaB_auxwrap with upvalues:
	// (1) startTbl, (2) totalTbl, (3) wrapped coroutine thread.
	auxWrap := func(wst *moelua.State, wargs []moelua.Value) ([]moelua.Value, error) {
		coVal, _ := wst.Upvalue(3)
		co := wst.ThreadOf(coVal)
		if co == nil {
			return nil, errors.New("invalid wrapped coroutine")
		}
		prevStatusStr := co.StatusString()
		wasActive := prevStatusStr == "running" || prevStatusStr == "normal"

		res, rerr := timingResume(wst, coVal, wargs)
		if rerr == nil {
			return res, nil
		}

		wRaw := wst.Raw()
		wmark := wRaw.PinTempMark()
		defer wRaw.UnpinTemp(wmark)
		var le *moelua.LuaError
		if errors.As(rerr, &le) && le.Value().IsGCObject() {
			if perr := wRaw.PinTemp(le.Value()); perr != nil {
				return nil, perr
			}
		}

		// Close any pending <close> variables whenever the wrapped coroutine is dead
		// (including coroutines killed by an external resume before calling the
		// wrapper), matching service_snlua.c:231-246 lua_closethread(co, L): discard
		// cleanup close errors so this resume's error propagates intact.
		if !wasActive && co.Status() == moelua.ThreadDead {
			_ = co.Close()
		}

		if kind, ok := moelua.ErrorKindOf(rerr); ok && kind == moelua.ErrorMemory {
			return nil, rerr
		}

		var errObj moelua.Value
		if le != nil {
			errObj = le.Value()
		} else {
			var serr error
			errObj, serr = wst.NewString(rerr.Error())
			if serr != nil {
				return nil, serr
			}
			if perr := wRaw.PinTemp(errObj); perr != nil {
				return nil, perr
			}
		}

		if errObj.IsString() {
			if where := wst.Where(1); where != "" {
				prefixed, serr := wst.NewString(where + wRaw.StringData(wRaw.AsString(errObj)))
				if serr != nil {
					return nil, serr
				}
				return nil, wst.Error(prefixed)
			}
		}
		return nil, wst.Error(errObj)
	}

	// lwrap matches service_snlua.c:257-263 luaB_cowrap with zero Pin leaks.
	lwrap := func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		fnVal, err := st.CheckType(args, 1, moelua.TypeFunction)
		if err != nil {
			return nil, err
		}
		co, err := st.NewThread(fnVal)
		if err != nil {
			return nil, err
		}
		u1, _ := st.Upvalue(1)
		u2, _ := st.Upvalue(2)
		stRaw := st.Raw()
		wmark := stRaw.PinTempMark()
		defer stRaw.UnpinTemp(wmark)
		if err := stRaw.PinTemp(co.Value()); err != nil {
			return nil, err
		}
		wrapped, err := st.NewFunc("profile.wrap.aux", auxWrap, u1, u2, co.Value())
		if err != nil {
			return nil, err
		}
		return []moelua.Value{wrapped}, nil
	}

	mod, err := s.NewTable(0, 4)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(mod.Value()); err != nil {
		return nil, err
	}

	startVal := startTbl.Value()
	totalVal := totalTbl.Value()

	startFn, err := s.NewFunc("profile.start", lstart, startVal, totalVal, origRunning)
	if err != nil {
		return nil, err
	}
	if err := mod.SetString("start", startFn); err != nil {
		return nil, err
	}
	stopFn, err := s.NewFunc("profile.stop", lstop, startVal, totalVal, origRunning)
	if err != nil {
		return nil, err
	}
	if err := mod.SetString("stop", stopFn); err != nil {
		return nil, err
	}
	resumeFn, err := s.NewFunc("profile.resume", lresume, startVal, totalVal)
	if err != nil {
		return nil, err
	}
	if err := mod.SetString("resume", resumeFn); err != nil {
		return nil, err
	}
	wrapFn, err := s.NewFunc("profile.wrap", lwrap, startVal, totalVal)
	if err != nil {
		return nil, err
	}
	if err := mod.SetString("wrap", wrapFn); err != nil {
		return nil, err
	}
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

	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 18)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}

	setFn := func(name string, fn moelua.GoFunc) error {
		fv, ferr := s.NewFunc("spacenet.core."+name, fn)
		if ferr != nil {
			return ferr
		}
		return tbl.SetString(name, fv)
	}
	setFn1 := func(name string, fn moelua.GoFunc1) error {
		fv, ferr := s.NewFunc1("spacenet.core."+name, fn)
		if ferr != nil {
			return ferr
		}
		return tbl.SetString(name, fv)
	}

	if err := setFn("send", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.sendLuaMessage(st, actor, args, 0, 1)
	}); err != nil {
		return nil, err
	}
	if err := setFn1("genid", func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
		return moelua.Int(int64(actor.NewSession())), nil
	}); err != nil {
		return nil, err
	}
	if err := setFn("redirect", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		src, serr := st.CheckInteger(args, 2)
		if serr != nil {
			return nil, serr
		}
		return n.sendLuaMessage(st, actor, args, uint32(src), 2)
	}); err != nil {
		return nil, err
	}
	if err := setFn("command", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreCommand(st, actor, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn("intcommand", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreIntCommand(st, actor, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn("addresscommand", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreAddressCommand(st, actor, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn("error", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreError(st, actor, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn("harbor", n.coreHarbor); err != nil {
		return nil, err
	}
	if err := setFn("callback", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreCallback(st, l, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn("trace", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreTrace(st, actor, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn("tostring", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreToString(st, actor, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn("pack", n.corePack); err != nil {
		return nil, err
	}
	// Reuse one stable spacenet.core.unpack native handle per service so
	// reloading spacenet.core does not accumulate handles and original aliases
	// keep a consistent function identity across reloads.
	var unpackFn moelua.Value
	if l.coreUnpack != nil {
		unpackFn = l.coreUnpack.Value()
	} else {
		var uerr error
		unpackFn, uerr = s.NewFunc("spacenet.core.unpack", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			return n.coreUnpack(st, actor, args)
		})
		if uerr != nil {
			return nil, uerr
		}
		h, perr := s.Pin(unpackFn)
		if perr != nil {
			return nil, perr
		}
		l.coreUnpack = h
	}
	if err := tbl.SetString("unpack", unpackFn); err != nil {
		return nil, err
	}
	if err := setFn("unpackn", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		return n.coreUnpackN(st, actor, args)
	}); err != nil {
		return nil, err
	}
	if err := setFn1("packstring", n.corePackString1); err != nil {
		return nil, err
	}
	if err := setFn("trash", n.coreTrash); err != nil {
		return nil, err
	}
	if err := setFn1("now", n.coreNow1); err != nil {
		return nil, err
	}
	if err := setFn1("hpc", n.coreHPC1); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

func (n *Node) coreCallback(s *moelua.State, l *snluaService, args []moelua.Value) ([]moelua.Value, error) {
	fnVal, err := s.CheckType(args, 1, moelua.TypeFunction)
	if err != nil {
		return nil, err
	}
	forward := len(args) >= 2 && !args[1].IsFalsy()
	fnPin, err := s.Pin(fnVal)
	if err != nil {
		return nil, err
	}
	entry := &cbContext{
		fnPin:   fnPin,
		forward: forward,
	}
	if err := initCallbackThread(s, entry, fnVal); err != nil {
		fnPin.Release()
		return nil, err
	}
	old := l.cb
	l.cb = entry
	if old != nil && old != l.activeCB {
		old.close()
	}
	return nil, nil
}

// parseCIntOrFloat parses a NUL-truncated C-string command result matching
// lua-skynet.c:210-222: strtoll(result, &endptr, 0) first; if *endptr != '\0',
// fall back to strtod(result, &endptr).
//
// Supported syntax matches C99/C23 strtoll(base=0) (empty string -> 0, leading
// ASCII whitespace before digits, 0x/0X hex, 0 octal, 0b/0B binary, int64 range
// clamping on overflow) and C99 strtod (including optional-exponent hex floats
// such as 0x1.8 and Inf/NaN via strconv.ParseFloat; whitespace-only strings
// fail as in C because endptr stays at start, and signed/payload NaN forms are
// not emulated beyond strconv).
func parseCIntOrFloat(res string) (moelua.Value, bool) {
	if res == "" {
		return moelua.Int(0), true
	}
	t := strings.TrimLeft(res, " \t\n\v\f\r")
	if t == "" || strings.IndexByte(t, '_') >= 0 {
		return moelua.Nil(), false
	}
	d := t
	if d[0] == '+' || d[0] == '-' {
		d = d[1:]
	}
	// Go strconv accepts 0o/0O octal prefixes; C strtoll(base=0) does not.
	if !strings.HasPrefix(d, "0o") && !strings.HasPrefix(d, "0O") {
		if iv, err := strconv.ParseInt(t, 0, 64); err == nil {
			return moelua.Int(iv), true
		} else if errors.Is(err, strconv.ErrRange) {
			// strconv.ParseInt may stop early on overflow before checking trailing bytes;
			// confirm every remaining byte is a valid digit for its base.
			digits, alphabet := d, "0123456789"
			switch {
			case strings.HasPrefix(d, "0x") || strings.HasPrefix(d, "0X"):
				digits, alphabet = d[2:], "0123456789abcdefABCDEF"
			case strings.HasPrefix(d, "0b") || strings.HasPrefix(d, "0B"):
				digits, alphabet = d[2:], "01"
			case strings.HasPrefix(d, "0"):
				alphabet = "01234567"
			}
			if len(digits) > 0 && strings.TrimLeft(digits, alphabet) == "" {
				return moelua.Int(iv), true
			}
		}
	}
	// C99 strtod permits hex floats without a p/P exponent (e.g. 0x1.8, -0xA.B,
	// 0x1., 0X.8); Go strconv.ParseFloat requires p/P.
	ft := t
	if (strings.HasPrefix(d, "0x") || strings.HasPrefix(d, "0X")) && !strings.ContainsAny(d, "pP") {
		ft = t + "p0"
	}
	if fv, err := strconv.ParseFloat(ft, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		return moelua.Float(fv), true
	}
	return moelua.Nil(), false
}

func (n *Node) coreCommand(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	cmd, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	cmd = trimCString(cmd)
	// Match lua-skynet.c:147-149: read param ONLY when lua_gettop(L) == 2 (and reject nil).
	var param string
	if len(args) == 2 {
		param, err = s.CheckString(args, 2)
		if err != nil {
			return nil, err
		}
		param = trimCString(param)
	}
	res, has := n.Command(actor, cmd, param)
	if !has {
		return nil, nil
	}
	sv, err := s.NewString(trimCString(res))
	if err != nil {
		return nil, err
	}
	return []moelua.Value{sv}, nil
}

func (n *Node) coreAddressCommand(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	cmd, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	cmd = trimCString(cmd)
	// Match lua-skynet.c:165-167: read param ONLY when lua_gettop(L) == 2 (and reject nil).
	var param string
	if len(args) == 2 {
		param, err = s.CheckString(args, 2)
		if err != nil {
			return nil, err
		}
		param = trimCString(param)
	}
	res, has := n.Command(actor, cmd, param)
	if !has {
		return nil, nil
	}
	res = trimCString(res)
	if !strings.HasPrefix(res, ":") {
		return nil, nil
	}
	// Match lua-skynet.c:169-187: accumulate uint32 hex digits (":" -> 0,
	// >32-bit values wrap to low 32 bits, non-hex returns 0 values).
	var addr uint32
	for i := 1; i < len(res); i++ {
		c := res[i]
		var d uint32
		switch {
		case c >= '0' && c <= '9':
			d = uint32(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint32(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			d = uint32(c - 'A' + 10)
		default:
			return nil, nil
		}
		addr = addr*16 + d
	}
	return []moelua.Value{moelua.Int(int64(addr))}, nil
}

func (n *Node) coreIntCommand(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	cmd, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	cmd = trimCString(cmd)
	// Match lua-skynet.c:198-206: read param ONLY when lua_gettop(L) == 2.
	var param string
	if len(args) == 2 {
		if _, isNum := s.ToNumber(args[1]); isNum {
			iv, ierr := s.CheckInteger(args, 2)
			if ierr != nil {
				return nil, ierr
			}
			param = strconv.FormatInt(int64(int32(iv)), 10)
		} else {
			param, err = s.CheckString(args, 2)
			if err != nil {
				return nil, err
			}
			param = trimCString(param)
		}
	}
	res, has := n.Command(actor, cmd, param)
	if !has {
		return nil, nil
	}
	res = trimCString(res)
	if val, ok := parseCIntOrFloat(res); ok {
		return []moelua.Value{val}, nil
	}
	return nil, s.Errorf("Invalid result %s", res)
}

func (n *Node) sendLuaMessage(s *moelua.State, actor *Actor, args []moelua.Value, source uint32, idxType int) ([]moelua.Value, error) {
	// Match lua-skynet.c:248-255:
	//   uint32_t dest = (uint32_t)lua_tointeger(L, 1);
	//   if (dest == 0) {
	//       if (lua_type(L, 1) == LUA_TNUMBER) error("Invalid service address 0");
	//       dest_string = get_dest_string(L, 1);
	//   }
	if len(args) == 0 {
		return nil, s.Errorf("dest address type (no value) must be a string or number.")
	}
	destInt, _ := s.ToInteger(args[0])
	dest := uint32(destInt)
	var destStr string
	var hasDestStr bool
	if dest == 0 {
		if args[0].IsNumber() {
			return nil, s.Errorf("Invalid service address 0")
		}
		str, ok := luaRawToString(s, args[0])
		if !ok {
			return nil, s.Errorf("dest address type (%s) must be a string or number.", args[0].TypeName())
		}
		destStr = trimCString(str)
		hasDestStr = true
	}

	argType := idxType + 1 // 1-based Lua argument index for msg type
	typeInt, err := s.CheckInteger(args, argType)
	if err != nil {
		return nil, err
	}
	msgType := int(typeInt)

	var session int32
	if len(args) < argType+1 || args[idxType+1].IsNil() {
		msgType |= PTypeTagAllocSession
	} else {
		sv, serr := s.CheckInteger(args, argType+1)
		if serr != nil {
			return nil, serr
		}
		session = int32(sv)
	}

	var msgArg moelua.Value
	hasMsgArg := len(args) > idxType+2
	if hasMsgArg {
		msgArg = args[idxType+2]
	}
	raw := s.Raw()
	var data []byte
	var typedPayload any
	switch {
	case hasMsgArg && msgArg.IsString():
		str := raw.StringData(raw.AsString(msgArg))
		if len(str) > 0 {
			data = []byte(str)
			msgType |= PTypeTagDontCopy // freshly copied into owned []byte
		}
	case hasMsgArg && msgArg.IsLightUD():
		szVal, serr := s.CheckInteger(args, argType+3)
		if serr != nil {
			return nil, serr
		}
		if szVal < 0 {
			return nil, s.ArgError(argType+3, "non-negative integer expected")
		}
		tok, ok := ExtractToken(msgArg)
		if !ok {
			return nil, s.ArgError(argType+2, "invalid lightuserdata token")
		}
		msgType |= PTypeTagDontCopy
		if tok == 0 {
			if szVal > 0 {
				return nil, s.ArgError(argType+2, "null message buffer with non-zero size")
			}
		} else {
			kind, _, _ := SplitToken(tok)
			switch kind {
			case KindMsgBuf:
				buf, ok := n.msgs.Borrow(tok)
				if !ok {
					return nil, s.ArgError(argType+2, "invalid or freed message buffer")
				}
				if szVal > int64(len(buf)) {
					return nil, s.ArgError(argType+3, "message size exceeds buffer length")
				}
				buf, ok = n.msgs.Take(tok)
				if !ok {
					return nil, s.ArgError(argType+2, "invalid or freed message buffer")
				}
				if szVal == 0 {
					data = emptyMsgData
				} else {
					data = buf[:szVal]
				}
			case KindSocketEvt:
				evt, ok := n.objs.Take[any](KindSocketEvt, tok)
				if !ok {
					return nil, s.ArgError(argType+2, "invalid or freed socket event")
				}
				typedPayload = evt
			case KindDispatchSlot:
				borrowed, payload, ok := actor.borrow.Read(tok)
				if !ok {
					return nil, s.ArgError(argType+2, "invalid or expired dispatch buffer")
				}
				if payload == nil && szVal > int64(len(borrowed)) {
					return nil, s.ArgError(argType+3, "message size exceeds buffer length")
				}
				if len(borrowed) > 0 && szVal > 0 {
					cp := make([]byte, min(int(szVal), len(borrowed)))
					copy(cp, borrowed)
					data = cp
				} else if payload == nil && szVal == 0 {
					data = emptyMsgData
				}
				typedPayload = payload
			default:
				return nil, s.ArgError(argType+2, "invalid message buffer token kind")
			}
		}
	default:
		tname := "no value"
		if hasMsgArg {
			tname = msgArg.TypeName()
		}
		return nil, s.Errorf("invalid param %s", tname)
	}

	var ret int32
	if hasDestStr {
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

// coreError matches lua-skynet.c:338-363:
// 0 args -> nil; 1 arg -> direct ToStringValue; multi-arg -> space-separated
// ToStringValue; propagates __tostring errors without FormatValue fallback.
func (n *Node) coreError(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 {
		str, err := s.ToStringValue(moelua.Nil())
		if err != nil {
			return nil, err
		}
		n.Error(actor.handle, "%s", str)
		return nil, nil
	}
	if len(args) == 1 {
		str, err := s.ToStringValue(args[0])
		if err != nil {
			return nil, err
		}
		n.Error(actor.handle, "%s", str)
		return nil, nil
	}
	var sb strings.Builder
	for i, a := range args {
		if i > 0 {
			sb.WriteByte(' ')
		}
		str, err := s.ToStringValue(a)
		if err != nil {
			return nil, err
		}
		sb.WriteString(str)
	}
	n.Error(actor.handle, "%s", sb.String())
	return nil, nil
}

func (n *Node) coreHarbor(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	h, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	hb, remote := n.handles.IsRemote(uint32(h))
	return []moelua.Value{moelua.Int(int64(hb)), moelua.Bool(remote)}, nil
}

// IsCoreUnpack reports whether v is the genuine spacenet.core.unpack native
// function created for state s, independent of mutations to package.loaded.
func IsCoreUnpack(s *moelua.State, v moelua.Value) bool {
	if s == nil || !v.IsNative() {
		return false
	}
	l, err := snluaFromState(s)
	if err != nil || l == nil || l.coreUnpack == nil {
		return false
	}
	return s.RawEqual(v, l.coreUnpack.Value())
}

func (n *Node) resolveMsgSlice(s *moelua.State, actor *Actor, v moelua.Value, sz int) ([]byte, error) {
	if v.IsString() {
		raw := s.Raw()
		return []byte(raw.StringData(raw.AsString(v))), nil
	}
	if tok, ok := ExtractToken(v); ok {
		if tok == 0 {
			if sz > 0 {
				return nil, errors.New("null message buffer with non-zero size")
			}
			return nil, nil
		}
		kind, _, _ := SplitToken(tok)
		switch kind {
		case KindDispatchSlot:
			if actor != nil {
				if data, _, ok := actor.borrow.Read(tok); ok {
					if sz > len(data) {
						return nil, fmt.Errorf("message size %d exceeds buffer length %d", sz, len(data))
					}
					if sz >= 0 {
						return data[:sz], nil
					}
					return data, nil
				}
			}
		case KindMsgBuf:
			if data, ok := n.msgs.Borrow(tok); ok {
				if sz > len(data) {
					return nil, fmt.Errorf("message size %d exceeds buffer length %d", sz, len(data))
				}
				if sz >= 0 {
					return data[:sz], nil
				}
				return data, nil
			}
		case KindMulticastBuf:
			if data, ok := n.objs.BorrowReadOnly(tok); ok {
				if sz > len(data) {
					return nil, fmt.Errorf("message size %d exceeds buffer length %d", sz, len(data))
				}
				if sz >= 0 {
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
	sz, err := s.CheckInteger(args, 2)
	if err != nil {
		return nil, err
	}
	if sz < 0 {
		return nil, s.ArgError(2, "non-negative integer expected")
	}
	data, err := n.resolveMsgSlice(s, actor, args[0], int(sz))
	if err != nil {
		return nil, err
	}
	if int(sz) <= len(data) {
		data = data[:sz]
	}
	strVal, err := s.NewString(string(data))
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
	return s.NewString(string(buf))
}

func (n *Node) coreUnpack(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 || args[0].IsNil() {
		return nil, nil
	}
	if args[0].IsString() {
		raw := s.Raw()
		str := raw.StringData(raw.AsString(args[0]))
		if len(str) == 0 {
			return nil, nil
		}
		return UnpackLuaValues(s, []byte(str))
	}
	v, err := s.CheckInteger(args, 2)
	if err != nil {
		return nil, err
	}
	if v < 0 {
		return nil, s.ArgError(2, "non-negative integer expected")
	}
	sz := int(v)
	if sz == 0 {
		return nil, nil
	}
	tok, ok := ExtractToken(args[0])
	if !ok || tok == 0 {
		return nil, s.Errorf("deserialize null pointer")
	}
	data, err := n.resolveMsgSlice(s, actor, args[0], sz)
	if err != nil {
		return nil, err
	}
	return UnpackLuaValues(s, data)
}

func (n *Node) coreUnpackN(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	var data []byte
	var offArg int
	if len(args) > 0 && args[0].IsString() {
		raw := s.Raw()
		data = []byte(raw.StringData(raw.AsString(args[0])))
		offArg = 2 // 1-based
	} else {
		sz, err := s.CheckInteger(args, 2)
		if err != nil {
			return nil, err
		}
		if sz < 0 {
			return nil, s.ArgError(2, "non-negative integer expected")
		}
		if len(args) == 0 {
			return nil, s.Errorf("deserialize null pointer")
		}
		tok, ok := ExtractToken(args[0])
		if !ok || tok == 0 {
			return nil, s.Errorf("deserialize null pointer")
		}
		data, err = n.resolveMsgSlice(s, actor, args[0], int(sz))
		if err != nil {
			return nil, err
		}
		offArg = 3 // 1-based
	}
	offset, err := s.CheckInteger(args, offArg)
	if err != nil {
		return nil, err
	}
	// Match lua-seri.c:637: limit defaults to -1 (unpack until end) when omitted or nil.
	limit, err := s.OptInteger(args, offArg+1, -1)
	if err != nil {
		return nil, err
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
		return nil, s.Errorf("spacenet.trash invalid param no value")
	}
	switch {
	case args[0].IsString():
		return nil, nil
	case args[0].IsLightUD():
		szVal, err := s.CheckInteger(args, 2)
		if err != nil {
			return nil, err
		}
		if szVal < 0 {
			return nil, s.ArgError(2, "non-negative integer expected")
		}
		tok, ok := ExtractToken(args[0])
		if !ok {
			return nil, s.ArgError(1, "invalid lightuserdata token")
		}
		if tok == 0 {
			if szVal > 0 {
				return nil, s.ArgError(1, "null message buffer with non-zero size")
			}
			return nil, nil
		}
		kind, _, _ := SplitToken(tok)
		switch kind {
		case KindMsgBuf:
			buf, ok := n.msgs.Borrow(tok)
			if !ok {
				return nil, s.ArgError(1, "invalid or freed message buffer")
			}
			if szVal > int64(len(buf)) {
				return nil, s.ArgError(2, "message size exceeds buffer length")
			}
			if !n.msgs.Free(tok) {
				return nil, s.ArgError(1, "invalid or freed message buffer")
			}
		case KindSocketEvt:
			if !n.objs.Delete(KindSocketEvt, tok) {
				return nil, s.ArgError(1, "invalid or freed socket event")
			}
		case KindDispatchSlot:
			actor, aerr := ActorFromState(s)
			if aerr != nil {
				return nil, s.ArgError(1, "invalid or expired dispatch buffer")
			}
			borrowed, payload, ok := actor.borrow.Read(tok)
			if !ok {
				return nil, s.ArgError(1, "invalid or expired dispatch buffer")
			}
			if payload == nil && szVal > int64(len(borrowed)) {
				return nil, s.ArgError(2, "message size exceeds buffer length")
			}
			// Borrowed dispatch slice is owned by runtime; nothing to free.
		default:
			return nil, s.ArgError(1, "invalid lightuserdata token")
		}
		return nil, nil
	default:
		return nil, s.Errorf("spacenet.trash invalid param %s", args[0].TypeName())
	}
}

func (n *Node) coreNow1(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return moelua.Int(int64(n.timer.Now())), nil
}

func (n *Node) coreHPC1(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	return moelua.Int(n.timer.HPC()), nil
}

// coreTrace matches lualib-src/lua-skynet.c:ltrace (lines 445-496) directly via
// MoeLua's GetStackInfo(level, "Sl") without consulting _G.debug.
func (n *Node) coreTrace(s *moelua.State, actor *Actor, args []moelua.Value) ([]moelua.Value, error) {
	tag, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	user, err := s.CheckString(args, 2)
	if err != nil {
		return nil, err
	}
	tag = trimCString(tag)
	user = trimCString(user)
	if len(args) >= 3 && !args[2].IsNil() {
		var th *moelua.Thread
		var lv int64
		if args[2].IsThread() {
			th = s.ThreadOf(args[2])
			lv, err = s.OptInteger(args, 4, 1)
			if err != nil {
				return nil, err
			}
		} else {
			lv, err = s.OptInteger(args, 3, 1)
			if err != nil {
				return nil, err
			}
		}
		level := int(lv)

		var locs [3]string
		count := 0
		for count < len(locs) {
			var info moelua.DebugInfo
			var ok bool
			var ierr error
			if th != nil {
				info, ok, ierr = th.GetStackInfo(level, "Sl")
			} else {
				info, ok, ierr = s.GetStackInfo(level, "Sl")
			}
			if ierr != nil || !ok {
				break
			}
			level++
			if info.CurrentLine >= 0 {
				locs[count] = fmt.Sprintf("%s:%d", info.Source, info.CurrentLine)
				count++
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
