package share

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

const (
	metaMatrixState   = "BOXMATRIXSTATE"
	metaSharedTable   = "_spacenet_sharetable_mt"
	metaSharedProxyUD = "_spacenet_sharetable_ud_mt"
	metaSharedStateUD = "_spacenet_sharetable_state_mt"
	regSharedStateKey = "__spacenet_st_state"
)

// stStateCache holds a service's internal weak lookup tables pinned in MoeLua's
// Go-side Ref root table rather than directly inside debug.getregistry(), so
// sharetable.lua's resolve_replace() registry traversal never rewrites internal
// proxy/table mappings during live sharetable.update().
type stStateCache struct {
	sharedReg *moelua.Handle // weak-key: proxyTable -> userdata(*stTableData)
	proxies   *moelua.Handle // weak-val: td.id -> proxyTable
	fnCache   *moelua.Handle // weak-val: fd.id -> Lua closure
	fnRev     *moelua.Handle // weak-key: Lua closure -> fd.id
}

func (c *stStateCache) release() {
	if c.sharedReg != nil {
		c.sharedReg.Release()
		c.sharedReg = nil
	}
	if c.proxies != nil {
		c.proxies.Release()
		c.proxies = nil
	}
	if c.fnCache != nil {
		c.fnCache.Release()
		c.fnCache = nil
	}
	if c.fnRev != nil {
		c.fnRev.Release()
		c.fnRev = nil
	}
}

func getStateCache(s *moelua.State) *stStateCache {
	reg := s.Registry()
	if reg == nil {
		return nil
	}
	if v := reg.GetString(regSharedStateKey); v.IsUserdata() {
		if c, ok := s.CheckUserdata[*stStateCache](v, metaSharedStateUD); ok {
			return c
		}
	}
	newWeak := func(mode string) *moelua.Handle {
		t := s.NewTable(0, 16)
		mt := s.NewTable(0, 1)
		_ = mt.SetString("__mode", s.String(mode))
		_ = t.SetMetatable(mt)
		return s.Pin(t.Value())
	}
	c := &stStateCache{
		sharedReg: newWeak("k"),
		proxies:   newWeak("v"),
		fnCache:   newWeak("v"),
		fnRev:     newWeak("k"),
	}
	mt, created := s.NewMetatable(metaSharedStateUD)
	if created {
		_ = mt.SetString("__gc", s.NewFunc("sharetable.state.__gc", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) > 0 {
				if sc, ok := st.CheckUserdata[*stStateCache](args[0], metaSharedStateUD); ok {
					sc.release()
				}
			}
			return nil, nil
		}))
	}
	ud, err := s.NewUserdataWithMeta(c, mt)
	if err != nil {
		c.release()
		return nil
	}
	_ = reg.SetString(regSharedStateKey, ud)
	return c
}

var (
	nextSTTableID atomic.Int64
	nextSTFuncID  atomic.Int64
)

type stValKind uint8

const (
	stNil stValKind = iota
	stBool
	stInt
	stFloat
	stString
	stLightUD
	stTable
	stFunc
)

type stFuncData struct {
	id    int64
	chunk *moelua.Chunk
	size  int64
}

type stValue struct {
	kind stValKind
	b    bool
	i    int64
	f    float64
	s    string
	u    uint64
	tbl  *stTableData
	fn   *stFuncData
}

type stKV struct {
	k stValue
	v stValue
}

// stTableData is an immutable, shared Go representation of a captured Lua table.
// Every consuming Actor receives a lightweight Lua proxy table backed by this
// shared Go store (O(1) Lua memory per Actor, metamethod-enforced write protection,
// and stable per-State proxy identity so unchanged sharetable.update() is a no-op).
// Note: direct rawget/rawset/next operate on the empty proxy table itself because
// MoeLua does not expose C Lua's internal shared-table VM hook.
type stTableData struct {
	id         int64
	seqLen     int64
	entries    []stKV
	strMap     map[string]int
	intMap     map[int64]int
	boolIdx    [2]int // index+1 for false (0) and true (1); 0 means absent
	floatMap   map[uint64]int
	udMap      map[uint64]int
	tblMap     map[int64]int
	funcMap    map[int64]int
	selfBytes  int64
	totalBytes int64
}

func (td *stTableData) addKeyIndex(k stValue, idx int) {
	switch k.kind {
	case stString:
		if td.strMap == nil {
			td.strMap = make(map[string]int)
		}
		td.strMap[k.s] = idx
	case stInt:
		if td.intMap == nil {
			td.intMap = make(map[int64]int)
		}
		td.intMap[k.i] = idx
	case stBool:
		if k.b {
			td.boolIdx[1] = idx + 1
		} else {
			td.boolIdx[0] = idx + 1
		}
	case stFloat:
		if td.floatMap == nil {
			td.floatMap = make(map[uint64]int)
		}
		td.floatMap[math.Float64bits(k.f)] = idx
	case stLightUD:
		if td.udMap == nil {
			td.udMap = make(map[uint64]int)
		}
		td.udMap[k.u] = idx
	case stTable:
		if td.tblMap == nil {
			td.tblMap = make(map[int64]int)
		}
		td.tblMap[k.tbl.id] = idx
	case stFunc:
		if td.funcMap == nil {
			td.funcMap = make(map[int64]int)
		}
		td.funcMap[k.fn.id] = idx
	}
}

func (td *stTableData) lookupIndex(st *moelua.State, k moelua.Value) (int, bool) {
	switch {
	case k.IsNil():
		return -1, false
	case k.IsString():
		if td.strMap == nil {
			return -1, false
		}
		idx, ok := td.strMap[st.Raw().AsString(k).Str()]
		return idx, ok
	case k.IsInt():
		if td.intMap == nil {
			return -1, false
		}
		idx, ok := td.intMap[k.Int()]
		return idx, ok
	case k.IsFloat():
		f := k.Float()
		if math.IsNaN(f) {
			return -1, false
		}
		// Lua integer/float key equivalence: 1.0 == 1.
		if f == math.Trunc(f) && f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			if td.intMap != nil {
				if idx, ok := td.intMap[int64(f)]; ok {
					return idx, true
				}
			}
		}
		if td.floatMap == nil {
			return -1, false
		}
		if f == 0 {
			f = 0 // normalize -0.0 to +0.0
		}
		idx, ok := td.floatMap[math.Float64bits(f)]
		return idx, ok
	case k.IsBool():
		var slot int
		if k.IsTrue() {
			slot = td.boolIdx[1]
		} else {
			slot = td.boolIdx[0]
		}
		if slot == 0 {
			return -1, false
		}
		return slot - 1, true
	case k.IsLightUD():
		if td.udMap == nil {
			return -1, false
		}
		tok, _ := runtime.ExtractToken(k)
		idx, ok := td.udMap[tok]
		return idx, ok
	case k.IsTable():
		if td.tblMap == nil {
			return -1, false
		}
		if p := proxyDataForTable(st, k); p != nil {
			idx, ok := td.tblMap[p.id]
			return idx, ok
		}
		return -1, false
	case k.IsClosure():
		if td.funcMap == nil {
			return -1, false
		}
		sc := getStateCache(st)
		if sc == nil || sc.fnRev == nil {
			return -1, false
		}
		rev := st.TableOf(sc.fnRev.Value())
		if idVal := rev.Get(k); idVal.IsInt() {
			idx, ok := td.funcMap[idVal.Int()]
			return idx, ok
		}
		return -1, false
	default:
		return -1, false
	}
}

type captureState struct {
	tables      map[uintptr]*stTableData
	funcs       map[uintptr]*stFuncData
	getupFn     moelua.Value
	dumpFn      moelua.Value
	totalBytes  int64
}

type matrixState struct {
	mu     sync.Mutex
	node   *runtime.Node
	tok    uint64
	root   *stTableData
	closed bool
}

func (ms *matrixState) close() {
	ms.mu.Lock()
	already := ms.closed
	ms.closed = true
	tok := ms.tok
	ms.tok = 0
	ms.root = nil
	ms.mu.Unlock()
	if !already && tok != 0 {
		ms.node.Objs().Delete(runtime.KindShareMatrix, tok)
	}
}

func captureTable(s *moelua.State, tbl *moelua.Table, cs *captureState) (*stTableData, error) {
	if tbl.Metatable() != nil {
		return nil, errors.New("Can't share metatable")
	}
	id := uintptr(tbl.Value().Ref())
	if existing, ok := cs.tables[id]; ok {
		return existing, nil
	}
	out := &stTableData{
		id:        nextSTTableID.Add(1),
		seqLen:    tbl.Len(),
		selfBytes: 64,
	}
	cs.tables[id] = out
	cs.totalBytes += 64

	err := tbl.ForEach(func(k, v moelua.Value) error {
		sk, err := captureKey(s, k, cs)
		if err != nil {
			return err
		}
		sv, err := captureVal(s, v, cs)
		if err != nil {
			return err
		}
		idx := len(out.entries)
		out.entries = append(out.entries, stKV{k: sk, v: sv})
		out.addKeyIndex(sk, idx)
		entryBytes := int64(32 + len(sk.s) + len(sv.s))
		out.selfBytes += entryBytes
		cs.totalBytes += entryBytes
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// captureKey normalizes integral float keys in [-2^63, 2^63) to integer keys
// matching Lua's table key semantics (1.0 == 1, -0.0 == 0), while captureVal
// preserves float values verbatim without altering their numeric subtype.
func captureKey(s *moelua.State, k moelua.Value, cs *captureState) (stValue, error) {
	if k.IsFloat() {
		f := k.Float()
		if !math.IsNaN(f) && f == math.Trunc(f) && f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			return stValue{kind: stInt, i: int64(f)}, nil
		}
		if f == 0 {
			f = 0
		}
		return stValue{kind: stFloat, f: f}, nil
	}
	return captureVal(s, k, cs)
}

func captureVal(s *moelua.State, v moelua.Value, cs *captureState) (stValue, error) {
	switch {
	case v.IsNil():
		return stValue{kind: stNil}, nil
	case v.IsBool():
		return stValue{kind: stBool, b: v.IsTrue()}, nil
	case v.IsInt():
		return stValue{kind: stInt, i: v.Int()}, nil
	case v.IsFloat():
		return stValue{kind: stFloat, f: v.Float()}, nil
	case v.IsString():
		str, _ := s.ToString(v)
		return stValue{kind: stString, s: str}, nil
	case v.IsLightUD():
		tok, _ := runtime.ExtractToken(v)
		return stValue{kind: stLightUD, u: tok}, nil
	case v.IsTable():
		td, err := captureTable(s, s.TableOf(v), cs)
		if err != nil {
			return stValue{}, err
		}
		return stValue{kind: stTable, tbl: td}, nil
	case v.IsClosure():
		id := uintptr(v.Ref())
		if existing, ok := cs.funcs[id]; ok {
			return stValue{kind: stFunc, fn: existing}, nil
		}
		// Verify zero upvalues (matching lua-sharetable.c:39) using stashed builtins
		// captured before user matrix code ran (immune to _G.debug/_G.string tampering).
		if cs.getupFn.IsNil() || cs.dumpFn.IsNil() {
			return stValue{}, errors.New("Invalid type [function]")
		}
		res, err := s.Call(cs.getupFn, v, moelua.Int(1))
		if err != nil {
			return stValue{}, err
		}
		if len(res) > 0 && !res[0].IsNil() {
			return stValue{}, errors.New("Invalid function with upvalue")
		}
		dres, err := s.Call(cs.dumpFn, v)
		if err != nil || len(dres) == 0 {
			return stValue{}, errors.New("failed to dump shared function")
		}
		bin, _ := s.ToString(dres[0])
		ch, err := moelua.LoadChunk([]byte(bin))
		if err != nil {
			return stValue{}, err
		}
		fd := &stFuncData{
			id:    nextSTFuncID.Add(1),
			chunk: ch,
			size:  int64(len(bin)) + 64,
		}
		cs.funcs[id] = fd
		cs.totalBytes += fd.size
		return stValue{kind: stFunc, fn: fd}, nil
	default:
		return stValue{}, fmt.Errorf("Invalid type [%s]", v.TypeName())
	}
}

func proxyDataForTable(st *moelua.State, tblVal moelua.Value) *stTableData {
	sc := getStateCache(st)
	if sc == nil || sc.sharedReg == nil {
		return nil
	}
	sharedReg := st.TableOf(sc.sharedReg.Value())
	udVal := sharedReg.Get(tblVal)
	if !udVal.IsUserdata() {
		return nil
	}
	td, ok := st.CheckUserdata[*stTableData](udVal, metaSharedProxyUD)
	if !ok {
		return nil
	}
	return td
}

func getOrCreateSharedProxy(st *moelua.State, td *stTableData) (moelua.Value, error) {
	sc := getStateCache(st)
	var proxies *moelua.Table
	if sc != nil && sc.proxies != nil {
		proxies = st.TableOf(sc.proxies.Value())
		if existing := proxies.GetInt(td.id); existing.IsTable() {
			return existing, nil
		}
	}

	raw := st.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	t, err := st.TryNewTable(0, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	tVal := t.Value()
	raw.PinTemp(tVal)

	udMT, _ := st.NewMetatable(metaSharedProxyUD)
	ud, err := st.NewUserdataWithMeta(td, udMT)
	if err != nil {
		return moelua.Nil(), err
	}
	raw.PinTemp(ud)

	mt := ensureSharedTableMeta(st)
	if err := t.SetMetatable(mt); err != nil {
		return moelua.Nil(), err
	}
	if sc != nil && sc.sharedReg != nil {
		sharedReg := st.TableOf(sc.sharedReg.Value())
		if err := sharedReg.Set(tVal, ud); err != nil {
			return moelua.Nil(), err
		}
	}
	if proxies != nil {
		if err := proxies.SetInt(td.id, tVal); err != nil {
			return moelua.Nil(), err
		}
	}
	return tVal, nil
}

func materializeProxyVal(st *moelua.State, sv stValue) (moelua.Value, error) {
	switch sv.kind {
	case stNil:
		return moelua.Nil(), nil
	case stBool:
		return moelua.Bool(sv.b), nil
	case stInt:
		return moelua.Int(sv.i), nil
	case stFloat:
		return moelua.Float(sv.f), nil
	case stString:
		return st.TryString(sv.s)
	case stLightUD:
		return runtime.LightUDToken(sv.u), nil
	case stTable:
		return getOrCreateSharedProxy(st, sv.tbl)
	case stFunc:
		sc := getStateCache(st)
		var fnCache *moelua.Table
		if sc != nil && sc.fnCache != nil {
			fnCache = st.TableOf(sc.fnCache.Value())
			if existing := fnCache.GetInt(sv.fn.id); existing.IsClosure() {
				return existing, nil
			}
		}
		fn, err := st.Load(sv.fn.chunk)
		if err != nil {
			return moelua.Nil(), err
		}
		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)
		raw.PinTemp(fn)
		if fnCache != nil {
			_ = fnCache.SetInt(sv.fn.id, fn)
		}
		if sc != nil && sc.fnRev != nil {
			_ = st.TableOf(sc.fnRev.Value()).Set(fn, moelua.Int(sv.fn.id))
		}
		return fn, nil
	default:
		return moelua.Nil(), nil
	}
}

func ensureSharedTableMeta(s *moelua.State) *moelua.Table {
	mt, created := s.NewMetatable(metaSharedTable)
	if !created {
		return mt
	}
	// Protect metatable from user setmetatable(t, ...) mutations while
	// debug.getmetatable remains accessible.
	_ = mt.SetString("__metatable", moelua.Bool(false))

	_ = mt.SetString("__index", s.NewFunc1("sharetable.__index", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if len(args) < 2 {
			return moelua.Nil(), nil
		}
		td := proxyDataForTable(st, args[0])
		if td == nil {
			return moelua.Nil(), nil
		}
		idx, ok := td.lookupIndex(st, args[1])
		if !ok {
			return moelua.Nil(), nil
		}
		return materializeProxyVal(st, td.entries[idx].v)
	}))

	_ = mt.SetString("__newindex", s.NewFunc("sharetable.__newindex", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		return nil, errors.New("attempt to change a shared table")
	}))

	_ = mt.SetString("__len", s.NewFunc1("sharetable.__len", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if len(args) < 1 {
			return moelua.Int(0), nil
		}
		td := proxyDataForTable(st, args[0])
		if td == nil {
			return moelua.Int(0), nil
		}
		return moelua.Int(td.seqLen), nil
	}))

	iterFn := s.NewFunc("sharetable.next", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("bad argument #1 to 'next' (table expected)")
		}
		td := proxyDataForTable(st, args[0])
		if td == nil || len(td.entries) == 0 {
			return []moelua.Value{moelua.Nil()}, nil
		}
		nextIdx := 0
		if len(args) >= 2 && !args[1].IsNil() {
			pos, ok := td.lookupIndex(st, args[1])
			if !ok {
				return nil, errors.New("invalid key to 'next'")
			}
			nextIdx = pos + 1
		}
		if nextIdx >= len(td.entries) {
			return []moelua.Value{moelua.Nil()}, nil
		}
		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)
		kv := td.entries[nextIdx]
		kVal, err := materializeProxyVal(st, kv.k)
		if err != nil {
			return nil, err
		}
		raw.PinTemp(kVal)
		vVal, err := materializeProxyVal(st, kv.v)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{kVal, vVal}, nil
	})

	_ = mt.SetString("__pairs", s.NewFunc("sharetable.__pairs", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("bad argument #1 to 'pairs' (table expected)")
		}
		return []moelua.Value{iterFn, args[0], moelua.Nil()}, nil
	}))

	return mt
}

func preloadShareTableCore(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	node := actor.Node()

	// Ensure shared metatable is created up-front in this service.
	ensureSharedTableMeta(s)

	tbl := s.NewTable(0, 4)

	_ = tbl.SetString("matrix", s.NewFunc("sharetable.matrix", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("matrix requires source")
		}
		source, ok := st.ToString(args[0])
		if !ok {
			return nil, errors.New("bad argument #1 to 'matrix' (string expected)")
		}

		// Execute matrix builder in an isolated MoeLua State with LayeredFS loaders
		// and actor cancellation/interrupt propagation.
		mL := moelua.New(
			moelua.WithNoEnv(),
			moelua.WithLibs(moelua.LibAll),
			moelua.WithContext(actor.Context()),
		)
		defer func() {
			mL.SetContext(nil)
			mL.Close()
		}()
		mL.Raw().SetInterruptFlag(actor.InterruptFlag())
		node.InstallFreshVFSLoaders(mL)

		// Stash genuine debug.getupvalue and string.dump BEFORE executing user code.
		var getupPin, dumpPin *moelua.Handle
		if dbg := mL.TableOf(mL.GetGlobal("debug")); dbg != nil {
			if fn := dbg.GetString("getupvalue"); !fn.IsNil() {
				getupPin = mL.Pin(fn)
				defer getupPin.Release()
			}
		}
		if strLib := mL.TableOf(mL.GetGlobal("string")); strLib != nil {
			if fn := strLib.GetString("dump"); !fn.IsNil() {
				dumpPin = mL.Pin(fn)
				defer dumpPin.Release()
			}
		}

		if callerPkg := st.TableOf(st.GetGlobal("package")); callerPkg != nil {
			if callerPath, ok := st.ToString(callerPkg.GetString("path")); ok && callerPath != "" {
				if mPkg := mL.TableOf(mL.GetGlobal("package")); mPkg != nil {
					if defPath, ok := mL.ToString(mPkg.GetString("path")); ok && defPath != "" {
						_ = mPkg.SetString("path", mL.String(callerPath+";"+defPath))
					} else {
						_ = mPkg.SetString("path", mL.String(callerPath))
					}
				}
			}
		}

		var ch *moelua.Chunk
		if strings.HasPrefix(source, "@") {
			ch, err = node.VFS().LoadChunkUncached(source[1:])
			if err != nil {
				return nil, err
			}
		} else {
			ch, err = moelua.Compile("=(sharetable)", source)
			if err != nil {
				return nil, err
			}
		}
		fn, err := mL.Load(ch)
		if err != nil {
			return nil, err
		}

		// Resolve genuine spacenet.core.unpack on caller State so only real
		// spacenet.unpack is bridged (never silently replacing arbitrary natives).
		var callerCoreUnpack moelua.Value
		if pkg := st.TableOf(st.GetGlobal("package")); pkg != nil {
			if loaded := st.TableOf(pkg.GetString("loaded")); loaded != nil {
				if coreTbl := st.TableOf(loaded.GetString("spacenet.core")); coreTbl != nil {
					callerCoreUnpack = coreTbl.GetString("unpack")
				}
			}
		}

		callArgs := make([]moelua.Value, 0, len(args)-1)
		for i := 1; i < len(args); i++ {
			a := args[i]
			switch {
			case a.IsNil():
				callArgs = append(callArgs, moelua.Nil())
			case a.IsBool():
				callArgs = append(callArgs, moelua.Bool(a.IsTrue()))
			case a.IsInt():
				callArgs = append(callArgs, moelua.Int(a.Int()))
			case a.IsFloat():
				callArgs = append(callArgs, moelua.Float(a.Float()))
			case a.IsString():
				str, _ := st.ToString(a)
				callArgs = append(callArgs, mL.String(str))
			case a.IsLightUD():
				tok, _ := runtime.ExtractToken(a)
				callArgs = append(callArgs, runtime.LightUDToken(tok))
			case a.IsNative():
				if !callerCoreUnpack.IsNil() && st.RawEqual(a, callerCoreUnpack) {
					callArgs = append(callArgs, mL.NewFunc("spacenet.unpack", func(ms *moelua.State, uargs []moelua.Value) ([]moelua.Value, error) {
						if len(uargs) == 0 || uargs[0].IsNil() {
							return nil, nil
						}
						if uargs[0].IsString() {
							str, _ := ms.ToString(uargs[0])
							return runtime.UnpackLuaValues(ms, []byte(str))
						}
						tok, ok := runtime.ExtractToken(uargs[0])
						if !ok || tok == 0 {
							return nil, errors.New("deserialize null pointer")
						}
						sz := -1
						if len(uargs) >= 2 && !uargs[1].IsNil() {
							v, ok := checkInt(uargs[1])
							if !ok || v < 0 {
								return nil, errors.New("invalid size for unpack")
							}
							sz = int(v)
						}
						if sz == 0 {
							return nil, nil
						}
						data, ok := node.Msgs().Borrow(tok)
						if !ok {
							return nil, errors.New("invalid unpack buffer in sharetable matrix")
						}
						if sz >= 0 && sz < len(data) {
							data = data[:sz]
						}
						return runtime.UnpackLuaValues(ms, data)
					}))
				} else {
					return nil, fmt.Errorf("bad argument #%d to 'matrix' (Only support light C function: spacenet.unpack)", i+1)
				}
			default:
				return nil, fmt.Errorf("bad argument #%d to 'matrix' (Type invalid: %s)", i+1, a.TypeName())
			}
		}

		res, err := mL.Call(fn, callArgs...)
		if err != nil {
			return nil, err
		}
		if len(res) == 0 || !res[0].IsTable() {
			got := "no value"
			if len(res) > 0 {
				got = res[0].TypeName()
			}
			return nil, fmt.Errorf("Not a table, it's a %s.", got)
		}

		// Pin the returned root table across captureTable, which may invoke
		// debug.getupvalue / string.dump (triggering post-Call GC steps).
		rootPin := mL.Pin(res[0])
		cs := &captureState{
			tables: make(map[uintptr]*stTableData),
			funcs:  make(map[uintptr]*stFuncData),
		}
		if getupPin != nil {
			cs.getupFn = getupPin.Value()
		}
		if dumpPin != nil {
			cs.dumpFn = dumpPin.Value()
		}
		root, err := captureTable(mL, mL.TableOf(res[0]), cs)
		rootPin.Release()
		if err != nil {
			return nil, err
		}
		root.totalBytes = cs.totalBytes

		ms := &matrixState{
			node: node,
			root: root,
		}
		ms.tok = node.Objs().Put(runtime.KindShareMatrix, root)

		mt, created := st.NewMetatable(metaMatrixState)
		if created {
			_ = mt.SetString("__index", mt.Value())
			_ = mt.SetString("close", st.NewFunc("matrix.close", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				if len(cargs) == 0 {
					return nil, nil
				}
				if m, ok := cst.CheckUserdata[*matrixState](cargs[0], metaMatrixState); ok {
					m.close()
				}
				return nil, nil
			}))
			_ = mt.SetString("getptr", st.NewFunc("matrix.getptr", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				if len(cargs) == 0 {
					return nil, errors.New("expected BOXMATRIXSTATE")
				}
				m, ok := cst.CheckUserdata[*matrixState](cargs[0], metaMatrixState)
				if !ok {
					return nil, errors.New("expected BOXMATRIXSTATE")
				}
				m.mu.Lock()
				tok := m.tok
				closed := m.closed
				m.mu.Unlock()
				if closed || tok == 0 {
					return nil, nil
				}
				return []moelua.Value{runtime.LightUDToken(tok)}, nil
			}))
			_ = mt.SetString("size", st.NewFunc("matrix.size", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				if len(cargs) == 0 {
					return nil, errors.New("expected BOXMATRIXSTATE")
				}
				m, ok := cst.CheckUserdata[*matrixState](cargs[0], metaMatrixState)
				if !ok {
					return nil, errors.New("expected BOXMATRIXSTATE")
				}
				m.mu.Lock()
				var sz int64
				if !m.closed && m.root != nil {
					sz = m.root.totalBytes
				}
				m.mu.Unlock()
				return []moelua.Value{moelua.Int(sz)}, nil
			}))
			_ = mt.SetString("__gc", st.NewFunc("matrix.__gc", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				if len(cargs) == 0 {
					return nil, nil
				}
				if m, ok := cst.CheckUserdata[*matrixState](cargs[0], metaMatrixState); ok {
					m.close()
				}
				return nil, nil
			}))
		}
		ud, err := st.NewUserdataWithMeta(ms, mt)
		if err != nil {
			ms.close()
			return nil, err
		}
		return []moelua.Value{ud}, nil
	}))

	_ = tbl.SetString("clone", s.NewFunc("sharetable.clone", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("clone requires matrix pointer")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok || tok == 0 {
			return nil, errors.New("invalid matrix pointer")
		}
		root, ok := node.Objs().Get[*stTableData](runtime.KindShareMatrix, tok)
		if !ok {
			return nil, errors.New("matrix pointer not found or closed")
		}
		proxyVal, err := getOrCreateSharedProxy(st, root)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{proxyVal}, nil
	}))

	_ = tbl.SetString("is_sharedtable", s.NewFunc("sharetable.is_sharedtable", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 || !args[0].IsTable() {
			return []moelua.Value{moelua.Bool(false)}, nil
		}
		return []moelua.Value{moelua.Bool(proxyDataForTable(st, args[0]) != nil)}, nil
	}))

	_ = tbl.SetString("stackvalues", s.NewFunc("sharetable.stackvalues", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 || !args[0].IsThread() {
			return nil, errors.New("bad argument #1 to 'stackvalues' (thread expected)")
		}
		co := args[0]

		// Matching lualib-src/lua-sharetable.c:lco_stackvalues: return 0 for the
		// currently running coroutine; otherwise populate args[1] with stack values.
		if coroTbl := st.TableOf(st.GetGlobal("coroutine")); coroTbl != nil {
			if runningFn := coroTbl.GetString("running"); !runningFn.IsNil() {
				if res, err := st.Call(runningFn); err == nil && len(res) > 0 && st.RawEqual(co, res[0]) {
					return []moelua.Value{moelua.Int(0)}, nil
				}
			}
		}
		if len(args) < 2 || !args[1].IsTable() {
			return nil, errors.New("bad argument #2 to 'stackvalues' (table expected)")
		}
		out := st.TableOf(args[1])

		dbg := st.TableOf(st.GetGlobal("debug"))
		if dbg == nil {
			return []moelua.Value{moelua.Int(0)}, nil
		}
		getInfo := dbg.GetString("getinfo")
		getLocal := dbg.GetString("getlocal")
		if getInfo.IsNil() || getLocal.IsNil() {
			return []moelua.Value{moelua.Int(0)}, nil
		}

		var count int64
		appendVal := func(v moelua.Value) {
			if v.IsNil() {
				return
			}
			count++
			_ = out.SetInt(count, v)
		}

		whatF := st.String("f")
		whatFPin := st.Pin(whatF)
		defer whatFPin.Release()

		for level := int64(0); ; level++ {
			infoRes, err := st.Call(getInfo, co, moelua.Int(level), whatF)
			if err != nil || len(infoRes) == 0 || !infoRes[0].IsTable() {
				break
			}
			infoTbl := st.TableOf(infoRes[0])
			appendVal(infoTbl.GetString("func"))

			// Enumerate all positive local/temporary slots on this frame.
			for idx := int64(1); ; idx++ {
				locRes, err := st.Call(getLocal, co, moelua.Int(level), moelua.Int(idx))
				if err != nil || len(locRes) == 0 || locRes[0].IsNil() {
					break
				}
				if len(locRes) >= 2 {
					appendVal(locRes[1])
				}
			}
			// Enumerate all negative vararg slots on this frame.
			for idx := int64(-1); ; idx-- {
				locRes, err := st.Call(getLocal, co, moelua.Int(level), moelua.Int(idx))
				if err != nil || len(locRes) == 0 || locRes[0].IsNil() {
					break
				}
				if len(locRes) >= 2 {
					appendVal(locRes[1])
				}
			}
		}

		return []moelua.Value{moelua.Int(count)}, nil
	}))

	return []moelua.Value{tbl.Value()}, nil
}
