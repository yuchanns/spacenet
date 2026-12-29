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

func getStateCache(s *moelua.State) (*stStateCache, error) {
	reg := s.Registry()
	if reg == nil {
		return nil, moelua.ErrStateClosed
	}
	if v := reg.GetString(regSharedStateKey); v.IsUserdata() {
		c, ok, err := s.TestUserdata[*stStateCache](v, metaSharedStateUD)
		if err != nil {
			return nil, err
		}
		if ok {
			return c, nil
		}
	}
	newWeak := func(mode string) (*moelua.Handle, error) {
		raw := s.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)

		t, err := s.NewTable(0, 16)
		if err != nil {
			return nil, err
		}
		if err := raw.PinTemp(t.Value()); err != nil {
			return nil, err
		}
		mt, err := s.NewTable(0, 1)
		if err != nil {
			return nil, err
		}
		if err := raw.PinTemp(mt.Value()); err != nil {
			return nil, err
		}
		modeVal, err := s.NewString(mode)
		if err != nil {
			return nil, err
		}
		if err := mt.SetString("__mode", modeVal); err != nil {
			return nil, err
		}
		if err := t.SetMetatable(mt); err != nil {
			return nil, err
		}
		return s.Pin(t.Value())
	}
	c := &stStateCache{}
	var err error
	if c.sharedReg, err = newWeak("k"); err != nil {
		c.release()
		return nil, err
	}
	if c.proxies, err = newWeak("v"); err != nil {
		c.release()
		return nil, err
	}
	if c.fnCache, err = newWeak("v"); err != nil {
		c.release()
		return nil, err
	}
	if c.fnRev, err = newWeak("k"); err != nil {
		c.release()
		return nil, err
	}
	mt, created, err := s.NewMetatable(metaSharedStateUD)
	if err != nil {
		c.release()
		return nil, err
	}
	if created {
		gcFn, err := s.NewFunc("sharetable.state.__gc", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) > 0 {
				sc, ok, err := st.TestUserdata[*stStateCache](args[0], metaSharedStateUD)
				if err != nil {
					return nil, err
				}
				if ok {
					sc.release()
				}
			}
			return nil, nil
		})
		if err != nil {
			_ = reg.SetString(metaSharedStateUD, moelua.Nil())
			c.release()
			return nil, err
		}
		if err := mt.SetString("__gc", gcFn); err != nil {
			_ = reg.SetString(metaSharedStateUD, moelua.Nil())
			c.release()
			return nil, err
		}
	}
	ud, err := s.NewUserdataWithMeta(c, mt)
	if err != nil {
		c.release()
		return nil, err
	}
	if err := reg.SetString(regSharedStateKey, ud); err != nil {
		c.release()
		return nil, err
	}
	return c, nil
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

func (td *stTableData) lookupIndex(st *moelua.State, k moelua.Value) (int, bool, error) {
	switch {
	case k.IsNil():
		return -1, false, nil
	case k.IsString():
		if td.strMap == nil {
			return -1, false, nil
		}
		raw := st.Raw()
		idx, ok := td.strMap[raw.StringData(raw.AsString(k))]
		return idx, ok, nil
	case k.IsInt():
		if td.intMap == nil {
			return -1, false, nil
		}
		idx, ok := td.intMap[k.Int()]
		return idx, ok, nil
	case k.IsFloat():
		f := k.Float()
		if math.IsNaN(f) {
			return -1, false, nil
		}
		// Lua integer/float key equivalence: 1.0 == 1.
		if f == math.Trunc(f) && f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			if td.intMap != nil {
				if idx, ok := td.intMap[int64(f)]; ok {
					return idx, true, nil
				}
			}
		}
		if td.floatMap == nil {
			return -1, false, nil
		}
		if f == 0 {
			f = 0 // normalize -0.0 to +0.0
		}
		idx, ok := td.floatMap[math.Float64bits(f)]
		return idx, ok, nil
	case k.IsBool():
		var slot int
		if k.IsTrue() {
			slot = td.boolIdx[1]
		} else {
			slot = td.boolIdx[0]
		}
		if slot == 0 {
			return -1, false, nil
		}
		return slot - 1, true, nil
	case k.IsLightUD():
		if td.udMap == nil {
			return -1, false, nil
		}
		tok, ok := runtime.ExtractToken(k)
		if !ok {
			return -1, false, nil
		}
		idx, ok := td.udMap[tok]
		return idx, ok, nil
	case k.IsTable():
		if td.tblMap == nil {
			return -1, false, nil
		}
		p, err := proxyDataForTable(st, k)
		if err != nil {
			return -1, false, err
		}
		if p != nil {
			idx, ok := td.tblMap[p.id]
			return idx, ok, nil
		}
		return -1, false, nil
	case k.IsClosure():
		if td.funcMap == nil {
			return -1, false, nil
		}
		sc, err := getStateCache(st)
		if err != nil {
			return -1, false, err
		}
		if sc == nil || sc.fnRev == nil {
			return -1, false, nil
		}
		rev := st.TableOf(sc.fnRev.Value())
		if idVal := rev.Get(k); idVal.IsInt() {
			idx, ok := td.funcMap[idVal.Int()]
			return idx, ok, nil
		}
		return -1, false, nil
	default:
		return -1, false, nil
	}
}

type captureState struct {
	tables     map[uintptr]*stTableData
	funcs      map[uintptr]*stFuncData
	totalBytes int64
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
		tok, ok := runtime.ExtractToken(v)
		if !ok {
			return stValue{}, errors.New("Invalid type [lightuserdata]")
		}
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
		// Verify zero upvalues (matching lua-sharetable.c:39) using native
		// State.GetFuncUpvalue (detects nil-valued upvalues, immune to _G.debug tampering).
		_, _, hasUpval, err := s.GetFuncUpvalue(v, 1)
		if err != nil {
			return stValue{}, err
		}
		if hasUpval {
			return stValue{}, errors.New("Invalid function with upvalue")
		}
		bin, err := s.Dump(v, false)
		if err != nil {
			return stValue{}, err
		}
		ch, err := moelua.LoadChunk(bin)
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

func proxyDataForTable(st *moelua.State, tblVal moelua.Value) (*stTableData, error) {
	sc, err := getStateCache(st)
	if err != nil {
		return nil, err
	}
	if sc == nil || sc.sharedReg == nil {
		return nil, nil
	}
	sharedReg := st.TableOf(sc.sharedReg.Value())
	udVal := sharedReg.Get(tblVal)
	if !udVal.IsUserdata() {
		return nil, nil
	}
	td, ok, err := st.TestUserdata[*stTableData](udVal, metaSharedProxyUD)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return td, nil
}

func getOrCreateSharedProxy(st *moelua.State, td *stTableData) (moelua.Value, error) {
	sc, err := getStateCache(st)
	if err != nil {
		return moelua.Nil(), err
	}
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

	t, err := st.NewTable(0, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	tVal := t.Value()
	if err := raw.PinTemp(tVal); err != nil {
		return moelua.Nil(), err
	}

	udMT, _, err := st.NewMetatable(metaSharedProxyUD)
	if err != nil {
		return moelua.Nil(), err
	}
	ud, err := st.NewUserdataWithMeta(td, udMT)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := raw.PinTemp(ud); err != nil {
		return moelua.Nil(), err
	}

	mt, err := ensureSharedTableMeta(st)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := t.SetMetatable(mt); err != nil {
		return moelua.Nil(), err
	}
	var sharedReg *moelua.Table
	if sc != nil && sc.sharedReg != nil {
		sharedReg = st.TableOf(sc.sharedReg.Value())
		if err := sharedReg.Set(tVal, ud); err != nil {
			return moelua.Nil(), err
		}
	}
	if proxies != nil {
		if err := proxies.SetInt(td.id, tVal); err != nil {
			if sharedReg != nil {
				_ = sharedReg.Set(tVal, moelua.Nil())
			}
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
		return st.NewString(sv.s)
	case stLightUD:
		return runtime.LightUDToken(sv.u), nil
	case stTable:
		return getOrCreateSharedProxy(st, sv.tbl)
	case stFunc:
		sc, err := getStateCache(st)
		if err != nil {
			return moelua.Nil(), err
		}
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
		if err := raw.PinTemp(fn); err != nil {
			return moelua.Nil(), err
		}
		if fnCache != nil {
			if err := fnCache.SetInt(sv.fn.id, fn); err != nil {
				return moelua.Nil(), err
			}
		}
		if sc != nil && sc.fnRev != nil {
			if err := st.TableOf(sc.fnRev.Value()).Set(fn, moelua.Int(sv.fn.id)); err != nil {
				if fnCache != nil {
					_ = fnCache.SetInt(sv.fn.id, moelua.Nil())
				}
				return moelua.Nil(), err
			}
		}
		return fn, nil
	default:
		return moelua.Nil(), nil
	}
}

func ensureSharedTableMeta(s *moelua.State) (*moelua.Table, error) {
	mt, created, err := s.NewMetatable(metaSharedTable)
	if err != nil {
		return nil, err
	}
	if !created {
		return mt, nil
	}
	rollback := func(err error) (*moelua.Table, error) {
		if reg := s.Registry(); reg != nil {
			_ = reg.SetString(metaSharedTable, moelua.Nil())
		}
		return nil, err
	}

	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)
	if err := raw.PinTemp(mt.Value()); err != nil {
		return rollback(err)
	}

	// Protect metatable from user setmetatable(t, ...) mutations while
	// debug.getmetatable remains accessible.
	if err := mt.SetString("__metatable", moelua.Bool(false)); err != nil {
		return rollback(err)
	}

	indexFn, err := s.NewFunc1("sharetable.__index", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if len(args) < 2 {
			return moelua.Nil(), nil
		}
		td, err := proxyDataForTable(st, args[0])
		if err != nil {
			return moelua.Nil(), err
		}
		if td == nil {
			return moelua.Nil(), nil
		}
		idx, ok, err := td.lookupIndex(st, args[1])
		if err != nil {
			return moelua.Nil(), err
		}
		if !ok {
			return moelua.Nil(), nil
		}
		return materializeProxyVal(st, td.entries[idx].v)
	})
	if err != nil {
		return rollback(err)
	}
	if err := mt.SetString("__index", indexFn); err != nil {
		return rollback(err)
	}

	newIndexFn, err := s.NewFunc("sharetable.__newindex", func(_ *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		return nil, errors.New("attempt to change a shared table")
	})
	if err != nil {
		return rollback(err)
	}
	if err := mt.SetString("__newindex", newIndexFn); err != nil {
		return rollback(err)
	}

	lenFn, err := s.NewFunc1("sharetable.__len", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if len(args) < 1 {
			return moelua.Int(0), nil
		}
		td, err := proxyDataForTable(st, args[0])
		if err != nil {
			return moelua.Nil(), err
		}
		if td == nil {
			return moelua.Int(0), nil
		}
		return moelua.Int(td.seqLen), nil
	})
	if err != nil {
		return rollback(err)
	}
	if err := mt.SetString("__len", lenFn); err != nil {
		return rollback(err)
	}

	iterFn, err := s.NewFunc("sharetable.next", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("bad argument #1 to 'next' (table expected)")
		}
		td, err := proxyDataForTable(st, args[0])
		if err != nil {
			return nil, err
		}
		if td == nil || len(td.entries) == 0 {
			return []moelua.Value{moelua.Nil()}, nil
		}
		nextIdx := 0
		if len(args) >= 2 && !args[1].IsNil() {
			pos, ok, err := td.lookupIndex(st, args[1])
			if err != nil {
				return nil, err
			}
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
		if kVal.IsGCObject() {
			if err := raw.PinTemp(kVal); err != nil {
				return nil, err
			}
		}
		vVal, err := materializeProxyVal(st, kv.v)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{kVal, vVal}, nil
	})
	if err != nil {
		return rollback(err)
	}
	if err := raw.PinTemp(iterFn); err != nil {
		return rollback(err)
	}

	// Capture iterFn as an explicit Lua upvalue so MoeLua's GC traces it.
	pairsFn, err := s.NewFunc("sharetable.__pairs", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("bad argument #1 to 'pairs' (table expected)")
		}
		nextFn, ok := st.Upvalue(1)
		if !ok {
			return nil, errors.New("sharetable.__pairs missing next upvalue")
		}
		return []moelua.Value{nextFn, args[0], moelua.Nil()}, nil
	}, iterFn)
	if err != nil {
		return rollback(err)
	}
	if err := mt.SetString("__pairs", pairsFn); err != nil {
		return rollback(err)
	}

	return mt, nil
}

// translateMatrixErr converts an error raised in the temporary child matrix VM
// into an error owned by caller BEFORE child is closed, matching upstream Skynet
// lualib-src/lua-sharetable.c:235-239 (lua_pushstring(L, lua_tostring(mL, -1));
// lua_close(mL); lua_error(L);) including C-string truncation at the first NUL.
func translateMatrixErr(caller, child *moelua.State, err error) error {
	if err == nil {
		return nil
	}
	var le *moelua.LuaError
	if errors.As(err, &le) {
		v := le.Value()
		if v.IsString() || v.IsNumber() {
			s := child.FormatValue(v)
			if nul := strings.IndexByte(s, 0); nul >= 0 {
				s = s[:nul]
			}
			sv, serr := caller.NewString(s)
			if serr != nil {
				return serr
			}
			return caller.Error(sv)
		}
		// lua_tostring(mL, -1) returns NULL for non-string/non-number values,
		// lua_pushstring(L, NULL) pushes nil, and lua_error(L) raises nil
		// (which pcall normalizes to "<no error object>").
		return caller.Error(moelua.Nil())
	}
	s := err.Error()
	if nul := strings.IndexByte(s, 0); nul >= 0 {
		s = s[:nul]
	}
	sv, serr := caller.NewString(s)
	if serr != nil {
		return serr
	}
	return caller.Error(sv)
}

func preloadShareTableCore(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	node := actor.Node()

	// Ensure shared metatable is created up-front in this service.
	if _, err := ensureSharedTableMeta(s); err != nil {
		return nil, err
	}

	rawInit := s.Raw()
	initMark := rawInit.PinTempMark()
	defer rawInit.UnpinTemp(initMark)

	tbl, err := s.NewTable(0, 4)
	if err != nil {
		return nil, err
	}
	if err := rawInit.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}

	regFn := func(field, name string, fn moelua.GoFunc) error {
		f, err := s.NewFunc(name, fn)
		if err != nil {
			return err
		}
		return tbl.SetString(field, f)
	}

	if err := regFn("matrix", "sharetable.matrix", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		source, err := st.CheckString(args, 1)
		if err != nil {
			return nil, err
		}
		// Match lua-sharetable.c:175, 199 (const char *source via luaL_checkstring /
		// luaL_loadstring): stop at the first NUL byte on the C-string source boundary.
		if nul := strings.IndexByte(source, 0); nul >= 0 {
			source = source[:nul]
		}

		// Execute matrix builder in an isolated MoeLua State with LayeredFS loaders
		// and actor SIG0 interrupt propagation. Unbind the interrupt flag before Close
		// so closing this matrix VM never clears a pending signal for the service VM.
		mL, err := moelua.New(
			moelua.WithNoEnv(),
			moelua.WithLibs(moelua.LibAll),
		)
		if err != nil {
			return nil, err
		}
		mL.Raw().SetInterruptFlag(actor.InterruptFlag())
		defer func() {
			mL.Raw().SetInterruptFlag(nil)
			mL.Close()
		}()
		if err := node.InstallFreshVFSLoaders(mL); err != nil {
			return nil, translateMatrixErr(st, mL, err)
		}

		callerPkgVal, err := st.GetGlobal("package")
		if err != nil {
			return nil, err
		}
		if callerPkg := st.TableOf(callerPkgVal); callerPkg != nil {
			if callerPath, ok := st.ToString(callerPkg.GetString("path")); ok && callerPath != "" {
				mPkgVal, err := mL.GetGlobal("package")
				if err != nil {
					return nil, translateMatrixErr(st, mL, err)
				}
				if mPkg := mL.TableOf(mPkgVal); mPkg != nil {
					var newPath string
					if defPath, ok := mL.ToString(mPkg.GetString("path")); ok && defPath != "" {
						newPath = callerPath + ";" + defPath
					} else {
						newPath = callerPath
					}
					pathVal, err := mL.NewString(newPath)
					if err != nil {
						return nil, translateMatrixErr(st, mL, err)
					}
					if err := mPkg.SetString("path", pathVal); err != nil {
						return nil, translateMatrixErr(st, mL, err)
					}
				}
			}
		}

		mRaw := mL.Raw()
		mMark := mRaw.PinTempMark()
		defer mRaw.UnpinTemp(mMark)

		// Match locked Skynet lualib-src/lua-sharetable.c:208-234: validate all extra
		// arguments BEFORE compiling/loading source in mL. Only boolean, number,
		// lightuserdata, or supported light C function (genuine spacenet.core.unpack)
		// are accepted; Lua functions and unsupported native functions report
		// "Only support light C function", and all other types (including nil and
		// string) report "Type invalid".
		callArgs := make([]moelua.Value, 0, len(args)-1)
		for i := 1; i < len(args); i++ {
			a := args[i]
			switch {
			case a.IsBool():
				callArgs = append(callArgs, moelua.Bool(a.IsTrue()))
			case a.IsInt():
				callArgs = append(callArgs, moelua.Int(a.Int()))
			case a.IsFloat():
				callArgs = append(callArgs, moelua.Float(a.Float()))
			case a.IsLightUD():
				tok, ok := runtime.ExtractToken(a)
				if !ok {
					return nil, st.ArgError(i+1, "Type invalid")
				}
				callArgs = append(callArgs, runtime.LightUDToken(tok))
			case a.IsFunction():
				if runtime.IsCoreUnpack(st, a) {
					uFn, err := mL.NewFunc("spacenet.unpack", func(ms *moelua.State, uargs []moelua.Value) ([]moelua.Value, error) {
						if len(uargs) == 0 || uargs[0].IsNil() {
							return nil, nil
						}
						if uargs[0].IsString() {
							raw := ms.Raw()
							str := raw.StringData(raw.AsString(uargs[0]))
							if len(str) == 0 {
								return nil, nil
							}
							return runtime.UnpackLuaValues(ms, []byte(str))
						}
						v, err := ms.CheckInteger(uargs, 2)
						if err != nil {
							return nil, err
						}
						if v < 0 {
							return nil, ms.ArgError(2, "non-negative integer expected")
						}
						sz := int(v)
						if sz == 0 {
							return nil, nil
						}
						tok, ok := runtime.ExtractToken(uargs[0])
						if !ok || tok == 0 {
							return nil, ms.Errorf("deserialize null pointer")
						}
						var data []byte
						kind, _, _ := runtime.SplitToken(tok)
						switch kind {
						case runtime.KindMsgBuf:
							b, ok := node.Msgs().Borrow(tok)
							if !ok {
								return nil, errors.New("invalid unpack buffer in sharetable matrix")
							}
							data = b
						case runtime.KindDispatchSlot:
							b, _, ok := actor.Borrow().Read(tok)
							if !ok {
								return nil, errors.New("invalid or expired dispatch buffer in sharetable matrix")
							}
							data = b
						case runtime.KindMulticastBuf:
							b, ok := node.Objs().BorrowReadOnly(tok)
							if !ok {
								return nil, errors.New("invalid or freed multicast buffer in sharetable matrix")
							}
							data = b
						default:
							return nil, errors.New("invalid unpack buffer in sharetable matrix")
						}
						if sz > len(data) {
							return nil, fmt.Errorf("unpack size %d exceeds buffer length %d", sz, len(data))
						}
						return runtime.UnpackLuaValues(ms, data[:sz])
					})
					if err != nil {
						return nil, translateMatrixErr(st, mL, err)
					}
					if err := mRaw.PinTemp(uFn); err != nil {
						return nil, translateMatrixErr(st, mL, err)
					}
					callArgs = append(callArgs, uFn)
				} else {
					return nil, st.ArgError(i+1, "Only support light C function")
				}
			default:
				return nil, st.ArgError(i+1, "Type invalid")
			}
		}

		var ch *moelua.Chunk
		if strings.HasPrefix(source, "@") {
			ch, err = node.VFS().LoadChunkUncached(source[1:])
			if err != nil {
				return nil, translateMatrixErr(st, mL, err)
			}
		} else {
			ch, err = moelua.Compile("=(sharetable)", source)
			if err != nil {
				return nil, translateMatrixErr(st, mL, err)
			}
		}
		fn, err := mL.Load(ch)
		if err != nil {
			return nil, translateMatrixErr(st, mL, err)
		}
		if err := mRaw.PinTemp(fn); err != nil {
			return nil, translateMatrixErr(st, mL, err)
		}

		res, err := mL.Call(fn, callArgs...)
		if err != nil {
			return nil, translateMatrixErr(st, mL, err)
		}
		if len(res) == 0 || !res[0].IsTable() {
			got := "no value"
			if len(res) > 0 {
				got = res[0].TypeName()
			}
			return nil, fmt.Errorf("Not a table, it's a %s.", got)
		}

		if err := mRaw.PinTemp(res[0]); err != nil {
			return nil, translateMatrixErr(st, mL, err)
		}
		cs := &captureState{
			tables: make(map[uintptr]*stTableData),
			funcs:  make(map[uintptr]*stFuncData),
		}
		root, err := captureTable(mL, mL.TableOf(res[0]), cs)
		if err != nil {
			return nil, translateMatrixErr(st, mL, err)
		}
		root.totalBytes = cs.totalBytes

		ms := &matrixState{
			node: node,
			root: root,
		}
		ms.tok = node.Objs().Put(runtime.KindShareMatrix, root)

		mt, created, err := st.NewMetatable(metaMatrixState)
		if err != nil {
			ms.close()
			return nil, err
		}
		if created {
			rollbackMatrixMT := func(err error) ([]moelua.Value, error) {
				if reg := st.Registry(); reg != nil {
					_ = reg.SetString(metaMatrixState, moelua.Nil())
				}
				ms.close()
				return nil, err
			}
			stRaw := st.Raw()
			mtMark := stRaw.PinTempMark()
			if err := stRaw.PinTemp(mt.Value()); err != nil {
				stRaw.UnpinTemp(mtMark)
				return rollbackMatrixMT(err)
			}
			setMTMethod := func(field, name string, fn moelua.GoFunc) error {
				f, err := st.NewFunc(name, fn)
				if err != nil {
					return err
				}
				return mt.SetString(field, f)
			}
			if err := mt.SetString("__index", mt.Value()); err != nil {
				stRaw.UnpinTemp(mtMark)
				return rollbackMatrixMT(err)
			}
			if err := setMTMethod("close", "matrix.close", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				m, err := cst.CheckUserdata[*matrixState](cargs, 1, metaMatrixState)
				if err != nil {
					return nil, err
				}
				m.close()
				return nil, nil
			}); err != nil {
				stRaw.UnpinTemp(mtMark)
				return rollbackMatrixMT(err)
			}
			if err := setMTMethod("getptr", "matrix.getptr", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				m, err := cst.CheckUserdata[*matrixState](cargs, 1, metaMatrixState)
				if err != nil {
					return nil, err
				}
				m.mu.Lock()
				tok := m.tok
				closed := m.closed
				m.mu.Unlock()
				if closed || tok == 0 {
					return nil, nil
				}
				return []moelua.Value{runtime.LightUDToken(tok)}, nil
			}); err != nil {
				stRaw.UnpinTemp(mtMark)
				return rollbackMatrixMT(err)
			}
			if err := setMTMethod("size", "matrix.size", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				m, err := cst.CheckUserdata[*matrixState](cargs, 1, metaMatrixState)
				if err != nil {
					return nil, err
				}
				m.mu.Lock()
				var sz int64
				if !m.closed && m.root != nil {
					sz = m.root.totalBytes
				}
				m.mu.Unlock()
				return []moelua.Value{moelua.Int(sz)}, nil
			}); err != nil {
				stRaw.UnpinTemp(mtMark)
				return rollbackMatrixMT(err)
			}
			if err := setMTMethod("__gc", "matrix.__gc", func(cst *moelua.State, cargs []moelua.Value) ([]moelua.Value, error) {
				if len(cargs) == 0 {
					return nil, nil
				}
				m, ok, err := cst.TestUserdata[*matrixState](cargs[0], metaMatrixState)
				if err != nil {
					return nil, err
				}
				if ok {
					m.close()
				}
				return nil, nil
			}); err != nil {
				stRaw.UnpinTemp(mtMark)
				return rollbackMatrixMT(err)
			}
			stRaw.UnpinTemp(mtMark)
		}
		ud, err := st.NewUserdataWithMeta(ms, mt)
		if err != nil {
			ms.close()
			return nil, err
		}
		return []moelua.Value{ud}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("clone", "sharetable.clone", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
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
	}); err != nil {
		return nil, err
	}

	if err := regFn("is_sharedtable", "sharetable.is_sharedtable", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 || !args[0].IsTable() {
			return []moelua.Value{moelua.Bool(false)}, nil
		}
		td, err := proxyDataForTable(st, args[0])
		if err != nil {
			return nil, err
		}
		return []moelua.Value{moelua.Bool(td != nil)}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("stackvalues", "sharetable.stackvalues", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 || !args[0].IsThread() {
			return nil, st.ArgError(1, "thread expected")
		}
		th := st.ThreadOf(args[0])
		if th == nil {
			return nil, st.ArgError(1, "thread expected")
		}
		// Match lualib-src/lua-sharetable.c:lco_stackvalues: return 0 directly for
		// the currently running coroutine (without consulting _G.coroutine.running).
		if th.StatusString() == "running" {
			return []moelua.Value{moelua.Int(0)}, nil
		}
		if _, err := st.CheckType(args, 2, moelua.TypeTable); err != nil {
			return nil, err
		}
		// Gap: upstream lco_stackvalues transfers raw thread stack slots via
		// lua_gettop + lua_xmove + lua_seti + lua_xmove. MoeLua v0.2.0-alpha.3
		// exposes debug frame APIs (StackDepth/GetStackInfo/GetLocal) but no public
		// raw stack-slot transfer API, and sharetable.lua already performs frame
		// traversal separately. Do not substitute debug-frame walking here.
		return []moelua.Value{moelua.Int(0)}, nil
	}); err != nil {
		return nil, err
	}

	return []moelua.Value{tbl.Value()}, nil
}
