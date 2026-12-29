package share

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

const (
	dsNodeCache     = "_ctable"
	dsProxyCache    = "_proxy"
	dsProxyMeta     = "_datasheet_proxy_mt"
	dsProxyUDMeta   = "_datasheet_proxy_ud_mt"
	dsDocHandleMeta = "_datasheet_doc_mt"

	dsValNil     = 0
	dsValInteger = 1
	dsValReal    = 2
	dsValBoolean = 3
	dsValTable   = 4
	dsValString  = 5

	dsInvalidOffset = 0xffffffff
)

type dsDoc struct {
	refs atomic.Int64
	tok  uint64
	node *runtime.Node
	data []byte // immutable once created; cleared only after refs reaches 0
}

func newDSDoc(node *runtime.Node, data []byte) *dsDoc {
	d := &dsDoc{
		node: node,
		data: data,
	}
	d.refs.Store(1)
	d.tok = node.Objs().Put(runtime.KindDatasheetDoc, d)
	return d
}

func (d *dsDoc) token() uint64 { return d.tok }

func (d *dsDoc) bytes() []byte {
	if d.refs.Load() <= 0 {
		return nil
	}
	return d.data
}

func (d *dsDoc) retain() bool {
	for {
		cur := d.refs.Load()
		if cur <= 0 {
			return false
		}
		if d.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (d *dsDoc) release() {
	for {
		cur := d.refs.Load()
		if cur <= 0 {
			return
		}
		if d.refs.CompareAndSwap(cur, cur-1) {
			if cur == 1 && d.tok != 0 {
				d.node.Objs().Delete(runtime.KindDatasheetDoc, d.tok)
			}
			return
		}
	}
}

// dsDocHandle wraps a dsDoc owned by the builder actor. It implements
// runtime.TokenCarrier so skynet.pack serializes it as a cross-actor
// lightuserdata token while Lua GC releases the document once builder.lua's
// collection monitor drops it from its cache.
type dsDocHandle struct {
	doc *dsDoc
}

func (h *dsDocHandle) LightUDToken() uint64 {
	if h.doc == nil {
		return 0
	}
	return h.doc.token()
}

type dsProxy struct {
	doc   *dsDoc
	index int
}

func dsCacheKey(docTok uint64, index int) string {
	return fmt.Sprintf("%x:%d", docTok, index)
}

func dsTableOffset(doc []byte, index int) (int, bool) {
	if len(doc) < 8 || index < 0 {
		return 0, false
	}
	n := uint64(binary.LittleEndian.Uint32(doc[4:8]))
	if uint64(index) >= n {
		return 0, false
	}
	idxPos := 8 + uint64(index)*4
	if idxPos+4 > uint64(len(doc)) {
		return 0, false
	}
	off := binary.LittleEndian.Uint32(doc[idxPos : idxPos+4])
	if off == dsInvalidOffset {
		return 0, false
	}
	base := 8 + n*4 + uint64(off)
	if base+8 > uint64(len(doc)) {
		return 0, false
	}
	return int(base), true
}

func dsReadCString(doc []byte, strtbl uint32, off uint32) string {
	start := uint64(strtbl) + uint64(off)
	if start >= uint64(len(doc)) {
		return ""
	}
	rest := doc[int(start):]
	if z := bytes.IndexByte(rest, 0); z >= 0 {
		return string(rest[:z])
	}
	return string(rest)
}

func extractDocToken(st *moelua.State, v moelua.Value) (uint64, bool, error) {
	if tok, ok := runtime.ExtractToken(v); ok {
		return tok, tok != 0, nil
	}
	h, ok, err := st.TestUserdata[*dsDocHandle](v, dsDocHandleMeta)
	if err != nil {
		return 0, false, err
	}
	if ok {
		tok := h.LightUDToken()
		return tok, tok != 0, nil
	}
	return 0, false, nil
}

func preloadDatasheetCore(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	node := actor.Node()

	rawInit := s.Raw()
	initMark := rawInit.PinTempMark()
	defer rawInit.UnpinTemp(initMark)

	newWeak := func(st *moelua.State, mode string) (*moelua.Table, error) {
		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)

		t, err := st.NewTable(0, 8)
		if err != nil {
			return nil, err
		}
		if err := raw.PinTemp(t.Value()); err != nil {
			return nil, err
		}
		mt, err := st.NewTable(0, 1)
		if err != nil {
			return nil, err
		}
		if err := raw.PinTemp(mt.Value()); err != nil {
			return nil, err
		}
		modeVal, err := st.NewString(mode)
		if err != nil {
			return nil, err
		}
		if err := mt.SetString("__mode", modeVal); err != nil {
			return nil, err
		}
		if err := t.SetMetatable(mt); err != nil {
			return nil, err
		}
		return t, nil
	}

	reg := s.Registry()
	if reg == nil {
		return nil, moelua.ErrStateClosed
	}
	if !reg.GetString(dsNodeCache).IsTable() {
		wt, err := newWeak(s, "kv")
		if err != nil {
			return nil, err
		}
		if err := reg.SetString(dsNodeCache, wt.Value()); err != nil {
			return nil, err
		}
	}
	if !reg.GetString(dsProxyCache).IsTable() {
		wt, err := newWeak(s, "k")
		if err != nil {
			return nil, err
		}
		if err := reg.SetString(dsProxyCache, wt.Value()); err != nil {
			return nil, err
		}
	}

	docHandleMT, created, err := s.NewMetatable(dsDocHandleMeta)
	if err != nil {
		return nil, err
	}
	if created {
		gcFn, err := s.NewFunc("datasheet.doc.__gc", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) == 0 {
				return nil, nil
			}
			h, ok, err := st.TestUserdata[*dsDocHandle](args[0], dsDocHandleMeta)
			if err != nil {
				return nil, err
			}
			if ok && h.doc != nil {
				h.doc.release()
				h.doc = nil
			}
			return nil, nil
		})
		if err != nil {
			_ = reg.SetString(dsDocHandleMeta, moelua.Nil())
			return nil, err
		}
		if err := docHandleMT.SetString("__gc", gcFn); err != nil {
			_ = reg.SetString(dsDocHandleMeta, moelua.Nil())
			return nil, err
		}
	}

	proxyUDMT, created, err := s.NewMetatable(dsProxyUDMeta)
	if err != nil {
		return nil, err
	}
	if created {
		gcFn, err := s.NewFunc("datasheet.proxy.__gc", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) == 0 {
				return nil, nil
			}
			p, ok, err := st.TestUserdata[*dsProxy](args[0], dsProxyUDMeta)
			if err != nil {
				return nil, err
			}
			if ok && p.doc != nil {
				p.doc.release()
				p.doc = nil
			}
			return nil, nil
		})
		if err != nil {
			_ = reg.SetString(dsProxyUDMeta, moelua.Nil())
			return nil, err
		}
		if err := proxyUDMT.SetString("__gc", gcFn); err != nil {
			_ = reg.SetString(dsProxyUDMeta, moelua.Nil())
			return nil, err
		}
	}

	clearLuaTable := func(st *moelua.State, t *moelua.Table) error {
		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)
		if err := raw.PinTemp(t.Value()); err != nil {
			return err
		}
		// Pop dense integer sequence from tail to head first so specialized
		// arrInt/arrFloat/arrBool tables shrink arrLen in-place without
		// promoting to arrGeneric (zero allocation under tight memory limits).
		for i := t.Len(); i >= 1; i-- {
			if err := t.SetInt(i, moelua.Nil()); err != nil {
				return err
			}
		}
		iterMark := raw.PinTempMark()
		k := moelua.Nil()
		for {
			nk, _, ok, err := t.Next(k)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			raw.UnpinTemp(iterMark)
			if nk.IsGCObject() {
				if err := raw.PinTemp(nk); err != nil {
					return err
				}
			}
			if err := t.Set(nk, moelua.Nil()); err != nil {
				return err
			}
			k = nk
		}
	}

	var createProxy func(st *moelua.State, doc *dsDoc, index int) (moelua.Value, error)
	var copyTable func(st *moelua.State, tbl *moelua.Table, p *dsProxy) error

	getAndRetainDoc := func(docTok uint64) (*dsDoc, error) {
		doc, ok := node.Objs().Get[*dsDoc](runtime.KindDatasheetDoc, docTok)
		if !ok {
			return nil, errors.New("invalid datasheet document pointer")
		}
		if !doc.retain() {
			return nil, errors.New("invalid datasheet document pointer")
		}
		return doc, nil
	}

	createProxy = func(st *moelua.State, doc *dsDoc, index int) (moelua.Value, error) {
		if doc == nil {
			return moelua.Nil(), errors.New("invalid datasheet document pointer")
		}
		docBytes := doc.bytes()
		if docBytes == nil {
			return moelua.Nil(), errors.New("invalid datasheet document pointer")
		}
		if _, ok := dsTableOffset(docBytes, index); !ok {
			return moelua.Nil(), fmt.Errorf("Invalid index %d", index)
		}
		stReg := st.Registry()
		if stReg == nil {
			return moelua.Nil(), moelua.ErrStateClosed
		}
		nc := st.TableOf(stReg.GetString(dsNodeCache))
		pc := st.TableOf(stReg.GetString(dsProxyCache))
		if nc == nil || pc == nil {
			return moelua.Nil(), errors.New("datasheet cache not initialized")
		}
		key := dsCacheKey(doc.token(), index)
		if existing := nc.GetString(key); existing.IsTable() {
			return existing, nil
		}

		pUDMT, err := st.GetMetatableByName(dsProxyUDMeta)
		if err != nil {
			return moelua.Nil(), err
		}
		if pUDMT == nil {
			return moelua.Nil(), errors.New("datasheet proxy userdata metatable missing")
		}
		mt, err := st.GetMetatableByName(dsProxyMeta)
		if err != nil {
			return moelua.Nil(), err
		}
		if mt == nil {
			return moelua.Nil(), errors.New("datasheet proxy metatable missing")
		}

		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)

		t, err := st.NewTable(0, 4)
		if err != nil {
			return moelua.Nil(), err
		}
		tVal := t.Value()
		if err := raw.PinTemp(tVal); err != nil {
			return moelua.Nil(), err
		}

		if !doc.retain() {
			return moelua.Nil(), errors.New("invalid datasheet document pointer")
		}
		proxyObj := &dsProxy{doc: doc, index: index}
		proxyUD, err := st.NewUserdataWithMeta(proxyObj, pUDMT)
		if err != nil {
			proxyObj.doc = nil
			doc.release()
			return moelua.Nil(), err
		}
		if err := raw.PinTemp(proxyUD); err != nil {
			proxyObj.doc = nil
			doc.release()
			return moelua.Nil(), err
		}

		if err := t.SetMetatable(mt); err != nil {
			proxyObj.doc = nil
			doc.release()
			return moelua.Nil(), err
		}
		if err := nc.SetString(key, tVal); err != nil {
			proxyObj.doc = nil
			doc.release()
			return moelua.Nil(), err
		}
		if err := pc.Set(tVal, proxyUD); err != nil {
			_ = nc.SetString(key, moelua.Nil())
			proxyObj.doc = nil
			doc.release()
			return moelua.Nil(), err
		}
		return tVal, nil
	}

	copyTable = func(st *moelua.State, tbl *moelua.Table, p *dsProxy) error {
		if p.doc == nil {
			return fmt.Errorf("Invalid proxy (index = %d)", p.index)
		}
		doc := p.doc.bytes()
		if doc == nil {
			return errors.New("invalid datasheet document pointer")
		}
		base, ok := dsTableOffset(doc, p.index)
		if !ok {
			return fmt.Errorf("Invalid proxy (index = %d)", p.index)
		}
		strtbl := binary.LittleEndian.Uint32(doc[0:4])
		arrU := uint64(binary.LittleEndian.Uint32(doc[base : base+4]))
		dictU := uint64(binary.LittleEndian.Uint32(doc[base+4 : base+8]))
		typesStartU := uint64(base) + 8
		typesPadded := (arrU + dictU + 3) &^ 3
		valsPosU := typesStartU + typesPadded
		valsEndU := valsPosU + arrU*4 + dictU*8
		if valsPosU < typesStartU || valsEndU < valsPosU || valsEndU > uint64(len(doc)) {
			return errors.New("corrupt or truncated datasheet table")
		}
		arr := int(arrU)
		dict := int(dictU)
		typesStart := int(typesStartU)
		valsPos := int(valsPosU)

		decodeVal := func(typ byte, raw uint32) (moelua.Value, error) {
			switch typ {
			case dsValNil:
				return moelua.Nil(), nil
			case dsValInteger:
				return moelua.Int(int64(int32(raw))), nil
			case dsValReal:
				return moelua.Float(float64(math.Float32frombits(raw))), nil
			case dsValBoolean:
				return moelua.Bool(raw != 0), nil
			case dsValTable:
				return createProxy(st, p.doc, int(raw))
			case dsValString:
				return st.NewString(dsReadCString(doc, strtbl, raw))
			default:
				return moelua.Nil(), fmt.Errorf("Invalid datasheet value type %d", typ)
			}
		}

		rawSt := st.Raw()
		mark := rawSt.PinTempMark()
		defer rawSt.UnpinTemp(mark)
		tblVal := tbl.Value()
		// Anchor tempRoots above MoeLua's 8-slot inline fast path before reserving
		// spare slots so UnpinTemp does not shrink back to inline capacity during
		// copyTable or rollback clearLuaTable.
		for rawSt.PinTempMark() <= 8 {
			if err := rawSt.PinTemp(tblVal); err != nil {
				return err
			}
		}
		loopMark := rawSt.PinTempMark()
		if err := rawSt.PinTemp(tblVal, tblVal, tblVal, tblVal, tblVal, tblVal); err != nil {
			return err
		}
		rawSt.UnpinTemp(loopMark)
		rollbackCopy := func(cause error) error {
			rawSt.UnpinTemp(loopMark)
			if cerr := clearLuaTable(st, tbl); cerr != nil {
				return cerr
			}
			return cause
		}
		for i := 0; i < arr; i++ {
			typ := doc[typesStart+i]
			raw := binary.LittleEndian.Uint32(doc[valsPos : valsPos+4])
			valsPos += 4
			val, err := decodeVal(typ, raw)
			if err != nil {
				return rollbackCopy(err)
			}
			if val.IsGCObject() {
				if err := rawSt.PinTemp(val); err != nil {
					return rollbackCopy(err)
				}
			}
			err = tbl.SetInt(int64(i+1), val)
			rawSt.UnpinTemp(loopMark)
			if err != nil {
				return rollbackCopy(err)
			}
		}
		for i := 0; i < dict; i++ {
			kOff := binary.LittleEndian.Uint32(doc[valsPos : valsPos+4])
			vRaw := binary.LittleEndian.Uint32(doc[valsPos+4 : valsPos+8])
			valsPos += 8
			kStr := dsReadCString(doc, strtbl, kOff)
			val, err := decodeVal(doc[typesStart+arr+i], vRaw)
			if err != nil {
				return rollbackCopy(err)
			}
			if val.IsGCObject() {
				if err := rawSt.PinTemp(val); err != nil {
					return rollbackCopy(err)
				}
			}
			err = tbl.SetString(kStr, val)
			rawSt.UnpinTemp(loopMark)
			if err != nil {
				return rollbackCopy(err)
			}
		}
		if err := tbl.SetMetatable(nil); err != nil {
			return rollbackCopy(err)
		}
		return nil
	}

	copyFromData := func(st *moelua.State, tblVal moelua.Value) error {
		stReg := st.Registry()
		if stReg == nil {
			return moelua.ErrStateClosed
		}
		pc := st.TableOf(stReg.GetString(dsProxyCache))
		if pc == nil {
			return errors.New("Invalid proxy table")
		}
		pv := pc.Get(tblVal)
		p, ok, err := st.TestUserdata[*dsProxy](pv, dsProxyUDMeta)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("Invalid proxy table")
		}
		tbl := st.TableOf(tblVal)
		return copyTable(st, tbl, p)
	}

	mt, created, err := s.NewMetatable(dsProxyMeta)
	if err != nil {
		return nil, err
	}
	if created {
		rollbackMT := func(err error) ([]moelua.Value, error) {
			_ = reg.SetString(dsProxyMeta, moelua.Nil())
			return nil, err
		}
		indexFn, err := s.NewFunc("datasheet.__index", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) < 2 {
				return nil, errors.New("invalid proxy index arguments")
			}
			if err := copyFromData(st, args[0]); err != nil {
				return nil, err
			}
			return []moelua.Value{st.TableOf(args[0]).Get(args[1])}, nil
		})
		if err != nil {
			return rollbackMT(err)
		}
		if err := mt.SetString("__index", indexFn); err != nil {
			return rollbackMT(err)
		}

		lnext, err := s.NewFunc("datasheet.next", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) < 1 || !args[0].IsTable() {
				return nil, errors.New("expected table for datasheet next")
			}
			tbl := st.TableOf(args[0])
			var k moelua.Value
			if len(args) >= 2 {
				k = args[1]
			} else {
				k = moelua.Nil()
			}
			nk, nv, ok, err := tbl.Next(k)
			if err != nil {
				return nil, err
			}
			if !ok {
				return []moelua.Value{moelua.Nil()}, nil
			}
			return []moelua.Value{nk, nv}, nil
		})
		if err != nil {
			return rollbackMT(err)
		}
		if err := rawInit.PinTemp(lnext); err != nil {
			return rollbackMT(err)
		}

		// Capture lnext as an explicit Lua upvalue so MoeLua's GC traces it.
		pairsFn, err := s.NewFunc("datasheet.__pairs", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) < 1 {
				return nil, errors.New("invalid proxy pairs arguments")
			}
			if err := copyFromData(st, args[0]); err != nil {
				return nil, err
			}
			nextFn, ok := st.Upvalue(1)
			if !ok {
				return nil, errors.New("datasheet.__pairs missing next upvalue")
			}
			return []moelua.Value{nextFn, args[0], moelua.Nil()}, nil
		}, lnext)
		if err != nil {
			return rollbackMT(err)
		}
		if err := mt.SetString("__pairs", pairsFn); err != nil {
			return rollbackMT(err)
		}

		lenFn, err := s.NewFunc("datasheet.__len", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) < 1 {
				return nil, errors.New("invalid proxy len arguments")
			}
			if err := copyFromData(st, args[0]); err != nil {
				return nil, err
			}
			return []moelua.Value{moelua.Int(st.TableOf(args[0]).Len())}, nil
		})
		if err != nil {
			return rollbackMT(err)
		}
		if err := mt.SetString("__len", lenFn); err != nil {
			return rollbackMT(err)
		}
	}

	mod, err := s.NewTable(0, 3)
	if err != nil {
		return nil, err
	}
	if err := rawInit.PinTemp(mod.Value()); err != nil {
		return nil, err
	}

	regFn := func(field, name string, fn moelua.GoFunc) error {
		f, err := s.NewFunc(name, fn)
		if err != nil {
			return err
		}
		return mod.SetString(field, f)
	}

	if err := regFn("stringpointer", "datasheet.stringpointer", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		str, err := st.CheckString(args, 1)
		if err != nil {
			return nil, err
		}
		hMT, err := st.GetMetatableByName(dsDocHandleMeta)
		if err != nil {
			return nil, err
		}
		if hMT == nil {
			return nil, errors.New("datasheet doc metatable missing")
		}
		doc := newDSDoc(node, []byte(str))
		ud, err := st.NewUserdataWithMeta(&dsDocHandle{doc: doc}, hMT)
		if err != nil {
			doc.release()
			return nil, err
		}
		return []moelua.Value{ud}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("new", "datasheet.new", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("datasheet.new requires document pointer")
		}
		docTok, ok, err := extractDocToken(st, args[0])
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errors.New("bad argument #1 to 'new' (lightuserdata expected)")
		}
		doc, err := getAndRetainDoc(docTok)
		if err != nil {
			return nil, err
		}
		defer doc.release()
		proxy, err := createProxy(st, doc, 0)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{proxy}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("update", "datasheet.update", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("datasheet.update requires (proxy, newdata)")
		}
		stReg := st.Registry()
		if stReg == nil {
			return nil, moelua.ErrStateClosed
		}
		pc := st.TableOf(stReg.GetString(dsProxyCache))
		nc := st.TableOf(stReg.GetString(dsNodeCache))
		if pc == nil || nc == nil {
			return nil, errors.New("Invalid proxy table")
		}
		pv := pc.Get(args[0])
		rootProxy, ok, err := st.TestUserdata[*dsProxy](pv, dsProxyUDMeta)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errors.New("Invalid proxy table")
		}
		oldDoc := rootProxy.doc
		if oldDoc == nil {
			return nil, errors.New("Invalid proxy table")
		}

		newDocTok, ok, err := extractDocToken(st, args[1])
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errors.New("bad argument #2 to 'update' (lightuserdata expected)")
		}
		newDoc, err := getAndRetainDoc(newDocTok)
		if err != nil {
			return nil, err
		}
		defer newDoc.release()

		if oldDoc == newDoc {
			return []moelua.Value{args[0]}, nil
		}
		if !oldDoc.retain() {
			return nil, errors.New("invalid datasheet document pointer")
		}
		defer oldDoc.release()

		newDocBytes := newDoc.bytes()
		if newDocBytes == nil {
			return nil, errors.New("invalid datasheet document pointer")
		}

		proxyMT, err := st.GetMetatableByName(dsProxyMeta)
		if err != nil {
			return nil, err
		}
		if proxyMT == nil {
			return nil, errors.New("datasheet proxy metatable missing")
		}

		type updateTarget struct {
			oldKeyVal   moelua.Value
			newKeyStr   string
			newKeyVal   moelua.Value
			prevNewVal  moelua.Value
			tblVal      moelua.Value
			tbl         *moelua.Table
			proxy       *dsProxy
			prevMT      *moelua.Table
			valid       bool
			insertedNew bool
			changedMT   bool
		}
		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)

		ncVal := nc.Value()
		if err := raw.PinTemp(args[0], ncVal, pc.Value(), proxyMT.Value()); err != nil {
			return nil, err
		}

		// Phase 1 (read-only): walk nc directly via Next so every collected proxy
		// table and key remains rooted at the outer mark across the entire update.
		var targets []updateTarget
		seenRoot := false
		k := moelua.Nil()
		for {
			nk, nv, ok, err := nc.Next(k)
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			k = nk
			if !nk.IsString() || !nv.IsTable() {
				continue
			}
			pv2 := pc.Get(nv)
			p, ok, err := st.TestUserdata[*dsProxy](pv2, dsProxyUDMeta)
			if err != nil {
				return nil, err
			}
			if !ok || p.doc != oldDoc {
				continue
			}
			if err := raw.PinTemp(nk, nv, pv2); err != nil {
				return nil, err
			}
			if p == rootProxy {
				seenRoot = true
			}
			_, valid := dsTableOffset(newDocBytes, p.index)
			targets = append(targets, updateTarget{
				oldKeyVal: nk,
				newKeyStr: dsCacheKey(newDocTok, p.index),
				tblVal:    nv,
				tbl:       st.TableOf(nv),
				proxy:     p,
				valid:     valid,
			})
		}
		if !seenRoot && rootProxy.doc == oldDoc {
			if err := raw.PinTemp(pv); err != nil {
				return nil, err
			}
			_, valid := dsTableOffset(newDocBytes, rootProxy.index)
			targets = append(targets, updateTarget{
				oldKeyVal: moelua.Nil(),
				newKeyStr: dsCacheKey(newDocTok, rootProxy.index),
				tblVal:    args[0],
				tbl:       st.TableOf(args[0]),
				proxy:     rootProxy,
				valid:     valid,
			})
		}

		// Anchor tempRoots above MoeLua's 8-slot inline fast path before reserving
		// spare capacity so UnpinTemp(hm) keeps the spilled backing active through
		// rollback/commit even when updating a single table; Phase 3 still checks errors.
		for raw.PinTempMark() <= 8 {
			if err := raw.PinTemp(ncVal); err != nil {
				return nil, err
			}
		}
		reserveHeadroom := func() error {
			hm := raw.PinTempMark()
			if err := raw.PinTemp(ncVal, ncVal, ncVal, ncVal, ncVal, ncVal); err != nil {
				raw.UnpinTemp(hm)
				return err
			}
			raw.UnpinTemp(hm)
			return nil
		}
		if err := reserveHeadroom(); err != nil {
			return nil, err
		}

		rollbackAll := func() {
			for i := len(targets) - 1; i >= 0; i-- {
				if targets[i].changedMT {
					_ = targets[i].tbl.SetMetatable(targets[i].prevMT)
				}
			}
			for i := len(targets) - 1; i >= 0; i-- {
				if targets[i].insertedNew {
					_ = nc.Set(targets[i].newKeyVal, targets[i].prevNewVal)
				}
			}
		}

		// Phase 2A (fallible allocations before any table/doc mutation): intern
		// every new cache key and insert (newKey -> tbl) into nc. Because oldDoc
		// != newDoc, new keys are strictly disjoint from old keys.
		for i := range targets {
			t := &targets[i]
			if !t.valid {
				continue
			}
			prevVal := nc.GetString(t.newKeyStr)
			if prevVal.IsGCObject() {
				if err := raw.PinTemp(prevVal); err != nil {
					rollbackAll()
					return nil, err
				}
			}
			t.prevNewVal = prevVal
			nkVal, err := st.NewString(t.newKeyStr)
			if err != nil {
				rollbackAll()
				return nil, err
			}
			if err := raw.PinTemp(nkVal); err != nil {
				rollbackAll()
				return nil, err
			}
			t.newKeyVal = nkVal
			if err := nc.Set(nkVal, t.tblVal); err != nil {
				rollbackAll()
				return nil, err
			}
			t.insertedNew = true
		}
		if err := reserveHeadroom(); err != nil {
			rollbackAll()
			return nil, err
		}

		// Phase 2B (fallible metatable shape transitions while old table entries
		// are still intact): attach proxyMT to every target table.
		proxyMTVal := proxyMT.Value()
		for i := range targets {
			t := &targets[i]
			t.prevMT = t.tbl.Metatable()
			if t.prevMT != nil && st.RawEqual(t.prevMT.Value(), proxyMTVal) {
				continue
			}
			if err := t.tbl.SetMetatable(proxyMT); err != nil {
				rollbackAll()
				return nil, err
			}
			t.changedMT = true
		}
		if err := reserveHeadroom(); err != nil {
			rollbackAll()
			return nil, err
		}

		// Phase 3 (atomic non-allocating commit): clear old table contents, drop
		// old cache entries, and switch proxy docs and refcounts.
		for i := range targets {
			t := &targets[i]
			if err := clearLuaTable(st, t.tbl); err != nil {
				return nil, err
			}
			if !t.oldKeyVal.IsNil() {
				if err := nc.Set(t.oldKeyVal, moelua.Nil()); err != nil {
					return nil, err
				}
			}
			if t.valid && newDoc.retain() {
				t.proxy.doc = newDoc
			} else {
				t.proxy.doc = nil
			}
			oldDoc.release()
		}
		return []moelua.Value{args[0]}, nil
	}); err != nil {
		return nil, err
	}

	return []moelua.Value{mod.Value()}, nil
}
