package sproto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/moelua/vm"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

const (
	maxGlobalSproto      = 16
	maxDeepLevel         = 64
	defaultEncodeBufSize = 2050      // Matches lsproto.c DEFAULT_BUFFER_SIZE
	encodeMaxSize        = 0x1000000 // Matches lsproto.c ENCODE_MAXSIZE (16 MiB)
	extKey               = "contrib.sproto.store"

	// Exact IEEE 754 float64 boundaries for lossless int64 conversion:
	// [-2^63, 2^63). Values >= maxInt64Float or < minInt64Float overflow int64.
	minInt64Float = -9223372036854775808.0
	maxInt64Float = 9223372036854775808.0
)

var errEncodeBufTooSmall = errors.New("sproto: encode buffer too small")

func bufOverflowErr(maxSize int, retryable bool) error {
	if retryable {
		return errEncodeBufTooSmall
	}
	return fmt.Errorf("object is too large (>%d)", maxSize)
}

func (t *Type) headerSize() int {
	maxn := t.MaxN
	if maxn == 0 && len(t.Fields) > 0 {
		maxn = len(t.Fields)
		last := -1
		for i := range t.Fields {
			if t.Fields[i].Tag > last+1 {
				maxn++
			}
			last = t.Fields[i].Tag
		}
	}
	return 2 + maxn*2
}

type nodeStore struct {
	mu          sync.RWMutex
	slots       [maxGlobalSproto]uint64
	typeToks    map[*Type]uint64
	schemaTypes map[uint64][]*Type
}

func newNodeStore() *nodeStore {
	return &nodeStore{
		typeToks:    make(map[*Type]uint64),
		schemaTypes: make(map[uint64][]*Type),
	}
}

func (st *nodeStore) typeToken(node *runtime.Node, schemaTok uint64, tp *Type) uint64 {
	st.mu.RLock()
	if tok, ok := st.typeToks[tp]; ok {
		st.mu.RUnlock()
		return tok
	}
	st.mu.RUnlock()

	st.mu.Lock()
	defer st.mu.Unlock()
	if tok, ok := st.typeToks[tp]; ok {
		return tok
	}
	tok := node.Objs().Put(runtime.KindSprotoObj, tp)
	st.typeToks[tp] = tok
	st.schemaTypes[schemaTok] = append(st.schemaTypes[schemaTok], tp)
	return tok
}

func (st *nodeStore) deleteSchema(node *runtime.Node, schemaTok uint64) {
	st.mu.Lock()
	for i := range st.slots {
		if st.slots[i] == schemaTok {
			st.slots[i] = 0
		}
	}
	types := st.schemaTypes[schemaTok]
	delete(st.schemaTypes, schemaTok)
	toks := make([]uint64, 0, len(types))
	for _, tp := range types {
		if tok, ok := st.typeToks[tp]; ok {
			toks = append(toks, tok)
			delete(st.typeToks, tp)
		}
	}
	st.mu.Unlock()

	for _, tok := range toks {
		node.Objs().Delete(runtime.KindSprotoObj, tok)
	}
	node.Objs().Delete(runtime.KindSprotoObj, schemaTok)
}

// New returns the sproto contrib (providing sproto.core, sproto, sprotoparser, sprotoloader).
func New() *contrib.Contrib {
	return contrib.New("sproto",
		contrib.WithInit(func(n *runtime.Node) (io.Closer, error) {
			n.SetExt(extKey, newNodeStore())
			return nil, nil
		}),
		contrib.WithFS(subFS),
		contrib.WithPreload("sproto.core", preloadSprotoCore),
		contrib.WithPreload("sprotoparser", preloadSprotoParser),
	)
}

func getStore(n *runtime.Node) (*nodeStore, error) {
	st, ok := n.Ext[*nodeStore](extKey)
	if !ok || st == nil {
		return nil, errors.New("sproto contrib not initialized on node")
	}
	return st, nil
}

func preloadSprotoCore(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	node := actor.Node()
	store, err := getStore(node)
	if err != nil {
		return nil, err
	}

	readBuf := func(st *moelua.State, args []moelua.Value, idx int) ([]byte, error) {
		if idx >= len(args) {
			return nil, errors.New("Need a string or userdata")
		}
		v := args[idx]
		if v.IsString() {
			raw := st.Raw()
			return []byte(raw.StringData(raw.AsString(v))), nil
		}
		if v.IsLightUD() {
			if idx+1 >= len(args) {
				return nil, errors.New("Need buffer size")
			}
			szVal, err := st.CheckInteger(args, idx+2)
			if err != nil {
				return nil, err
			}
			if szVal < 0 {
				return nil, errors.New("bad buffer size (non-negative integer expected)")
			}
			sz := int(szVal)
			tok, ok := runtime.ExtractToken(v)
			if !ok {
				return nil, errors.New("invalid lightuserdata buffer")
			}
			if tok == 0 {
				if sz > 0 {
					return nil, errors.New("null lightuserdata buffer with non-zero size")
				}
				return nil, nil
			}
			if b, ok := node.Msgs().Borrow(tok); ok {
				if sz > len(b) {
					return nil, fmt.Errorf("buffer size %d exceeds length %d", sz, len(b))
				}
				return b[:sz], nil
			}
			if b, _, ok := actor.Borrow().Read(tok); ok {
				if sz > len(b) {
					return nil, fmt.Errorf("buffer size %d exceeds length %d", sz, len(b))
				}
				return b[:sz], nil
			}
			if b, ok := node.Objs().BorrowReadOnly(tok); ok {
				if sz > len(b) {
					return nil, fmt.Errorf("buffer size %d exceeds length %d", sz, len(b))
				}
				return b[:sz], nil
			}
			return nil, errors.New("invalid lightuserdata buffer")
		}
		return nil, errors.New("Need a string or userdata")
	}

	rawInit := s.Raw()
	initMark := rawInit.PinTempMark()
	defer rawInit.UnpinTemp(initMark)

	tbl, err := s.NewTable(0, 12)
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

	if err := regFn("newproto", "sproto.newproto", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		bin, err := st.CheckString(args, 1)
		if err != nil {
			return nil, err
		}
		sc, err := ParseSchema([]byte(bin))
		if err != nil {
			return nil, nil
		}
		tok := node.Objs().Put(runtime.KindSprotoObj, sc)
		return []moelua.Value{runtime.LightUDToken(tok)}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("deleteproto", "sproto.deleteproto", func(_ *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("Need a sproto object")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok || tok == 0 {
			return nil, errors.New("Need a sproto object")
		}
		store.deleteSchema(node, tok)
		return nil, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("dumpproto", "sproto.dumpproto", func(_ *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("Need a sproto_type object")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok || tok == 0 {
			return nil, errors.New("Need a sproto_type object")
		}
		sc, ok := node.Objs().Get[*Schema](runtime.KindSprotoObj, tok)
		if !ok {
			return nil, errors.New("Need a sproto_type object")
		}
		_, _ = io.WriteString(node.Output(), sc.Dump())
		return nil, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("querytype", "sproto.querytype", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("querytype requires (sp, typename)")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok || tok == 0 {
			return nil, errors.New("Need a sproto object")
		}
		sc, ok := node.Objs().Get[*Schema](runtime.KindSprotoObj, tok)
		if !ok {
			return nil, errors.New("Need a sproto object")
		}
		name, err := st.CheckString(args, 2)
		if err != nil {
			return nil, err
		}
		name, _, _ = strings.Cut(name, "\x00")
		tp := sc.QueryType(name)
		if tp == nil {
			return nil, nil
		}
		tpTok := store.typeToken(node, tok, tp)
		return []moelua.Value{runtime.LightUDToken(tpTok)}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("protocol", "sproto.protocol", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("protocol requires (sp, tag_or_name)")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok || tok == 0 {
			return nil, errors.New("Need a sproto_type object")
		}
		sc, ok := node.Objs().Get[*Schema](runtime.KindSprotoObj, tok)
		if !ok {
			return nil, errors.New("Need a sproto_type object")
		}

		var proto *Protocol
		var first moelua.Value
		if args[1].IsNumber() {
			tagVal, _ := st.ToInteger(args[1])
			proto = sc.QueryProtocolByTag(int(tagVal))
			if proto == nil {
				return nil, nil
			}
			var err error
			first, err = st.NewString(proto.Name)
			if err != nil {
				return nil, err
			}
		} else {
			name, ok := st.ToString(args[1])
			if !ok {
				return nil, errors.New("Should be number or string")
			}
			name, _, _ = strings.Cut(name, "\x00")
			proto = sc.QueryProtocolByName(name)
			if proto == nil {
				return nil, nil
			}
			first = moelua.Int(int64(proto.Tag))
		}

		reqVal := moelua.Nil()
		if proto.Req != nil {
			reqTok := store.typeToken(node, tok, proto.Req)
			reqVal = runtime.LightUDToken(reqTok)
		}
		respVal := moelua.Nil()
		if proto.Resp != nil {
			respTok := store.typeToken(node, tok, proto.Resp)
			respVal = runtime.LightUDToken(respTok)
		} else if proto.Confirm {
			// CRITICAL: LightUDToken(0) is truthy in Lua, matching lua_pushlightuserdata(L, NULL)!
			respVal = runtime.LightUDToken(0)
		}
		return []moelua.Value{first, reqVal, respVal}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("saveproto", "sproto.saveproto", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("saveproto requires sproto pointer")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok {
			return nil, errors.New("invalid sproto pointer")
		}
		iv, err := st.OptInteger(args, 2, 0)
		if err != nil {
			return nil, err
		}
		idx := int(iv)
		if idx < 0 || idx >= maxGlobalSproto {
			return nil, fmt.Errorf("Invalid global slot index %d", idx)
		}
		store.mu.Lock()
		store.slots[idx] = tok
		store.mu.Unlock()
		return nil, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("loadproto", "sproto.loadproto", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		iv, err := st.OptInteger(args, 1, 0)
		if err != nil {
			return nil, err
		}
		idx := int(iv)
		if idx < 0 || idx >= maxGlobalSproto {
			return nil, fmt.Errorf("Invalid global slot index %d", idx)
		}
		store.mu.RLock()
		tok := store.slots[idx]
		store.mu.RUnlock()
		if tok == 0 {
			return nil, fmt.Errorf("nil sproto at index %d", idx)
		}
		return []moelua.Value{runtime.LightUDToken(tok)}, nil
	}); err != nil {
		return nil, err
	}

	// Per-sproto.core encode buffer capacity matching lsproto.c:13, 405-462
	// (DEFAULT_BUFFER_SIZE = 2050, 1.5x growth and full retry on overflow).
	encBufSize := defaultEncodeBufSize
	if err := regFn("encode", "sproto.encode", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("encode requires (type, table)")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok && !args[0].IsNil() {
			return nil, errors.New("invalid sproto_type")
		}
		if args[0].IsNil() || tok == 0 {
			// Response nil sentinel (LightUDToken(0)) or nil type
			if _, err := st.CheckType(args, 2, moelua.TypeNil); err != nil {
				return nil, err
			}
			empty, err := st.NewString("")
			if err != nil {
				return nil, err
			}
			return []moelua.Value{empty}, nil
		}
		tp, ok := node.Objs().Get[*Type](runtime.KindSprotoObj, tok)
		if !ok {
			return nil, errors.New("invalid sproto_type")
		}
		var encoded []byte
		for {
			var err error
			encoded, err = encodeTableWithCap(st, tp, args[1], 0, encBufSize, true)
			if errors.Is(err, errEncodeBufTooSmall) {
				if encBufSize >= encodeMaxSize {
					return nil, fmt.Errorf("object is too large (>%d)", encodeMaxSize)
				}
				nextSz := encBufSize + (encBufSize >> 1)
				if nextSz <= encBufSize {
					nextSz = encBufSize + 1
				}
				if nextSz > encodeMaxSize {
					nextSz = encodeMaxSize
				}
				encBufSize = nextSz
				continue
			}
			if err != nil {
				return nil, err
			}
			break
		}
		if len(encoded) > encodeMaxSize {
			return nil, fmt.Errorf("object is too large (>%d)", encodeMaxSize)
		}
		resStr, err := st.NewString(string(encoded))
		if err != nil {
			return nil, err
		}
		return []moelua.Value{resStr}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("decode", "sproto.decode", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("decode requires (type, buffer)")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok && !args[0].IsNil() {
			return nil, errors.New("invalid sproto_type")
		}
		if args[0].IsNil() || tok == 0 {
			return nil, nil
		}
		tp, ok := node.Objs().Get[*Type](runtime.KindSprotoObj, tok)
		if !ok {
			return nil, errors.New("invalid sproto_type")
		}
		buf, err := readBuf(st, args, 1)
		if err != nil {
			return nil, err
		}
		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)
		var targetVal moelua.Value
		if args[len(args)-1].IsTable() {
			targetVal = args[len(args)-1]
		} else {
			target, terr := st.NewTable(0, len(tp.Fields))
			if terr != nil {
				return nil, terr
			}
			targetVal = target.Value()
			if err := raw.PinTemp(targetVal); err != nil {
				return nil, err
			}
		}
		nread, _, err := decodeTable(st, raw, tp, buf, targetVal, -1, 0)
		if err != nil {
			var ferr *sprotoFormatError
			if errors.As(err, &ferr) {
				return nil, fmt.Errorf("decode error: %s", ferr.msg)
			}
			return nil, err
		}
		return []moelua.Value{targetVal, moelua.Int(int64(nread))}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("pack", "sproto.pack", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		buf, err := readBuf(st, args, 0)
		if err != nil {
			return nil, err
		}
		maxsz := (len(buf)+2047)/2048*2 + len(buf) + 2
		if maxsz > encodeMaxSize {
			return nil, fmt.Errorf("object is too large (>%d)", encodeMaxSize)
		}
		packed, err := st.NewString(string(Pack(buf)))
		if err != nil {
			return nil, err
		}
		return []moelua.Value{packed}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("unpack", "sproto.unpack", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		buf, err := readBuf(st, args, 0)
		if err != nil {
			return nil, err
		}
		out, err := unpackWithLimit(buf, encodeMaxSize)
		if err != nil {
			return nil, err
		}
		res, err := st.NewString(string(out))
		if err != nil {
			return nil, err
		}
		return []moelua.Value{res}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("default", "sproto.default", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("Need a sproto_type object")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok || tok == 0 {
			return nil, errors.New("Need a sproto_type object")
		}
		tp, ok := node.Objs().Get[*Type](runtime.KindSprotoObj, tok)
		if !ok {
			return nil, errors.New("Need a sproto_type object")
		}
		raw := st.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)

		out, err := st.NewTable(0, len(tp.Fields))
		if err != nil {
			return nil, err
		}
		if err := raw.PinTemp(out.Value()); err != nil {
			return nil, err
		}

		// Keep raw writes for default table construction (matching lsproto.c:853, 857).
		fieldMark := raw.PinTempMark()
		for i := range tp.Fields {
			f := &tp.Fields[i]
			baseType := f.Type &^ TypeArray
			defVal := func(inArray bool) (moelua.Value, error) {
				switch baseType {
				case TypeInteger:
					if f.Extra > 0 {
						return moelua.Float(0.0), nil
					}
					return moelua.Int(0), nil
				case TypeDouble:
					return moelua.Float(0.0), nil
				case TypeBoolean:
					return moelua.Bool(false), nil
				case TypeString:
					return st.NewString("")
				case TypeStruct:
					if inArray {
						return st.NewString(f.St.Name)
					}
					sub, err := st.NewTable(0, 1)
					if err != nil {
						return moelua.Nil(), err
					}
					if err := raw.PinTemp(sub.Value()); err != nil {
						return moelua.Nil(), err
					}
					nameVal, err := st.NewString(f.St.Name)
					if err != nil {
						return moelua.Nil(), err
					}
					if err := sub.SetString("__type", nameVal); err != nil {
						return moelua.Nil(), err
					}
					return sub.Value(), nil
				default:
					return moelua.Nil(), fmt.Errorf("Invalid type %d", baseType)
				}
			}
			if f.Type&TypeArray != 0 {
				arr, err := st.NewTable(0, 1)
				if err != nil {
					return nil, err
				}
				if err := raw.PinTemp(arr.Value()); err != nil {
					return nil, err
				}
				dv, err := defVal(true)
				if err != nil {
					return nil, err
				}
				if err := arr.SetString("__array", dv); err != nil {
					return nil, err
				}
				if err := out.SetString(f.Name, arr.Value()); err != nil {
					return nil, err
				}
			} else {
				dv, err := defVal(false)
				if err != nil {
					return nil, err
				}
				if err := out.SetString(f.Name, dv); err != nil {
					return nil, err
				}
			}
			raw.UnpinTemp(fieldMark)
		}
		return []moelua.Value{out.Value()}, nil
	}); err != nil {
		return nil, err
	}

	return []moelua.Value{tbl.Value()}, nil
}

// ---------- Lua <-> Sproto Encoder ----------

func appendLenStr(dst []byte, s string) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
	return append(dst, s...)
}

func encodeTable(s *moelua.State, tp *Type, tblVal moelua.Value, depth int) ([]byte, error) {
	return encodeTableLimit(s, tp, tblVal, depth, encodeMaxSize)
}

func encodeTableLimit(s *moelua.State, tp *Type, tblVal moelua.Value, depth, maxSize int) ([]byte, error) {
	return encodeTableWithCap(s, tp, tblVal, depth, maxSize, false)
}

func encodeTableWithCap(s *moelua.State, tp *Type, tblVal moelua.Value, depth, bufCap int, retryable bool) ([]byte, error) {
	if depth >= maxDeepLevel {
		return nil, errors.New("The table is too deep")
	}

	headerSz := tp.headerSize()
	if bufCap < headerSz {
		return nil, bufOverflowErr(bufCap, retryable)
	}
	rem := bufCap - headerSz

	raw := s.Raw()
	// Match lsproto.c:213-275 stack retention per struct frame:
	// - kept holds __pairs iterator slots across array fields in this struct
	//   (iter_func, iter_table, iter_key for normal arrays; iter_func, iter_table
	//   for map/keyed arrays), released when this struct finishes or raises.
	// - curArr is the single replaceable self->array_index slot, overwritten on
	//   every array field (including nil array fields, which drops the prior array).
	// - mapEntryVal is the lazily created self->map_entry table reused across all
	//   *KV() map fields in this struct frame until the struct finishes, raises, or retries.
	structMark := raw.PinTempMark()
	defer raw.UnpinTemp(structMark)

	var keptStack [16]moelua.Value
	kept := keptStack[:0]
	curArr := moelua.Nil()
	mapEntryVal := moelua.Nil()

	repinStructRoots := func(extra ...moelua.Value) error {
		raw.UnpinTemp(structMark)
		if len(kept) == 0 && curArr.IsNil() && mapEntryVal.IsNil() && len(extra) == 0 {
			return nil
		}
		var allStack [24]moelua.Value
		all := append(allStack[:0], kept...)
		if !curArr.IsNil() {
			all = append(all, curArr)
		}
		if !mapEntryVal.IsNil() {
			all = append(all, mapEntryVal)
		}
		all = append(all, extra...)
		return raw.PinTemp(all...)
	}

	var recStack [16]uint16
	records := recStack[:0]
	var dataStack [128]byte
	data := dataStack[:0]
	lastTag := -1

	appendRecord := func(tag int, val uint16) error {
		skip := tag - lastTag - 1
		if skip > 0 {
			enc := (skip-1)*2 + 1
			if enc > 0xffff {
				return errors.New("sproto: tag gap too large")
			}
			records = append(records, uint16(enc))
		}
		records = append(records, val)
		lastTag = tag
		return nil
	}

	for i := range tp.Fields {
		f := &tp.Fields[i]
		if f.Type&TypeArray != 0 {
			// Match sproto.c:890, 772, 862: check array length header & first slot before callback.
			if rem < 4 {
				return nil, bufOverflowErr(bufCap, retryable)
			}
			arrRem := rem - 4
			baseType := f.Type &^ TypeArray
			switch baseType {
			case TypeInteger, TypeDouble:
				if arrRem < 1 {
					return nil, bufOverflowErr(bufCap, retryable)
				}
			case TypeString, TypeStruct:
				if arrRem < 4 {
					return nil, bufOverflowErr(bufCap, retryable)
				}
			}

			fv, err := s.GetField(tblVal, f.Name)
			if err != nil {
				return nil, err
			}
			// Always overwrite self->array_index on array fields (even when nil),
			// dropping any prior array while preserving earlier __pairs iterators.
			curArr = fv
			if err := repinStructRoots(); err != nil {
				return nil, err
			}
			if fv.IsNil() {
				continue
			}
			arrBytes, err := encodeArrayField(s, raw, tp, f, fv, depth, arrRem, bufCap, retryable, &kept, &mapEntryVal, repinStructRoots)
			if err != nil {
				return nil, err
			}
			if err := appendRecord(f.Tag, 0); err != nil {
				return nil, err
			}
			data = appendLenBytes(data, arrBytes)
			rem -= 4 + len(arrBytes)
			continue
		}

		// Match sproto.c:738: check 4-byte length prefix before invoking callback for string/struct.
		if (f.Type == TypeString || f.Type == TypeStruct) && rem < 4 {
			return nil, bufOverflowErr(bufCap, retryable)
		}

		fv, err := s.GetField(tblVal, f.Name)
		if err != nil {
			return nil, err
		}
		if fv.IsNil() {
			continue
		}

		switch f.Type {
		case TypeInteger:
			v, err := luaToSprotoInt(s, tp, f, fv)
			if err != nil {
				return nil, err
			}
			vh := v >> 31
			if vh == 0 || vh == -1 {
				u32 := uint32(v)
				if u32 < 0x7fff {
					if err := appendRecord(f.Tag, uint16((u32+1)*2)); err != nil {
						return nil, err
					}
				} else {
					if rem < 8 {
						return nil, bufOverflowErr(bufCap, retryable)
					}
					if err := appendRecord(f.Tag, 0); err != nil {
						return nil, err
					}
					data = binary.LittleEndian.AppendUint32(data, 4)
					data = binary.LittleEndian.AppendUint32(data, u32)
					rem -= 8
				}
			} else {
				if rem < 12 {
					return nil, bufOverflowErr(bufCap, retryable)
				}
				if err := appendRecord(f.Tag, 0); err != nil {
					return nil, err
				}
				data = binary.LittleEndian.AppendUint32(data, 8)
				data = binary.LittleEndian.AppendUint64(data, uint64(v))
				rem -= 12
			}

		case TypeDouble:
			// Match lsproto.c:315-320: lua_tonumber converts numeric strings and
			// defaults non-numeric values to 0.0 without raising an error.
			f64, _ := s.ToNumber(fv)
			if rem < 12 {
				return nil, bufOverflowErr(bufCap, retryable)
			}
			if err := appendRecord(f.Tag, 0); err != nil {
				return nil, err
			}
			data = binary.LittleEndian.AppendUint32(data, 8)
			data = binary.LittleEndian.AppendUint64(data, math.Float64bits(f64))
			rem -= 12

		case TypeBoolean:
			if !fv.IsBool() {
				return nil, fmt.Errorf("%s.%s[0] is not a boolean (Is a %s)", tp.Name, f.Name, fv.TypeName())
			}
			b := uint16(0)
			if fv.IsTrue() {
				b = 1
			}
			if err := appendRecord(f.Tag, (b+1)*2); err != nil {
				return nil, err
			}

		case TypeString:
			if !fv.IsString() {
				return nil, fmt.Errorf("%s.%s[0] is not a string (Is a %s)", tp.Name, f.Name, fv.TypeName())
			}
			str := raw.StringData(raw.AsString(fv))
			if len(str) > rem-4 {
				return nil, bufOverflowErr(bufCap, retryable)
			}
			if err := appendRecord(f.Tag, 0); err != nil {
				return nil, err
			}
			data = appendLenStr(data, str)
			rem -= 4 + len(str)

		case TypeStruct:
			mark := raw.PinTempMark()
			if fv.IsGCObject() {
				if err := raw.PinTemp(fv); err != nil {
					raw.UnpinTemp(mark)
					return nil, err
				}
			}
			sub, err := encodeTableWithCap(s, f.St, fv, depth+1, rem-4, retryable)
			raw.UnpinTemp(mark)
			if err != nil {
				return nil, err
			}
			if err := appendRecord(f.Tag, 0); err != nil {
				return nil, err
			}
			data = appendLenBytes(data, sub)
			rem -= 4 + len(sub)
		}
	}

	if len(records) > 0xffff {
		return nil, errors.New("sproto: too many fields")
	}
	totalLen := 2 + len(records)*2 + len(data)
	if totalLen > bufCap {
		return nil, bufOverflowErr(bufCap, retryable)
	}
	out := make([]byte, 0, totalLen)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(records)))
	for _, r := range records {
		out = binary.LittleEndian.AppendUint16(out, r)
	}
	out = append(out, data...)
	return out, nil
}

func luaToSprotoInt(s *moelua.State, tp *Type, f *Field, v moelua.Value) (int64, error) {
	if f.Extra > 0 {
		// Match lsproto.c:291-296: decimal integer(n) uses lua_tonumber (defaulting
		// non-numeric values to 0.0) and llround (math.Round), preserving int64 overflow checks.
		num, _ := s.ToNumber(v)
		scaled := math.Round(num * float64(f.Extra))
		if math.IsNaN(scaled) || scaled < minInt64Float || scaled >= maxInt64Float {
			return 0, fmt.Errorf("%s.%s is out of integer range", tp.Name, f.Name)
		}
		return int64(scaled), nil
	}
	if iv, ok := s.ToInteger(v); ok {
		return iv, nil
	}
	return 0, fmt.Errorf("%s.%s is not an integer (Is a %s)", tp.Name, f.Name, v.TypeName())
}

func forEachMapEntry(
	s *moelua.State,
	arrVal moelua.Value,
	stopOnNilVal bool,
	kept *[]moelua.Value,
	repin func(extra ...moelua.Value) error,
	fn func(k, v moelua.Value) error,
) error {
	if pairsFn := s.GetMetafield(arrVal, "__pairs"); !pairsFn.IsNil() {
		if err := repin(pairsFn); err != nil {
			return err
		}
		iterRes, err := s.Call(pairsFn, arrVal)
		if err != nil {
			return err
		}
		// Explicitly initialize all 3 slots to Lua nil (Go zero value is Int(0)),
		// matching lsproto.c:237-259 where lua_call(..., 3) pads omitted returns with nil.
		iterFn, stVal, ctrl := moelua.Nil(), moelua.Nil(), moelua.Nil()
		if len(iterRes) > 0 {
			iterFn = iterRes[0]
		}
		if len(iterRes) > 1 {
			stVal = iterRes[1]
		}
		if len(iterRes) > 2 {
			ctrl = iterRes[2]
		}
		// Match lsproto.c:254-275: retain iter_func and iter_table for the struct
		// scope, while iter_key is replaced on each step and cleared at loop end.
		*kept = append(*kept, iterFn, stVal)
		if err := repin(ctrl); err != nil {
			return err
		}
		for {
			kv, err := s.Call(iterFn, stVal, ctrl)
			if err != nil {
				return err
			}
			if len(kv) == 0 || kv[0].IsNil() {
				if err := repin(); err != nil {
					return err
				}
				break
			}
			k := kv[0]
			v := moelua.Nil()
			if len(kv) > 1 {
				v = kv[1]
			}
			// Match lsproto.c:268-270, 384-387: for keyed struct arrays (*KV(k)),
			// a non-nil key with nil value stores k into self->iter_key (kept rooted
			// for the enclosing struct) and terminates the array immediately.
			if stopOnNilVal && v.IsNil() {
				*kept = append(*kept, k)
				if err := repin(); err != nil {
					return err
				}
				break
			}
			if err := repin(k, v); err != nil {
				return err
			}
			if err := fn(k, v); err != nil {
				return err
			}
			ctrl = k
			if err := repin(ctrl); err != nil {
				return err
			}
		}
		return nil
	}
	if !arrVal.IsTable() {
		return fmt.Errorf("expected table, got %s", arrVal.TypeName())
	}
	// Table.ForEach already pins the table and current (k, v) across fn.
	return s.TableOf(arrVal).ForEach(fn)
}

func encodeArrayField(
	s *moelua.State,
	raw *vm.State,
	tp *Type,
	f *Field,
	arrVal moelua.Value,
	depth, arrRem, maxSize int,
	retryable bool,
	kept *[]moelua.Value,
	mapEntryVal *moelua.Value,
	repin func(extra ...moelua.Value) error,
) ([]byte, error) {
	baseType := f.Type &^ TypeArray

	// Indexed map or *Struct(key)
	if f.Key >= 0 && baseType == TypeStruct {
		var out []byte
		if f.Map {
			if len(f.St.Fields) < 2 {
				return nil, fmt.Errorf("sproto: invalid map struct %s", f.St.Name)
			}
			kName := f.St.Fields[0].Name
			vName := f.St.Fields[1].Name

			// Match lsproto.c:228-235: lazily allocate one self->map_entry table per
			// struct frame and keep it rooted until the enclosing struct finishes.
			if mapEntryVal.IsNil() {
				tmp, err := s.NewTable(0, 2)
				if err != nil {
					return nil, err
				}
				*mapEntryVal = tmp.Value()
				if err := repin(); err != nil {
					return nil, err
				}
			}
			tmpVal := *mapEntryVal
			if err := forEachMapEntry(s, arrVal, false, kept, repin, func(k, v moelua.Value) error {
				// Match lsproto.c:264-265: write value field first, then key field.
				if err := s.SetField(tmpVal, vName, v); err != nil {
					return err
				}
				if err := s.SetField(tmpVal, kName, k); err != nil {
					return err
				}
				sub, err := encodeTableWithCap(s, f.St, tmpVal, depth+1, arrRem-4, retryable)
				if err != nil {
					return err
				}
				out = appendLenBytes(out, sub)
				arrRem -= 4 + len(sub)
				// Match sproto.c:862 encode_array_object: check 4-byte length prefix
				// BEFORE advancing to the next (including terminating nil) iteration.
				if arrRem < 4 {
					return bufOverflowErr(maxSize, retryable)
				}
				return nil
			}); err != nil {
				return nil, err
			}
		} else {
			if err := forEachMapEntry(s, arrVal, true, kept, repin, func(_, v moelua.Value) error {
				sub, err := encodeTableWithCap(s, f.St, v, depth+1, arrRem-4, retryable)
				if err != nil {
					return err
				}
				out = appendLenBytes(out, sub)
				arrRem -= 4 + len(sub)
				// Match sproto.c:862 encode_array_object: check 4-byte length prefix
				// BEFORE advancing to the next (including terminating nil) iteration.
				if arrRem < 4 {
					return bufOverflowErr(maxSize, retryable)
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		return out, nil
	}

	// Match lsproto.c:237-252: invoke __pairs once on normal arrays and keep its
	// first 3 return values (iter_func, iter_table, iter_key) rooted in the caller's
	// struct encoding scope while reading sequential indices 1..N via GetIndex.
	// Without __pairs, only Lua tables are accepted (matching lsproto.c:244-246).
	if pairsFn := s.GetMetafield(arrVal, "__pairs"); !pairsFn.IsNil() {
		if err := repin(pairsFn); err != nil {
			return nil, err
		}
		iterRes, err := s.Call(pairsFn, arrVal)
		if err != nil {
			return nil, err
		}
		nKeep := len(iterRes)
		if nKeep > 3 {
			nKeep = 3
		}
		*kept = append(*kept, iterRes[:nKeep]...)
		if err := repin(); err != nil {
			return nil, err
		}
	} else if !arrVal.IsTable() {
		return nil, fmt.Errorf("%s.%s(1) should be a table or an userdata with metamethods (Is a %s)", tp.Name, f.Name, arrVal.TypeName())
	}

	switch baseType {
	case TypeInteger:
		arrRem-- // 1-byte intlen prefix (already validated >= 1)
		var valStack [16]int64
		vals := valStack[:0]
		intlen := 4
		for i := int64(1); ; i++ {
			elem, err := s.GetIndex(arrVal, i)
			if err != nil {
				return nil, err
			}
			if elem.IsNil() {
				break
			}
			iv, err := luaToSprotoInt(s, tp, f, elem)
			if err != nil {
				return nil, err
			}
			// Match sproto.c:801, 817-823: reserve SIZEOF_INT64 and account for 32->64 expansion.
			if arrRem < 8 {
				return nil, bufOverflowErr(maxSize, retryable)
			}
			vh := iv >> 31
			if vh != 0 && vh != -1 && intlen == 4 {
				arrRem -= len(vals) * 4
				if arrRem < 8 {
					return nil, bufOverflowErr(maxSize, retryable)
				}
				intlen = 8
			}
			vals = append(vals, iv)
			arrRem -= intlen
		}
		if len(vals) == 0 {
			return nil, nil
		}
		if intlen == 8 {
			out := make([]byte, 0, 1+len(vals)*8)
			out = append(out, 8)
			for _, iv := range vals {
				out = binary.LittleEndian.AppendUint64(out, uint64(iv))
			}
			return out, nil
		}
		out := make([]byte, 0, 1+len(vals)*4)
		out = append(out, 4)
		for _, iv := range vals {
			out = binary.LittleEndian.AppendUint32(out, uint32(iv))
		}
		return out, nil

	case TypeDouble:
		arrRem-- // 1-byte intlen prefix (already validated >= 1)
		var valStack [16]float64
		vals := valStack[:0]
		for i := int64(1); ; i++ {
			elem, err := s.GetIndex(arrVal, i)
			if err != nil {
				return nil, err
			}
			if elem.IsNil() {
				break
			}
			if arrRem < 8 {
				return nil, bufOverflowErr(maxSize, retryable)
			}
			// Match lsproto.c:315-320: lua_tonumber defaults non-numeric values to 0.0.
			f64, _ := s.ToNumber(elem)
			vals = append(vals, f64)
			arrRem -= 8
		}
		if len(vals) == 0 {
			return nil, nil
		}
		out := make([]byte, 0, 1+len(vals)*8)
		out = append(out, 8)
		for _, fv := range vals {
			out = binary.LittleEndian.AppendUint64(out, math.Float64bits(fv))
		}
		return out, nil

	case TypeBoolean:
		var out []byte
		for i := int64(1); ; i++ {
			elem, err := s.GetIndex(arrVal, i)
			if err != nil {
				return nil, err
			}
			if elem.IsNil() {
				break
			}
			if !elem.IsBool() {
				return nil, fmt.Errorf("%s.%s[%d] is not a boolean", tp.Name, f.Name, i)
			}
			if arrRem < 1 {
				return nil, bufOverflowErr(maxSize, retryable)
			}
			if elem.IsTrue() {
				out = append(out, 1)
			} else {
				out = append(out, 0)
			}
			arrRem--
		}
		return out, nil

	case TypeString:
		var out []byte
		for i := int64(1); ; i++ {
			if arrRem < 4 {
				return nil, bufOverflowErr(maxSize, retryable)
			}
			elem, err := s.GetIndex(arrVal, i)
			if err != nil {
				return nil, err
			}
			if elem.IsNil() {
				break
			}
			if !elem.IsString() {
				return nil, fmt.Errorf("%s.%s[%d] is not a string", tp.Name, f.Name, i)
			}
			str := raw.StringData(raw.AsString(elem))
			if len(str) > arrRem-4 {
				return nil, bufOverflowErr(maxSize, retryable)
			}
			out = appendLenStr(out, str)
			arrRem -= 4 + len(str)
		}
		return out, nil

	case TypeStruct:
		var out []byte
		for i := int64(1); ; i++ {
			if arrRem < 4 {
				return nil, bufOverflowErr(maxSize, retryable)
			}
			elem, err := s.GetIndex(arrVal, i)
			if err != nil {
				return nil, err
			}
			if elem.IsNil() {
				break
			}
			mark := raw.PinTempMark()
			if elem.IsGCObject() {
				if err := raw.PinTemp(elem); err != nil {
					raw.UnpinTemp(mark)
					return nil, err
				}
			}
			sub, err := encodeTableWithCap(s, f.St, elem, depth+1, arrRem-4, retryable)
			raw.UnpinTemp(mark)
			if err != nil {
				return nil, err
			}
			out = appendLenBytes(out, sub)
			arrRem -= 4 + len(sub)
		}
		return out, nil
	}
	return nil, fmt.Errorf("invalid sproto array type %d", baseType)
}

// ---------- Sproto -> Lua Decoder ----------

// sprotoFormatError distinguishes malformed binary wire payloads (wrapped as
// "decode error: ..." in sproto.decode matching lsproto.c:658) from Lua/VM/OOM
// errors and metamethod exceptions (returned directly unwrapped).
type sprotoFormatError struct {
	msg string
}

func (e *sprotoFormatError) Error() string { return e.msg }

func decodeTable(s *moelua.State, raw *vm.State, tp *Type, data []byte, targetVal moelua.Value, mainindexTag int, depth int) (int, moelua.Value, error) {
	if depth >= maxDeepLevel {
		return 0, moelua.Nil(), errors.New("The table is too deep")
	}
	if len(data) < 2 {
		return 0, moelua.Nil(), &sprotoFormatError{msg: "truncated sproto header"}
	}
	fn := int(binary.LittleEndian.Uint16(data[0:2]))
	hdrEnd := 2 + fn*2
	if len(data) < hdrEnd {
		return 0, moelua.Nil(), &sprotoFormatError{msg: "truncated sproto field headers"}
	}
	pos := hdrEnd
	tag := -1
	mainKeyVal := moelua.Nil()
	lastArrVal := moelua.Nil()
	mapEntryVal := moelua.Nil()

	// Match lsproto.c:483-570: keep self->array_index (lastArrVal) and the lazily
	// created self->map_entry (mapEntryVal) rooted for the enclosing struct frame;
	// lastArrVal is replaced AFTER s.SetField on the next array field, and both
	// release when decodeTable returns or errors.
	outerMark := raw.PinTempMark()
	defer raw.UnpinTemp(outerMark)
	repinDecodeRoots := func(extra ...moelua.Value) error {
		raw.UnpinTemp(outerMark)
		var allStack [8]moelua.Value
		all := allStack[:0]
		if !mainKeyVal.IsNil() {
			all = append(all, mainKeyVal)
		}
		if !lastArrVal.IsNil() {
			all = append(all, lastArrVal)
		}
		if !mapEntryVal.IsNil() {
			all = append(all, mapEntryVal)
		}
		all = append(all, extra...)
		if len(all) == 0 {
			return nil
		}
		return raw.PinTemp(all...)
	}

	for i := 0; i < fn; i++ {
		val := int(binary.LittleEndian.Uint16(data[2+i*2 : 4+i*2]))
		tag++
		if val&1 != 0 {
			tag += val / 2
			continue
		}
		val = val/2 - 1
		var fieldData []byte
		if val < 0 {
			if pos+4 > len(data) {
				return 0, moelua.Nil(), &sprotoFormatError{msg: "truncated field length"}
			}
			dsz := uint64(binary.LittleEndian.Uint32(data[pos : pos+4]))
			if dsz > uint64(len(data)-(pos+4)) {
				return 0, moelua.Nil(), &sprotoFormatError{msg: "truncated field body"}
			}
			fieldData = data[pos+4 : pos+4+int(dsz)]
			pos += 4 + int(dsz)
		}
		f := tp.findTag(tag)
		if f == nil {
			continue
		}

		if val < 0 && f.Type&TypeArray != 0 {
			nseq := 0
			if len(fieldData) > 0 && f.Key < 0 {
				nseq = 4
			}
			arr, err := s.NewTable(nseq, 0)
			if err != nil {
				return 0, moelua.Nil(), err
			}
			arrVal := arr.Value()
			// Pin arrVal alongside previous lastArrVal during s.SetField, then
			// replace self->array_index (lastArrVal = arrVal), matching lsproto.c:488-499.
			if err := repinDecodeRoots(arrVal); err != nil {
				return 0, moelua.Nil(), err
			}
			if err := s.SetField(targetVal, f.Name, arrVal); err != nil {
				return 0, moelua.Nil(), err
			}
			lastArrVal = arrVal
			if err := repinDecodeRoots(); err != nil {
				return 0, moelua.Nil(), err
			}
			if err := decodeArrayInto(s, raw, f, fieldData, arrVal, &mapEntryVal, repinDecodeRoots, depth); err != nil {
				return 0, moelua.Nil(), err
			}
			continue
		}

		fieldMark := raw.PinTempMark()
		var decodedVal moelua.Value
		if val < 0 {
			switch f.Type {
			case TypeInteger:
				var iv int64
				if len(fieldData) == 4 {
					iv = expandSign64(binary.LittleEndian.Uint32(fieldData))
				} else if len(fieldData) == 8 {
					iv = int64(binary.LittleEndian.Uint64(fieldData))
				} else {
					raw.UnpinTemp(fieldMark)
					return 0, moelua.Nil(), &sprotoFormatError{msg: "invalid integer length"}
				}
				if f.Extra > 0 {
					decodedVal = moelua.Float(float64(iv) / float64(f.Extra))
				} else {
					decodedVal = moelua.Int(iv)
				}
			case TypeDouble:
				if len(fieldData) != 8 {
					raw.UnpinTemp(fieldMark)
					return 0, moelua.Nil(), &sprotoFormatError{msg: "invalid double length"}
				}
				decodedVal = moelua.Float(math.Float64frombits(binary.LittleEndian.Uint64(fieldData)))
			case TypeString:
				sv, err := s.NewString(string(fieldData))
				if err != nil {
					raw.UnpinTemp(fieldMark)
					return 0, moelua.Nil(), err
				}
				decodedVal = sv
			case TypeStruct:
				sub, err := s.NewTable(0, len(f.St.Fields))
				if err != nil {
					raw.UnpinTemp(fieldMark)
					return 0, moelua.Nil(), err
				}
				subVal := sub.Value()
				if err := raw.PinTemp(subVal); err != nil {
					raw.UnpinTemp(fieldMark)
					return 0, moelua.Nil(), err
				}
				nread, _, err := decodeTable(s, raw, f.St, fieldData, subVal, -1, depth+1)
				if err != nil {
					raw.UnpinTemp(fieldMark)
					return 0, moelua.Nil(), err
				}
				if nread != len(fieldData) {
					raw.UnpinTemp(fieldMark)
					return 0, moelua.Nil(), &sprotoFormatError{msg: "invalid nested struct"}
				}
				decodedVal = subVal
			default:
				raw.UnpinTemp(fieldMark)
				return 0, moelua.Nil(), &sprotoFormatError{msg: "invalid field type"}
			}
		} else {
			switch f.Type {
			case TypeInteger:
				if f.Extra > 0 {
					decodedVal = moelua.Float(float64(val) / float64(f.Extra))
				} else {
					decodedVal = moelua.Int(int64(val))
				}
			case TypeBoolean:
				decodedVal = moelua.Bool(val != 0)
			default:
				raw.UnpinTemp(fieldMark)
				return 0, moelua.Nil(), &sprotoFormatError{msg: "inline value for non-int/bool field"}
			}
		}

		// Match lsproto.c:599-605: capture mainindex tag value and write via State.SetField.
		keepForMainKey := mainindexTag >= 0 && f.Tag == mainindexTag
		if decodedVal.IsGCObject() {
			if err := raw.PinTemp(decodedVal); err != nil {
				raw.UnpinTemp(fieldMark)
				return 0, moelua.Nil(), err
			}
		}
		if err := s.SetField(targetVal, f.Name, decodedVal); err != nil {
			raw.UnpinTemp(fieldMark)
			return 0, moelua.Nil(), err
		}
		if keepForMainKey {
			mainKeyVal = decodedVal
			if err := repinDecodeRoots(); err != nil {
				return 0, moelua.Nil(), err
			}
		} else {
			raw.UnpinTemp(fieldMark)
		}
	}
	return pos, mainKeyVal, nil
}

func decodeArrayInto(
	s *moelua.State,
	raw *vm.State,
	f *Field,
	bodyRaw []byte,
	arrVal moelua.Value,
	mapEntryVal *moelua.Value,
	repinDecode func(extra ...moelua.Value) error,
	depth int,
) error {
	if len(bodyRaw) == 0 {
		return nil
	}
	baseType := f.Type &^ TypeArray
	switch baseType {
	case TypeInteger, TypeDouble:
		if len(bodyRaw) == 1 {
			return nil
		}
		elemLen := int(bodyRaw[0])
		body := bodyRaw[1:]
		if elemLen == 4 {
			if len(body)%4 != 0 {
				return &sprotoFormatError{msg: "invalid int32 array length"}
			}
			for i := 0; i < len(body)/4; i++ {
				iv := expandSign64(binary.LittleEndian.Uint32(body[i*4 : i*4+4]))
				var v moelua.Value
				if baseType == TypeInteger && f.Extra > 0 {
					v = moelua.Float(float64(iv) / float64(f.Extra))
				} else {
					v = moelua.Int(iv)
				}
				if err := s.SetIndex(arrVal, int64(i+1), v); err != nil {
					return err
				}
			}
		} else if elemLen == 8 {
			if len(body)%8 != 0 {
				return &sprotoFormatError{msg: "invalid int64 array length"}
			}
			for i := 0; i < len(body)/8; i++ {
				u64 := binary.LittleEndian.Uint64(body[i*8 : i*8+8])
				var v moelua.Value
				if baseType == TypeDouble {
					v = moelua.Float(math.Float64frombits(u64))
				} else if f.Extra > 0 {
					v = moelua.Float(float64(int64(u64)) / float64(f.Extra))
				} else {
					v = moelua.Int(int64(u64))
				}
				if err := s.SetIndex(arrVal, int64(i+1), v); err != nil {
					return err
				}
			}
		} else {
			return &sprotoFormatError{msg: "invalid integer array element size"}
		}
		return nil

	case TypeBoolean:
		for i, b := range bodyRaw {
			if err := s.SetIndex(arrVal, int64(i+1), moelua.Bool(b != 0)); err != nil {
				return err
			}
		}
		return nil

	case TypeString:
		pos := 0
		idx := int64(1)
		for pos < len(bodyRaw) {
			if pos+4 > len(bodyRaw) {
				return &sprotoFormatError{msg: "truncated string array"}
			}
			slen := uint64(binary.LittleEndian.Uint32(bodyRaw[pos : pos+4]))
			pos += 4
			if slen > uint64(len(bodyRaw)-pos) {
				return &sprotoFormatError{msg: "truncated string element"}
			}
			sv, err := s.NewString(string(bodyRaw[pos : pos+int(slen)]))
			if err != nil {
				return err
			}
			sm := raw.PinTempMark()
			if err := raw.PinTemp(sv); err != nil {
				raw.UnpinTemp(sm)
				return err
			}
			err = s.SetIndex(arrVal, idx, sv)
			raw.UnpinTemp(sm)
			if err != nil {
				return err
			}
			pos += int(slen)
			idx++
		}
		return nil

	case TypeStruct:
		pos := 0
		idx := int64(1)
		var (
			kName string
			vName string
		)
		if f.Key >= 0 && f.Map {
			if len(f.St.Fields) < 2 {
				return &sprotoFormatError{msg: fmt.Sprintf("invalid map struct in [%s]", f.Name)}
			}
			kName = f.St.Fields[0].Name
			vName = f.St.Fields[1].Name
		}
		for pos < len(bodyRaw) {
			if pos+4 > len(bodyRaw) {
				return &sprotoFormatError{msg: "truncated struct array"}
			}
			slen := uint64(binary.LittleEndian.Uint32(bodyRaw[pos : pos+4]))
			pos += 4
			if slen > uint64(len(bodyRaw)-pos) {
				return &sprotoFormatError{msg: "truncated struct element"}
			}
			elemBytes := bodyRaw[pos : pos+int(slen)]
			pos += int(slen)

			if f.Key >= 0 && f.Map {
				// Match lsproto.c:535-570: lazily create and reuse one self->map_entry
				// table per struct frame across all map fields, clearing kName/vName
				// before decoding each subsequent wire entry so malformed missing fields
				// error instead of inheriting prior entry values.
				if mapEntryVal.IsNil() {
					me, err := s.NewTable(0, 2)
					if err != nil {
						return err
					}
					*mapEntryVal = me.Value()
					if err := repinDecode(); err != nil {
						return err
					}
				} else {
					me := s.TableOf(*mapEntryVal)
					if err := me.SetString(kName, moelua.Nil()); err != nil {
						return err
					}
					if err := me.SetString(vName, moelua.Nil()); err != nil {
						return err
					}
				}
				meVal := *mapEntryVal
				sm := raw.PinTempMark()
				nread, _, err := decodeTable(s, raw, f.St, elemBytes, meVal, f.Key, depth+1)
				if err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				if nread != len(elemBytes) {
					raw.UnpinTemp(sm)
					return &sprotoFormatError{msg: "invalid struct array element"}
				}
				kv, err := s.GetField(meVal, kName)
				if err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				if kv.IsNil() {
					raw.UnpinTemp(sm)
					return fmt.Errorf("Can't find key field in [%s]", f.Name)
				}
				vv, err := s.GetField(meVal, vName)
				if err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				if vv.IsNil() {
					raw.UnpinTemp(sm)
					return fmt.Errorf("Can't find value field in [%s]", f.Name)
				}
				if kv.IsGCObject() || vv.IsGCObject() {
					if err := raw.PinTemp(kv, vv); err != nil {
						raw.UnpinTemp(sm)
						return err
					}
				}
				err = s.SetTable(arrVal, kv, vv)
				raw.UnpinTemp(sm)
				if err != nil {
					return err
				}
			} else if f.Key >= 0 {
				// Match lsproto.c:550-579: capture mainindex tag while decoding and backfill via SetTable.
				sm := raw.PinTempMark()
				sub, err := s.NewTable(0, len(f.St.Fields))
				if err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				subVal := sub.Value()
				if err := raw.PinTemp(subVal); err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				nread, mainKeyVal, err := decodeTable(s, raw, f.St, elemBytes, subVal, f.Key, depth+1)
				if err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				if nread != len(elemBytes) {
					raw.UnpinTemp(sm)
					return &sprotoFormatError{msg: "invalid struct array element"}
				}
				if mainKeyVal.IsNil() {
					raw.UnpinTemp(sm)
					return fmt.Errorf("Can't find main index (tag=%d) in [%s]", f.Key, f.Name)
				}
				if mainKeyVal.IsGCObject() {
					if err := raw.PinTemp(mainKeyVal); err != nil {
						raw.UnpinTemp(sm)
						return err
					}
				}
				err = s.SetTable(arrVal, mainKeyVal, subVal)
				raw.UnpinTemp(sm)
				if err != nil {
					return err
				}
			} else {
				sm := raw.PinTempMark()
				sub, err := s.NewTable(0, len(f.St.Fields))
				if err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				subVal := sub.Value()
				if err := raw.PinTemp(subVal); err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				nread, _, err := decodeTable(s, raw, f.St, elemBytes, subVal, -1, depth+1)
				if err != nil {
					raw.UnpinTemp(sm)
					return err
				}
				if nread != len(elemBytes) {
					raw.UnpinTemp(sm)
					return &sprotoFormatError{msg: "invalid struct array element"}
				}
				err = s.SetIndex(arrVal, idx, subVal)
				raw.UnpinTemp(sm)
				if err != nil {
					return err
				}
			}
			idx++
		}
		return nil
	}
	return &sprotoFormatError{msg: "invalid array element type"}
}
