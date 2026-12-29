package share

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

type mcPackage struct {
	ref     atomic.Int32
	data    []byte
	readTok uint64
	size    uint32
	pkgTok  uint64
}

func (p *mcPackage) ReadOnlyBytes() []byte {
	return p.data
}

func releaseMulticastPkg(node *runtime.Node, pkgTok uint64, strict bool) error {
	pkg, ok := node.Objs().Get[*mcPackage](runtime.KindMulticastPkg, pkgTok)
	if !ok {
		if strict {
			return errors.New("Invalid multicast package reference -1")
		}
		return nil
	}
	rem := pkg.ref.Add(-1)
	if rem == 0 {
		node.Objs().Delete(runtime.KindMulticastPkg, pkgTok)
		if pkg.readTok != 0 {
			node.Objs().Delete(runtime.KindMulticastBuf, pkg.readTok)
		}
	} else if rem < 0 {
		node.Objs().Delete(runtime.KindMulticastPkg, pkgTok)
		if pkg.readTok != 0 {
			node.Objs().Delete(runtime.KindMulticastBuf, pkg.readTok)
		}
		return fmt.Errorf("Invalid multicast package reference %d", rem)
	}
	return nil
}

func initMulticastNode(node *runtime.Node) (io.Closer, error) {
	node.RegisterDropHandler(runtime.PTypeMulticast, func(msg *runtime.Message) {
		if len(msg.Data) != 8 {
			return
		}
		pkgTok := binary.LittleEndian.Uint64(msg.Data)
		kind, _, _ := runtime.SplitToken(pkgTok)
		if kind != runtime.KindMulticastPkg {
			return
		}
		_ = releaseMulticastPkg(node, pkgTok, false)
	})
	return nil, nil
}

func preloadMulticastCore(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	node := actor.Node()

	makeBox := func(data []byte, sz uint32, hasBuf bool) ([]moelua.Value, error) {
		pkg := &mcPackage{
			data: data,
			size: sz,
		}
		if hasBuf {
			// Register a read-only KindMulticastBuf token so subscribers can read
			// via borrow readers (unpack/tostring/sproto) without being able to
			// steal, free, or drop the shared payload via mc.pack/sd.drop/trash.
			pkg.readTok = node.Objs().Put(runtime.KindMulticastBuf, pkg)
		}
		pkgTok := node.Objs().Put(runtime.KindMulticastPkg, pkg)
		pkg.pkgTok = pkgTok

		// 8-byte box storing LittleEndian(pkgTok) so multicastd.lua can call
		// skynet.tostring(pack, 8) and redirect the 8-byte string verbatim.
		box := make([]byte, 8)
		binary.LittleEndian.PutUint64(box, pkgTok)
		boxTok := node.Msgs().Alloc(box)
		return []moelua.Value{runtime.LightUDToken(boxTok), moelua.Int(8)}, nil
	}

	readBoxBytes := func(st *moelua.State, v moelua.Value, take bool) ([]byte, error) {
		tok, ok := runtime.ExtractToken(v)
		if !ok || tok == 0 {
			return nil, errors.New("invalid multicast package handle")
		}
		kind, _, _ := runtime.SplitToken(tok)
		switch kind {
		case runtime.KindMsgBuf:
			if take {
				b, ok := node.Msgs().Take(tok)
				if !ok {
					return nil, errors.New("multicast package already freed")
				}
				return b, nil
			}
			b, ok := node.Msgs().Borrow(tok)
			if !ok {
				return nil, errors.New("multicast package already freed")
			}
			return b, nil
		case runtime.KindDispatchSlot:
			if a, err := runtime.ActorFromState(st); err == nil {
				if b, _, ok := a.Borrow().Read(tok); ok {
					return b, nil
				}
			}
		case runtime.KindMulticastBuf:
			if !take {
				if b, ok := node.Objs().BorrowReadOnly(tok); ok {
					return b, nil
				}
			}
		}
		return nil, errors.New("invalid multicast package handle")
	}

	rawInit := s.Raw()
	initMark := rawInit.PinTempMark()
	defer rawInit.UnpinTemp(initMark)

	tbl, err := s.NewTable(0, 7)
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

	if err := regFn("pack", "mc.pack", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("mc.pack requires (data, size)")
		}
		sz, err := st.CheckInteger(args, 2)
		if err != nil {
			return nil, err
		}
		if sz < 0 || uint64(sz) != uint64(uint32(sz)) {
			return nil, errors.New("Size should be 32bit integer")
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok {
			return nil, errors.New("bad argument #1 to 'pack' (lightuserdata expected)")
		}
		if tok == 0 && sz != 0 {
			return nil, errors.New("mc.pack null data with non-zero size")
		}
		var data []byte
		hasBuf := tok != 0
		if tok != 0 {
			kind, _, _ := runtime.SplitToken(tok)
			if kind != runtime.KindMsgBuf {
				return nil, errors.New("mc.pack expects a valid message buffer token")
			}
			buf, ok := node.Msgs().Borrow(tok)
			if !ok {
				return nil, errors.New("mc.pack message buffer already freed or invalid")
			}
			if int(sz) > len(buf) {
				return nil, fmt.Errorf("mc.pack size %d exceeds buffer length %d", sz, len(buf))
			}
			// Transfer ownership with zero payload copy: invalidate caller's old token
			// and hold the byte slice exclusively inside mcPackage (exposed read-only
			// to subscribers via KindMulticastBuf until all subscribers call mc.close).
			buf, ok = node.Msgs().Take(tok)
			if !ok {
				return nil, errors.New("mc.pack message buffer already freed or invalid")
			}
			data = buf
		}
		return makeBox(data, uint32(sz), hasBuf)
	}); err != nil {
		return nil, err
	}

	if err := regFn("packremote", "mc.packremote", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("mc.packremote requires (data, size)")
		}
		sz, err := st.CheckInteger(args, 2)
		if err != nil {
			return nil, err
		}
		if sz < 0 || uint64(sz) != uint64(uint32(sz)) {
			return nil, errors.New("Size should be 32bit integer")
		}
		if sz == 0 {
			return makeBox(nil, 0, false)
		}
		raw, err := readBoxBytes(st, args[0], false)
		if err != nil {
			return nil, err
		}
		if int(sz) > len(raw) {
			return nil, fmt.Errorf("mc.packremote size %d exceeds buffer length %d", sz, len(raw))
		}
		cp := make([]byte, sz)
		copy(cp, raw[:sz])
		return makeBox(cp, uint32(sz), true)
	}); err != nil {
		return nil, err
	}

	if err := regFn("unpack", "mc.unpack", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("mc.unpack requires (pack, size)")
		}
		sz, err := st.CheckInteger(args, 2)
		if err != nil {
			return nil, err
		}
		if sz != 8 {
			return nil, fmt.Errorf("Invalid multicast package size %d", sz)
		}
		box, err := readBoxBytes(st, args[0], false)
		if err != nil || len(box) < 8 {
			return nil, errors.New("Invalid multicast package")
		}
		pkgTok := binary.LittleEndian.Uint64(box[:8])
		pkg, ok := node.Objs().Get[*mcPackage](runtime.KindMulticastPkg, pkgTok)
		if !ok {
			return nil, errors.New("multicast package not found")
		}
		return []moelua.Value{
			runtime.LightUDToken(pkgTok),
			runtime.LightUDToken(pkg.readTok),
			moelua.Int(int64(pkg.size)),
		}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("bind", "mc.bind", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("mc.bind requires (pack, ref)")
		}
		// Validate ref BEFORE consuming the 8-byte box (matching lua-multicast.c:93).
		ref64, err := st.CheckInteger(args, 2)
		if err != nil {
			return nil, err
		}
		if ref64 < 0 || ref64 > math.MaxInt32 {
			return nil, fmt.Errorf("Invalid multicast package reference %d", ref64)
		}
		ref := int32(ref64)

		box, err := readBoxBytes(st, args[0], false)
		if err != nil || len(box) < 8 {
			return nil, errors.New("Invalid multicast package")
		}
		pkgTok := binary.LittleEndian.Uint64(box[:8])
		pkg, ok := node.Objs().Get[*mcPackage](runtime.KindMulticastPkg, pkgTok)
		if !ok {
			return nil, errors.New("multicast package not found")
		}
		if ref == 0 {
			if pkg.ref.Load() != 0 {
				return nil, errors.New("Can't bind a multicast package more than once")
			}
			_, _ = readBoxBytes(st, args[0], true) // free the 8-byte box
			node.Objs().Delete(runtime.KindMulticastPkg, pkgTok)
			if pkg.readTok != 0 {
				node.Objs().Delete(runtime.KindMulticastBuf, pkg.readTok)
			}
			return []moelua.Value{runtime.LightUDToken(pkgTok)}, nil
		}
		if !pkg.ref.CompareAndSwap(0, ref) {
			return nil, errors.New("Can't bind a multicast package more than once")
		}
		_, _ = readBoxBytes(st, args[0], true) // free the 8-byte box
		return []moelua.Value{runtime.LightUDToken(pkgTok)}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("close", "mc.close", func(_ *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("mc.close requires package")
		}
		pkgTok, ok := runtime.ExtractToken(args[0])
		if !ok || pkgTok == 0 {
			return nil, errors.New("Invalid multicast package reference")
		}
		return nil, releaseMulticastPkg(node, pkgTok, true)
	}); err != nil {
		return nil, err
	}

	if err := regFn("remote", "mc.remote", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 1 {
			return nil, errors.New("mc.remote requires pack")
		}
		box, err := readBoxBytes(st, args[0], false)
		if err != nil || len(box) < 8 {
			return nil, errors.New("Invalid multicast package")
		}
		pkgTok := binary.LittleEndian.Uint64(box[:8])
		pkg, ok := node.Objs().Take[*mcPackage](runtime.KindMulticastPkg, pkgTok)
		if !ok {
			return nil, errors.New("multicast package not found")
		}
		hasBuf := pkg.readTok != 0
		if pkg.readTok != 0 {
			node.Objs().Delete(runtime.KindMulticastBuf, pkg.readTok)
		}
		_, _ = readBoxBytes(st, args[0], true) // free the 8-byte box
		var dataTok uint64
		if hasBuf {
			dataTok = node.Msgs().Alloc(pkg.data)
		}
		return []moelua.Value{runtime.LightUDToken(dataTok), moelua.Int(int64(pkg.size))}, nil
	}); err != nil {
		return nil, err
	}

	if err := regFn("nextid", "mc.nextid", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		v, err := st.CheckInteger(args, 1)
		if err != nil {
			return nil, err
		}
		id := (uint32(v) + 256) & 0x7fffffff
		return []moelua.Value{moelua.Int(int64(id))}, nil
	}); err != nil {
		return nil, err
	}

	return []moelua.Value{tbl.Value()}, nil
}
