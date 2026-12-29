package socket

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

const (
	metaNetpackQueue = "spacenet_netpack_queue"
	netpackInitCap   = 1024
)

type netpackItem struct {
	fd   int
	data []byte
}

type netpackUncomplete struct {
	fd     int
	header byte
	read   int // -1 means only 1 header byte read so far
	buf    []byte
}

// netpackQueue mirrors lualib-src/lua-netpack.c's ring queue + per-fd uncomplete map.
type netpackQueue struct {
	ring       []netpackItem
	head       int
	tail       int
	count      int
	uncomplete map[int]*netpackUncomplete
}

func newNetpackQueue() *netpackQueue {
	return &netpackQueue{
		ring:       make([]netpackItem, netpackInitCap),
		uncomplete: make(map[int]*netpackUncomplete),
	}
}

func (q *netpackQueue) clear() {
	clear(q.ring)
	q.head = 0
	q.tail = 0
	q.count = 0
	clear(q.uncomplete)
}

func (q *netpackQueue) grow() {
	newCap := len(q.ring) * 2
	if newCap < netpackInitCap {
		newCap = netpackInitCap
	}
	nr := make([]netpackItem, newCap)
	for i := 0; i < q.count; i++ {
		nr[i] = q.ring[(q.head+i)&(len(q.ring)-1)]
	}
	q.ring = nr
	q.head = 0
	q.tail = q.count
}

func (q *netpackQueue) pushOwned(fd int, payload []byte) {
	if q.count == len(q.ring) {
		q.grow()
	}
	q.ring[q.tail] = netpackItem{fd: fd, data: payload}
	q.tail = (q.tail + 1) & (len(q.ring) - 1)
	q.count++
}

func (q *netpackQueue) push(fd int, payload []byte) {
	cp := make([]byte, len(payload))
	copy(cp, payload)
	q.pushOwned(fd, cp)
}

func (q *netpackQueue) pop() (netpackItem, bool) {
	if q.count == 0 {
		return netpackItem{}, false
	}
	item := q.ring[q.head]
	q.ring[q.head] = netpackItem{}
	q.head = (q.head + 1) & (len(q.ring) - 1)
	q.count--
	return item, true
}

func (q *netpackQueue) pushMore(fd int, buf []byte) {
	for len(buf) > 0 {
		if len(buf) == 1 {
			q.uncomplete[fd] = &netpackUncomplete{
				fd:     fd,
				read:   -1,
				header: buf[0],
			}
			return
		}
		packSize := int(binary.BigEndian.Uint16(buf[:2]))
		buf = buf[2:]
		if len(buf) < packSize {
			uc := &netpackUncomplete{
				fd:   fd,
				read: len(buf),
				buf:  make([]byte, packSize),
			}
			copy(uc.buf, buf)
			q.uncomplete[fd] = uc
			return
		}
		q.push(fd, buf[:packSize])
		buf = buf[packSize:]
	}
}

const (
	npUpvalData    = 1
	npUpvalMore    = 2
	npUpvalError   = 3
	npUpvalOpen    = 4
	npUpvalClose   = 5
	npUpvalWarning = 6
	npUpvalInit    = 7
)

func preloadNetpack(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	node := actor.Node()

	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 6)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}

	popFn, err := s.NewFunc("netpack.pop", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) == 0 || args[0].IsNil() {
			return nil, nil
		}
		q, ok, err := st.TestUserdata[*netpackQueue](args[0], metaNetpackQueue)
		if err != nil {
			return nil, err
		}
		if !ok || q == nil {
			return nil, nil
		}
		item, ok := q.pop()
		if !ok {
			return nil, nil
		}
		tok := node.Msgs().Alloc(item.data)
		return []moelua.Value{
			moelua.Int(int64(item.fd)),
			runtime.LightUDToken(tok),
			moelua.Int(int64(len(item.data))),
		}, nil
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("pop", popFn); err != nil {
		return nil, err
	}

	clearFn, err := s.NewFunc("netpack.clear", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) == 0 || args[0].IsNil() {
			return nil, nil
		}
		q, ok, err := st.TestUserdata[*netpackQueue](args[0], metaNetpackQueue)
		if err != nil {
			return nil, err
		}
		if ok && q != nil {
			q.clear()
		}
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("clear", clearFn); err != nil {
		return nil, err
	}

	packFn, err := s.NewFunc("netpack.pack", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) == 0 {
			return nil, errors.New("netpack.pack requires payload")
		}
		var data []byte
		if args[0].IsLightUD() {
			szVal, err := st.CheckInteger(args, 2)
			if err != nil {
				return nil, err
			}
			if szVal < 0 {
				return nil, st.ArgError(2, "non-negative integer expected")
			}
			sz := int(szVal)
			tok, ok := runtime.ExtractToken(args[0])
			if !ok {
				return nil, errors.New("invalid lightuserdata buffer")
			}
			if tok == 0 {
				if sz > 0 {
					return nil, st.ArgError(1, "null lightuserdata buffer with non-zero size")
				}
			} else {
				kind, _, _ := runtime.SplitToken(tok)
				switch kind {
				case runtime.KindMsgBuf:
					b, ok := node.Msgs().Borrow(tok)
					if !ok {
						return nil, st.ArgError(1, "invalid or freed message buffer")
					}
					if sz > len(b) {
						return nil, st.ArgError(2, "size exceeds buffer length")
					}
					data = b[:sz]
				case runtime.KindDispatchSlot:
					a, aerr := runtime.ActorFromState(st)
					if aerr != nil {
						return nil, aerr
					}
					b, _, ok := a.Borrow().Read(tok)
					if !ok {
						return nil, st.ArgError(1, "invalid or expired dispatch buffer")
					}
					if sz > len(b) {
						return nil, st.ArgError(2, "size exceeds buffer length")
					}
					data = b[:sz]
				case runtime.KindMulticastBuf:
					b, ok := node.Objs().BorrowReadOnly(tok)
					if !ok {
						return nil, st.ArgError(1, "invalid or freed multicast buffer")
					}
					if sz > len(b) {
						return nil, st.ArgError(2, "size exceeds buffer length")
					}
					data = b[:sz]
				default:
					return nil, st.ArgError(1, "invalid lightuserdata token")
				}
			}
		} else {
			str, err := st.CheckString(args, 1)
			if err != nil {
				return nil, err
			}
			data = []byte(str)
		}
		if len(data) >= 0x10000 {
			return nil, fmt.Errorf("Invalid size (too long) of data : %d", len(data))
		}
		buf := make([]byte, len(data)+2)
		binary.BigEndian.PutUint16(buf[:2], uint16(len(data)))
		copy(buf[2:], data)
		tok := node.Msgs().Alloc(buf)
		return []moelua.Value{runtime.LightUDToken(tok), moelua.Int(int64(len(buf)))}, nil
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("pack", packFn); err != nil {
		return nil, err
	}

	// CRITICAL Skynet contract: netpack.tostring(msg, sz) FREES msg (unlike skynet.tostring).
	tostringFn, err := s.NewFunc("netpack.tostring", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		szVal, err := st.CheckInteger(args, 2)
		if err != nil {
			return nil, err
		}
		if szVal < 0 {
			return nil, st.ArgError(2, "non-negative integer expected")
		}
		sz := int(szVal)
		if len(args) == 0 || args[0].IsNil() {
			if sz > 0 {
				return nil, st.ArgError(1, "null lightuserdata buffer with non-zero size")
			}
			sv, serr := st.NewString("")
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{sv}, nil
		}
		if !args[0].IsLightUD() {
			if sz > 0 {
				return nil, st.ArgError(1, "lightuserdata expected")
			}
			sv, serr := st.NewString("")
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{sv}, nil
		}
		tok, ok := runtime.ExtractToken(args[0])
		if !ok {
			return nil, st.ArgError(1, "invalid lightuserdata token")
		}
		if tok == 0 {
			if sz > 0 {
				return nil, st.ArgError(1, "null lightuserdata buffer with non-zero size")
			}
			sv, serr := st.NewString("")
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{sv}, nil
		}
		kind, _, _ := runtime.SplitToken(tok)
		switch kind {
		case runtime.KindMsgBuf:
			data, ok := node.Msgs().Borrow(tok)
			if !ok {
				return nil, st.ArgError(1, "invalid or freed message buffer")
			}
			if sz > len(data) {
				return nil, st.ArgError(2, "size exceeds buffer length")
			}
			sv, serr := st.NewString(string(data[:sz]))
			if serr != nil {
				return nil, serr
			}
			node.Msgs().Free(tok)
			return []moelua.Value{sv}, nil
		case runtime.KindDispatchSlot:
			a, aerr := runtime.ActorFromState(st)
			if aerr != nil {
				return nil, aerr
			}
			data, _, ok := a.Borrow().Read(tok)
			if !ok {
				return nil, st.ArgError(1, "invalid or expired dispatch buffer")
			}
			if sz > len(data) {
				return nil, st.ArgError(2, "size exceeds buffer length")
			}
			sv, serr := st.NewString(string(data[:sz]))
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{sv}, nil
		default:
			return nil, st.ArgError(1, "invalid lightuserdata token")
		}
	})
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("tostring", tostringFn); err != nil {
		return nil, err
	}

	// Pre-allocate the 7 event type strings as explicit upvalues matching lua-netpack.c:484-492.
	typeNames := []string{"data", "more", "error", "open", "close", "warning", "init"}
	typeVals := make([]moelua.Value, len(typeNames))
	for i, name := range typeNames {
		v, serr := s.NewString(name)
		if serr != nil {
			return nil, serr
		}
		if err := raw.PinTemp(v); err != nil {
			return nil, err
		}
		typeVals[i] = v
	}

	filterFn, err := s.NewFunc("netpack.filter", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		if len(args) < 2 {
			return nil, errors.New("netpack.filter requires (queue, msg, sz)")
		}
		if _, err := st.CheckInteger(args, 3); err != nil {
			return nil, err
		}
		a, err := runtime.ActorFromState(st)
		if err != nil {
			return nil, err
		}
		ev, err := extractSocketEvent(node, a, args[1])
		if err != nil {
			return nil, err
		}

		stRaw := st.Raw()
		fmark := stRaw.PinTempMark()
		defer stRaw.UnpinTemp(fmark)

		qVal := args[0]
		var q *netpackQueue
		if !qVal.IsNil() {
			existing, ok, uerr := st.TestUserdata[*netpackQueue](qVal, metaNetpackQueue)
			if uerr != nil {
				return nil, uerr
			}
			if ok {
				q = existing
			}
		}
		ensureQueue := func() (*netpackQueue, error) {
			if q != nil {
				return q, nil
			}
			nq := newNetpackQueue()
			mt, _, merr := st.NewMetatable(metaNetpackQueue)
			if merr != nil {
				return nil, merr
			}
			ud, uerr := st.NewUserdataWithMeta(nq, mt)
			if uerr != nil {
				return nil, uerr
			}
			if perr := stRaw.PinTemp(ud); perr != nil {
				return nil, perr
			}
			q = nq
			qVal = ud
			return q, nil
		}

		switch ev.Type {
		case SocketTypeData:
			fd := ev.ID
			buf := ev.Data
			if len(buf) == 0 {
				return []moelua.Value{qVal}, nil
			}
			var uc *netpackUncomplete
			if q != nil {
				uc = q.uncomplete[fd]
				if uc != nil {
					delete(q.uncomplete, fd)
				}
			}
			if uc != nil {
				if uc.read < 0 {
					packSize := (int(uc.header) << 8) | int(buf[0])
					buf = buf[1:]
					uc.buf = make([]byte, packSize)
					uc.read = 0
				}
				need := len(uc.buf) - uc.read
				if len(buf) < need {
					copy(uc.buf[uc.read:], buf)
					uc.read += len(buf)
					nq, qerr := ensureQueue()
					if qerr != nil {
						return nil, qerr
					}
					nq.uncomplete[fd] = uc
					return []moelua.Value{qVal}, nil
				}
				copy(uc.buf[uc.read:], buf[:need])
				buf = buf[need:]
				if len(buf) == 0 {
					dataTag, _ := st.Upvalue(npUpvalData)
					tok := node.Msgs().Alloc(uc.buf)
					return []moelua.Value{
						qVal,
						dataTag,
						moelua.Int(int64(fd)),
						runtime.LightUDToken(tok),
						moelua.Int(int64(len(uc.buf))),
					}, nil
				}
				nq, qerr := ensureQueue()
				if qerr != nil {
					return nil, qerr
				}
				nq.pushOwned(fd, uc.buf)
				nq.pushMore(fd, buf)
				moreTag, _ := st.Upvalue(npUpvalMore)
				return []moelua.Value{qVal, moreTag}, nil
			}
			if len(buf) == 1 {
				nq, qerr := ensureQueue()
				if qerr != nil {
					return nil, qerr
				}
				nq.uncomplete[fd] = &netpackUncomplete{
					fd:     fd,
					read:   -1,
					header: buf[0],
				}
				return []moelua.Value{qVal}, nil
			}
			packSize := int(binary.BigEndian.Uint16(buf[:2]))
			buf = buf[2:]
			if len(buf) < packSize {
				nq, qerr := ensureQueue()
				if qerr != nil {
					return nil, qerr
				}
				uc := &netpackUncomplete{
					fd:   fd,
					read: len(buf),
					buf:  make([]byte, packSize),
				}
				copy(uc.buf, buf)
				nq.uncomplete[fd] = uc
				return []moelua.Value{qVal}, nil
			}
			if len(buf) == packSize {
				dataTag, _ := st.Upvalue(npUpvalData)
				tok := node.Msgs().Alloc(buf)
				return []moelua.Value{
					qVal,
					dataTag,
					moelua.Int(int64(fd)),
					runtime.LightUDToken(tok),
					moelua.Int(int64(packSize)),
				}, nil
			}
			nq, qerr := ensureQueue()
			if qerr != nil {
				return nil, qerr
			}
			nq.push(fd, buf[:packSize])
			nq.pushMore(fd, buf[packSize:])
			moreTag, _ := st.Upvalue(npUpvalMore)
			return []moelua.Value{qVal, moreTag}, nil

		case SocketTypeConnect:
			initTag, _ := st.Upvalue(npUpvalInit)
			tv, serr := st.NewString(ev.Text)
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{qVal, initTag, moelua.Int(int64(ev.ID)), tv, moelua.Int(int64(ev.UD))}, nil

		case SocketTypeClose:
			if q != nil {
				delete(q.uncomplete, ev.ID)
			}
			closeTag, _ := st.Upvalue(npUpvalClose)
			return []moelua.Value{qVal, closeTag, moelua.Int(int64(ev.ID))}, nil

		case SocketTypeAccept:
			openTag, _ := st.Upvalue(npUpvalOpen)
			tv, serr := st.NewString(ev.Text)
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{qVal, openTag, moelua.Int(int64(ev.UD)), tv}, nil

		case SocketTypeError:
			if q != nil {
				delete(q.uncomplete, ev.ID)
			}
			errTag, _ := st.Upvalue(npUpvalError)
			tv, serr := st.NewString(ev.Text)
			if serr != nil {
				return nil, serr
			}
			return []moelua.Value{qVal, errTag, moelua.Int(int64(ev.ID)), tv}, nil

		case SocketTypeWarning:
			warnTag, _ := st.Upvalue(npUpvalWarning)
			return []moelua.Value{qVal, warnTag, moelua.Int(int64(ev.ID)), moelua.Int(int64(ev.UD))}, nil

		default:
			return []moelua.Value{qVal}, nil
		}
	}, typeVals...)
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("filter", filterFn); err != nil {
		return nil, err
	}

	return []moelua.Value{tbl.Value()}, nil
}
