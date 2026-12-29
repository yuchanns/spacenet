package socket

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

const (
	metaSocketBuffer = "spacenet_socket_buffer"
	metaBufferPool   = "buffer_pool"
	largePageNode    = 12 // 2^12 == 4096 nodes max chunk, matching lua-socket.c:26
	poolSizeWarning  = 32 // matching lua-socket.c:27
)

// bufferNode mirrors lualib-src/lua-socket.c's struct buffer_node stored inside
// pool chunk userdatas (pool[2..n]). Each node carries its (chunkID, chunkSlot,
// nodeIdx) identity so pool[1] stores a unique lightuserdata free-head token
// across independent pool tables while restoring the exact head within a pool.
type bufferNode struct {
	msg       []byte
	sz        int
	next      *bufferNode
	chunkID   uint32
	chunkSlot uint16
	nodeIdx   uint16
}

func (n *bufferNode) poolToken() uint64 {
	return (uint64(n.chunkID) << 32) | (uint64(n.chunkSlot) << 16) | uint64(n.nodeIdx)
}

type bufferPoolChunk struct {
	id    uint32
	nodes []bufferNode
}

// socketBuffer mirrors lualib-src/lua-socket.c's struct socket_buffer.
// Free nodes are shared via the caller-supplied Lua pool table (pool[1] free head
// lightuserdata + pool[2..n] buffer_pool chunk userdatas).
type socketBuffer struct {
	head   *bufferNode
	tail   *bufferNode
	offset int
	size   int
}

func decodePoolNode(s *moelua.State, pool *moelua.Table, v moelua.Value) *bufferNode {
	if v.IsNil() {
		return nil
	}
	tok, ok := runtime.ExtractToken(v)
	if !ok || tok == 0 {
		return nil
	}
	chunkID := uint32(tok >> 32)
	chunkSlot := int64((tok >> 16) & 0xffff)
	nodeIdx := int(tok & 0xffff)
	if chunkID == 0 || chunkSlot < 2 {
		return nil
	}
	chunkVal := pool.GetInt(chunkSlot)
	chunk, ok := s.UserdataData[*bufferPoolChunk](chunkVal)
	if !ok || chunk == nil || chunk.id != chunkID || nodeIdx < 0 || nodeIdx >= len(chunk.nodes) {
		return nil
	}
	return &chunk.nodes[nodeIdx]
}

func ensureBufferPoolMeta(s *moelua.State) (*moelua.Table, error) {
	raw := s.Raw()
	mark := raw.PinTempMark()
	defer raw.UnpinTemp(mark)

	mt, created, err := s.NewMetatable(metaBufferPool)
	if err != nil {
		return nil, err
	}
	if err := raw.PinTemp(mt.Value()); err != nil {
		if created {
			if reg := s.Registry(); reg != nil {
				_ = reg.SetString(metaBufferPool, moelua.Nil())
			}
		}
		return nil, err
	}
	if created {
		gcFn, err := s.NewFunc("buffer_pool.__gc", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			if len(args) == 0 {
				return nil, nil
			}
			chunk, ok := st.UserdataData[*bufferPoolChunk](args[0])
			if ok && chunk != nil {
				for i := range chunk.nodes {
					chunk.nodes[i].msg = nil
					chunk.nodes[i].sz = 0
					chunk.nodes[i].next = nil
				}
			}
			return nil, nil
		})
		if err != nil {
			if reg := s.Registry(); reg != nil {
				_ = reg.SetString(metaBufferPool, moelua.Nil())
			}
			return nil, err
		}
		if err := mt.SetString("__gc", gcFn); err != nil {
			if reg := s.Registry(); reg != nil {
				_ = reg.SetString(metaBufferPool, moelua.Nil())
			}
			return nil, err
		}
	}
	return mt, nil
}

// popFreeNode pops one free *bufferNode from pool[1], growing pool with a new
// buffer_pool chunk userdata at pool[tsz+1] (sizes 16, 32, 64, ..., 4096) when
// empty, matching lua-socket.c:117-138.
func (m *manager) popFreeNode(s *moelua.State, pool *moelua.Table) (*bufferNode, error) {
	freeNode := decodePoolNode(s, pool, pool.GetInt(1))
	if freeNode == nil {
		raw := s.Raw()
		mark := raw.PinTempMark()
		defer raw.UnpinTemp(mark)
		if err := raw.PinTemp(pool.Value()); err != nil {
			return nil, err
		}

		tsz := int(pool.Len())
		if tsz == 0 {
			tsz = 1
		}
		if tsz+1 > 0xffff {
			return nil, errors.New("socket pool chunk limit exceeded")
		}
		size := 8
		if tsz <= largePageNode-3 {
			size <<= tsz
		} else {
			size <<= largePageNode - 3
		}
		mt, err := ensureBufferPoolMeta(s)
		if err != nil {
			return nil, err
		}
		if err := raw.PinTemp(mt.Value()); err != nil {
			return nil, err
		}

		slot := uint16(tsz + 1)
		chunkID := m.nextPoolChunkID()
		chunk := &bufferPoolChunk{
			id:    chunkID,
			nodes: make([]bufferNode, size),
		}
		for i := 0; i < size; i++ {
			chunk.nodes[i].chunkID = chunkID
			chunk.nodes[i].chunkSlot = slot
			chunk.nodes[i].nodeIdx = uint16(i)
			if i+1 < size {
				chunk.nodes[i].next = &chunk.nodes[i+1]
			}
		}
		ud, err := s.NewUserdataWithMeta(chunk, mt)
		if err != nil {
			return nil, err
		}
		if err := raw.PinTemp(ud); err != nil {
			return nil, err
		}
		if err := pool.SetInt(int64(slot), ud); err != nil {
			return nil, err
		}
		if tsz > poolSizeWarning && m.node != nil {
			m.node.Error(0, "Too many socket pool (%d)", tsz)
		}
		freeNode = &chunk.nodes[0]
	}

	var nextTok uint64
	if freeNode.next != nil {
		nextTok = freeNode.next.poolToken()
	}
	if err := pool.SetInt(1, runtime.LightUDToken(nextTok)); err != nil {
		return nil, err
	}
	freeNode.next = nil
	return freeNode, nil
}

// returnFreeNode detaches sb.head and pushes it onto the head of pool[1],
// matching lua-socket.c:158-174.
func returnFreeNode(s *moelua.State, pool *moelua.Table, sb *socketBuffer) error {
	node := sb.head
	if node == nil {
		return nil
	}
	prevHead := decodePoolNode(s, pool, pool.GetInt(1))
	if err := pool.SetInt(1, runtime.LightUDToken(node.poolToken())); err != nil {
		return err
	}
	sb.offset = 0
	sb.head = node.next
	if sb.head == nil {
		sb.tail = nil
	}
	node.msg = nil
	node.sz = 0
	node.next = prevHead
	return nil
}

func (sb *socketBuffer) clear(s *moelua.State, pool *moelua.Table) error {
	for sb.head != nil {
		if err := returnFreeNode(s, pool, sb); err != nil {
			return err
		}
	}
	sb.offset = 0
	sb.size = 0
	return nil
}

// peekBytes returns the next (sz - skip) bytes without mutating sb so that an
// OOM error while creating the Lua string leaves sb completely intact.
func (sb *socketBuffer) peekBytes(sz int, skip int) []byte {
	if sz <= 0 || sb.size < sz || sb.head == nil {
		return nil
	}
	want := sz - skip
	if want <= 0 {
		return nil
	}
	cur := sb.head
	avail := cur.sz - sb.offset
	if avail >= sz {
		return cur.msg[sb.offset : sb.offset+want]
	}
	out := make([]byte, 0, want)
	off := sb.offset
	rem := want
	for rem > 0 && cur != nil {
		chunk := cur.msg[off:cur.sz]
		if len(chunk) >= rem {
			out = append(out, chunk[:rem]...)
			break
		}
		out = append(out, chunk...)
		rem -= len(chunk)
		cur = cur.next
		off = 0
	}
	return out
}

// consumeBytes advances sb by sz bytes and returns exhausted nodes to pool[1]
// in exact FIFO order (matching lua-socket.c:pop_lstring + return_free_node).
func (sb *socketBuffer) consumeBytes(s *moelua.State, pool *moelua.Table, sz int) error {
	rem := sz
	for rem > 0 && sb.head != nil {
		avail := sb.head.sz - sb.offset
		if avail > rem {
			sb.offset += rem
			rem = 0
			break
		}
		rem -= avail
		if err := returnFreeNode(s, pool, sb); err != nil {
			return err
		}
	}
	sb.size -= sz
	return nil
}

// peekAll returns all unread bytes without mutating sb.
func (sb *socketBuffer) peekAll() []byte {
	if sb.size == 0 || sb.head == nil {
		return nil
	}
	if sb.head.next == nil {
		return sb.head.msg[sb.offset:sb.head.sz]
	}
	out := make([]byte, 0, sb.size)
	for cur, off := sb.head, sb.offset; cur != nil; cur, off = cur.next, 0 {
		out = append(out, cur.msg[off:cur.sz]...)
	}
	return out
}

func (sb *socketBuffer) findSep(sep []byte) int {
	if sb.head == nil {
		// Match lua-socket.c:345: empty buffer returns nil even for empty sep.
		return -1
	}
	seplen := len(sep)
	if seplen == 0 {
		return 0
	}
	if sb.size < seplen {
		return -1
	}
	if sb.head.next == nil {
		return bytes.Index(sb.head.msg[sb.offset:sb.head.sz], sep)
	}
	cur := sb.head
	off := sb.offset
	maxPos := sb.size - seplen
	for pos := 0; pos <= maxPos && cur != nil; pos++ {
		for cur != nil && off >= cur.sz {
			cur = cur.next
			off = 0
		}
		if cur == nil {
			break
		}
		if matchAtNode(cur, off, sep) {
			return pos
		}
		off++
		for cur != nil && off >= cur.sz {
			cur = cur.next
			off = 0
		}
	}
	return -1
}

func matchAtNode(cur *bufferNode, off int, sep []byte) bool {
	rem := sep
	for len(rem) > 0 {
		if cur == nil {
			return false
		}
		avail := cur.msg[off:cur.sz]
		if len(avail) >= len(rem) {
			return bytes.Equal(avail[:len(rem)], rem)
		}
		if len(avail) > 0 && !bytes.Equal(avail, rem[:len(avail)]) {
			return false
		}
		rem = rem[len(avail):]
		cur = cur.next
		off = 0
	}
	return true
}

func checkSocketBuffer(s *moelua.State, args []moelua.Value) (*socketBuffer, error) {
	buf, err := s.CheckUserdata[*socketBuffer](args, 1, metaSocketBuffer)
	if err != nil || buf == nil {
		return nil, errors.New("need buffer object at param 1")
	}
	return buf, nil
}

func (m *manager) lNewBuffer(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mt, _, err := s.NewMetatable(metaSocketBuffer)
	if err != nil {
		return nil, err
	}
	ud, err := s.NewUserdataWithMeta(&socketBuffer{}, mt)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{ud}, nil
}

func (m *manager) lPushBuffer(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sb, err := checkSocketBuffer(s, args)
	if err != nil {
		return nil, err
	}
	if _, err := s.CheckType(args, 2, moelua.TypeTable); err != nil {
		return nil, err
	}
	if len(args) < 3 {
		return nil, errors.New("need message block at param 3")
	}
	tok, ok := runtime.ExtractToken(args[2])
	if !ok || tok == 0 {
		return nil, errors.New("need message block at param 3")
	}
	szVal, err := s.CheckInteger(args, 4)
	if err != nil {
		return nil, err
	}
	if szVal < 0 {
		return nil, s.ArgError(4, "non-negative integer expected")
	}
	sz := int(szVal)
	borrowed, ok := m.node.Msgs().Borrow(tok)
	if !ok {
		return nil, errors.New("invalid or freed message block at param 3")
	}
	if sz > len(borrowed) {
		return nil, s.ArgError(4, "message size exceeds buffer length")
	}

	pool := s.TableOf(args[1])
	node, err := m.popFreeNode(s, pool)
	if err != nil {
		return nil, err
	}
	data, ok := m.node.Msgs().Take(tok)
	if !ok {
		// Return node back to pool[1] if token was concurrently consumed.
		prevHead := decodePoolNode(s, pool, pool.GetInt(1))
		node.next = prevHead
		_ = pool.SetInt(1, runtime.LightUDToken(node.poolToken()))
		return nil, errors.New("invalid or freed message block at param 3")
	}
	if sz < len(data) {
		data = data[:sz]
	}

	// Always enqueue the node (including sz == 0), matching lua-socket.c:139-150.
	node.msg = data
	node.sz = sz
	node.next = nil
	if sb.head == nil {
		sb.head = node
		sb.tail = node
	} else {
		sb.tail.next = node
		sb.tail = node
	}
	sb.size += sz
	return []moelua.Value{moelua.Int(int64(sb.size))}, nil
}

func (m *manager) lPopBuffer(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sb, err := checkSocketBuffer(s, args)
	if err != nil {
		return nil, err
	}
	if _, err := s.CheckType(args, 2, moelua.TypeTable); err != nil {
		return nil, err
	}
	szVal, err := s.CheckInteger(args, 3)
	if err != nil {
		return nil, err
	}
	if szVal < 0 {
		return nil, s.ArgError(3, "non-negative integer expected")
	}
	sz := int(szVal)
	if sb.size < sz || sz == 0 {
		return []moelua.Value{moelua.Nil(), moelua.Int(int64(sb.size))}, nil
	}
	out := sb.peekBytes(sz, 0)
	sv, err := s.NewString(string(out))
	if err != nil {
		return nil, err
	}
	pool := s.TableOf(args[1])
	if err := sb.consumeBytes(s, pool, sz); err != nil {
		return nil, err
	}
	return []moelua.Value{sv, moelua.Int(int64(sb.size))}, nil
}

func (m *manager) lClearBuffer(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) == 0 || args[0].IsNil() {
		return nil, nil
	}
	sb, err := checkSocketBuffer(s, args)
	if err != nil {
		return nil, err
	}
	if _, err := s.CheckType(args, 2, moelua.TypeTable); err != nil {
		return nil, err
	}
	if err := sb.clear(s, s.TableOf(args[1])); err != nil {
		return nil, err
	}
	return nil, nil
}

func (m *manager) lReadAll(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sb, err := checkSocketBuffer(s, args)
	if err != nil {
		return nil, err
	}
	if _, err := s.CheckType(args, 2, moelua.TypeTable); err != nil {
		return nil, err
	}
	out := sb.peekAll()
	sv, err := s.NewString(string(out))
	if err != nil {
		return nil, err
	}
	if err := sb.clear(s, s.TableOf(args[1])); err != nil {
		return nil, err
	}
	return []moelua.Value{sv}, nil
}

func (m *manager) lDrop(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	szVal, err := s.CheckInteger(args, 2)
	if err != nil {
		return nil, err
	}
	if szVal < 0 {
		return nil, s.ArgError(2, "non-negative integer expected")
	}
	if len(args) == 0 || args[0].IsNil() {
		if szVal > 0 {
			return nil, s.ArgError(1, "null message buffer with non-zero size")
		}
		return nil, nil
	}
	if !args[0].IsLightUD() {
		return nil, s.ArgError(1, "lightuserdata expected")
	}
	tok, ok := runtime.ExtractToken(args[0])
	if !ok {
		return nil, s.ArgError(1, "invalid lightuserdata token")
	}
	if tok == 0 {
		if szVal > 0 {
			return nil, s.ArgError(1, "null message buffer with non-zero size")
		}
		return nil, nil
	}
	kind, _, _ := runtime.SplitToken(tok)
	if kind != runtime.KindMsgBuf {
		return nil, s.ArgError(1, "invalid lightuserdata token")
	}
	buf, ok := m.node.Msgs().Borrow(tok)
	if !ok {
		return nil, s.ArgError(1, "invalid or freed message buffer")
	}
	if szVal > int64(len(buf)) {
		return nil, s.ArgError(2, "message size exceeds buffer length")
	}
	if !m.node.Msgs().Free(tok) {
		return nil, s.ArgError(1, "invalid or freed message buffer")
	}
	return nil, nil
}

func (m *manager) lReadLine(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	sb, err := checkSocketBuffer(s, args)
	if err != nil {
		return nil, err
	}
	checkOnly := len(args) < 2 || !args[1].IsTable()
	sep, err := s.CheckString(args, 3)
	if err != nil {
		return nil, err
	}
	pos := sb.findSep([]byte(sep))
	if pos < 0 {
		return nil, nil
	}
	if checkOnly {
		return []moelua.Value{moelua.Bool(true)}, nil
	}
	pool := s.TableOf(args[1])
	if len(sep) == 0 {
		// Match lua-socket.c:177-188, 354: pop_lstring(L, sb, 0, 0) pushes ""
		// and returns the head node to pool when head has 0 unread bytes left.
		sv, err := s.NewString("")
		if err != nil {
			return nil, err
		}
		if sb.head != nil && sb.head.sz-sb.offset == 0 {
			if err := returnFreeNode(s, pool, sb); err != nil {
				return nil, err
			}
		}
		return []moelua.Value{sv}, nil
	}
	total := pos + len(sep)
	out := sb.peekBytes(total, len(sep))
	sv, err := s.NewString(string(out))
	if err != nil {
		return nil, err
	}
	if err := sb.consumeBytes(s, pool, total); err != nil {
		return nil, err
	}
	return []moelua.Value{sv}, nil
}

func (m *manager) lStr2P(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	str, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	tok := m.node.Msgs().AllocCopy([]byte(str))
	return []moelua.Value{runtime.LightUDToken(tok), moelua.Int(int64(len(str)))}, nil
}

func (m *manager) lHeader(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	str, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	if len(str) < 1 || len(str) > 4 {
		return nil, fmt.Errorf("Invalid read %s", str)
	}
	var sz uint64
	for i := 0; i < len(str); i++ {
		sz = (sz << 8) | uint64(str[i])
	}
	return []moelua.Value{moelua.Int(int64(sz))}, nil
}
