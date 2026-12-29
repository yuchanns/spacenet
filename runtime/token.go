package runtime

import (
	"sync"
	"sync/atomic"

	"github.com/yuchanns/moelua"
)

// TokenKind identifies the subsystem owning a 64-bit light userdata token:
//
//	[8-bit Kind][24-bit Generation][32-bit Slot]
type TokenKind uint8

const (
	KindNull         TokenKind = 0x00
	KindMsgBuf       TokenKind = 0x01
	KindDispatchSlot TokenKind = 0x02
	KindSocketEvt    TokenKind = 0x03
	KindMulticastPkg TokenKind = 0x04
	KindShareMatrix  TokenKind = 0x05
	KindDatasheetDoc TokenKind = 0x06
	KindMulticastBuf TokenKind = 0x07
	KindSprotoObj    TokenKind = 0x08
)

// ReadOnlyBytes is implemented by ObjRegistry objects (such as KindMulticastBuf)
// that expose a read-only borrowed byte slice to readers without permitting
// ownership transfer or caller-initiated free.
type ReadOnlyBytes interface {
	ReadOnlyBytes() []byte
}

func MakeToken(kind TokenKind, gen uint32, slot uint32) uint64 {
	return (uint64(kind) << 56) | (uint64(gen&0xffffff) << 32) | uint64(slot)
}

func SplitToken(tok uint64) (kind TokenKind, gen uint32, slot uint32) {
	kind = TokenKind(tok >> 56)
	gen = uint32((tok >> 32) & 0xffffff)
	slot = uint32(tok)
	return
}

// LightUDToken wraps a 64-bit tagged token in a MoeLua lightuserdata Value.
// LightUDToken(0) is truthy in Lua, matching C lua_pushlightuserdata(L, NULL).
func LightUDToken(tok uint64) moelua.Value {
	return moelua.LightUserdata(tok)
}

// TokenCarrier is implemented by full-userdata host values that wrap a
// cross-actor token so Lua GC finalizers can manage lifetime in the owning
// actor while skynet.pack serializes the value as a standard lightuserdata token.
type TokenCarrier interface {
	LightUDToken() uint64
}

// ExtractToken extracts the 64-bit token from a Lua lightuserdata Value.
func ExtractToken(v moelua.Value) (uint64, bool) {
	return v.LightUDToken()
}

const (
	tokenShardShift  = 6
	tokenShardCount  = 1 << tokenShardShift // 64
	tokenShardMask   = tokenShardCount - 1
	maxLocalSlotIdx  = (1 << (32 - tokenShardShift)) - 1
	fifoCompactShift = 1024
)

type freeFIFO struct {
	q    []uint32
	head int
}

func (f *freeFIFO) len() int {
	return len(f.q) - f.head
}

func (f *freeFIFO) push(idx uint32) {
	f.q = append(f.q, idx)
}

func (f *freeFIFO) pop() (uint32, bool) {
	if f.head >= len(f.q) {
		return 0, false
	}
	idx := f.q[f.head]
	f.head++
	if f.head == len(f.q) {
		f.q = f.q[:0]
		f.head = 0
	} else if f.head >= fifoCompactShift && f.head*2 >= len(f.q) {
		n := copy(f.q, f.q[f.head:])
		f.q = f.q[:n]
		f.head = 0
	}
	return idx, true
}

// msgShard holds a single cache-line-padded shard of owned MsgBuf byte buffers.
type msgSlot struct {
	gen  uint32
	data []byte
	used bool
}

type msgShard struct {
	mu    sync.Mutex
	slots []msgSlot
	free  freeFIFO
	_pad  [64]byte
}

// MsgRegistry is a 64-way cache-line-padded, FIFO-recycled, generation-checked
// registry for KindMsgBuf tokens.
type MsgRegistry struct {
	shards [tokenShardCount]msgShard
	next   atomic.Uint64
}

func NewMsgRegistry() *MsgRegistry {
	return &MsgRegistry{}
}

// Alloc registers buf (taking ownership of the slice) and returns a KindMsgBuf token.
func (r *MsgRegistry) Alloc(buf []byte) uint64 {
	shardIdx := uint32(r.next.Add(1) & tokenShardMask)
	sh := &r.shards[shardIdx]
	sh.mu.Lock()
	var local uint32
	if idx, ok := sh.free.pop(); ok {
		local = idx
		sh.slots[local].data = buf
		sh.slots[local].used = true
	} else {
		local = uint32(len(sh.slots))
		if local > maxLocalSlotIdx {
			sh.mu.Unlock()
			panic("spacenet: MsgRegistry shard slot limit exceeded")
		}
		sh.slots = append(sh.slots, msgSlot{gen: 1, data: buf, used: true})
	}
	gen := sh.slots[local].gen
	sh.mu.Unlock()
	slot := (local << tokenShardShift) | shardIdx
	return MakeToken(KindMsgBuf, gen, slot)
}

// AllocCopy copies src into a new owned buffer and returns its KindMsgBuf token.
func (r *MsgRegistry) AllocCopy(src []byte) uint64 {
	if len(src) == 0 {
		return r.Alloc(nil)
	}
	cp := make([]byte, len(src))
	copy(cp, src)
	return r.Alloc(cp)
}

// Borrow returns the underlying slice without releasing ownership.
func (r *MsgRegistry) Borrow(tok uint64) ([]byte, bool) {
	kind, gen, slot := SplitToken(tok)
	if kind != KindMsgBuf {
		return nil, false
	}
	shardIdx := slot & tokenShardMask
	local := slot >> tokenShardShift
	sh := &r.shards[shardIdx]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if int(local) >= len(sh.slots) {
		return nil, false
	}
	s := &sh.slots[local]
	if !s.used || s.gen != gen {
		return nil, false
	}
	return s.data, true
}

// Take removes the token from the registry and returns its owned byte slice.
func (r *MsgRegistry) Take(tok uint64) ([]byte, bool) {
	kind, gen, slot := SplitToken(tok)
	if kind != KindMsgBuf {
		return nil, false
	}
	shardIdx := slot & tokenShardMask
	local := slot >> tokenShardShift
	sh := &r.shards[shardIdx]
	sh.mu.Lock()
	if int(local) >= len(sh.slots) {
		sh.mu.Unlock()
		return nil, false
	}
	s := &sh.slots[local]
	if !s.used || s.gen != gen {
		sh.mu.Unlock()
		return nil, false
	}
	data := s.data
	s.data = nil
	s.used = false
	s.gen = (s.gen + 1) & 0xffffff
	if s.gen == 0 {
		s.gen = 1
	}
	sh.free.push(local)
	sh.mu.Unlock()
	return data, true
}

// Free releases a KindMsgBuf token if still live.
func (r *MsgRegistry) Free(tok uint64) bool {
	_, ok := r.Take(tok)
	return ok
}

// Count returns the total number of live buffers across all shards.
func (r *MsgRegistry) Count() int {
	n := 0
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.Lock()
		n += len(sh.slots) - sh.free.len()
		sh.mu.Unlock()
	}
	return n
}

// ObjRegistry is a 64-way sharded, FIFO-recycled, generation-checked table for
// arbitrary Go objects tagged by TokenKind (socket, multicast, share, sproto).
type objSlot struct {
	kind TokenKind
	gen  uint32
	val  any
	used bool
}

type objShard struct {
	mu    sync.RWMutex
	slots []objSlot
	free  freeFIFO
	_pad  [64]byte
}

type ObjRegistry struct {
	shards [tokenShardCount]objShard
	next   atomic.Uint64
}

func NewObjRegistry() *ObjRegistry {
	return &ObjRegistry{}
}

func (r *ObjRegistry) Put(kind TokenKind, val any) uint64 {
	shardIdx := uint32(r.next.Add(1) & tokenShardMask)
	sh := &r.shards[shardIdx]
	sh.mu.Lock()
	var local uint32
	if idx, ok := sh.free.pop(); ok {
		local = idx
		sh.slots[local].kind = kind
		sh.slots[local].val = val
		sh.slots[local].used = true
	} else {
		local = uint32(len(sh.slots))
		if local > maxLocalSlotIdx {
			sh.mu.Unlock()
			panic("spacenet: ObjRegistry shard slot limit exceeded")
		}
		sh.slots = append(sh.slots, objSlot{kind: kind, gen: 1, val: val, used: true})
	}
	gen := sh.slots[local].gen
	sh.mu.Unlock()
	slot := (local << tokenShardShift) | shardIdx
	return MakeToken(kind, gen, slot)
}

// Get retrieves the registered object for tok and asserts it to T.
func (r *ObjRegistry) Get[T any](expectedKind TokenKind, tok uint64) (T, bool) {
	var zero T
	kind, gen, slot := SplitToken(tok)
	if kind != expectedKind {
		return zero, false
	}
	shardIdx := slot & tokenShardMask
	local := slot >> tokenShardShift
	sh := &r.shards[shardIdx]
	sh.mu.RLock()
	if int(local) >= len(sh.slots) {
		sh.mu.RUnlock()
		return zero, false
	}
	s := &sh.slots[local]
	if !s.used || s.gen != gen || s.kind != expectedKind {
		sh.mu.RUnlock()
		return zero, false
	}
	raw := s.val
	sh.mu.RUnlock()
	v, ok := raw.(T)
	return v, ok
}

// Take atomically removes and returns the registered object for tok if it matches expectedKind and T.
func (r *ObjRegistry) Take[T any](expectedKind TokenKind, tok uint64) (T, bool) {
	var zero T
	kind, gen, slot := SplitToken(tok)
	if kind != expectedKind {
		return zero, false
	}
	shardIdx := slot & tokenShardMask
	local := slot >> tokenShardShift
	sh := &r.shards[shardIdx]
	sh.mu.Lock()
	if int(local) >= len(sh.slots) {
		sh.mu.Unlock()
		return zero, false
	}
	s := &sh.slots[local]
	if !s.used || s.gen != gen || s.kind != expectedKind {
		sh.mu.Unlock()
		return zero, false
	}
	v, ok := s.val.(T)
	if !ok {
		sh.mu.Unlock()
		return zero, false
	}
	s.val = nil
	s.used = false
	s.gen = (s.gen + 1) & 0xffffff
	if s.gen == 0 {
		s.gen = 1
	}
	sh.free.push(local)
	sh.mu.Unlock()
	return v, true
}

// Delete removes the registered object for tok if it matches expectedKind.
func (r *ObjRegistry) Delete(expectedKind TokenKind, tok uint64) bool {
	kind, gen, slot := SplitToken(tok)
	if kind != expectedKind {
		return false
	}
	shardIdx := slot & tokenShardMask
	local := slot >> tokenShardShift
	sh := &r.shards[shardIdx]
	sh.mu.Lock()
	if int(local) >= len(sh.slots) {
		sh.mu.Unlock()
		return false
	}
	s := &sh.slots[local]
	if !s.used || s.gen != gen || s.kind != expectedKind {
		sh.mu.Unlock()
		return false
	}
	s.val = nil
	s.used = false
	s.gen = (s.gen + 1) & 0xffffff
	if s.gen == 0 {
		s.gen = 1
	}
	sh.free.push(local)
	sh.mu.Unlock()
	return true
}

// Count returns the total number of live entries of the given TokenKind.
func (r *ObjRegistry) Count(kind TokenKind) int {
	n := 0
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.RLock()
		for j := range sh.slots {
			if sh.slots[j].used && sh.slots[j].kind == kind {
				n++
			}
		}
		sh.mu.RUnlock()
	}
	return n
}

// BorrowReadOnly retrieves the read-only borrowed byte slice for a KindMulticastBuf token.
func (r *ObjRegistry) BorrowReadOnly(tok uint64) ([]byte, bool) {
	ro, ok := r.Get[ReadOnlyBytes](KindMulticastBuf, tok)
	if !ok || ro == nil {
		return nil, false
	}
	return ro.ReadOnlyBytes(), true
}

// DispatchBorrow holds per-actor transient borrow state active ONLY during a
// single synchronous actor Dispatch callback (single-consumer actor ownership,
// zero mutex overhead on hot RPCs).
type DispatchBorrow struct {
	gen     uint32
	active  bool
	data    []byte
	payload any
	actorID uint32
}

func (d *DispatchBorrow) Bind(actorID uint32, data []byte, payload any) uint64 {
	d.gen = (d.gen + 1) & 0xffffff
	if d.gen == 0 {
		d.gen = 1
	}
	d.active = true
	d.data = data
	d.payload = payload
	d.actorID = actorID
	return MakeToken(KindDispatchSlot, d.gen, actorID)
}

func (d *DispatchBorrow) Clear() {
	d.active = false
	d.data = nil
	d.payload = nil
}

func (d *DispatchBorrow) Read(tok uint64) ([]byte, any, bool) {
	kind, gen, slot := SplitToken(tok)
	if kind != KindDispatchSlot {
		return nil, nil, false
	}
	if !d.active || d.gen != gen || d.actorID != slot {
		return nil, nil, false
	}
	return d.data, d.payload, true
}
