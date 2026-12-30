package runtime

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	handleMask     = 0xffffff
	handleMaxSlot  = 0x40000000
	defaultSlotCap = 16
)

type handleSlotTable struct {
	entries []atomic.Pointer[Actor]
}

// HandleRegistry manages 24-bit local actor handles plus local named services,
// matching skynet-src/skynet_handle.c's power-of-two masked slot table while
// keeping Grab and FindName lock-free on the hot read path (atomic slot table
// + Actor.tryGrab + copy-on-write immutable name map).
type HandleRegistry struct {
	mu          sync.Mutex
	harbor      uint32 // shifted into top 8 bits
	handleIndex uint32
	slots       *handleSlotTable
	slotsPtr    atomic.Pointer[handleSlotTable]
	names       map[string]uint32
	handleNames map[uint32][]string
	namesPtr    atomic.Pointer[map[string]uint32]
}

func NewHandleRegistry(harbor uint8) *HandleRegistry {
	st := &handleSlotTable{entries: make([]atomic.Pointer[Actor], defaultSlotCap)}
	emptyNames := make(map[string]uint32)
	h := &HandleRegistry{
		harbor:      uint32(harbor) << 24,
		handleIndex: 1,
		slots:       st,
		names:       emptyNames,
		handleNames: make(map[uint32][]string),
	}
	h.slotsPtr.Store(st)
	h.namesPtr.Store(&emptyNames)
	return h
}

func (h *HandleRegistry) Harbor() uint8 {
	return uint8(h.harbor >> 24)
}

func (h *HandleRegistry) IsRemote(handle uint32) (harbor int, remote bool) {
	hb := handle & ^uint32(handleMask)
	return int(hb >> 24), hb != h.harbor && hb != 0
}

func (h *HandleRegistry) publishNamesLocked() {
	snap := maps.Clone(h.names)
	h.namesPtr.Store(&snap)
}

// Register assigns the next available 24-bit handle to actor.
func (h *HandleRegistry) Register(actor *Actor) uint32 {
	h.mu.Lock()
	defer h.mu.Unlock()
	for {
		entries := h.slots.entries
		slotCount := len(entries)
		id := h.handleIndex
		for i := 0; i < slotCount; i, id = i+1, id+1 {
			if id > handleMask {
				id = 1
			}
			hash := int(id) & (slotCount - 1)
			if entries[hash].Load() == nil {
				handle := id | h.harbor
				actor.handle = handle
				entries[hash].Store(actor)
				h.handleIndex = id + 1
				if h.handleIndex > handleMask {
					h.handleIndex = 1
				}
				return handle
			}
		}
		if slotCount*2 > handleMaxSlot {
			panic("spacenet: handle slot table exhausted")
		}
		newTable := &handleSlotTable{entries: make([]atomic.Pointer[Actor], slotCount*2)}
		newMask := len(newTable.entries) - 1
		for i := range entries {
			if a := entries[i].Load(); a != nil {
				newTable.entries[int(a.handle)&newMask].Store(a)
			}
		}
		h.slots = newTable
		h.slotsPtr.Store(newTable)
	}
}

// Grab returns the live actor for handle with an incremented reference count,
// or nil if retired/missing. Lock-free on the hot path; callers must call
// actor.Release() when done.
func (h *HandleRegistry) Grab(handle uint32) *Actor {
	if handle == 0 {
		return nil
	}
	st := h.slotsPtr.Load()
	entries := st.entries
	a := entries[int(handle)&(len(entries)-1)].Load()
	if a != nil && a.handle == handle && a.tryGrab() {
		return a
	}
	return nil
}

// Retire removes handle (and any names bound to it) and returns the retired actor
// (transferring the registry's reference to the caller, who must Release it).
func (h *HandleRegistry) Retire(handle uint32) *Actor {
	if handle == 0 {
		return nil
	}
	h.mu.Lock()
	entries := h.slots.entries
	hash := int(handle) & (len(entries) - 1)
	a := entries[hash].Load()
	if a == nil || a.handle != handle {
		h.mu.Unlock()
		return nil
	}
	entries[hash].Store(nil)
	if bound, ok := h.handleNames[handle]; ok {
		for _, k := range bound {
			delete(h.names, k)
		}
		delete(h.handleNames, handle)
		h.publishNamesLocked()
	}
	h.mu.Unlock()
	return a
}

// RetireAll removes and returns all currently registered non-reserved actors
// (or all actors including reserved ones when includeReserved is true),
// transferring each actor's registry reference to the caller.
func (h *HandleRegistry) RetireAll(includeReserved ...bool) []*Actor {
	all := len(includeReserved) > 0 && includeReserved[0]
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []*Actor
	entries := h.slots.entries
	namesDirty := false
	for i := range entries {
		a := entries[i].Load()
		if a != nil && (all || !a.reserved) {
			out = append(out, a)
			entries[i].Store(nil)
			if bound, ok := h.handleNames[a.handle]; ok {
				for _, k := range bound {
					delete(h.names, k)
				}
				delete(h.handleNames, a.handle)
				namesDirty = true
			}
		}
	}
	if all && len(h.names) > 0 {
		clear(h.names)
		clear(h.handleNames)
		namesDirty = true
	}
	if namesDirty {
		h.publishNamesLocked()
	}
	return out
}

// SnapshotAll returns all currently registered actors with incremented ref counts.
// Callers must Release each returned actor.
func (h *HandleRegistry) SnapshotAll() []*Actor {
	st := h.slotsPtr.Load()
	entries := st.entries
	out := make([]*Actor, 0, 16)
	for i := range entries {
		if a := entries[i].Load(); a != nil && a.tryGrab() {
			out = append(out, a)
		}
	}
	return out
}

// FindName looks up a local service name (without leading '.') lock-free.
func (h *HandleRegistry) FindName(name string) uint32 {
	m := *h.namesPtr.Load()
	return m[name]
}

// NameHandle binds a local name (without leading '.') to handle if unused.
// Returns (name, true) on success, or ("", false) if already bound.
func (h *HandleRegistry) NameHandle(handle uint32, name string) (string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.names[name]; exists {
		return "", false
	}
	h.names[name] = handle
	h.handleNames[handle] = append(h.handleNames[handle], name)
	h.publishNamesLocked()
	return name, true
}

// FormatHandle formats handle as Skynet's ":xxxxxxxx" hex string.
func FormatHandle(handle uint32) string {
	return fmt.Sprintf(":%08x", handle)
}

// ParseHandle resolves ":hex" or ".localname" to a handle ID.
func (h *HandleRegistry) ParseHandle(s string) uint32 {
	if len(s) == 0 {
		return 0
	}
	if s[0] == ':' {
		v, err := strconv.ParseUint(strings.TrimSpace(s[1:]), 16, 32)
		if err != nil {
			return 0
		}
		return uint32(v)
	}
	if s[0] == '.' {
		return h.FindName(s[1:])
	}
	return 0
}
