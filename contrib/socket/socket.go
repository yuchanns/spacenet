// Package socket provides Skynet-compatible TCP/UDP networking
// (spacenet.socketdriver, spacenet.netpack, spacenet.socket, spacenet.socketchannel,
// spacenet.dns, snax.gateserver, and gate.lua).
package socket

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// Skynet socket message types (matching skynet-src/skynet_socket.h).
const (
	SocketTypeData    = 1
	SocketTypeConnect = 2
	SocketTypeClose   = 3
	SocketTypeAccept  = 4
	SocketTypeError   = 5
	SocketTypeUDP     = 6
	SocketTypeWarning = 7

	udpProtoIPv4 = 1
	udpProtoIPv6 = 2

	// Matches Skynet's WARNING_SIZE (skynet-src/socket_server.c).
	defaultWarnSize = 1024 * 1024
)

const extKey = "contrib.socket.manager"

// SocketEvent is the typed Go payload carried by PTYPE_SOCKET messages.
type SocketEvent struct {
	Type    int
	ID      int
	UD      int
	Data    []byte
	Text    string
	UDPAddr []byte
}

// FormatSocketLog implements runtime.SocketLogFormatter to format PTYPE_SOCKET
// entries in service logs identically to Skynet's skynet_log.c:log_socket.
func (e *SocketEvent) FormatSocketLog() (mtype, id, ud int, data []byte, text string) {
	if e.Type == SocketTypeData || e.Type == SocketTypeUDP {
		data = e.Data
		if data == nil {
			data = []byte{}
		}
		return e.Type, e.ID, e.UD, data, ""
	}
	return e.Type, e.ID, e.UD, nil, e.Text
}

// Option configures the socket contrib.
type Option func(*socketOptions)

type socketOptions struct {
	maxWriteQueueBytes int64
	readIdleTimeout    time.Duration
	writeTimeout       time.Duration
}

// WithMaxWriteQueueBytes bounds the queued outbound write buffer per socket.
// When positive, sends that would exceed the cap fail cleanly (returning false)
// instead of growing the queue unboundedly. Defaults to 0 (unbounded, Skynet parity).
func WithMaxWriteQueueBytes(n int64) Option {
	return func(o *socketOptions) { o.maxWriteQueueBytes = n }
}

// WithReadIdleTimeout sets an optional per-read idle deadline on TCP sockets.
// When positive, stalled peers trigger SocketTypeError after d without data.
// Defaults to 0 (no read deadline, Skynet parity).
func WithReadIdleTimeout(d time.Duration) Option {
	return func(o *socketOptions) { o.readIdleTimeout = d }
}

// WithWriteTimeout sets an optional per-write deadline on TCP sockets.
// When positive, blocked writes trigger SocketTypeError after d.
// Defaults to 0 (no write deadline, Skynet parity).
func WithWriteTimeout(d time.Duration) Option {
	return func(o *socketOptions) { o.writeTimeout = d }
}

// New returns the socket contrib.
func New(opts ...Option) *contrib.Contrib {
	var cfg socketOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return contrib.New("socket",
		contrib.WithInit(func(n *runtime.Node) (io.Closer, error) {
			mgr := newManager(n, cfg)
			n.SetExt(extKey, mgr)
			return mgr, nil
		}),
		contrib.WithFS(subFS),
		contrib.WithPreload("spacenet.socketdriver", preloadSocketDriver),
		contrib.WithPreload("spacenet.netpack", preloadNetpack),
	)
}

func managerFromState(s *moelua.State) (*manager, *runtime.Actor, error) {
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, nil, err
	}
	mgr, ok := actor.Node().Ext[*manager](extKey)
	if !ok || mgr == nil {
		return nil, nil, errors.New("socket contrib not initialized on node")
	}
	return mgr, actor, nil
}

type sockKind int

const (
	kindTCP sockKind = iota + 1
	kindListen
	kindUDP
	kindBind
)

type writeItem struct {
	data []byte
	addr *net.UDPAddr // non-nil for unconnected UDP sendto
}

type writeQueue struct {
	items []writeItem
	head  int
}

func (q *writeQueue) len() int {
	return len(q.items) - q.head
}

func (q *writeQueue) push(it writeItem) {
	q.items = append(q.items, it)
}

func (q *writeQueue) pop() (writeItem, bool) {
	if q.head >= len(q.items) {
		return writeItem{}, false
	}
	it := q.items[q.head]
	q.items[q.head] = writeItem{}
	q.head++
	if q.head >= len(q.items) {
		q.items = q.items[:0]
		q.head = 0
	} else if q.head >= 64 && q.head*2 >= len(q.items) {
		n := copy(q.items, q.items[q.head:])
		clear(q.items[n:])
		q.items = q.items[:n]
		q.head = 0
	}
	return it, true
}

func (q *writeQueue) clear() {
	clear(q.items)
	q.items = nil
	q.head = 0
}

type sockEntry struct {
	id   int
	kind sockKind

	mu           sync.Mutex
	owner        uint32
	conn         net.Conn
	listener     net.Listener
	pktConn      net.PacketConn
	bindFile     *os.File
	bindPollable bool
	bindDone     chan struct{}
	udpPeer      *net.UDPAddr
	localAddr    string
	listenSock   string
	peerAddr     string

	connecting    bool
	started       bool
	readerRunning bool
	paused        bool
	pauseCond     *sync.Cond
	writeCond     *sync.Cond
	stopCh        chan struct{}
	readClosed    bool
	errored       bool
	closing       bool
	closed        bool
	closeSent     bool

	highQ         writeQueue
	lowQ          writeQueue
	wbSize        int64
	warnSize      int64
	writing       bool
	writerRunning bool

	statRead  atomic.Uint64
	statWrite atomic.Uint64
	statRTime atomic.Uint64
	statWTime atomic.Uint64
}

type manager struct {
	node         *runtime.Node
	opts         socketOptions
	nextID       atomic.Int32
	poolChunkSeq atomic.Uint64

	mu      sync.RWMutex
	sockets map[int]*sockEntry
	closed  atomic.Bool

	stdinMu          sync.Mutex
	stdinEntry       *sockEntry
	stdinDone        chan struct{}
	stdinPumpFile    *os.File
	stdinPumpRunning bool
}

func newManager(n *runtime.Node, opts socketOptions) *manager {
	return &manager{
		node:    n,
		opts:    opts,
		sockets: make(map[int]*sockEntry),
	}
}

func (m *manager) nextPoolChunkID() uint32 {
	for {
		id := uint32(m.poolChunkSeq.Add(1))
		if id != 0 {
			return id
		}
	}
}

func (m *manager) nextPositiveID() int {
	for {
		cur := m.nextID.Load()
		next := cur + 1
		if next <= 0 {
			next = 1
		}
		if m.nextID.CompareAndSwap(cur, next) {
			return int(next)
		}
	}
}

func (m *manager) allocEntry(kind sockKind, owner uint32, initFn func(*sockEntry)) *sockEntry {
	e := &sockEntry{
		kind:   kind,
		owner:  owner,
		stopCh: make(chan struct{}),
	}
	e.pauseCond = sync.NewCond(&e.mu)
	e.writeCond = sync.NewCond(&e.mu)
	if initFn != nil {
		initFn(e)
	}
	m.mu.Lock()
	closed := m.closed.Load()
	if !closed {
		for {
			id := m.nextPositiveID()
			if _, exists := m.sockets[id]; !exists {
				e.id = id
				m.sockets[id] = e
				break
			}
		}
	} else {
		e.id = m.nextPositiveID()
	}
	m.mu.Unlock()
	if closed {
		e.forceClose(m, false)
	}
	return e
}

func (m *manager) get(id int) *sockEntry {
	m.mu.RLock()
	e := m.sockets[id]
	m.mu.RUnlock()
	return e
}

func (m *manager) remove(id int) {
	m.mu.Lock()
	delete(m.sockets, id)
	m.mu.Unlock()
}

func (m *manager) Close() error {
	m.mu.Lock()
	if !m.closed.CompareAndSwap(false, true) {
		m.mu.Unlock()
		return nil
	}
	all := make([]*sockEntry, 0, len(m.sockets))
	for _, e := range m.sockets {
		all = append(all, e)
	}
	clear(m.sockets)
	m.mu.Unlock()

	for _, e := range all {
		e.forceClose(m, false)
	}
	return nil
}

func (m *manager) emit(owner uint32, ev *SocketEvent) bool {
	if m.closed.Load() || owner == 0 {
		return false
	}
	return m.node.PushTypedMessage(owner, runtime.Message{
		Source:  0,
		Session: 0,
		Type:    runtime.PTypeSocket,
		Payload: ev,
	})
}

// failTransport marks the entry errored, closes its underlying connection,
// drops queued writes, and emits SocketTypeError while keeping the entry
// registered so a subsequent shutdown/close from Lua can deliver SocketTypeClose
// (matching Skynet's socket_server.c). If the owner cannot be reached, the entry
// is retired immediately.
func (e *sockEntry) failTransport(m *manager, err error) {
	e.mu.Lock()
	if e.closed || e.closing || e.errored {
		e.mu.Unlock()
		return
	}
	e.errored = true
	e.connecting = false
	conn := e.conn
	pc := e.pktConn
	owner := e.owner
	e.highQ.clear()
	e.lowQ.clear()
	e.wbSize = 0
	e.warnSize = 0
	e.writing = false
	e.pauseCond.Broadcast()
	e.writeCond.Broadcast()
	e.mu.Unlock()

	if conn != nil {
		_ = conn.Close()
	}
	if pc != nil {
		_ = pc.Close()
	}
	if !m.emit(owner, &SocketEvent{
		Type: SocketTypeError,
		ID:   e.id,
		Text: err.Error(),
	}) {
		e.forceClose(m, false)
	}
}

// halfCloseRead reports remote read-side EOF while preserving the socket entry
// and underlying TCP connection so the owner can flush queued writes or write a
// final response before closing (matching Skynet's SOCKET_TYPE_HALFCLOSE_READ).
func (e *sockEntry) halfCloseRead(m *manager) {
	e.mu.Lock()
	if e.closed || e.readClosed {
		e.mu.Unlock()
		return
	}
	e.readClosed = true
	owner := e.owner
	sendClose := !e.closeSent
	if sendClose {
		e.closeSent = true
	}
	e.mu.Unlock()

	if sendClose {
		if !m.emit(owner, &SocketEvent{
			Type: SocketTypeClose,
			ID:   e.id,
		}) {
			e.forceClose(m, false)
		}
	}
}

func (e *sockEntry) forceClose(m *manager, notify bool) {
	e.mu.Lock()
	alreadyClosed := e.closed
	e.closed = true
	e.closing = true
	e.connecting = false
	e.paused = false
	e.pauseCond.Broadcast()
	e.writeCond.Broadcast()
	conn := e.conn
	ln := e.listener
	pc := e.pktConn
	bf := e.bindFile
	bp := e.bindPollable
	owner := e.owner
	sendClose := notify && !e.closeSent
	if sendClose {
		e.closeSent = true
	}
	e.highQ.clear()
	e.lowQ.clear()
	e.wbSize = 0
	e.writing = false
	e.mu.Unlock()

	if !alreadyClosed {
		close(e.stopCh)
		if conn != nil {
			_ = conn.Close()
		}
		if ln != nil {
			_ = ln.Close()
		}
		if pc != nil {
			_ = pc.Close()
		}
		if bf != nil && bp {
			_ = bf.SetReadDeadline(time.Now())
		}
		if e.kind == kindBind {
			m.stdinMu.Lock()
			if m.stdinEntry == e {
				m.stdinEntry = nil
			}
			m.stdinMu.Unlock()
		}
		m.remove(e.id)
	}
	if sendClose {
		m.emit(owner, &SocketEvent{
			Type: SocketTypeClose,
			ID:   e.id,
		})
	}
}

// closeGraceful mirrors socket_server.c:close_socket.
// When no outbound writes remain (or while still dialing), it closes immediately.
// When outbound writes are pending, it stops reading immediately (SHUT_RD),
// emits SOCKET_CLOSE immediately (if not already emitted by peer EOF), and lets
// the persistent writer drain pending data before retiring the socket.
func (e *sockEntry) closeGraceful(m *manager) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	if e.connecting || (!e.writing && e.highQ.len() == 0 && e.lowQ.len() == 0) {
		e.mu.Unlock()
		e.forceClose(m, true)
		return
	}
	e.closing = true
	alreadyReadClosed := e.readClosed
	e.readClosed = true
	e.paused = false
	conn := e.conn
	owner := e.owner
	sendClose := !e.closeSent
	if sendClose {
		e.closeSent = true
	}
	e.pauseCond.Broadcast()
	e.writeCond.Broadcast()
	e.mu.Unlock()

	if !alreadyReadClosed {
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.CloseRead()
		}
	}
	if sendClose {
		m.emit(owner, &SocketEvent{
			Type: SocketTypeClose,
			ID:   e.id,
		})
	}
}

func (e *sockEntry) enqueueWrite(m *manager, item writeItem, low bool) bool {
	e.mu.Lock()
	if e.closed || e.closing || e.errored {
		e.mu.Unlock()
		return false
	}
	// Reject writes on listen/bind sockets and unstarted accepted sockets
	// (matching socket_server.c:send_socket).
	if e.kind == kindListen || e.kind == kindBind {
		e.mu.Unlock()
		return false
	}
	if e.kind == kindTCP && !e.connecting && !e.started {
		e.mu.Unlock()
		return false
	}
	if m.opts.maxWriteQueueBytes > 0 && e.wbSize+int64(len(item.data)) > m.opts.maxWriteQueueBytes {
		e.mu.Unlock()
		return false
	}
	if e.kind == kindUDP && item.addr == nil && e.udpPeer != nil {
		peerCopy := *e.udpPeer
		item.addr = &peerCopy
	}
	// When idle on TCP, promote even low-priority writes to highQ
	// (matching socket_server.c:send_socket).
	if low && (e.writing || e.highQ.len() > 0 || e.lowQ.len() > 0 || e.kind != kindTCP) {
		e.lowQ.push(item)
	} else {
		e.highQ.push(item)
	}
	e.wbSize += int64(len(item.data))
	var warnKB int
	if e.wbSize >= defaultWarnSize && e.wbSize >= e.warnSize {
		warnKB = int((e.wbSize + 1023) / 1024)
		if e.warnSize == 0 {
			e.warnSize = defaultWarnSize * 2
		} else {
			for e.warnSize <= e.wbSize {
				e.warnSize *= 2
			}
		}
	}
	owner := e.owner
	e.writing = true
	spawn := false
	if !e.writerRunning {
		e.writerRunning = true
		spawn = true
	} else {
		e.writeCond.Signal()
	}
	e.mu.Unlock()

	if warnKB > 0 {
		m.emit(owner, &SocketEvent{
			Type: SocketTypeWarning,
			ID:   e.id,
			UD:   warnKB,
		})
	}
	if spawn {
		go e.writerLoop(m)
	}
	return true
}

func (e *sockEntry) writerLoop(m *manager) {
	var batchBacking [][]byte
	var batchBufs net.Buffers
	for {
		e.mu.Lock()
		for !e.closed && !e.errored {
			if e.connecting && !e.closing {
				e.writeCond.Wait()
				continue
			}
			if e.highQ.len() == 0 && e.lowQ.len() == 0 {
				if e.closing {
					break
				}
				e.writing = false
				if e.warnSize > 0 {
					e.warnSize = 0
					owner := e.owner
					e.mu.Unlock()
					m.emit(owner, &SocketEvent{
						Type: SocketTypeWarning,
						ID:   e.id,
						UD:   0,
					})
					e.mu.Lock()
					continue
				}
				e.writeCond.Wait()
				continue
			}
			break
		}
		if e.closed || e.errored {
			e.writing = false
			e.writerRunning = false
			closing := e.closing && !e.closed
			e.mu.Unlock()
			if closing {
				e.forceClose(m, true)
			}
			return
		}
		if e.highQ.len() == 0 && e.lowQ.len() == 0 {
			e.writing = false
			e.writerRunning = false
			e.mu.Unlock()
			e.forceClose(m, true)
			return
		}
		var item writeItem
		var batchBytes int64
		batched := false
		if e.kind == kindUDP {
			if it, ok := e.highQ.pop(); ok {
				item = it
			} else {
				item, _ = e.lowQ.pop()
			}
			batchBytes = int64(len(item.data))
		} else {
			q := &e.highQ
			if q.len() == 0 {
				q = &e.lowQ
			}
			item, _ = q.pop()
			batchBytes = int64(len(item.data))
			if q.len() > 0 {
				if batchBacking == nil {
					batchBacking = make([][]byte, 0, 64)
				}
				batchBacking = append(batchBacking[:0], item.data)
				for len(batchBacking) < cap(batchBacking) {
					it, ok := q.pop()
					if !ok {
						break
					}
					batchBacking = append(batchBacking, it.data)
					batchBytes += int64(len(it.data))
				}
				batched = true
			}
		}
		e.writing = true
		conn := e.conn
		pc := e.pktConn
		e.mu.Unlock()

		var n int64
		var err error
		if e.kind == kindUDP {
			var nw int
			if pc != nil && item.addr != nil {
				nw, err = pc.WriteTo(item.data, item.addr)
			} else if conn != nil {
				nw, err = conn.Write(item.data)
			} else {
				err = errors.New("udp socket not bound or connected")
			}
			n = int64(nw)
		} else if conn != nil {
			if m.opts.writeTimeout > 0 {
				_ = conn.SetWriteDeadline(time.Now().Add(m.opts.writeTimeout))
			}
			if !batched {
				var nw int
				nw, err = conn.Write(item.data)
				n = int64(nw)
			} else {
				batchBufs = net.Buffers(batchBacking)
				n, err = batchBufs.WriteTo(conn)
				clear(batchBacking)
				batchBacking = batchBacking[:0]
				batchBufs = nil
			}
		} else {
			err = errors.New("socket not connected")
		}

		if n > 0 {
			e.statWrite.Add(uint64(n))
			e.statWTime.Store(m.node.Timer().Now())
		}

		e.mu.Lock()
		e.wbSize -= batchBytes
		if e.wbSize < 0 {
			e.wbSize = 0
		}
		if err != nil && e.kind != kindUDP {
			e.writing = false
			e.writerRunning = false
			closed := e.closed
			errored := e.errored
			closing := e.closing
			e.mu.Unlock()
			if closing && !closed {
				e.forceClose(m, true)
			} else if !closed && !errored {
				e.failTransport(m, err)
			}
			return
		}
		e.mu.Unlock()
	}
}

func (e *sockEntry) startTCPReader(m *manager) {
	e.mu.Lock()
	if e.closed || e.errored || e.readClosed || e.readerRunning || e.conn == nil {
		e.mu.Unlock()
		return
	}
	e.readerRunning = true
	conn := e.conn
	e.mu.Unlock()

	go func() {
		buf := make([]byte, 32*1024)
		for {
			e.mu.Lock()
			for e.paused && !e.closed && !e.errored && !e.readClosed {
				e.pauseCond.Wait()
			}
			if e.closed || e.errored || e.readClosed {
				e.mu.Unlock()
				return
			}
			e.mu.Unlock()

			if m.opts.readIdleTimeout > 0 {
				_ = conn.SetReadDeadline(time.Now().Add(m.opts.readIdleTimeout))
			}
			n, err := conn.Read(buf)
			e.mu.Lock()
			owner := e.owner
			closed := e.closed
			errored := e.errored
			closing := e.closing
			readClosed := e.readClosed
			paused := e.paused
			e.mu.Unlock()

			if n > 0 && !closed && !errored && !readClosed {
				e.statRead.Add(uint64(n))
				e.statRTime.Store(m.node.Timer().Now())
				cp := make([]byte, n)
				copy(cp, buf[:n])
				if !m.emit(owner, &SocketEvent{
					Type: SocketTypeData,
					ID:   e.id,
					UD:   n,
					Data: cp,
				}) {
					e.forceClose(m, false)
					return
				}
			}
			if err != nil {
				if closed || errored || readClosed || closing {
					return
				}
				var ne net.Error
				if m.opts.readIdleTimeout > 0 && paused && errors.As(err, &ne) && ne.Timeout() {
					continue
				}
				if errors.Is(err, io.EOF) {
					e.halfCloseRead(m)
				} else {
					e.failTransport(m, err)
				}
				return
			}
		}
	}()
}

func (e *sockEntry) startAcceptLoop(m *manager) {
	e.mu.Lock()
	if e.closed || e.readerRunning || e.listener == nil {
		e.mu.Unlock()
		return
	}
	e.readerRunning = true
	ln := e.listener
	e.mu.Unlock()

	go func() {
		var tempDelay time.Duration
		for {
			e.mu.Lock()
			for e.paused && !e.closed && !e.closing && !e.errored {
				e.pauseCond.Wait()
			}
			if e.closed || e.closing || e.errored {
				e.mu.Unlock()
				return
			}
			e.mu.Unlock()

			conn, err := ln.Accept()
			e.mu.Lock()
			owner := e.owner
			closing := e.closing || e.closed
			e.mu.Unlock()
			if err != nil {
				if closing || errors.Is(err, net.ErrClosed) {
					e.forceClose(m, true)
					return
				}
				if !m.emit(owner, &SocketEvent{
					Type: SocketTypeError,
					ID:   e.id,
					Text: err.Error(),
				}) {
					e.forceClose(m, false)
					return
				}
				if tempDelay == 0 {
					tempDelay = 5 * time.Millisecond
				} else {
					tempDelay *= 2
					if tempDelay > time.Second {
						tempDelay = time.Second
					}
				}
				timer := time.NewTimer(tempDelay)
				select {
				case <-timer.C:
				case <-e.stopCh:
					timer.Stop()
					return
				}
				continue
			}
			tempDelay = 0
			e.statRead.Add(1)
			e.statRTime.Store(m.node.Timer().Now())

			peerAddr := conn.RemoteAddr().String()
			child := m.allocEntry(kindTCP, owner, func(c *sockEntry) {
				c.conn = conn
				c.peerAddr = peerAddr
				c.paused = true // 0 reader goroutines until driver.start(newid)!
			})

			if !m.emit(owner, &SocketEvent{
				Type: SocketTypeAccept,
				ID:   e.id,
				UD:   child.id,
				Text: peerAddr,
			}) {
				child.forceClose(m, false)
				e.forceClose(m, false)
				return
			}
		}
	}()
}

func (e *sockEntry) startUDPReader(m *manager) {
	e.mu.Lock()
	if e.closed || e.readerRunning || e.pktConn == nil {
		e.mu.Unlock()
		return
	}
	e.readerRunning = true
	pc := e.pktConn
	e.mu.Unlock()

	go func() {
		buf := make([]byte, 65536)
		for {
			e.mu.Lock()
			for e.paused && !e.closed && !e.closing && !e.errored {
				e.pauseCond.Wait()
			}
			if e.closed || e.closing || e.errored {
				e.mu.Unlock()
				return
			}
			e.mu.Unlock()

			n, addr, err := pc.ReadFrom(buf)
			e.mu.Lock()
			owner := e.owner
			closing := e.closing || e.closed || e.errored
			e.mu.Unlock()
			if err != nil {
				if !closing {
					e.failTransport(m, err)
				}
				return
			}
			e.statRead.Add(uint64(n))
			e.statRTime.Store(m.node.Timer().Now())
			cp := make([]byte, n)
			copy(cp, buf[:n])
			var encodedAddr []byte
			if uaddr, ok := addr.(*net.UDPAddr); ok {
				encodedAddr = encodeUDPAddr(uaddr)
			}
			if !m.emit(owner, &SocketEvent{
				Type:    SocketTypeUDP,
				ID:      e.id,
				UD:      n,
				Data:    cp,
				UDPAddr: encodedAddr,
			}) {
				e.forceClose(m, false)
				return
			}
		}
	}()
}

func encodeUDPAddr(u *net.UDPAddr) []byte {
	if ip4 := u.IP.To4(); ip4 != nil {
		out := make([]byte, 1+2+4)
		out[0] = udpProtoIPv4
		binary.BigEndian.PutUint16(out[1:3], uint16(u.Port))
		copy(out[3:7], ip4)
		return out
	}
	ip16 := u.IP.To16()
	out := make([]byte, 1+2+16)
	out[0] = udpProtoIPv6
	binary.BigEndian.PutUint16(out[1:3], uint16(u.Port))
	copy(out[3:19], ip16)
	return out
}

func decodeUDPAddr(raw []byte) (*net.UDPAddr, error) {
	if len(raw) == 1+2+4 && raw[0] == udpProtoIPv4 {
		port := int(binary.BigEndian.Uint16(raw[1:3]))
		ip := make(net.IP, 4)
		copy(ip, raw[3:7])
		return &net.UDPAddr{IP: ip, Port: port}, nil
	}
	if len(raw) == 1+2+16 && raw[0] == udpProtoIPv6 {
		port := int(binary.BigEndian.Uint16(raw[1:3]))
		ip := make(net.IP, 16)
		copy(ip, raw[3:19])
		return &net.UDPAddr{IP: ip, Port: port}, nil
	}
	return nil, errors.New("Invalid udp address")
}

func extractSocketEvent(node *runtime.Node, actor *runtime.Actor, v moelua.Value) (*SocketEvent, error) {
	tok, ok := runtime.ExtractToken(v)
	if !ok || tok == 0 {
		return nil, errors.New("invalid socket message token")
	}
	kind, _, _ := runtime.SplitToken(tok)
	switch kind {
	case runtime.KindDispatchSlot:
		if _, payload, ok := actor.Borrow().Read(tok); ok {
			if ev, ok := payload.(*SocketEvent); ok {
				return ev, nil
			}
		}
	case runtime.KindSocketEvt:
		if ev, ok := node.Objs().Get[*SocketEvent](runtime.KindSocketEvt, tok); ok {
			return ev, nil
		}
	}
	return nil, errors.New("not a socket event")
}

func parseHostPort(s *moelua.State, args []moelua.Value, addrIdx, portIdx int) (string, int, error) {
	addr, err := s.CheckString(args, addrIdx+1)
	if err != nil {
		return "", 0, err
	}
	if portIdx < len(args) && !args[portIdx].IsNil() {
		port, err := s.CheckInteger(args, portIdx+1)
		if err != nil || port < 0 || port > 65535 {
			return "", 0, fmt.Errorf("Invalid port in address %s.", addr)
		}
		return addr, int(port), nil
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("Invalid address %s.", addr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return "", 0, fmt.Errorf("Invalid port in address %s.", addr)
	}
	return host, port, nil
}

// luaSendElemView returns a transient string view for elem (valid only until
// the next Lua VM call or GC), avoiding per-element string clones while matching
// lua-socket.c's lua_tolstring handling of strings and numbers.
func luaSendElemView(s *moelua.State, v moelua.Value) (string, bool) {
	if v.IsString() {
		return s.StringView(v)
	}
	if v.IsNumber() {
		return s.FormatValue(v), true
	}
	return "", false
}

func extractSendPayload(node *runtime.Node, actor *runtime.Actor, s *moelua.State, args []moelua.Value, idx int) ([]byte, error) {
	if idx >= len(args) {
		return nil, errors.New("missing send buffer")
	}
	v := args[idx]
	switch {
	case v.IsTable():
		// Match lua-socket.c:519-552 two-pass count_size + concat_table without
		// cloning each Lua string; transient StringView slices are consumed before
		// the next GetIndex call.
		totalLen := 0
		for i := int64(1); ; i++ {
			elem, err := s.GetIndex(v, i)
			if err != nil {
				return nil, err
			}
			if elem.IsNil() {
				break
			}
			str, ok := luaSendElemView(s, elem)
			if !ok {
				return nil, fmt.Errorf("string expected, got %s", elem.TypeName())
			}
			totalLen += len(str)
		}
		var out []byte
		if totalLen > 0 {
			out = make([]byte, totalLen)
		}
		pos := 0
		rem := totalLen
		for i := int64(1); ; i++ {
			elem, err := s.GetIndex(v, i)
			if err != nil {
				return nil, err
			}
			if elem.IsNil() {
				break
			}
			str, ok := luaSendElemView(s, elem)
			if !ok || rem < len(str) {
				break
			}
			copy(out[pos:], str)
			pos += len(str)
			rem -= len(str)
		}
		if rem != 0 {
			return nil, errors.New("Invalid strings table")
		}
		return out, nil
	case v.IsLightUD():
		tok, ok := runtime.ExtractToken(v)
		if !ok {
			return nil, errors.New("invalid lightuserdata buffer")
		}
		sz := -1
		if idx+1 < len(args) && !args[idx+1].IsNil() {
			sv, err := s.CheckInteger(args, idx+2)
			if err != nil {
				return nil, err
			}
			if sv < 0 {
				return nil, s.ArgError(idx+2, "non-negative integer expected")
			}
			sz = int(sv)
		}
		if tok == 0 {
			if sz > 0 {
				return nil, errors.New("null lightuserdata buffer with non-zero size")
			}
			return nil, nil
		}
		kind, _, _ := runtime.SplitToken(tok)
		switch kind {
		case runtime.KindMsgBuf:
			buf, ok := node.Msgs().Borrow(tok)
			if !ok {
				return nil, errors.New("invalid or freed lightuserdata buffer")
			}
			if sz >= 0 && sz > len(buf) {
				return nil, errors.New("send size exceeds buffer length")
			}
			buf, ok = node.Msgs().Take(tok)
			if !ok {
				return nil, errors.New("invalid or freed lightuserdata buffer")
			}
			if sz >= 0 {
				return buf[:sz], nil
			}
			return buf, nil
		case runtime.KindDispatchSlot:
			data, _, ok := actor.Borrow().Read(tok)
			if !ok {
				return nil, errors.New("invalid or expired dispatch buffer")
			}
			if sz >= 0 && sz > len(data) {
				return nil, errors.New("send size exceeds buffer length")
			}
			if sz >= 0 {
				data = data[:sz]
			}
			cp := make([]byte, len(data))
			copy(cp, data)
			return cp, nil
		default:
			return nil, errors.New("invalid lightuserdata buffer kind")
		}
	default:
		str, err := s.CheckString(args, idx+1)
		if err != nil {
			return nil, err
		}
		return []byte(str), nil
	}
}

func preloadSocketDriver(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mgr, _, err := managerFromState(s)
	if err != nil {
		return nil, err
	}

	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 30)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	funcs := []struct {
		name string
		fn   moelua.GoFunc
	}{
		{"buffer", mgr.lNewBuffer},
		{"push", mgr.lPushBuffer},
		{"pop", mgr.lPopBuffer},
		{"drop", mgr.lDrop},
		{"readall", mgr.lReadAll},
		{"clear", mgr.lClearBuffer},
		{"readline", mgr.lReadLine},
		{"str2p", mgr.lStr2P},
		{"header", mgr.lHeader},
		{"info", mgr.lInfo},
		{"unpack", mgr.lUnpack},
		{"connect", mgr.lConnect},
		{"close", mgr.lClose},
		{"shutdown", mgr.lShutdown},
		{"listen", mgr.lListen},
		{"send", mgr.lSend},
		{"lsend", mgr.lSendLow},
		{"bind", mgr.lBind},
		{"start", mgr.lStart},
		{"pause", mgr.lPause},
		{"nodelay", mgr.lNoDelay},
		{"udp", mgr.lUDP},
		{"udp_connect", mgr.lUDPConnect},
		{"udp_dial", mgr.lUDPDial},
		{"udp_listen", mgr.lUDPListen},
		{"udp_send", mgr.lUDPSend},
		{"udp_address", mgr.lUDPAddress},
		{"resolve", mgr.lResolve},
	}
	for _, entry := range funcs {
		fv, ferr := s.NewFunc("socketdriver."+entry.name, entry.fn)
		if ferr != nil {
			return nil, ferr
		}
		if err := tbl.SetString(entry.name, fv); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{tbl.Value()}, nil
}

func (m *manager) lUnpack(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	if len(args) < 1 {
		return nil, errors.New("unpack requires (msg, sz)")
	}
	if _, err := s.CheckInteger(args, 2); err != nil {
		return nil, err
	}
	actor, err := runtime.ActorFromState(s)
	if err != nil {
		return nil, err
	}
	ev, err := extractSocketEvent(m.node, actor, args[0])
	if err != nil {
		return nil, err
	}

	if ev.Type == SocketTypeUDP && len(ev.UDPAddr) > 0 {
		addrVal, serr := s.NewString(string(ev.UDPAddr))
		if serr != nil {
			return nil, serr
		}
		tok := m.node.Msgs().Alloc(ev.Data)
		return []moelua.Value{
			moelua.Int(int64(ev.Type)),
			moelua.Int(int64(ev.ID)),
			moelua.Int(int64(ev.UD)),
			runtime.LightUDToken(tok),
			addrVal,
		}, nil
	}

	var fourth moelua.Value
	if ev.Type == SocketTypeData || ev.Type == SocketTypeUDP {
		tok := m.node.Msgs().Alloc(ev.Data)
		fourth = runtime.LightUDToken(tok)
	} else {
		var serr error
		fourth, serr = s.NewString(ev.Text)
		if serr != nil {
			return nil, serr
		}
	}
	return []moelua.Value{
		moelua.Int(int64(ev.Type)),
		moelua.Int(int64(ev.ID)),
		moelua.Int(int64(ev.UD)),
		fourth,
	}, nil
}

func (m *manager) lListen(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	host, port, err := parseHostPort(s, args, 0, 1)
	if err != nil {
		return nil, err
	}
	// Validate optional 3rd argument backlog matching lua-socket.c:507
	// (luaL_optinteger(L, 3, BACKLOG)). Go's net.Listen delegates the kernel
	// listen queue length to the OS default.
	if _, err := s.OptInteger(args, 3, 32); err != nil {
		return nil, err
	}
	if host == "" {
		host = "0.0.0.0"
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("Listen error: %w", err)
	}
	actualAddr := ln.Addr().(*net.TCPAddr)
	actualIP := actualAddr.IP.String()
	actualPort := actualAddr.Port

	e := m.allocEntry(kindListen, actor.Handle(), func(entry *sockEntry) {
		entry.listener = ln
		entry.localAddr = actualIP
		entry.listenSock = ln.Addr().String()
	})

	// CRITICAL Skynet contract: emit CONNECT with actual IP & port immediately before driver.start!
	m.emit(actor.Handle(), &SocketEvent{
		Type: SocketTypeConnect,
		ID:   e.id,
		UD:   actualPort,
		Text: actualIP,
	})
	return []moelua.Value{moelua.Int(int64(e.id))}, nil
}

func (m *manager) lConnect(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	host, port, err := parseHostPort(s, args, 0, 1)
	if err != nil {
		return nil, err
	}
	if port == 0 {
		return nil, errors.New("Invalid port")
	}
	e := m.allocEntry(kindTCP, actor.Handle(), func(entry *sockEntry) {
		entry.connecting = true
	})
	target := net.JoinHostPort(host, strconv.Itoa(port))

	go func() {
		ctx, cancel := context.WithCancel(context.Background())
		dialDone := make(chan struct{})
		go func() {
			select {
			case <-e.stopCh:
				cancel()
			case <-dialDone:
			}
		}()
		var dialer net.Dialer
		conn, derr := dialer.DialContext(ctx, "tcp", target)
		close(dialDone)
		cancel()
		if derr != nil {
			e.failTransport(m, derr)
			return
		}
		peerAddr := conn.RemoteAddr().String()
		e.mu.Lock()
		if e.closed || e.closing || e.errored {
			e.mu.Unlock()
			_ = conn.Close()
			return
		}
		e.conn = conn
		e.peerAddr = peerAddr
		e.connecting = false
		e.started = true
		owner := e.owner
		e.writeCond.Broadcast()
		e.mu.Unlock()

		if !m.emit(owner, &SocketEvent{
			Type: SocketTypeConnect,
			ID:   e.id,
			Text: peerAddr,
		}) {
			e.forceClose(m, false)
			return
		}
		e.startTCPReader(m)
	}()

	return []moelua.Value{moelua.Int(int64(e.id))}, nil
}

func (m *manager) lStart(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	id := int(idVal)
	e := m.get(id)
	if e == nil {
		m.emit(actor.Handle(), &SocketEvent{
			Type: SocketTypeError,
			ID:   id,
			Text: "invalid socket",
		})
		return nil, nil
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		m.emit(actor.Handle(), &SocketEvent{
			Type: SocketTypeError,
			ID:   id,
			Text: "invalid socket",
		})
		return nil, nil
	}
	if e.errored || e.readClosed || e.closing {
		e.mu.Unlock()
		m.emit(actor.Handle(), &SocketEvent{
			Type: SocketTypeError,
			ID:   e.id,
			Text: "socket closed",
		})
		return nil, nil
	}
	wasStarted := e.started
	needReader := !e.readerRunning
	e.owner = actor.Handle()
	e.started = true
	e.paused = false
	e.pauseCond.Broadcast()
	kind := e.kind
	e.mu.Unlock()

	text := "start"
	if wasStarted {
		text = "transfer"
	}

	switch kind {
	case kindListen:
		m.emit(actor.Handle(), &SocketEvent{
			Type: SocketTypeConnect,
			ID:   e.id,
			Text: text,
		})
		if needReader {
			e.startAcceptLoop(m)
		}
	case kindTCP:
		m.emit(actor.Handle(), &SocketEvent{
			Type: SocketTypeConnect,
			ID:   e.id,
			Text: text,
		})
		if needReader {
			e.startTCPReader(m)
		}
	case kindUDP:
		m.emit(actor.Handle(), &SocketEvent{
			Type: SocketTypeConnect,
			ID:   e.id,
			Text: "transfer",
		})
		if needReader {
			e.startUDPReader(m)
		}
	case kindBind:
		m.emit(actor.Handle(), &SocketEvent{
			Type: SocketTypeConnect,
			ID:   e.id,
			Text: "transfer",
		})
	}
	return nil, nil
}

func (m *manager) lPause(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	e := m.get(int(idVal))
	if e != nil {
		e.mu.Lock()
		e.paused = true
		e.mu.Unlock()
	}
	return nil, nil
}

func (m *manager) lClose(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	e := m.get(int(idVal))
	if e != nil {
		e.closeGraceful(m)
	}
	return nil, nil
}

func (m *manager) lShutdown(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	e := m.get(int(idVal))
	if e != nil {
		e.forceClose(m, true)
	}
	return nil, nil
}

func (m *manager) lNoDelay(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	e := m.get(int(idVal))
	if e != nil {
		e.mu.Lock()
		conn := e.conn
		e.mu.Unlock()
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
	}
	return nil, nil
}

func (m *manager) lSend(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return m.sendImpl(s, args, false)
}

func (m *manager) lSendLow(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	return m.sendImpl(s, args, true)
}

func (m *manager) sendImpl(s *moelua.State, args []moelua.Value, low bool) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	id := int(idVal)
	data, err := extractSendPayload(m.node, actor, s, args, 1)
	if err != nil {
		return nil, err
	}
	e := m.get(id)
	if e == nil {
		return []moelua.Value{moelua.Bool(false)}, nil
	}
	okSend := e.enqueueWrite(m, writeItem{data: data}, low)
	return []moelua.Value{moelua.Bool(okSend)}, nil
}

func (m *manager) lBind(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	fdVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	fd := int(fdVal)
	if fd != 0 {
		return nil, fmt.Errorf("socket.bind: binding os fd %d is not supported (only stdin fd 0 is supported)", fd)
	}
	stdin := os.Stdin
	if stdin == nil {
		return nil, errors.New("socket.bind: stdin is unavailable")
	}
	fi, statErr := stdin.Stat()
	if statErr != nil {
		return nil, fmt.Errorf("socket.bind: stdin is unreadable: %w", statErr)
	}

	// Retire any prior bound stdin entry and wait for a pollable reader to finish
	// before clearing the read deadline for the new socket.
	m.stdinMu.Lock()
	prev := m.stdinEntry
	prevDone := m.stdinDone
	m.stdinEntry = nil
	m.stdinDone = nil
	m.stdinMu.Unlock()
	if prev != nil {
		prev.forceClose(m, false)
	}
	if prevDone != nil {
		select {
		case <-prevDone:
		case <-time.After(500 * time.Millisecond):
		}
	}

	pollable := stdin.SetReadDeadline(time.Time{}) == nil
	e := m.allocEntry(kindBind, actor.Handle(), func(entry *sockEntry) {
		entry.bindFile = stdin
		entry.bindPollable = pollable
		entry.started = true
		entry.readerRunning = true
	})
	owner := actor.Handle()

	if !m.emit(owner, &SocketEvent{
		Type: SocketTypeConnect,
		ID:   e.id,
		Text: "binding",
	}) {
		e.forceClose(m, false)
		return []moelua.Value{moelua.Int(int64(e.id))}, nil
	}

	switch {
	case pollable:
		done := make(chan struct{})
		e.bindDone = done
		m.stdinMu.Lock()
		m.stdinEntry = e
		m.stdinDone = done
		m.stdinMu.Unlock()

		go func() {
			defer func() {
				_ = stdin.SetReadDeadline(time.Time{})
				close(done)
			}()
			buf := make([]byte, 4096)
			for {
				e.mu.Lock()
				for e.paused && !e.closed && !e.errored {
					e.pauseCond.Wait()
				}
				closed := e.closed || e.errored
				e.mu.Unlock()
				if closed {
					return
				}
				n, rerr := stdin.Read(buf)
				e.mu.Lock()
				closed = e.closed || e.errored
				curOwner := e.owner
				e.mu.Unlock()
				if closed {
					return
				}
				if n > 0 {
					cp := make([]byte, n)
					copy(cp, buf[:n])
					if !m.emit(curOwner, &SocketEvent{
						Type: SocketTypeData,
						ID:   e.id,
						UD:   n,
						Data: cp,
					}) {
						e.forceClose(m, false)
						return
					}
				}
				if rerr != nil {
					if errors.Is(rerr, os.ErrDeadlineExceeded) {
						e.mu.Lock()
						closed = e.closed || e.errored
						e.mu.Unlock()
						if closed {
							return
						}
						continue
					}
					if errors.Is(rerr, io.EOF) {
						e.forceClose(m, true)
					} else {
						e.failTransport(m, rerr)
					}
					return
				}
			}
		}()

	case fi.Mode().IsRegular():
		m.stdinMu.Lock()
		m.stdinEntry = e
		m.stdinMu.Unlock()

		go func() {
			buf := make([]byte, 4096)
			for {
				e.mu.Lock()
				for e.paused && !e.closed && !e.errored {
					e.pauseCond.Wait()
				}
				closed := e.closed || e.errored
				e.mu.Unlock()
				if closed {
					return
				}
				n, rerr := stdin.Read(buf)
				e.mu.Lock()
				closed = e.closed || e.errored
				curOwner := e.owner
				e.mu.Unlock()
				if closed {
					return
				}
				if n > 0 {
					cp := make([]byte, n)
					copy(cp, buf[:n])
					if !m.emit(curOwner, &SocketEvent{
						Type: SocketTypeData,
						ID:   e.id,
						UD:   n,
						Data: cp,
					}) {
						e.forceClose(m, false)
						return
					}
				}
				if rerr != nil {
					if errors.Is(rerr, io.EOF) {
						e.forceClose(m, true)
					} else {
						e.failTransport(m, rerr)
					}
					return
				}
			}
		}()

	default:
		// Non-pollable pipe or console (e.g. Windows anonymous pipe): run a single
		// dispatcher per *os.File so closing and reopening socket.stdin() never
		// leaves competing readers stealing input from the newer socket.
		m.stdinMu.Lock()
		m.stdinEntry = e
		startPump := !m.stdinPumpRunning || m.stdinPumpFile != stdin
		if startPump {
			m.stdinPumpRunning = true
			m.stdinPumpFile = stdin
		}
		m.stdinMu.Unlock()

		if startPump {
			go func(f *os.File) {
				defer func() {
					m.stdinMu.Lock()
					if m.stdinPumpFile == f {
						m.stdinPumpRunning = false
						m.stdinPumpFile = nil
					}
					m.stdinMu.Unlock()
				}()
				buf := make([]byte, 4096)
				for {
					if m.closed.Load() {
						return
					}
					n, rerr := f.Read(buf)
					if m.closed.Load() {
						return
					}
					m.stdinMu.Lock()
					cur := m.stdinEntry
					m.stdinMu.Unlock()
					if cur != nil && cur.bindFile == f {
						cur.mu.Lock()
						closed := cur.closed || cur.errored
						curOwner := cur.owner
						cur.mu.Unlock()
						if !closed && n > 0 {
							cp := make([]byte, n)
							copy(cp, buf[:n])
							if !m.emit(curOwner, &SocketEvent{
								Type: SocketTypeData,
								ID:   cur.id,
								UD:   n,
								Data: cp,
							}) {
								cur.forceClose(m, false)
							}
						}
						if !closed && rerr != nil {
							if errors.Is(rerr, io.EOF) {
								cur.forceClose(m, true)
							} else {
								cur.failTransport(m, rerr)
							}
						}
					}
					if rerr != nil {
						return
					}
				}
			}(stdin)
		}
	}
	return []moelua.Value{moelua.Int(int64(e.id))}, nil
}

func (m *manager) lUDP(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	var host string
	var port int
	if len(args) >= 1 && !args[0].IsNil() {
		host, port, err = parseHostPort(s, args, 0, 1)
		if err != nil {
			return nil, err
		}
	}
	listenAddr := ":0"
	if host != "" || port != 0 {
		listenAddr = net.JoinHostPort(host, strconv.Itoa(port))
	}
	pc, err := net.ListenPacket("udp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("udp init failed: %w", err)
	}
	e := m.allocEntry(kindUDP, actor.Handle(), func(entry *sockEntry) {
		entry.pktConn = pc
		entry.localAddr = pc.LocalAddr().String()
	})
	e.startUDPReader(m)
	return []moelua.Value{moelua.Int(int64(e.id))}, nil
}

func (m *manager) lUDPConnect(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	id := int(idVal)
	host, port, err := parseHostPort(s, args, 1, 2)
	if err != nil {
		return nil, err
	}
	raddr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("udp connect failed: %w", err)
	}
	e := m.get(id)
	if e == nil || e.kind != kindUDP {
		return nil, errors.New("udp connect failed: invalid socket")
	}
	e.mu.Lock()
	e.owner = actor.Handle()
	e.udpPeer = raddr
	e.peerAddr = raddr.String()
	e.mu.Unlock()
	e.startUDPReader(m)
	return nil, nil
}

func (m *manager) lUDPDial(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	host, port, err := parseHostPort(s, args, 0, 1)
	if err != nil {
		return nil, err
	}
	raddr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("udp dial host failed: %w", err)
	}
	network := "udp4"
	if raddr.IP != nil && raddr.IP.To4() == nil {
		network = "udp6"
	}
	pc, err := net.ListenPacket(network, ":0")
	if err != nil {
		return nil, fmt.Errorf("udp dial host failed: %w", err)
	}
	e := m.allocEntry(kindUDP, actor.Handle(), func(entry *sockEntry) {
		entry.pktConn = pc
		entry.udpPeer = raddr
		entry.localAddr = pc.LocalAddr().String()
		entry.peerAddr = raddr.String()
	})
	e.startUDPReader(m)
	return []moelua.Value{moelua.Int(int64(e.id))}, nil
}

func (m *manager) lUDPListen(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	host, port, err := parseHostPort(s, args, 0, 1)
	if err != nil {
		return nil, err
	}
	if port == 0 {
		return nil, errors.New("udp listen host failed")
	}
	pc, err := net.ListenPacket("udp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("udp listen host failed: %w", err)
	}
	e := m.allocEntry(kindUDP, actor.Handle(), func(entry *sockEntry) {
		entry.pktConn = pc
		entry.localAddr = pc.LocalAddr().String()
	})
	e.startUDPReader(m)
	return []moelua.Value{moelua.Int(int64(e.id))}, nil
}

func (m *manager) lUDPSend(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	_, actor, err := managerFromState(s)
	if err != nil {
		return nil, err
	}
	idVal, err := s.CheckInteger(args, 1)
	if err != nil {
		return nil, err
	}
	id := int(idVal)
	addrStr, err := s.CheckString(args, 2)
	if err != nil {
		return nil, err
	}
	// Consume any KindMsgBuf payload before validating address so an invalid
	// UDP address never leaks a message token.
	data, err := extractSendPayload(m.node, actor, s, args, 2)
	if err != nil {
		return nil, err
	}
	target, err := decodeUDPAddr([]byte(addrStr))
	if err != nil {
		return []moelua.Value{moelua.Bool(false)}, nil
	}
	e := m.get(id)
	if e == nil || e.kind != kindUDP {
		return []moelua.Value{moelua.Bool(false)}, nil
	}
	okSend := e.enqueueWrite(m, writeItem{data: data, addr: target}, false)
	return []moelua.Value{moelua.Bool(okSend)}, nil
}

func (m *manager) lUDPAddress(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	u, err := decodeUDPAddr([]byte(raw))
	if err != nil {
		return nil, err
	}
	ipVal, err := s.NewString(u.IP.String())
	if err != nil {
		return nil, err
	}
	return []moelua.Value{ipVal, moelua.Int(int64(u.Port))}, nil
}

func (m *manager) lResolve(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	host, err := s.CheckString(args, 1)
	if err != nil {
		return nil, err
	}
	ips, err := net.LookupIP(host)
	if err != nil {
		return nil, err
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(len(ips), 0)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	for i, ip := range ips {
		sv, serr := s.NewString(ip.String())
		if serr != nil {
			return nil, serr
		}
		if err := tbl.SetInt(int64(i+1), sv); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{tbl.Value()}, nil
}

type sockInfoSnap struct {
	id         int
	owner      uint32
	kind       sockKind
	closing    bool
	listenSock string
	localAddr  string
	peerAddr   string
	statRead   uint64
	statWrite  uint64
	wbSize     int64
	statRTime  uint64
	statWTime  uint64
	reading    bool
	writing    bool
}

func (m *manager) lInfo(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	m.mu.RLock()
	list := make([]*sockEntry, 0, len(m.sockets))
	for _, e := range m.sockets {
		list = append(list, e)
	}
	m.mu.RUnlock()

	snaps := make([]sockInfoSnap, len(list))
	for i, e := range list {
		e.mu.Lock()
		snaps[i] = sockInfoSnap{
			id:         e.id,
			owner:      e.owner,
			kind:       e.kind,
			closing:    e.closing,
			listenSock: e.listenSock,
			localAddr:  e.localAddr,
			peerAddr:   e.peerAddr,
			statRead:   e.statRead.Load(),
			statWrite:  e.statWrite.Load(),
			wbSize:     e.wbSize,
			statRTime:  e.statRTime.Load(),
			statWTime:  e.statWTime.Load(),
			reading:    e.readerRunning && !e.paused,
			writing:    e.writing,
		}
		e.mu.Unlock()
	}

	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	out, err := s.NewTable(len(snaps), 0)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(out.Value()); err != nil {
		return nil, err
	}
	setStr := func(row *moelua.Table, k, v string) error {
		sv, serr := s.NewString(v)
		if serr != nil {
			return serr
		}
		return row.SetString(k, sv)
	}

	rowMark := s.PinTempMark()
	for i, sn := range snaps {
		s.UnpinTemp(rowMark)
		row, err := s.NewTable(0, 12)
		if err != nil {
			return nil, err
		}
		if err := s.PinTemp(row.Value()); err != nil {
			return nil, err
		}
		if err := row.SetString("id", moelua.Int(int64(sn.id))); err != nil {
			return nil, err
		}
		if err := row.SetString("address", moelua.Int(int64(sn.owner))); err != nil {
			return nil, err
		}
		switch {
		case sn.closing:
			if err := setStr(row, "type", "CLOSING"); err != nil {
				return nil, err
			}
		case sn.kind == kindListen:
			if err := setStr(row, "type", "LISTEN"); err != nil {
				return nil, err
			}
			if err := row.SetString("accept", moelua.Int(int64(sn.statRead))); err != nil {
				return nil, err
			}
			if err := row.SetString("rtime", moelua.Int(int64(sn.statRTime))); err != nil {
				return nil, err
			}
			if sn.listenSock != "" {
				if err := setStr(row, "sock", sn.listenSock); err != nil {
					return nil, err
				}
			} else if sn.localAddr != "" {
				if err := setStr(row, "sock", sn.localAddr); err != nil {
					return nil, err
				}
			}
			if err := out.SetInt(int64(i+1), row.Value()); err != nil {
				return nil, err
			}
			continue
		case sn.kind == kindTCP:
			if err := setStr(row, "type", "TCP"); err != nil {
				return nil, err
			}
		case sn.kind == kindUDP:
			if err := setStr(row, "type", "UDP"); err != nil {
				return nil, err
			}
		case sn.kind == kindBind:
			if err := setStr(row, "type", "BIND"); err != nil {
				return nil, err
			}
		default:
			if err := setStr(row, "type", "UNKNOWN"); err != nil {
				return nil, err
			}
		}
		if err := row.SetString("read", moelua.Int(int64(sn.statRead))); err != nil {
			return nil, err
		}
		if err := row.SetString("write", moelua.Int(int64(sn.statWrite))); err != nil {
			return nil, err
		}
		if err := row.SetString("wbuffer", moelua.Int(sn.wbSize)); err != nil {
			return nil, err
		}
		if err := row.SetString("rtime", moelua.Int(int64(sn.statRTime))); err != nil {
			return nil, err
		}
		if err := row.SetString("wtime", moelua.Int(int64(sn.statWTime))); err != nil {
			return nil, err
		}
		if err := row.SetString("reading", moelua.Bool(sn.reading)); err != nil {
			return nil, err
		}
		if err := row.SetString("writing", moelua.Bool(sn.writing)); err != nil {
			return nil, err
		}
		if sn.peerAddr != "" {
			if err := setStr(row, "peer", sn.peerAddr); err != nil {
				return nil, err
			}
		}
		if err := out.SetInt(int64(i+1), row.Value()); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{out.Value()}, nil
}
