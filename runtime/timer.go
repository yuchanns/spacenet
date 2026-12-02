package runtime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Exact 5-level hierarchical timing wheel constants matching skynet-src/skynet_timer.c.
const (
	timeNearShift  = 8
	timeNear       = 1 << timeNearShift // 256
	timeNearMask   = timeNear - 1
	timeLevelShift = 6
	timeLevel      = 1 << timeLevelShift // 64
	timeLevelMask  = timeLevel - 1

	tickDuration = 10 * time.Millisecond // 1 centisecond (1/100s)

	// MaxTimerTicks is the maximum 32-bit tick horizon of the 5-level wheel (~497.1 days).
	MaxTimerTicks = uint64(^uint32(0))
	// MaxTimerDelay is the maximum duration accepted by After and WithTimeout
	// (reserving 1 tick of headroom for upward partial-tick deadline rounding).
	MaxTimerDelay = time.Duration(MaxTimerTicks-1) * tickDuration
)

var (
	// ErrInvalidTimerDelay is returned when a delay is negative or exceeds MaxTimerDelay.
	ErrInvalidTimerDelay = errors.New("timer: delay is negative or exceeds wheel horizon")
	// ErrTimerClosed is returned when scheduling on a closed TimerManager.
	ErrTimerClosed = errors.New("timer: manager closed")
)

type timerNode struct {
	prev    *timerNode
	next    *timerNode
	list    *timerList // non-nil iff currently linked inside a wheel slot
	expire  uint32
	handle  uint32
	session int32
	fn      func()
	pooled  bool
}

// timerList is an intrusive doubly-linked list with a head sentinel and tail pointer,
// preserving O(1) append/clear (matching skynet_timer.c link_list) while supporting
// O(1) arbitrary node removal for Cancel().
type timerList struct {
	head timerNode
	tail *timerNode
}

func (l *timerList) init() {
	l.head.prev = nil
	l.head.next = nil
	l.tail = &l.head
}

func (l *timerList) clear() *timerNode {
	ret := l.head.next
	l.head.next = nil
	l.tail = &l.head
	return ret
}

func (l *timerList) link(node *timerNode) {
	node.prev = l.tail
	node.next = nil
	node.list = l
	l.tail.next = node
	l.tail = node
}

func (l *timerList) unlink(node *timerNode) {
	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	} else {
		l.tail = node.prev
	}
	node.prev = nil
	node.next = nil
	node.list = nil
}

// TimerHandle represents a cancelable timer scheduled on the wheel.
type TimerHandle struct {
	tm   *TimerManager
	node *timerNode
}

// Cancel removes the timer from the wheel in O(1) time.
// It returns true if the timer was still pending and was successfully canceled,
// or false if it had already fired or been canceled.
func (h *TimerHandle) Cancel() bool {
	if h == nil || h.tm == nil || h.node == nil {
		return false
	}
	tm := h.tm
	tm.mu.Lock()
	n := h.node
	if n.list == nil {
		tm.mu.Unlock()
		return false
	}
	n.list.unlink(n)
	n.fn = nil
	tm.pendingCount--
	tm.pending.Store(tm.pendingCount)
	tm.mu.Unlock()
	return true
}

// TimerManager implements Skynet's 5-level hierarchical timing wheel
// (near[256] + t[4][64], 10ms centisecond ticks, startup sub-second offset)
// with intrusive doubly-linked list slots for O(1) Cancel and shared Go callback /
// Context timeout support.
type TimerManager struct {
	startUnix uint64
	startCS   uint64 // 0..99 sub-second centiseconds at startup (skynet_timer.c:systime)
	monoEpoch time.Time
	current   atomic.Uint64 // monotonic centiseconds starting at startCS (skynet_now)
	pending   atomic.Int64

	mu            sync.Mutex
	near          [timeNear]timerList
	t             [4][timeLevel]timerList
	actorSessions map[uint32]map[int32]*timerNode
	wheelTime     uint32
	currentPoint  uint64
	pendingCount  int64
	updating      bool
	closed        bool

	nodePool sync.Pool
	wake     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	fire     func(handle uint32, session int32)
}

func NewTimerManager(fire func(handle uint32, session int32)) *TimerManager {
	now := time.Now()
	startCS := uint64(now.Nanosecond() / int(tickDuration))
	tm := &TimerManager{
		startUnix: uint64(now.Unix()),
		startCS:   startCS,
		monoEpoch: now,
		wake:      make(chan struct{}, 1),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
		fire:      fire,
	}
	tm.current.Store(startCS)
	tm.nodePool.New = func() any { return &timerNode{} }
	for i := range tm.near {
		tm.near[i].init()
	}
	for i := range tm.t {
		for j := range tm.t[i] {
			tm.t[i][j].init()
		}
	}
	go tm.loop()
	return tm
}

func (tm *TimerManager) StartTime() uint64 {
	return tm.startUnix
}

func (tm *TimerManager) monotonicCS() uint64 {
	d := time.Since(tm.monoEpoch)
	if d <= 0 {
		return 0
	}
	return uint64(d / tickDuration)
}

func (tm *TimerManager) advanceCurrent(v uint64) uint64 {
	for {
		prev := tm.current.Load()
		if v <= prev {
			return prev
		}
		if tm.current.CompareAndSwap(prev, v) {
			return v
		}
	}
}

// Now returns centiseconds (10ms ticks) matching skynet_now(): initialized to the
// startup sub-second centisecond offset so starttime + now/100 aligns with wall time.
func (tm *TimerManager) Now() uint64 {
	if tm.pending.Load() == 0 {
		return tm.advanceCurrent(tm.startCS + tm.monotonicCS())
	}
	return tm.current.Load()
}

// HPC returns monotonic nanoseconds since node startup (matching skynet.hpc).
func (tm *TimerManager) HPC() int64 {
	return time.Since(tm.monoEpoch).Nanoseconds()
}

// Pending returns the number of timers currently linked in the wheel.
func (tm *TimerManager) Pending() int {
	return int(tm.pending.Load())
}

// catchUpIdleLocked advances wheelTime and currentPoint in O(1) when the wheel
// has no pending timers and is not actively mid-update.
func (tm *TimerManager) catchUpIdleLocked() {
	if tm.pendingCount != 0 || tm.updating {
		return
	}
	cp := tm.monotonicCS()
	if cp > tm.currentPoint {
		diff := cp - tm.currentPoint
		tm.currentPoint = cp
		tm.wheelTime += uint32(diff)
		tm.advanceCurrent(tm.startCS + cp)
	}
}

func (tm *TimerManager) addNodeLocked(node *timerNode) {
	expire := node.expire
	currentTime := tm.wheelTime
	if (expire | timeNearMask) == (currentTime | timeNearMask) {
		tm.near[expire&timeNearMask].link(node)
	} else {
		var i int
		mask := uint32(timeNear << timeLevelShift)
		for i = 0; i < 3; i++ {
			if (expire | (mask - 1)) == (currentTime | (mask - 1)) {
				break
			}
			mask <<= timeLevelShift
		}
		idx := (expire >> (timeNearShift + uint32(i)*timeLevelShift)) & timeLevelMask
		tm.t[i][idx].link(node)
	}
}

func (tm *TimerManager) moveListLocked(level, idx int) {
	cur := tm.t[level][idx].clear()
	for cur != nil {
		next := cur.next
		tm.addNodeLocked(cur)
		cur = next
	}
}

func (tm *TimerManager) timerShiftLocked() {
	mask := uint32(timeNear)
	tm.wheelTime++
	ct := tm.wheelTime
	if ct == 0 {
		tm.moveListLocked(3, 0)
	} else {
		t := ct >> timeNearShift
		i := 0
		for (ct & (mask - 1)) == 0 {
			idx := int(t & timeLevelMask)
			if idx != 0 {
				tm.moveListLocked(i, idx)
				break
			}
			mask <<= timeLevelShift
			t >>= timeLevelShift
			i++
		}
	}
}

func (tm *TimerManager) detachSessionLocked(n *timerNode) {
	if bySession := tm.actorSessions[n.handle]; bySession != nil {
		if bySession[n.session] == n {
			delete(bySession, n.session)
			if len(bySession) == 0 {
				delete(tm.actorSessions, n.handle)
			}
		}
	}
}

func (tm *TimerManager) dispatchList(cur *timerNode) {
	for cur != nil {
		next := cur.next
		cur.next = nil
		fn := cur.fn
		handle := cur.handle
		session := cur.session
		pooled := cur.pooled
		if pooled {
			cur.fn = nil
			cur.handle = 0
			cur.session = 0
			cur.pooled = false
			tm.nodePool.Put(cur)
		} else {
			cur.fn = nil
		}
		if fn != nil {
			fn()
		} else if tm.fire != nil {
			tm.fire(handle, session)
		}
		cur = next
	}
}

func (tm *TimerManager) timerExecuteLocked() {
	idx := tm.wheelTime & timeNearMask
	for tm.near[idx].head.next != nil {
		cur := tm.near[idx].clear()
		for n := cur; n != nil; n = n.next {
			n.list = nil
			n.prev = nil
			if n.fn == nil {
				tm.detachSessionLocked(n)
			}
			tm.pendingCount--
		}
		tm.pending.Store(tm.pendingCount)
		tm.mu.Unlock()
		tm.dispatchList(cur)
		tm.mu.Lock()
	}
}

func (tm *TimerManager) updatetime() {
	cp := tm.monotonicCS()
	tm.mu.Lock()
	if tm.closed {
		tm.mu.Unlock()
		return
	}
	if cp < tm.currentPoint {
		tm.currentPoint = cp
		tm.mu.Unlock()
		return
	}
	diff := cp - tm.currentPoint
	if diff == 0 {
		tm.updating = true
		tm.timerExecuteLocked()
		tm.updating = false
		tm.mu.Unlock()
		return
	}
	tm.updating = true
	for i := uint64(0); i < diff && !tm.closed; i++ {
		tm.currentPoint++
		tm.advanceCurrent(tm.startCS + tm.currentPoint)
		tm.timerExecuteLocked()
		tm.timerShiftLocked()
		tm.timerExecuteLocked()
	}
	tm.updating = false
	tm.mu.Unlock()
}

func (tm *TimerManager) signalWake() {
	select {
	case tm.wake <- struct{}{}:
	default:
	}
}

// Timeout schedules a PTYPE_RESPONSE wakeup after ti centiseconds (10ms each).
// Matches skynet_timer.c: ti <= 0 fires immediately into the actor mailbox.
func (tm *TimerManager) Timeout(handle uint32, session int32, ti int) {
	if ti <= 0 {
		if tm.fire != nil {
			tm.fire(handle, session)
		}
		return
	}
	node := tm.nodePool.Get().(*timerNode)
	node.handle = handle
	node.session = session
	node.fn = nil
	node.pooled = true

	var replaced *timerNode
	tm.mu.Lock()
	if tm.closed {
		tm.mu.Unlock()
		node.handle = 0
		node.session = 0
		node.pooled = false
		tm.nodePool.Put(node)
		return
	}
	tm.catchUpIdleLocked()
	node.expire = tm.wheelTime + uint32(ti)
	if tm.actorSessions == nil {
		tm.actorSessions = make(map[uint32]map[int32]*timerNode)
	}
	bySession := tm.actorSessions[handle]
	if bySession == nil {
		bySession = make(map[int32]*timerNode)
		tm.actorSessions[handle] = bySession
	} else if old, exists := bySession[session]; exists && old.list != nil {
		old.list.unlink(old)
		tm.pendingCount--
		if old.pooled {
			replaced = old
		}
	}
	bySession[session] = node
	tm.addNodeLocked(node)
	tm.pendingCount++
	tm.pending.Store(tm.pendingCount)
	needWake := tm.pendingCount == 1
	tm.mu.Unlock()

	if replaced != nil {
		replaced.handle = 0
		replaced.session = 0
		replaced.fn = nil
		replaced.pooled = false
		tm.nodePool.Put(replaced)
	}
	if needWake {
		tm.signalWake()
	}
}

// CancelTimeout removes a pending session timer created by Timeout in O(1) time.
// It returns true if the timer was still linked in the wheel and canceled before
// firing (guaranteeing no PTYPE_RESPONSE will be delivered for session), or false
// if it had already fired, was scheduled with ti <= 0, or was already canceled.
func (tm *TimerManager) CancelTimeout(handle uint32, session int32) bool {
	tm.mu.Lock()
	bySession := tm.actorSessions[handle]
	if bySession == nil {
		tm.mu.Unlock()
		return false
	}
	n := bySession[session]
	if n == nil {
		tm.mu.Unlock()
		return false
	}
	delete(bySession, session)
	if len(bySession) == 0 {
		delete(tm.actorSessions, handle)
	}
	if n.list == nil {
		tm.mu.Unlock()
		return false
	}
	n.list.unlink(n)
	tm.pendingCount--
	tm.pending.Store(tm.pendingCount)
	pooled := n.pooled
	tm.mu.Unlock()
	if pooled {
		n.handle = 0
		n.session = 0
		n.fn = nil
		n.pooled = false
		tm.nodePool.Put(n)
	}
	return true
}

// CancelActor removes all pending session timers belonging to handle in O(k) time,
// returning the number of timers canceled.
func (tm *TimerManager) CancelActor(handle uint32) int {
	tm.mu.Lock()
	bySession := tm.actorSessions[handle]
	if len(bySession) == 0 {
		tm.mu.Unlock()
		return 0
	}
	delete(tm.actorSessions, handle)
	canceled := make([]*timerNode, 0, len(bySession))
	for _, n := range bySession {
		if n.list != nil {
			n.list.unlink(n)
			tm.pendingCount--
			canceled = append(canceled, n)
		}
	}
	tm.pending.Store(tm.pendingCount)
	tm.mu.Unlock()
	for _, n := range canceled {
		if n.pooled {
			n.handle = 0
			n.session = 0
			n.fn = nil
			n.pooled = false
			tm.nodePool.Put(n)
		}
	}
	return len(canceled)
}

// AfterTicks schedules fn to execute on the timing wheel after ticks centiseconds (10ms each).
// fn runs outside the wheel lock and must return promptly (e.g., cancel a context or push
// to a service mailbox). The returned TimerHandle cancels the timer in O(1) time.
func (tm *TimerManager) AfterTicks(ticks uint32, fn func()) (*TimerHandle, error) {
	if fn == nil {
		return nil, errors.New("timer: nil callback")
	}
	node := &timerNode{fn: fn}
	tm.mu.Lock()
	if tm.closed {
		tm.mu.Unlock()
		return nil, ErrTimerClosed
	}
	tm.catchUpIdleLocked()
	node.expire = tm.wheelTime + ticks
	tm.addNodeLocked(node)
	tm.pendingCount++
	tm.pending.Store(tm.pendingCount)
	needWake := tm.pendingCount == 1 || ticks == 0
	tm.mu.Unlock()

	if needWake {
		tm.signalWake()
	}
	return &TimerHandle{tm: tm, node: node}, nil
}

// afterDeadline schedules fn to execute on the timing wheel at or after the
// absolute monotonic deadline. Rounding the deadline itself upward to the next
// wheel tick guarantees duration-based timers never fire early when scheduled
// partway through a 10ms tick.
func (tm *TimerManager) afterDeadline(deadline time.Time, fn func()) (*TimerHandle, error) {
	if fn == nil {
		return nil, errors.New("timer: nil callback")
	}
	node := &timerNode{fn: fn}
	tm.mu.Lock()
	if tm.closed {
		tm.mu.Unlock()
		return nil, ErrTimerClosed
	}
	tm.catchUpIdleLocked()

	var targetCP uint64
	if off := deadline.Sub(tm.monoEpoch); off > 0 {
		tickNS := uint64(tickDuration)
		targetCP = (uint64(off) + tickNS - 1) / tickNS
	}
	var ticks uint32
	if targetCP > tm.currentPoint {
		delta := targetCP - tm.currentPoint
		if delta > MaxTimerTicks {
			tm.mu.Unlock()
			return nil, ErrInvalidTimerDelay
		}
		ticks = uint32(delta)
	}
	node.expire = tm.wheelTime + ticks
	tm.addNodeLocked(node)
	tm.pendingCount++
	tm.pending.Store(tm.pendingCount)
	needWake := tm.pendingCount == 1 || ticks == 0
	tm.mu.Unlock()

	if needWake {
		tm.signalWake()
	}
	return &TimerHandle{tm: tm, node: node}, nil
}

// After schedules fn to execute on the timing wheel once at least delay has elapsed.
// Positive delays round the absolute monotonic deadline upward to the next 10ms
// wheel tick so callbacks never fire early when scheduled late within a tick.
// fn runs outside the wheel lock and must return promptly.
func (tm *TimerManager) After(delay time.Duration, fn func()) (*TimerHandle, error) {
	if delay < 0 || delay > MaxTimerDelay {
		return nil, ErrInvalidTimerDelay
	}
	if fn == nil {
		return nil, errors.New("timer: nil callback")
	}
	if delay == 0 {
		return tm.AfterTicks(0, fn)
	}
	return tm.afterDeadline(time.Now().Add(delay), fn)
}

var closedDoneCh = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

type wheelAfterFunc struct {
	fn func()
}

// wheelTimeoutCtx is a standalone context.Context backed by TimerManager.
// It implements Go's afterFuncer interface (AfterFunc(func()) func() bool) and
// shields parent cancelCtxKey unless canceled via parent, ensuring derived
// standard child contexts (context.WithCancel, context.AfterFunc, etc.) receive
// context.DeadlineExceeded without spawning monitor goroutines.
type wheelTimeoutCtx struct {
	parent     context.Context
	noCancel   context.Context
	deadline   time.Time
	fromParent atomic.Bool

	mu     sync.Mutex
	done   chan struct{}
	err    error
	afters map[*wheelAfterFunc]struct{}
}

func (c *wheelTimeoutCtx) Deadline() (time.Time, bool) {
	return c.deadline, true
}

func (c *wheelTimeoutCtx) Done() <-chan struct{} {
	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
	}
	d := c.done
	c.mu.Unlock()
	return d
}

func (c *wheelTimeoutCtx) Err() error {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	return err
}

func (c *wheelTimeoutCtx) Value(key any) any {
	if c.fromParent.Load() {
		return c.parent.Value(key)
	}
	return c.noCancel.Value(key)
}

func (c *wheelTimeoutCtx) AfterFunc(f func()) func() bool {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		go f()
		return func() bool { return false }
	}
	if c.afters == nil {
		c.afters = make(map[*wheelAfterFunc]struct{})
	}
	e := &wheelAfterFunc{fn: f}
	c.afters[e] = struct{}{}
	c.mu.Unlock()
	return func() bool {
		c.mu.Lock()
		_, ok := c.afters[e]
		if ok {
			delete(c.afters, e)
		}
		c.mu.Unlock()
		return ok
	}
}

func (c *wheelTimeoutCtx) finish(err error, fromParent bool) bool {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return false
	}
	c.fromParent.Store(fromParent)
	c.err = err
	if c.done == nil {
		c.done = closedDoneCh
	} else {
		close(c.done)
	}
	afters := c.afters
	c.afters = nil
	c.mu.Unlock()
	for e := range afters {
		e.fn()
	}
	return true
}

// WithTimeout returns a child context that is canceled with context.DeadlineExceeded
// once delay elapses on the timing wheel (never before its advertised Deadline()).
// Derived child contexts inherit context.DeadlineExceeded on expiration. Canceling
// either the returned cancel func or the parent context unlinks the wheel entry
// immediately in O(1) time.
func (tm *TimerManager) WithTimeout(parent context.Context, delay time.Duration) (context.Context, context.CancelFunc, error) {
	if delay < 0 || delay > MaxTimerDelay {
		return nil, nil, ErrInvalidTimerDelay
	}
	if parent == nil {
		parent = context.Background()
	}
	deadline := time.Now().Add(delay)
	if pd, ok := parent.Deadline(); ok && pd.Before(deadline) {
		ctx, cancel := context.WithCancel(parent)
		return ctx, cancel, nil
	}
	if parent.Err() != nil {
		ctx, cancel := context.WithCancel(parent)
		return ctx, cancel, nil
	}
	wctx := &wheelTimeoutCtx{
		parent:   parent,
		noCancel: context.WithoutCancel(parent),
		deadline: deadline,
	}
	if delay == 0 {
		tm.mu.Lock()
		closed := tm.closed
		tm.mu.Unlock()
		if closed {
			return nil, nil, ErrTimerClosed
		}
		wctx.finish(context.DeadlineExceeded, false)
		return wctx, func() {}, nil
	}
	var stopParent atomic.Pointer[func() bool]
	h, err := tm.afterDeadline(deadline, func() {
		if sp := stopParent.Load(); sp != nil {
			(*sp)()
		}
		wctx.finish(context.DeadlineExceeded, false)
	})
	if err != nil {
		return nil, nil, err
	}
	sp := context.AfterFunc(parent, func() {
		h.Cancel()
		wctx.finish(parent.Err(), true)
	})
	stopParent.Store(&sp)
	if wctx.Err() != nil {
		sp()
	}
	return wctx, func() {
		sp()
		h.Cancel()
		wctx.finish(context.Canceled, false)
	}, nil
}

func (tm *TimerManager) Close() {
	tm.mu.Lock()
	alreadyClosed := tm.closed
	tm.closed = true
	// Detach all pending nodes so late Cancel() calls safely return false and
	// closures are released promptly.
	clearSlot := func(l *timerList) {
		for cur := l.clear(); cur != nil; {
			next := cur.next
			cur.prev = nil
			cur.next = nil
			cur.list = nil
			cur.fn = nil
			cur = next
		}
	}
	for i := range tm.near {
		clearSlot(&tm.near[i])
	}
	for i := range tm.t {
		for j := range tm.t[i] {
			clearSlot(&tm.t[i][j])
		}
	}
	tm.actorSessions = nil
	tm.pendingCount = 0
	tm.pending.Store(0)
	tm.mu.Unlock()

	if !alreadyClosed {
		close(tm.stop)
	}
	<-tm.done
}

func (tm *TimerManager) loop() {
	defer close(tm.done)
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	for {
		tm.updatetime()

		tm.mu.Lock()
		pending := tm.pendingCount
		nextCP := tm.currentPoint + 1
		tm.mu.Unlock()

		if pending == 0 {
			select {
			case <-tm.stop:
				return
			case <-tm.wake:
				continue
			}
		}

		waitDur := time.Until(tm.monoEpoch.Add(time.Duration(nextCP) * tickDuration))
		if waitDur <= 0 {
			continue
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(waitDur)

		select {
		case <-tm.stop:
			return
		case <-tm.wake:
		case <-timer.C:
		}
	}
}
