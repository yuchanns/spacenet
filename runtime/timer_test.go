package runtime

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	stdruntime "runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
)

func TestTimerWheelCascadeCancelAndContext(t *testing.T) {
	// 1. Sub-second startup offset: starttime + now/100 aligns closely with wall time.
	tm := NewTimerManager(nil)
	defer tm.Close()

	wall := float64(time.Now().UnixNano()) / 1e9
	skynetTime := float64(tm.StartTime()) + float64(tm.Now())/100.0
	if diff := math.Abs(wall - skynetTime); diff > 0.15 {
		t.Fatalf("sub-second startup offset mismatch: wall=%.3f skynet=%.3f diff=%.3f", wall, skynetTime, diff)
	}

	// 2. O(1) Cancel across head, middle, tail, and single nodes in the same slot.
	var fired atomic.Int32
	h1, err := tm.After(5*time.Second, func() { fired.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	h2, err := tm.After(5*time.Second, func() { fired.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	h3, err := tm.After(5*time.Second, func() { fired.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	if tm.Pending() != 3 {
		t.Fatalf("pending = %d, want 3", tm.Pending())
	}
	// Cancel middle, then head, then tail; double-cancel must return false.
	if !h2.Cancel() || h2.Cancel() {
		t.Fatal("middle cancel/double-cancel invariant failed")
	}
	if !h1.Cancel() || h1.Cancel() {
		t.Fatal("head cancel/double-cancel invariant failed")
	}
	if !h3.Cancel() || h3.Cancel() {
		t.Fatal("tail cancel/double-cancel invariant failed")
	}
	if tm.Pending() != 0 {
		t.Fatalf("pending after canceling all = %d, want 0", tm.Pending())
	}

	// 3. Go callback After(0) and After(20ms) including re-entrant After inside callback.
	reentrantDone := make(chan struct{})
	if _, err := tm.After(0, func() {
		if _, err := tm.After(20*time.Millisecond, func() {
			close(reentrantDone)
		}); err != nil {
			t.Errorf("reentrant After failed: %v", err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reentrantDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for re-entrant wheel callback")
	}

	// 4. Parent cancel unlinks pending WithTimeout timer from wheel in O(1).
	parent, cancelParent := context.WithCancel(context.Background())
	ctx, cancel, err := tm.WithTimeout(parent, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	if tm.Pending() != 1 {
		t.Fatalf("pending with active WithTimeout = %d, want 1", tm.Pending())
	}
	cancelParent()
	<-ctx.Done()
	deadline := time.Now().Add(time.Second)
	for tm.Pending() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if tm.Pending() != 0 {
		t.Fatalf("parent cancel left %d timer(s) in wheel", tm.Pending())
	}

	// 5. Invalid delays rejected cleanly.
	if _, err := tm.After(-time.Millisecond, func() {}); !errors.Is(err, ErrInvalidTimerDelay) {
		t.Fatalf("negative delay err = %v, want ErrInvalidTimerDelay", err)
	}

	// 6. Synthetic deterministic cascade test across all 5 wheel levels + uint32 wraparound.
	w := &TimerManager{}
	w.nodePool.New = func() any { return &timerNode{} }
	for i := range w.near {
		w.near[i].init()
	}
	for i := range w.t {
		for j := range w.t[i] {
			w.t[i][j].init()
		}
	}
	var order []uint32
	w.fire = func(handle uint32, session int32) {
		order = append(order, uint32(session))
	}
	w.wheelTime = ^uint32(0) - 5 // right before uint32 wraparound
	// Schedule across near (1), level 0 (300), level 1 (17000) and wraparound (10).
	delays := []uint32{1, 10, 300, 17000}
	for _, d := range delays {
		n := &timerNode{expire: w.wheelTime + d, handle: 1, session: int32(d)}
		w.addNodeLocked(n)
		w.pendingCount++
	}
	for step := 0; step < 17005; step++ {
		w.mu.Lock()
		w.timerExecuteLocked()
		w.timerShiftLocked()
		w.timerExecuteLocked()
		w.mu.Unlock()
	}
	if len(order) != len(delays) {
		t.Fatalf("cascade fired %v, want %v", order, delays)
	}
	for i, d := range delays {
		if order[i] != d {
			t.Fatalf("cascade order[%d] = %d, want %d (full=%v)", i, order[i], d, order)
		}
	}
	if w.pendingCount != 0 {
		t.Fatalf("cascade pendingCount = %d, want 0", w.pendingCount)
	}
}

var cpuSpinSink atomic.Uint64

func TestThreadCPUTimeVsSleep(t *testing.T) {
	done := make(chan error, 1)
	go func() {
		stdruntime.LockOSThread()
		defer stdruntime.UnlockOSThread()

		// Sleeping 80ms should consume near-zero thread CPU time (far less than wall time).
		t0 := threadCPUTimeNS()
		time.Sleep(80 * time.Millisecond)
		sleepCPU := threadCPUTimeNS() - t0
		if sleepCPU > 35*1e6 {
			done <- fmt.Errorf("sleep consumed too much thread CPU time (wall clock leak?): sleepCPU=%dns", sleepCPU)
			return
		}

		// Busy CPU spin should advance thread CPU time. Allow up to 500ms wall-clock
		// cap so coarse OS clocks (such as Windows GetThreadTimes ~15.6ms ticks on
		// virtualized CI runners) reliably observe at least one accounting tick,
		// while exiting promptly as soon as measurable CPU time is recorded.
		t1 := threadCPUTimeNS()
		spinCap := time.Now().Add(500 * time.Millisecond)
		var acc uint64 = 1
		var busyCPU int64
		for time.Now().Before(spinCap) {
			for i := 0; i < 100000; i++ {
				acc = acc*6364136223846793005 + uint64(i) + 1
			}
			cpuSpinSink.Store(acc)
			busyCPU = threadCPUTimeNS() - t1
			if busyCPU >= 5*1e6 {
				break
			}
		}
		if busyCPU < 5*1e6 {
			done <- fmt.Errorf("busy spin did not advance thread CPU time: busyCPU=%dns sleepCPU=%dns", busyCPU, sleepCPU)
			return
		}
		done <- nil
	}()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTimerPartialTickAndChildContextDeadline(t *testing.T) {
	tm := NewTimerManager(nil)
	defer tm.Close()

	// 1. After(10ms) scheduled across sub-tick phases must never fire early.
	for phase := 0; phase < 10; phase++ {
		time.Sleep(time.Duration(phase) * time.Millisecond)
		delay := 10 * time.Millisecond
		start := time.Now()
		firedAt := make(chan time.Time, 1)
		h, err := tm.After(delay, func() {
			firedAt <- time.Now()
		})
		if err != nil {
			t.Fatalf("phase %d: After failed: %v", phase, err)
		}
		select {
		case at := <-firedAt:
			if elapsed := at.Sub(start); elapsed < delay {
				t.Fatalf("phase %d: After(%v) fired early after %v", phase, delay, elapsed)
			}
		case <-time.After(2 * time.Second):
			h.Cancel()
			t.Fatalf("phase %d: After(%v) timed out", phase, delay)
		}
	}

	// 2. WithTimeout must never expire before its advertised Deadline(), must report
	// context.DeadlineExceeded on both Err() and Cause() directly and through derived
	// child/grandchild contexts, must preserve context values, and must not be
	// overwritten by a later parent cancel cause.
	type ctxKey struct{}
	parentCauseErr := errors.New("parent boom")
	parentBase, cancelParentBase := context.WithCancelCause(context.WithValue(context.Background(), ctxKey{}, "keep-val"))
	defer cancelParentBase(nil)

	wctx, cancelW, err := tm.WithTimeout(parentBase, 15*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelW()
	dl, ok := wctx.Deadline()
	if !ok {
		t.Fatal("WithTimeout missing deadline")
	}
	child, cancelChild := context.WithCancel(wctx)
	defer cancelChild()
	grandchild, cancelGrand := context.WithCancel(child)
	defer cancelGrand()

	afterDone := make(chan error, 1)
	stopAfter := context.AfterFunc(wctx, func() {
		afterDone <- wctx.Err()
	})
	defer stopAfter()

	if got := child.Value(ctxKey{}); got != "keep-val" {
		t.Fatalf("child.Value = %v, want keep-val", got)
	}

	select {
	case <-grandchild.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("grandchild did not cancel on wheel timeout")
	}
	if now := time.Now(); now.Before(dl) {
		t.Fatalf("WithTimeout fired %v before advertised Deadline()", dl.Sub(now))
	}
	if !errors.Is(wctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("wctx.Err() = %v, want DeadlineExceeded", wctx.Err())
	}
	if !errors.Is(context.Cause(wctx), context.DeadlineExceeded) {
		t.Fatalf("context.Cause(wctx) = %v, want DeadlineExceeded", context.Cause(wctx))
	}
	if !errors.Is(child.Err(), context.DeadlineExceeded) {
		t.Fatalf("child.Err() = %v, want DeadlineExceeded", child.Err())
	}
	if !errors.Is(context.Cause(child), context.DeadlineExceeded) {
		t.Fatalf("context.Cause(child) = %v, want DeadlineExceeded", context.Cause(child))
	}
	if !errors.Is(grandchild.Err(), context.DeadlineExceeded) {
		t.Fatalf("grandchild.Err() = %v, want DeadlineExceeded", grandchild.Err())
	}
	select {
	case aerr := <-afterDone:
		if !errors.Is(aerr, context.DeadlineExceeded) {
			t.Fatalf("AfterFunc saw err = %v, want DeadlineExceeded", aerr)
		}
	case <-time.After(time.Second):
		t.Fatal("context.AfterFunc did not run on wheel timeout")
	}
	// Canceling parent AFTER wheel timeout must NOT change wctx/child cause.
	cancelParentBase(parentCauseErr)
	if !errors.Is(context.Cause(wctx), context.DeadlineExceeded) {
		t.Fatalf("context.Cause(wctx) after late parent cancel = %v, want DeadlineExceeded", context.Cause(wctx))
	}
	if !errors.Is(context.Cause(child), context.DeadlineExceeded) {
		t.Fatalf("context.Cause(child) after late parent cancel = %v, want DeadlineExceeded", context.Cause(child))
	}
	if got := child.Value(ctxKey{}); got != "keep-val" {
		t.Fatalf("child.Value after timeout = %v, want keep-val", got)
	}

	// 3. Parent cancel BEFORE timeout must propagate parent.Err() and parent cause.
	parent2, cancelParent2 := context.WithCancelCause(context.Background())
	wctx2, cancelW2, err := tm.WithTimeout(parent2, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelW2()
	child2, cancelChild2 := context.WithCancel(wctx2)
	defer cancelChild2()
	cancelParent2(parentCauseErr)
	select {
	case <-child2.Done():
	case <-time.After(time.Second):
		t.Fatal("child2 did not cancel on parent cancel")
	}
	if !errors.Is(wctx2.Err(), context.Canceled) || !errors.Is(context.Cause(wctx2), parentCauseErr) {
		t.Fatalf("wctx2 err=%v cause=%v, want Canceled / %v", wctx2.Err(), context.Cause(wctx2), parentCauseErr)
	}
	if !errors.Is(child2.Err(), context.Canceled) || !errors.Is(context.Cause(child2), parentCauseErr) {
		t.Fatalf("child2 err=%v cause=%v, want Canceled / %v", child2.Err(), context.Cause(child2), parentCauseErr)
	}

	// 4. Parent with earlier deadline short-circuits cleanly and propagates DeadlineExceeded.
	shortParent, cancelShort := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancelShort()
	wctx3, cancelW3, err := tm.WithTimeout(shortParent, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelW3()
	child3, cancelChild3 := context.WithCancel(wctx3)
	defer cancelChild3()
	select {
	case <-child3.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("child3 did not expire with shorter parent deadline")
	}
	if !errors.Is(child3.Err(), context.DeadlineExceeded) {
		t.Fatalf("child3.Err() = %v, want DeadlineExceeded", child3.Err())
	}
}

func TestLuaTimeoutCancelAndActorExit(t *testing.T) {
	t.Run("timer_manager_cancel", func(t *testing.T) {
		fired := make(chan int32, 8)
		tm := NewTimerManager(func(_ uint32, session int32) {
			fired <- session
		})
		defer tm.Close()

		tm.Timeout(1, 101, 500)
		tm.Timeout(1, 102, 500)
		tm.Timeout(2, 201, 500)
		if got := tm.Pending(); got != 3 {
			t.Fatalf("expected 3 pending timers, got %d", got)
		}
		if !tm.CancelTimeout(1, 101) {
			t.Fatal("CancelTimeout returned false for pending timer")
		}
		if tm.CancelTimeout(1, 101) {
			t.Fatal("second CancelTimeout returned true")
		}
		if got := tm.Pending(); got != 2 {
			t.Fatalf("expected 2 pending timers after CancelTimeout, got %d", got)
		}
		if n := tm.CancelActor(1); n != 1 {
			t.Fatalf("CancelActor(1) = %d, want 1", n)
		}
		if got := tm.Pending(); got != 1 {
			t.Fatalf("expected 1 pending timer remaining for actor 2, got %d", got)
		}
		if n := tm.CancelActor(2); n != 1 {
			t.Fatalf("CancelActor(2) = %d, want 1", n)
		}
		if got := tm.Pending(); got != 0 {
			t.Fatalf("expected 0 pending timers, got %d", got)
		}
		// ti <= 0 fires immediately and is not cancelable.
		tm.Timeout(1, 103, 0)
		select {
		case s := <-fired:
			if s != 103 {
				t.Fatalf("unexpected fired session %d", s)
			}
		case <-time.After(time.Second):
			t.Fatal("ti=0 timer did not fire")
		}
		if tm.CancelTimeout(1, 103) {
			t.Fatal("CancelTimeout returned true for ti=0 timer")
		}
	})

	t.Run("lua_wakeup_request_killthread_and_exit", func(t *testing.T) {
		logs := newSyncTestWriter()
		fsys := fstest.MapFS{
			"service/probe.lua": {Data: []byte(`
local skynet = require "spacenet"
require "spacenet.manager"

skynet.start(function()
	skynet.dispatch("lua", function(_, _, cmd, ...)
		if cmd == "sleep_wakeup" then
			local tok = {}
			local res
			skynet.fork(function()
				res = skynet.sleep(500, tok)
			end)
			skynet.sleep(1)
			skynet.wakeup(tok)
			skynet.sleep(0)
			skynet.retpack(res, skynet.task())
		elseif cmd == "sleep0_wakeup" then
			local tok = {}
			local res
			skynet.fork(function()
				res = skynet.sleep(0, tok)
			end)
			skynet.fork(function()
				skynet.wakeup(tok)
			end)
			skynet.sleep(2)
			skynet.retpack(res, skynet.task())
		elseif cmd == "request_close" then
			local req = skynet.request()
			req:add { skynet.self(), "lua", "ping" }
			for _, resp in req:select(500) do
				req:close()
				break
			end
			skynet.retpack(skynet.task())
		elseif cmd == "kill_timeout" then
			local ran = false
			local co = skynet.timeout(500, function() ran = true end)
			skynet.killthread(co)
			skynet.retpack(ran, skynet.task())
		elseif cmd == "race_wakeup" then
			for i = 1, 30 do
				local tok = {}
				skynet.fork(function()
					skynet.sleep(1, tok)
				end)
				skynet.sleep(1)
				skynet.wakeup(tok)
			end
			skynet.sleep(3)
			skynet.retpack(skynet.task())
		elseif cmd == "ping" then
			skynet.retpack("pong")
		elseif cmd == "spawn_leaker" then
			local h = skynet.launch("snlua", "leaker")
			skynet.retpack(h)
		end
	end)
	skynet.register(".probe")
end)
`)},
			"service/leaker.lua": {Data: []byte(`
local skynet = require "spacenet"
skynet.start(function()
	skynet.timeout(500, function() end)
	skynet.sleep(1)
	skynet.exit()
end)
`)},
		}

		node, err := NewNode(Config{
			Threads:     4,
			FS:          []fs.FS{fsys},
			DisableOSFS: true,
			LogOutput:   logs,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if _, err := node.Launch("snlua", "probe"); err != nil {
			t.Fatal(err)
		}

		call := func(args ...any) []any {
			t.Helper()
			deadline := time.Now().Add(5 * time.Second)
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				res, err := node.CallLua(ctx, ".probe", args...)
				cancel()
				if err == nil {
					return res
				}
				if time.Now().After(deadline) {
					t.Fatalf("call %v failed: %v", args, err)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}

		res := call("sleep_wakeup")
		if len(res) != 2 || res[0] != "BREAK" || res[1] != int64(0) {
			t.Fatalf("sleep_wakeup = %v, want [BREAK 0]", res)
		}
		if got := node.Timer().Pending(); got != 0 {
			t.Fatalf("Pending after sleep_wakeup = %d, want 0", got)
		}

		res = call("sleep0_wakeup")
		if len(res) != 2 || res[0] != "BREAK" || res[1] != int64(0) {
			t.Fatalf("sleep0_wakeup = %v, want [BREAK 0]", res)
		}
		if got := node.Timer().Pending(); got != 0 {
			t.Fatalf("Pending after sleep0_wakeup = %d, want 0", got)
		}

		res = call("request_close")
		if len(res) != 1 || res[0] != int64(0) {
			t.Fatalf("request_close = %v, want [0]", res)
		}
		if got := node.Timer().Pending(); got != 0 {
			t.Fatalf("Pending after request_close = %d, want 0", got)
		}

		res = call("kill_timeout")
		if len(res) != 2 || res[0] != false || res[1] != int64(0) {
			t.Fatalf("kill_timeout = %v, want [false 0]", res)
		}
		if got := node.Timer().Pending(); got != 0 {
			t.Fatalf("Pending after kill_timeout = %d, want 0", got)
		}

		res = call("race_wakeup")
		if len(res) != 1 || res[0] != int64(0) {
			t.Fatalf("race_wakeup = %v, want [0]", res)
		}
		if got := node.Timer().Pending(); got != 0 {
			t.Fatalf("Pending after race_wakeup = %d, want 0", got)
		}

		call("spawn_leaker")
		deadline := time.Now().Add(3 * time.Second)
		for node.Timer().Pending() != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("Pending after leaker exit = %d, want 0", node.Timer().Pending())
			}
			time.Sleep(10 * time.Millisecond)
		}

		out := logs.String()
		if strings.Contains(out, "Unknown session") || strings.Contains(out, "lua call") {
			t.Fatalf("unexpected error in logs:\n%s", out)
		}
	})
}
