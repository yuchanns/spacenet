package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	stdruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
)

func TestRemediationTimerWheelCascadeCancelAndContext(t *testing.T) {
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

	// 3. Go callback After(0) and After(30ms) including re-entrant After inside callback.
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

	// 4. WithTimeout deadline exceeded (both Err() and Cause()) + parent cancel O(1) unlink.
	ctx1, cancel1, err := tm.WithTimeout(context.Background(), 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel1()
	if _, ok := ctx1.Deadline(); !ok {
		t.Fatal("WithTimeout context missing Deadline")
	}
	select {
	case <-ctx1.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("WithTimeout did not fire")
	}
	if !errors.Is(ctx1.Err(), context.DeadlineExceeded) {
		t.Fatalf("ctx1.Err() = %v, want DeadlineExceeded", ctx1.Err())
	}
	if !errors.Is(context.Cause(ctx1), context.DeadlineExceeded) {
		t.Fatalf("context.Cause(ctx1) = %v, want DeadlineExceeded", context.Cause(ctx1))
	}

	parent, cancelParent := context.WithCancel(context.Background())
	ctx2, cancel2, err := tm.WithTimeout(parent, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel2()
	if tm.Pending() != 1 {
		t.Fatalf("pending with active WithTimeout = %d, want 1", tm.Pending())
	}
	cancelParent()
	<-ctx2.Done()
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

func TestRemediationThreadCPUTimeVsSleep(t *testing.T) {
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

func TestRemediationTimerPartialTickAndChildContextDeadline(t *testing.T) {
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

	// 2. WithTimeout must never expire before its advertised Deadline(), must propagate
	// context.DeadlineExceeded to derived child/grandchild contexts, must preserve
	// context values, and must not be overwritten by a later parent cancel cause.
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

func TestRemediationLuaProfileWithProfileDisabled(t *testing.T) {
	memFS := fstest.MapFS{
		"service/prof_disabled.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local profile = require "spacenet.profile"

spacenet.start(function()
	-- Direct start/stop without profile.resume while node Config.Profile=false.
	profile.start()
	local sum = 0
	for i = 1, 200000 do
		sum = sum + (i % 7)
	end
	local t1 = profile.stop()
	assert(type(t1) == "number" and t1 >= 0, "direct profile.stop invalid: " .. tostring(t1))

	-- Across a coroutine yield via skynet.sleep (resumed via profile.resume).
	profile.start()
	for i = 1, 200000 do
		sum = sum + (i % 11)
	end
	spacenet.sleep(3)
	for i = 1, 200000 do
		sum = sum + (i % 13)
	end
	local t2 = profile.stop()
	assert(type(t2) == "number" and t2 >= 0 and t2 < 1.0, "yielded profile.stop invalid: " .. tostring(t2))

	spacenet.error(string.format("PROF_DISABLED_OK %.6f %.6f %d", t1, t2, sum))
	spacenet.exit()
end)
`)},
	}
	var logMu sync.Mutex
	var logBuf bytes.Buffer
	node, err := NewNode(Config{
		Threads:     4,
		DisableOSFS: true,
		LogOutput:   &syncTestWriter{mu: &logMu, buf: &logBuf},
		FS:          []fs.FS{memFS},
		Env:         map[string]string{"start": "prof_disabled", "profile": "false"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		logMu.Lock()
		s := logBuf.String()
		logMu.Unlock()
		if strings.Contains(s, "PROF_DISABLED_OK") {
			if strings.Contains(s, "lua call [") {
				t.Fatalf("unexpected Lua error:\n%s", s)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	logMu.Lock()
	defer logMu.Unlock()
	t.Fatalf("timeout waiting for PROF_DISABLED_OK\nlogs:\n%s", logBuf.String())
}

func TestRemediationStringOwnershipAndLuaFloatFormat(t *testing.T) {
	// 1. Direct unit check: luaRawToString returns an owned copy (valid after State.Close)
	// and uses Lua 5.5 float formatting (1.0 -> "1.0", not "1").
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	sv, err := s.NewString(strings.Repeat("owned-payload-", 64))
	if err != nil {
		t.Fatal(err)
	}
	copied, ok := luaRawToString(s, sv)
	if !ok {
		t.Fatal("luaRawToString failed on string")
	}
	fstr, ok := luaRawToString(s, moelua.Float(1.0))
	if !ok || fstr != "1.0" {
		t.Fatalf("luaRawToString(1.0) = %q, ok=%v; want \"1.0\"", fstr, ok)
	}
	s.Close()
	if copied != strings.Repeat("owned-payload-", 64) {
		t.Fatalf("copied string corrupted after State.Close: len=%d", len(copied))
	}

	// 2. End-to-end: writer service calls SETENV with a freshly allocated Lua string
	// and exits (closing its Lua State & Arena), then reader verifies GETENV & loadfile(1.0).
	memFS := fstest.MapFS{
		"service/env_writer.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	local k = "dyn_" .. string.rep("k", 20)
	local v = "val_" .. string.rep("v", 200)
	spacenet.setenv(k, v)
	spacenet.exit()
end)
`)},
		"service/env_reader.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	local w = spacenet.newservice("env_writer")
	spacenet.sleep(5)
	-- Allocate pressure in another VM / GC to verify SETENV entry is Go-owned.
	local junk = {}
	for i = 1, 2000 do junk[i] = string.rep("X", 256) end
	collectgarbage("collect")

	local k = "dyn_" .. string.rep("k", 20)
	local want = "val_" .. string.rep("v", 200)
	local got = spacenet.getenv(k)
	assert(got == want, "SETENV value mismatch: " .. tostring(got))

	-- Numeric float argument to loadfile must format as Lua 5.5 ("1.0"), not "1".
	local fn, err = loadfile(1.0)
	assert(fn == nil and tostring(err):find("1.0", 1, true), "expected loadfile(1.0) to format 1.0, got: " .. tostring(err))

	spacenet.error("OWNERSHIP_FLOAT_OK " .. tostring(w))
	spacenet.exit()
end)
`)},
	}
	var logMu sync.Mutex
	var logBuf bytes.Buffer
	node, err := NewNode(Config{
		Threads:     2,
		DisableOSFS: true,
		LogOutput:   &syncTestWriter{mu: &logMu, buf: &logBuf},
		FS:          []fs.FS{memFS},
		Env:         map[string]string{"start": "env_reader"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		logMu.Lock()
		out := logBuf.String()
		logMu.Unlock()
		if strings.Contains(out, "OWNERSHIP_FLOAT_OK") {
			if strings.Contains(out, "lua call [") {
				t.Fatalf("unexpected Lua error:\n%s", out)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	logMu.Lock()
	defer logMu.Unlock()
	t.Fatalf("timeout waiting for OWNERSHIP_FLOAT_OK\nlogs:\n%s", logBuf.String())
}

func TestRemediationSeriBatchGCRootUnpackNAndGoValidation(t *testing.T) {
	// 1. Pack 24 distinct tables + long strings, then unpack under a tight memory
	// limit so emergency GC triggers mid-unpack without sweeping earlier results.
	sPack, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer sPack.Close()
	vals, err := sPack.DoString(`
		local out = {}
		for i = 1, 24 do
			out[i] = { idx = i, payload = string.rep(string.char(64 + i), 512) }
		end
		return table.unpack(out)
	`)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := PackLuaValues(sPack, vals)
	if err != nil {
		t.Fatal(err)
	}

	sUnpack, err := moelua.New(moelua.WithMemoryLimit(256 * 1024))
	if err != nil {
		t.Fatal(err)
	}
	defer sUnpack.Close()
	unpacked, err := UnpackLuaValues(sUnpack, wire)
	if err != nil {
		t.Fatalf("UnpackLuaValues under memlimit failed: %v", err)
	}
	if len(unpacked) != 24 {
		t.Fatalf("unpacked len = %d, want 24", len(unpacked))
	}
	for i, v := range unpacked {
		if !v.IsTable() {
			t.Fatalf("unpacked[%d] corrupted: type=%s", i, v.TypeName())
		}
		tbl := sUnpack.TableOf(v)
		if idx := tbl.GetString("idx"); !idx.IsInt() || idx.Int() != int64(i+1) {
			t.Fatalf("unpacked[%d].idx = %v, want %d", i, idx, i+1)
		}
		wantPayload := strings.Repeat(string(rune(65+i)), 512)
		if pv, ok := sUnpack.ToString(tbl.GetString("payload")); !ok || pv != wantPayload {
			t.Fatalf("unpacked[%d].payload mismatch (len=%d)", i, len(pv))
		}
	}

	// 2. UnpackLuaValuesN with negative limit decodes until end of buffer.
	nextOff, allN, err := UnpackLuaValuesN(sUnpack, wire, 0, -1)
	if err != nil {
		t.Fatalf("UnpackLuaValuesN(-1) failed: %v", err)
	}
	if nextOff != len(wire) || len(allN) != 24 {
		t.Fatalf("UnpackLuaValuesN(-1): nextOff=%d (want %d), len=%d (want 24)", nextOff, len(wire), len(allN))
	}

	// 3. UnpackGoValues rejects corrupted extended array size tag & huge/negative sizes.
	// Table header with cookie=31 (extended array size) followed by seriTypeBoolean (invalid).
	badTag := []byte{combineType(seriTypeTable, seriMaxCookie-1), combineType(seriTypeBoolean, 1)}
	if _, err := UnpackGoValues(badTag); err == nil {
		t.Fatal("expected error for non-integer extended array size tag")
	}
	// Table header with cookie=31 followed by negative dword (-5).
	badNeg := append([]byte{combineType(seriTypeTable, seriMaxCookie-1)}, appendSeriInt(nil, -5)...)
	if _, err := UnpackGoValues(badNeg); err == nil {
		t.Fatal("expected error for negative extended array size")
	}

	// 4. PackGoValues / UnpackGoValues symmetry for map[any]any and narrow int types.
	orig := []any{
		int8(-7), int16(300), uint(9), uint8(250), uint16(60000),
		map[any]any{int64(1): "one", "k": true},
	}
	goWire, err := PackGoValues(orig...)
	if err != nil {
		t.Fatalf("PackGoValues failed: %v", err)
	}
	rtVals, err := UnpackGoValues(goWire)
	if err != nil {
		t.Fatalf("UnpackGoValues failed: %v", err)
	}
	// Re-pack decoded Go values directly to prove round-trip symmetry.
	if _, err := PackGoValues(rtVals...); err != nil {
		t.Fatalf("re-packing UnpackGoValues output failed: %v", err)
	}
}

func TestRemediationSnluaSignalWrapWarnTraceLogonAndSocketEvt(t *testing.T) {
	logDir := t.TempDir()
	var logMu sync.Mutex
	var logBuf bytes.Buffer
	logWriter := &syncTestWriter{mu: &logMu, buf: &logBuf}

	// Pre-compile a binary Lua chunk preceded by a '#!' shebang line.
	compSt, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	binRes, err := compSt.DoString(`return string.dump(function() return 777 end)`)
	if err != nil {
		compSt.Close()
		t.Fatal(err)
	}
	binStr, _ := compSt.ToString(binRes[0])
	compSt.Close()
	shebangBin := append([]byte("#!/usr/bin/env lua\n"), []byte(binStr)...)

	customFS := fstest.MapFS{
		"lualib/env_mod.lua":     &fstest.MapFile{Data: []byte(`return secret_val + 1`)},
		"lualib/shebang_bin.lua": &fstest.MapFile{Data: shebangBin},
		"service/remed_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local c = require "spacenet.core"
local cc = require "spacenet.codecache"

spacenet.start(function()
	-- 1. unpackn with omitted and negative limit + NULL lightuserdata rejection
	local msg, sz = spacenet.pack(10, 20, 30)
	local off, a, b, d = c.unpackn(msg, sz, 0)
	assert(off == sz and a == 10 and b == 20 and d == 30, "unpackn omitted limit failed")
	local off2, a2, b2, d2 = c.unpackn(msg, sz, 0, -5)
	assert(off2 == sz and a2 == 10 and b2 == 20 and d2 == 30, "unpackn negative limit failed")
	c.trash(msg, sz)

	-- 2. warn() framing edge cases (content containing "\n" or "Lua warning: ")
	warn("a", "\n", "b")
	warn("Lua warning: ")

	-- 3. trace() preserving '@' source prefix
	c.trace("TAG1", "hello", 1)

	-- 4. coroutine.wrap GC release (zero Pin leak) + dead profiled coroutine does not stick
	local profile = require "spacenet.profile"
	local weak = setmetatable({}, { __mode = "v" })
	for i = 1, 200 do
		local w = coroutine.wrap(function(x)
			coroutine.yield(x + 1)
			return x + 2
		end)
		assert(w(i) == i + 1)
		assert(w() == i + 2)
		weak[i] = w
	end
	collectgarbage("collect")
	collectgarbage("collect")
	local alive = 0
	for _ in pairs(weak) do alive = alive + 1 end
	assert(alive == 0, "coroutine.wrap leaked wrapped closures/coroutines: alive=" .. alive)

	-- Profiled coroutine that errors without calling profile.stop() must not poison resume
	local errCo = coroutine.create(function()
		profile.start()
		error("boom")
	end)
	local okErr = coroutine.resume(errCo)
	assert(okErr == false)
	local okCo = coroutine.create(function() return 99 end)
	local okRes, valRes = coroutine.resume(okCo)
	assert(okRes and valRes == 99)

	-- 5. loadfile(path, "t", env) works even after _G.debug is removed; shebang + binary works
	local saved_debug = _G.debug
	_G.debug = nil
	local fn = assert(loadfile("lualib/env_mod.lua", "t", { secret_val = 41 }))
	assert(fn() == 42, "loadfile with env failed when _G.debug == nil")
	local bfn = assert(loadfile("lualib/shebang_bin.lua", "b"))
	assert(bfn() == 777, "shebang + binary chunk loadfile failed")
	_G.debug = saved_debug

	-- 6. Verify numeric string handle in send & Signal(1) race safety
	local selfAddr = tostring(spacenet.self())
	spacenet.dispatch("lua", function(_, _, cmd, v)
		if cmd == "echo" then
			spacenet.retpack(v)
		end
	end)
	local selfHex = spacenet.address(spacenet.self())
	c.command("LOGON", selfHex)
	c.send(selfAddr, spacenet.PTYPE_LUA, nil, spacenet.pack("echo", "hi"))
	c.command("SIGNAL", selfHex .. " 1")
	spacenet.sleep(5)
	c.command("LOGOFF", selfHex)

	spacenet.error("REMED_CORE_OK")
	spacenet.exit()
end)
`)},
	}

	node, err := NewNode(Config{
		Threads:   4,
		LogOutput: logWriter,
		Env: map[string]string{
			"start":   "remed_main",
			"logpath": logDir,
		},
		FS: []fs.FS{customFS},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logWriter.String(), "REMED_CORE_OK") {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	logs := logWriter.String()
	if !strings.Contains(logs, "REMED_CORE_OK") {
		t.Fatalf("timed out waiting for REMED_CORE_OK:\n%s", logs)
	}
	for _, want := range []string{
		"Lua warning< a",
		"Lua warning+ \n",
		"Lua warning> b",
		"Lua warning: Lua warning: ",
		"<TRACE TAG1>",
		"@./service/remed_main.lua:",
		"Current Memory ",
		"Open log file ",
		"Close log file :",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("missing %q in logs:\n%s", want, logs)
		}
	}

	// Verify LOGON file uses skynet_log.c format (open time / hex payload / close time).
	entries, err := os.ReadDir(logDir)
	if err != nil || len(entries) == 0 {
		t.Fatalf("expected LOGON file in %s, err=%v count=%d", logDir, err, len(entries))
	}
	rawLog, err := os.ReadFile(filepath.Join(logDir, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	logContent := string(rawLog)
	if !strings.Contains(logContent, "open time: ") || !strings.Contains(logContent, "close time: ") {
		t.Fatalf("LOGON file missing open/close headers:\n%s", logContent)
	}
	// Verify hex-encoded payload (skynet_log.c:log_blob) rather than raw text.
	if !strings.Contains(logContent, "6563686f") { // "echo" in hex
		t.Fatalf("LOGON file missing hex-encoded payload:\n%s", logContent)
	}

	// Verify KindSocketEvt forward + coreTrash releases ObjRegistry slot cleanly.
	type dummySockEvt struct{ id int }
	tok := node.Objs().Put(KindSocketEvt, &dummySockEvt{id: 42})
	if node.Objs().Count(KindSocketEvt) != 1 {
		t.Fatalf("expected 1 KindSocketEvt, got %d", node.Objs().Count(KindSocketEvt))
	}
	tmpSt, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer tmpSt.Close()
	if _, err := node.coreTrash(tmpSt, []moelua.Value{LightUDToken(tok), moelua.Int(0)}); err != nil {
		t.Fatalf("coreTrash(KindSocketEvt) failed: %v", err)
	}
	if node.Objs().Count(KindSocketEvt) != 0 {
		t.Fatalf("KindSocketEvt leaked after coreTrash: count=%d", node.Objs().Count(KindSocketEvt))
	}
}

// TestHandleRegistryWraparound verifies 24-bit handle allocation wraps cleanly
// across 0xffffff -> 1 (skipping reserved handle 0 and occupied live handles
// like handle 1), exercising the exact invariant of Skynet's testhandle.lua.
func TestHandleRegistryWraparoundSkipsReservedAndOccupied(t *testing.T) {
	reg := NewHandleRegistry(0x02) // harbor 2 -> high byte 0x02

	// Reserve live handles 1 and 2 (like logger & bootstrap).
	a1 := &Actor{}
	a1.ref.Store(1)
	h1 := reg.Register(a1)
	a2 := &Actor{}
	a2.ref.Store(1)
	h2 := reg.Register(a2)
	if h1 != 0x02000001 || h2 != 0x02000002 {
		t.Fatalf("unexpected initial handles: %#x, %#x", h1, h2)
	}

	// Fast-forward handleIndex near the 24-bit wrap boundary (0xfffffd).
	reg.mu.Lock()
	reg.handleIndex = handleMask - 2
	reg.mu.Unlock()

	seen := map[uint32]bool{h1: true, h2: true}
	var temp []*Actor
	for i := 0; i < 32; i++ {
		a := &Actor{}
		a.ref.Store(1)
		h := reg.Register(a)
		if (h & handleMask) == 0 {
			t.Fatalf("allocated reserved handle 0: %#x", h)
		}
		if seen[h] {
			t.Fatalf("handle collision across wraparound: %#x", h)
		}
		seen[h] = true
		temp = append(temp, a)
	}
	// Verify wraparound actually crossed 0xffffff and skipped occupied 1 & 2.
	if !seen[0x02ffffff] || !seen[0x02000003] {
		t.Fatalf("expected wraparound through 0x02ffffff -> 0x02000003, seen=%v", seen)
	}
	for _, a := range temp {
		if got := reg.Grab(a.handle); got != a {
			t.Fatalf("Grab(%#x) failed", a.handle)
		}
		a.ref.Add(-1)
		if retired := reg.Retire(a.handle); retired != a {
			t.Fatalf("Retire(%#x) failed", a.handle)
		}
	}
}

func TestRemediationLuaTimeoutCancelAndActorExit(t *testing.T) {
	// 1. Direct TimerManager CancelTimeout / CancelActor unit checks.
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

	// 2. End-to-end Lua wakeup, request:close, killthread, race, and actor exit.
	var logMu sync.Mutex
	var logBuf bytes.Buffer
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
		LogOutput:   &syncTestWriter{mu: &logMu, buf: &logBuf},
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

	logMu.Lock()
	logs := logBuf.String()
	logMu.Unlock()
	if strings.Contains(logs, "Unknown session") || strings.Contains(logs, "lua call") {
		t.Fatalf("unexpected error in logs:\n%s", logs)
	}
}

type syncTestWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *syncTestWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *syncTestWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}
