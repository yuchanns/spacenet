package runtime_test

import (
	"bytes"
	"io/fs"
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
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime"
)

type syncBufV02 struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBufV02) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBufV02) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitLogV02(t *testing.T, buf *syncBufV02, substr string) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), substr) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %q\nlogs:\n%s", substr, buf.String())
}

// TestExternalStringsSeriTableAndReleaseLifecycle verifies Section 4:
// 3, 256, and 16384-byte external strings containing embedded NUL bytes survive
// serialization, table lookup, and release after collection.
func TestExternalStringsSeriTableAndReleaseLifecycle(t *testing.T) {
	sizes := []int{3, 256, 16384}

	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var releases [3]atomic.Int32
	tbl, err := s.NewTable(0, 3)
	if err != nil {
		t.Fatal(err)
	}
	tblPin, err := s.Pin(tbl.Value())
	if err != nil {
		t.Fatal(err)
	}
	defer tblPin.Release()

	wantBytes := make([][]byte, len(sizes))
	extVals := make([]moelua.Value, len(sizes))
	for i, sz := range sizes {
		buf := make([]byte, sz)
		for j := range buf {
			buf[j] = byte('a' + (j % 26))
		}
		buf[sz/2] = 0 // embedded NUL
		if sz > 2 {
			buf[0] = 0
			buf[sz-1] = 0
		}
		wantBytes[i] = append([]byte(nil), buf...)
		idx := i
		ev, err := s.NewExternalString(buf, func([]byte) {
			releases[idx].Add(1)
		})
		if err != nil {
			t.Fatalf("NewExternalString(%d) failed: %v", sz, err)
		}
		extVals[i] = ev
		if err := tbl.Set(ev, moelua.Int(int64(i+1))); err != nil {
			t.Fatalf("tbl.Set(%d) failed: %v", sz, err)
		}
	}

	// Pack all three external strings with runtime.PackLuaValues and unpack back.
	rawData, err := runtime.PackLuaValues(s, extVals)
	if err != nil {
		t.Fatalf("PackLuaValues failed: %v", err)
	}
	unpacked, err := runtime.UnpackLuaValues(s, rawData)
	if err != nil {
		t.Fatalf("UnpackLuaValues failed: %v", err)
	}
	if len(unpacked) != len(sizes) {
		t.Fatalf("unpacked len = %d, want %d", len(unpacked), len(sizes))
	}
	for i, v := range unpacked {
		gotStr, ok := s.ToString(v)
		if !ok || !bytes.Equal([]byte(gotStr), wantBytes[i]) {
			t.Fatalf("unpacked[%d] mismatch: ok=%v len=%d wantLen=%d", i, ok, len(gotStr), len(wantBytes[i]))
		}
		// Lookup in Lua table keyed by the external string must match the unpacked ordinary string.
		hit := tbl.Get(v)
		if !hit.IsInt() || hit.Int() != int64(i+1) {
			t.Fatalf("table lookup for size %d returned %v, want %d", sizes[i], hit, i+1)
		}
	}

	// Release table pin and force full GC cycles -> every external string released once.
	tblPin.Release()
	extVals = nil
	if err := s.CollectGarbage(); err != nil {
		t.Fatal(err)
	}
	if err := s.CollectGarbage(); err != nil {
		t.Fatal(err)
	}
	for i, sz := range sizes {
		if got := releases[i].Load(); got != 1 {
			t.Fatalf("size %d release count after GC = %d, want 1", sz, got)
		}
	}
}

// TestUpvalueIDRejectedAsHostToken verifies Section 3:
// debug.upvalueid lightuserdata tokens must not masquerade as SpaceNet host tokens
// (or as LightUDToken(0)) in seri.pack or core.send.
func TestUpvalueIDRejectedAsHostToken(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	res, err := s.DoString(`
		local x = 42
		local function f() return x end
		return debug.upvalueid(f, 1)
	`)
	if err != nil || len(res) == 0 {
		t.Fatalf("failed to obtain debug.upvalueid: %v", err)
	}
	if tok, ok := runtime.ExtractToken(res[0]); ok {
		t.Fatalf("ExtractToken accepted debug.upvalueid as host token %#x", tok)
	}
	if _, err := runtime.PackLuaValues(s, []moelua.Value{res[0]}); err == nil {
		t.Fatal("PackLuaValues must reject debug.upvalueid token")
	}

	// Valid LightUDToken(0) remains truthy and round-trips cleanly.
	zeroTok := runtime.LightUDToken(0)
	if tok, ok := runtime.ExtractToken(zeroTok); !ok || tok != 0 {
		t.Fatalf("ExtractToken(LightUDToken(0)) = (%d, %v), want (0, true)", tok, ok)
	}
	packed, err := runtime.PackLuaValues(s, []moelua.Value{zeroTok})
	if err != nil {
		t.Fatalf("PackLuaValues(LightUDToken(0)) failed: %v", err)
	}
	unpacked, err := runtime.UnpackLuaValues(s, packed)
	if err != nil || len(unpacked) != 1 {
		t.Fatalf("UnpackLuaValues(LightUDToken(0)) failed: %v", err)
	}
	if tok, ok := runtime.ExtractToken(unpacked[0]); !ok || tok != 0 {
		t.Fatalf("round-tripped LightUDToken(0) = (%d, %v), want (0, true)", tok, ok)
	}
}

// TestLoadFileDebugTamperWarnStateAndSIG0OneShot verifies Section 2 behaviors on alpha.3:
// - loadfile/dofile ignore tampered _G.debug, respect mode/env/nil-env and cache cloning
// - per-service warn state machine (continued @off stays body, unknown @cmd ignored, isolation)
// - non-string error object returns "(no error message)" without calling __tostring
// - SIG0 interrupt is one-shot (pcall catches "interrupted!" and clears the flag)
func TestLoadFileDebugTamperWarnStateAndSIG0OneShot(t *testing.T) {
	customFS := fstest.MapFS{
		"lualib/env_probe.lua": &fstest.MapFile{Data: []byte(`return marker, 10, 20`)},
		"service/warn_iso_b.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	spacenet.dispatch("lua", function()
		warn("service_b_still_on")
		spacenet.retpack(true)
	end)
end)
`)},
		"service/cb_err_svc.lua": &fstest.MapFile{Data: []byte(`
local core = require "spacenet.core"
local parent = ...
local tostringCalled = false
local errObj = setmetatable({}, {
	__tostring = function()
		tostringCalled = true
		return "SHOULD_NOT_CALL"
	end,
})
local step = 0
core.callback(function()
	step = step + 1
	if step == 1 then
		error(errObj)
	else
		assert(not tostringCalled, "snluaTracebackHandler invoked __tostring")
		core.error("CB_NO_ERR_MSG_VERIFIED")
		core.command("EXIT")
	end
end)
-- Kick self twice so message 1 throws non-string table directly into snluaTracebackHandler
-- and message 2 verifies __tostring was never called.
local selfAddr = core.command("REG")
core.send(selfAddr, 10, nil, "")
core.send(selfAddr, 10, nil, "")
`)},
		"service/sig0_sender.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
local targetHex = ...
spacenet.start(function()
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "fire" then
			spacenet.sleep(5)
			core.command("SIGNAL", targetHex .. " 0")
			spacenet.exit()
		end
	end)
end)
`)},
		"service/v02_probe.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
local codecache = require "spacenet.codecache"

spacenet.start(function()
	-- 1. Loadfile & dofile with _G.debug = nil, custom env, explicit nil env, mode checks, cache hit.
	local saved_debug = _G.debug
	_G.debug = nil

	-- Mode "" rejects text when uncached
	codecache.mode("OFF")
	local fnEmpty, errEmpty = loadfile("lualib/env_probe.lua", "")
	assert(fnEmpty == nil and errEmpty ~= nil, "mode '' must reject text chunk")
	local fnBin, errBin = loadfile("lualib/env_probe.lua", "b")
	assert(fnBin == nil and errBin ~= nil, "mode 'b' must reject text chunk")

	-- Mode "t" with custom env and explicit nil env
	local fnCustom = assert(loadfile("lualib/env_probe.lua", "t", { marker = "ENV_A" }))
	local m1, n1, n2 = fnCustom()
	assert(m1 == "ENV_A" and n1 == 10 and n2 == 20, "custom env loadfile mismatch")

	local fnNilEnv = assert(loadfile("lualib/env_probe.lua", "t", nil))
	local okNilEnv = pcall(fnNilEnv)
	assert(not okNilEnv, "explicit nil env must fail global lookup")

	-- Cache ON: first load compiles, second load hits cache and clones without mode re-check
	codecache.mode("ON")
	local fnCached1 = assert(loadfile("lualib/env_probe.lua", "t", { marker = "CACHE_1" }))
	assert(fnCached1() == "CACHE_1")
	local fnCached2 = assert(loadfile("lualib/env_probe.lua", "b", { marker = "CACHE_2" }))
	assert(fnCached2() == "CACHE_2", "cache hit should clone without re-checking mode")

	-- dofile returns all multiple values
	_G.marker = "DOFILE_M"
	local d1, d2, d3 = dofile("lualib/env_probe.lua")
	assert(d1 == "DOFILE_M" and d2 == 10 and d3 == 20, "dofile multi-return failed")
	_G.marker = nil
	_G.debug = saved_debug

	-- 2. Warn state machine: multi-part < + >, continued @off is body, @off disables only this service.
	warn("part1", "part2", "@off") -- multi-arg warn: tail "@off" is continuation body, NOT control!
	warn("still_enabled_after_cont")
	warn("@unknown_ctrl") -- unknown control ignored while enabled
	warn("still_enabled_after_unknown")

	local svcB = spacenet.newservice("warn_iso_b")
	warn("@off")
	warn("must_not_appear_while_off")
	-- Service B must still have warnings enabled (per-service isolation).
	assert(spacenet.call(svcB, "lua"))
	warn("@on")
	warn("re_enabled_ok")

	-- 3. Non-string error object thrown directly into core.callback's snluaTracebackHandler.
	core.command("LAUNCH", "snlua cb_err_svc")
	spacenet.sleep(10)

	-- 4. One-shot SIG0: pcall catches "interrupted!" and clears the flag so subsequent code runs.
	local sigSender = spacenet.newservice("sig0_sender", spacenet.address(spacenet.self()))
	spacenet.send(sigSender, "lua", "fire")
	local okSig, errSig = pcall(function()
		local i = 0
		while true do
			i = i + 1
		end
	end)
	assert(not okSig and tostring(errSig):find("interrupted!", 1, true), "expected interrupted!, got: " .. tostring(errSig))
	-- Subsequent loop proves SIG0 is one-shot and cleared after pcall caught it.
	local sum = 0
	for j = 1, 100 do
		sum = sum + j
	end
	assert(sum == 5050)
	spacenet.error("SIG0_ONESHOT_CONTINUED")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBufV02{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithFS(customFS),
		spacenet.WithStart("v02_probe"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLogV02(t, logs, "SIG0_ONESHOT_CONTINUED")
	waitLogV02(t, logs, "CB_NO_ERR_MSG_VERIFIED")

	out := logs.String()
	for _, want := range []string{
		"Lua warning< part1",
		"Lua warning+ part2",
		"Lua warning> @off",
		"Lua warning: still_enabled_after_cont",
		"Lua warning: still_enabled_after_unknown",
		"Lua warning: service_b_still_on",
		"Lua warning: re_enabled_ok",
		"(no error message)",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected log %q\nfull logs:\n%s", want, out)
		}
	}
	if strings.Contains(out, "must_not_appear_while_off") {
		t.Fatalf("warning appeared while disabled:\n%s", out)
	}
	if strings.Contains(out, "SHOULD_NOT_CALL") {
		t.Fatalf("__tostring was invoked by traceback handler:\n%s", out)
	}
}

// TestNodeAbortThenCloseStopsBusyLoop verifies that Node.Close() delivers SIG0
// to still-executing busy-looping actors even when Node.Abort() already retired
// their handles from HandleRegistry (both direct Close and Abort->Close, interp & JIT).
func TestNodeAbortThenCloseStopsBusyLoop(t *testing.T) {
	for _, jit := range []bool{false, true} {
		mode := "interp"
		if jit {
			mode = "jit"
		}
		t.Run(mode, func(t *testing.T) {
			if jit {
				st, err := moelua.New(moelua.WithJIT())
				if err != nil {
					t.Fatal(err)
				}
				ok := st.JITEnabled()
				st.Close()
				if !ok {
					t.Skip("JIT disabled or unsupported in this build")
				}
			}
			for _, abortFirst := range []bool{false, true} {
				order := "close_only"
				if abortFirst {
					order = "abort_then_close"
				}
				t.Run(order, func(t *testing.T) {
					customFS := fstest.MapFS{
						"service/busy_loop.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	spacenet.error("BUSY_READY")
	while true do end
end)
`)},
					}
					logs := &syncBufV02{}
					opts := []spacenet.Option{
						spacenet.WithThreads(2),
						spacenet.WithLogOutput(logs),
						spacenet.WithFS(customFS),
						spacenet.WithStart("busy_loop"),
					}
					if jit {
						opts = append(opts, spacenet.WithJIT())
					}
					node, err := spacenet.New(opts...)
					if err != nil {
						t.Fatal(err)
					}
					if err := node.Start(); err != nil {
						_ = node.Close()
						t.Fatal(err)
					}
					waitLogV02(t, logs, "BUSY_READY")
					time.Sleep(30 * time.Millisecond)

					done := make(chan struct{})
					go func() {
						if abortFirst {
							node.Abort()
						}
						_ = node.Close()
						close(done)
					}()
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Fatalf("Node shutdown (%s, %s) hung on busy-looping actor\nlogs:\n%s", mode, order, logs.String())
					}
				})
			}
		})
	}
}

// TestProfileWrapCleanupAndCoreTokenGuards verifies:
//   - profile.wrap discards __close cleanup error so the original thrown object propagates,
//     runs __close exactly once, and does not re-close on subsequent calls to the dead coroutine.
//   - core.send rejects consumed, oversized, null-with-nonzero-size, and debug.upvalueid tokens
//     without delivering bogus empty messages; core.trash rejects debug.upvalueid.
func TestProfileWrapCleanupAndCoreTokenGuards(t *testing.T) {
	customFS := fstest.MapFS{
		"service/r2_core_guards.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
local prof = require "spacenet.profile"

spacenet.start(function()
	-- 1. profile.wrap (coroutine.wrap) preserves original error object across failing __close.
	local orig, cleanup = {}, {}
	local closed = 0
	local closeSawOrig = false
	local co = coroutine.wrap(function()
		local guard <close> = setmetatable({}, {
			__close = function(_, e)
				closed = closed + 1
				closeSawOrig = (e == orig)
				error(cleanup, 0)
			end,
		})
		coroutine.yield("yield", nil, 5)
		error(orig, 0)
	end)
	local y1, y2, y3 = co()
	assert(y1 == "yield" and y2 == nil and y3 == 5, "first yield mismatch")
	local ok1, err1 = pcall(co)
	assert(not ok1 and err1 == orig and err1 ~= cleanup, "profile.wrap overwrote original error")
	assert(closeSawOrig and closed == 1, "expected __close once with orig, got closed=" .. tostring(closed))
	local ok2, err2 = pcall(co)
	assert(not ok2 and type(err2) == "string" and closed == 1, "dead wrap call should not re-close")

	-- 1b. Wrapped coroutine killed by external profile.resume still executes pending
	--     __close once when wrapper is subsequently called (and never re-closes).
	do
		local raw, extClosed, extErr, extObs = nil, 0, {}, nil
		local w = prof.wrap(function()
			raw = coroutine.running()
			local g <close> = setmetatable({}, {
				__close = function(_, e)
					extClosed = extClosed + 1
					extObs = e
				end,
			})
			coroutine.yield("ready")
			error(extErr, 0)
		end)
		assert(w() == "ready")
		local rok, rv = prof.resume(raw)
		assert(not rok and rv == extErr and extClosed == 0, "external resume should leave __close pending")
		local wok1, werr1 = pcall(w)
		assert(not wok1 and type(werr1) == "string" and extClosed == 1 and extObs == extErr, "wrap retry must close pending <close> once with extErr")
		local wok2 = pcall(w)
		assert(not wok2 and extClosed == 1, "subsequent wrap call must not re-close")
		local cok = coroutine.close(raw)
		assert(cok and extClosed == 1)
	end

	-- 1c. Re-entrant call to active wrapped coroutine must not close it prematurely.
	do
		local rw
		local rClosed = 0
		local marker = {}
		rw = prof.wrap(function()
			local g <close> = setmetatable({}, {
				__close = function()
					rClosed = rClosed + 1
					collectgarbage("collect")
					error("second", 0)
				end,
			})
			local okRe, errRe = pcall(rw)
			assert(not okRe and type(errRe) == "string" and rClosed == 0, "re-entrant wrap must not close active coroutine")
			error(marker, 0)
		end)
		local okAfter, errAfter = pcall(rw)
		assert(not okAfter and errAfter == marker and rClosed == 1, "outer wrap must close once and keep marker")
	end

	-- profile weak-key table releases finished coroutine after GC.
	local t = coroutine.create(function() prof.start(); coroutine.yield(); return prof.stop() end)
	assert(coroutine.resume(t))
	local okp, dt = coroutine.resume(t)
	assert(okp and type(dt) == "number")
	local weak = setmetatable({ t }, { __mode = "v" })
	t = nil
	collectgarbage("collect")
	collectgarbage("collect")
	assert(weak[1] == nil, "profile held strong ref to finished coroutine")

	-- 2. core.send rejects consumed, oversized, and non-host tokens without silent empty sends.
	local received = {}
	spacenet.register_protocol { name = "text", id = spacenet.PTYPE_TEXT, unpack = core.tostring }
	spacenet.dispatch("text", function(_, _, payload)
		received[#received + 1] = payload
	end)
	local me = spacenet.self()

	local p1, sz1 = core.pack("valid")
	local okSend1 = pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p1, sz1)
	assert(okSend1, "valid KindMsgBuf send failed")
	local okSendStale = pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p1, sz1)
	assert(not okSendStale, "core.send must reject consumed KindMsgBuf token")

	local p2, sz2 = core.pack("abc")
	local okSendOver = pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p2, sz2 + 99)
	assert(not okSendOver, "core.send must reject oversized sz > len(buf)")
	-- Oversized rejection must not have consumed p2; valid send still succeeds.
	local okSendAfterOver = pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p2, sz2)
	assert(okSendAfterOver, "p2 should remain valid after oversized rejection")

	-- 3. debug.upvalueid, oversized borrow/trash, and double-trash rejected cleanly.
	local v = 1
	local uv = debug.upvalueid(function() return v end, 1)
	assert(not pcall(core.send, me, spacenet.PTYPE_LUA, nil, uv, 0), "core.send must reject upvalueid")
	assert(not pcall(core.trash, uv, 1), "core.trash must reject upvalueid")

	local p3, sz3 = core.pack(77)
	assert(not pcall(core.tostring, p3, sz3 + 1), "core.tostring must reject oversized sz")
	assert(not pcall(core.unpack, p3, sz3 + 1), "core.unpack must reject oversized sz")
	assert(not pcall(core.unpackn, p3, sz3 + 1, 0), "core.unpackn must reject oversized sz")
	assert(not pcall(core.trash, p3, sz3 + 1), "core.trash must reject oversized sz without freeing")
	assert(core.unpack(p3, sz3) == 77, "p3 must remain valid after oversized rejections")
	core.trash(p3, sz3)
	assert(not pcall(core.trash, p3, sz3), "core.trash must reject already-freed token")

	spacenet.sleep(5)
	assert(#received == 2, "unexpected delivered message count: " .. tostring(#received))
	assert(core.unpack(received[1]) == "valid" and core.unpack(received[2]) == "abc")

	spacenet.error("R2_CORE_GUARDS_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBufV02{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithFS(customFS),
		spacenet.WithStart("r2_core_guards"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLogV02(t, logs, "R2_CORE_GUARDS_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("r2_core_guards errored:\n%s", logs.String())
	}
}

func TestR4SeriGCRetentionAndLoadfileNULBoundaries(t *testing.T) {
	bomShebang := append([]byte{0xEF, 0xBB, 0xBF}, []byte("#!/usr/bin/env lua\nreturn marker\n")...)
	customFS := fstest.MapFS{
		"vf-data.lua": &fstest.MapFile{Data: bomShebang},
		"vf-cold.lua": &fstest.MapFile{Data: bomShebang},
		"service/r4_runtime.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
local cc = require "spacenet.codecache"

spacenet.start(function()
	-- 1. seri __pairs GC retention: initial ctrl dropped after step 1, packed v dropped before next call.
	do
		local weak = setmetatable({}, { __mode = "v" })
		local function mask()
			collectgarbage("collect")
			collectgarbage("collect")
			return (weak[1] and 1 or 0) + (weak[2] and 2 or 0)
		end
		local step = 0
		local src = setmetatable({}, {
			__pairs = function()
				local init = {}
				weak[1] = init
				local function iter(_, ctrl)
					step = step + 1
					if step == 1 then
						local v = { n = 12 }
						weak[2] = v
						return "a", v
					elseif step == 2 then
						return "b", mask()
					elseif step == 3 then
						return "c", mask()
					end
				end
				return iter, nil, init
			end,
		})
		local s = core.packstring(src)
		local out = core.unpack(s)
		assert(out.a.n == 12 and out.b == 0 and out.c == 0 and mask() == 0,
			string.format("unexpected seri retention: a=%s b=%s c=%s mask=%s", tostring(out.a and out.a.n), tostring(out.b), tostring(out.c), tostring(mask())))
	end

	-- 2. seri raw-table Next loop pins nv across recursive key __pairs GC.
	do
		local key = setmetatable({}, {
			__pairs = function()
				collectgarbage("collect")
				collectgarbage("collect")
				return next, { 5 }, nil
			end,
		})
		local tbl = setmetatable({ [key] = { 11 } }, { __mode = "v" })
		local s = core.packstring(tbl)
		local out = core.unpack(s)
		local k, v = next(out)
		assert(type(k) == "table" and k[1] == 5 and type(v) == "table" and v[1] == 11,
			"weak-value raw table value was lost during key __pairs GC")
	end

	-- 3. loadfile C-string NUL boundaries for filename and mode across OFF/EXIST/ON/EXIST.
	local function check_load(mode, expected)
		cc.mode(mode)
		local path = "vf-data.lua"
		local cases = {
			{ "bad", path, "b" },
			{ "cold", "vf-cold.lua", "b\0t" },
			{ "nil", path, nil },
			{ "good", path, "t" },
			{ "binary", path, "b" },
			{ "empty", path, "" },
			{ "name", path .. "\0discard", "t" },
			{ "nul-mode", path, "b\0t" },
			{ "trailing", path, "t\0B" },
		}
		for i, tc in ipairs(cases) do
			local ok, fn = pcall(loadfile, tc[2], tc[3], { marker = 37 })
			local got = ok and fn and fn() or 0
			assert(ok and got == expected[i],
				string.format("mode=%s case=%s: got ok=%s val=%s want=%s", mode, tc[1], tostring(ok), tostring(got), tostring(expected[i])))
		end
	end
	check_load("OFF",   { 0, 0, 37, 37, 0,  0,  37, 0,  37 })
	check_load("EXIST", { 0, 0, 37, 37, 0,  0,  37, 0,  37 })
	check_load("ON",    { 0, 0, 37, 37, 37, 37, 37, 37, 37 })
	check_load("EXIST", { 37, 0, 37, 37, 37, 37, 37, 37, 37 })

	-- 4. Short-return __pairs (1, 2, or 3 returns) pad omitted state/ctrl with nil in seri.
	for count = 1, 3 do
		local a, b, first
		local obj = setmetatable({}, {
			__pairs = function()
				local function iter(st, ctrl)
					if not first then
						first = true
						a = type(st) .. "=" .. tostring(st)
						b = type(ctrl) .. "=" .. tostring(ctrl)
					end
					if ctrl == nil then
						return 1, 73
					end
				end
				if count == 1 then return iter end
				if count == 2 then return iter, nil end
				return iter, nil, nil
			end,
		})
		local raw = core.packstring(obj)
		local dec = core.unpack(raw)
		assert(a == "nil=nil" and b == "nil=nil" and #raw == 6 and dec[1] == 73,
			string.format("seri few/%d: got (%s,%s,#=%d,v=%s)", count, tostring(a), tostring(b), #raw, tostring(dec[1])))
	end

	spacenet.error("R4_RUNTIME_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBufV02{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithFS(customFS),
		spacenet.WithStart("r4_runtime"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLogV02(t, logs, "R4_RUNTIME_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("r4_runtime errored:\n%s", logs.String())
	}

	// 5. Direct Go CodeCache.LoadChunk and LayeredFS.LoadChunkUncachedMode handle
	//    explicit empty mode after NUL truncation ("\x00t") consistently across all cache policies.
	fs := runtime.NewLayeredFS("", true, fstest.MapFS{"t.lua": {Data: []byte("return 37")}})
	cases := []struct {
		mode   string
		wantOK bool
	}{
		{"", true},
		{"b", false},
		{"b\x00t", false},
		{"\x00t", false},
		{"t\x00B", true},
	}
	for _, tc := range cases {
		_, err := fs.LoadChunkUncachedMode("t.lua", tc.mode)
		if (err == nil) != tc.wantOK {
			t.Fatalf("LoadChunkUncachedMode(%q): got ok=%v err=%v, want %v", tc.mode, err == nil, err, tc.wantOK)
		}
		for _, policy := range []runtime.CodeCacheMode{runtime.CodeCacheOFF, runtime.CodeCacheEXIST, runtime.CodeCacheON} {
			cc := runtime.NewCodeCache(fs)
			_, err := cc.LoadChunk("t.lua", tc.mode, policy)
			if (err == nil) != tc.wantOK {
				t.Fatalf("LoadChunk(%q, %s): got ok=%v err=%v, want %v", tc.mode, policy, err == nil, err, tc.wantOK)
			}
		}
	}
}

func TestR6SeriArrayPinningCacheKeySearchPathAndCoreCommands(t *testing.T) {
	bomShebang := append([]byte{0xEF, 0xBB, 0xBF}, []byte("#!/usr/bin/env lua\nreturn marker\n")...)
	customFS := fstest.MapFS{
		"vf-data.lua": &fstest.MapFile{Data: bomShebang},
		"service/r6_runtime.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
local cc = require "spacenet.codecache"

spacenet.start(function()
	-- 1. seri array-part GC pinning for weak-value and __pairs-cleared slots (plain5 + slot5).
	for _, op in ipairs { "pack", "packstring" } do
		for _, kind in ipairs { "array", "hash" } do
			for _, how in ipairs { "keep", "weak", "clear" } do
				local a = {}
				local key = kind == "array" and 1 or "key"
				if how == "weak" then setmetatable(a, { __mode = "v" }) end
				local seen = setmetatable({}, { __mode = "v" })
				local function read()
					collectgarbage("collect")
					collectgarbage("collect")
					return seen[1] and 73 or 0
				end
				local function generate()
					local tbl = setmetatable({}, {
						__pairs = function()
							if how == "clear" then a[key] = nil end
							return function(_, k)
								if k == nil then return "result", read() end
							end, nil, nil
						end,
					})
					a[key] = tbl
					seen[1] = tbl
				end
				collectgarbage("stop")
				generate()
				local b, n = core[op](a)
				collectgarbage("restart")
				local v = core.unpack(b, n)
				if n then core.trash(b, n) end
				local wantEnd = how == "keep" and 73 or 0
				assert(v[key].result == 73 and read() == wantEnd,
					string.format("plain5 %s/%s/%s: got %s end=%s", op, kind, how, tostring(v[key].result), tostring(read())))
			end
		end
	end
	for _, kind in ipairs { "array", "hash" } do
		for _, how in ipairs { "weak", "clear", "keep" } do
			for _, child in ipairs { "iter", "inner", "key" } do
				local outer = {}
				local lab = kind == "array" and 1 or "a"
				local seen = setmetatable({}, { __mode = "v" })
				local function check()
					collectgarbage("collect")
					collectgarbage("collect")
					return seen[1] and 1 or 0
				end
				local signal = {}
				local function pairsFn()
					if how == "clear" then outer[lab] = nil end
					return function(_, k)
						if k == nil then
							if check() == 0 then error(signal, 0) end
							return "x", 11
						end
					end, nil, nil
				end
				local function setup()
					local v = setmetatable({}, { __pairs = pairsFn })
					if child == "inner" then v = { v, 77 } elseif child == "key" then v = { [v] = 77 } end
					outer[lab] = v
					seen[1] = v
					if how == "weak" then setmetatable(outer, { __mode = "v" }) end
				end
				collectgarbage("stop")
				setup()
				local ok, wire = pcall(core.packstring, outer)
				collectgarbage("restart")
				assert(ok, string.format("slot5 %s/%s/%s prematurely collected", kind, how, child))
				local out = core.unpack(wire)[lab]
				if child == "iter" then
					assert(out.x == 11)
				elseif child == "inner" then
					assert(out[1].x == 11 and out[2] == 77)
				else
					local k, val = next(out)
					assert(k.x == 11 and val == 77)
				end
				local wantEnd = how == "keep" and 1 or 0
				assert(check() == wantEnd)
			end
		end
	end

	-- 2. codecache.loadfile identity, raw filename cache keys (./vf-data.lua misses vf-data.lua),
	--    package.searchpath NUL/empty/semicolon-in-name semantics, and searcher package upvalue.
	assert(rawequal(cc.loadfile, loadfile), "codecache.loadfile must equal global loadfile")
	cc.mode("ON")
	local f0 = assert(loadfile("vf-data.lua", "t", { marker = 37 }))
	assert(f0() == 37 and debug.getinfo(f0, "S").source == "@vf-data.lua")
	for _, rel in ipairs { "./vf-data.lua", "././vf-data.lua" } do
		for _, m in ipairs { "OFF", "EXIST", "ON" } do
			cc.mode(m)
			if m ~= "ON" then
				local fBad = loadfile(rel, "b", { marker = 37 })
				assert(fBad == nil, m .. " " .. rel .. " binary mode must miss vf-data.lua cache")
			end
			local fGood = assert(loadfile(rel, "t", { marker = 37 }))
			assert(fGood() == 37 and debug.getinfo(fGood, "S").source == "@" .. rel,
				"source mismatch for " .. rel .. ": " .. tostring(debug.getinfo(fGood, "S").source))
		end
	end

	assert(package.searchpath("vf-data", "?.lua") == "vf-data.lua")
	assert(package.searchpath("vf-data\0suffix", "?.lua") == "vf-data.lua")
	assert(package.searchpath("vf-data", "?.lua\0end") == "vf-data.lua")
	assert(package.searchpath("vf.data", "?.lua", ".\0p", "-") == "vf-data.lua")
	assert(package.searchpath("vf.data", "?.lua", ".", "-\0p") == "vf-data.lua")
	assert(package.searchpath("abc;vf-data", "?.lua") == "vf-data.lua")
	local p6, e6 = package.searchpath("no-file", "?.a;?.b")
	assert(p6 == nil and e6 == "no file 'no-file.a'\n\tno file 'no-file.b'", "unexpected e6: " .. tostring(e6))
	local p7, e7 = package.searchpath("no-file", ";?.a;;?.b;")
	assert(p7 == nil and e7 == "no file ''\n\tno file 'no-file.a'\n\tno file ''\n\tno file 'no-file.b'\n\tno file ''", "unexpected e7: " .. tostring(e7))
	local p8, e8 = package.searchpath("no-file", "")
	assert(p8 == nil and e8 == "no file ''", "unexpected e8: " .. tostring(e8))

	local origPkg = package
	local searcher = origPkg.searchers[2]
	local oldPath = origPkg.path
	origPkg.path = "?.lua"
	local sf1, sn1 = searcher("vf-data")
	assert(type(sf1) == "function" and sn1 == "vf-data.lua")
	package = { path = "no-file/?.lua" }
	local sf2, sn2 = searcher("vf-data")
	package = origPkg
	origPkg.path = oldPath
	assert(type(sf2) == "function" and sn2 == "vf-data.lua", "searcher must read captured package upvalue")

	-- 3. core.{command,addresscommand,intcommand} strict 2-arg, NUL C-string boundary,
	--    and C strtoll/strtod result parsing.
	for _, fnName in ipairs { "command", "addresscommand" } do
		local fn = core[fnName]
		assert(pcall(fn, "REG"))
		assert(not pcall(fn, "REG", nil), fnName .. "(REG, nil) must error")
		local rNul = fn("REG\0more")
		assert(rNul ~= nil, fnName .. "(REG\\0more) must succeed")
		local r3 = fn("REG", ".ignored_" .. fnName, "extra")
		assert(r3 ~= nil)
		assert(fn("QUERY", ".ignored_" .. fnName) == nil, fnName .. " 3-arg REG must not register name")
		assert(fn("QUERY", ".logger\0suffix") ~= nil, fnName .. " QUERY must truncate NUL")
	end
	assert(core.intcommand("STARTTIME") ~= nil)
	assert(not pcall(core.intcommand, "STARTTIME", nil), "intcommand(STARTTIME, nil) must error")
	assert(core.intcommand("STARTTIME\0suffix") ~= nil)

	local envCases = {
		{ "07", true, 7, "integer" },
		{ "010", true, 8, "integer" },
		{ "0x10", true, 16, "integer" },
		{ "08", true, 8.0, "float" },
		{ "1e3", true, 1000.0, "float" },
		{ "20.5", true, 20.5, "float" },
		{ "15\0x", true, 15, "integer" },
		{ " 23", true, 23, "integer" },
		{ "1_0", false, nil, nil },
		{ "", true, 0, "integer" },
	}
	for i, tc in ipairs(envCases) do
		local key = "r6slot" .. i
		core.command("SETENV", key .. " " .. tc[1])
		local rawEnv = core.command("GETENV", key)
		if tc[1] == "15\0x" then
			assert(rawEnv == "15", "SETENV must truncate at NUL, got " .. tostring(rawEnv))
		end
		local ok, val = pcall(core.intcommand, "GETENV", key)
		assert(ok == tc[2], string.format("intcommand(%q): ok=%s want=%s val=%s", tc[1], tostring(ok), tostring(tc[2]), tostring(val)))
		if ok then
			assert(val == tc[3] and math.type(val) == tc[4],
				string.format("intcommand(%q): got %s (%s) want %s (%s)", tc[1], tostring(val), tostring(math.type(val)), tostring(tc[3]), tostring(tc[4])))
		end
	end

	spacenet.error("R6_RUNTIME_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBufV02{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithFS(customFS),
		spacenet.WithStart("r6_runtime"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLogV02(t, logs, "R6_RUNTIME_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("r6_runtime errored:\n%s", logs.String())
	}

	// 4. On Unix, distinct disk files "vf5/data.lua" and "vf5\data.lua" must not collide in CodeCache.
	if stdruntime.GOOS != "windows" {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "vf5"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "vf5", "data.lua"), []byte("return 17\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, `vf5\data.lua`), []byte("return 41\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		fs := runtime.NewLayeredFS(dir, false)
		s, err := moelua.New()
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		for _, policy := range []runtime.CodeCacheMode{runtime.CodeCacheOFF, runtime.CodeCacheEXIST, runtime.CodeCacheON} {
			cc := runtime.NewCodeCache(fs)
			ch1, err := cc.LoadChunk("vf5/data.lua", "t", runtime.CodeCacheON)
			if err != nil {
				t.Fatalf("LoadChunk(vf5/data.lua): %v", err)
			}
			ch2, err := cc.LoadChunk(`vf5\data.lua`, "t", policy)
			if err != nil {
				t.Fatalf("LoadChunk(vf5\\data.lua, %s): %v", policy, err)
			}
			fn1, err := s.Load(ch1)
			if err != nil {
				t.Fatal(err)
			}
			v1, err := s.Call(fn1)
			if err != nil || len(v1) != 1 || v1[0].Int() != 17 {
				t.Fatalf("vf5/data.lua want 17, got %v err=%v", v1, err)
			}
			fn2, err := s.Load(ch2)
			if err != nil {
				t.Fatal(err)
			}
			v2, err := s.Call(fn2)
			if err != nil || len(v2) != 1 || v2[0].Int() != 41 {
				t.Fatalf("vf5\\data.lua (%s) want 41, got %v err=%v", policy, v2, err)
			}
		}
	}
}

func TestR7LoaderNULCommandNumbersRouteTraceAndPreload(t *testing.T) {
	// 1. WithEnv lualoader with NUL suffix boots service cleanly in both interp and JIT modes.
	for _, jit := range []bool{false, true} {
		logs := &syncBufV02{}
		fs := fstest.MapFS{
			"service/env7.lua": {Data: []byte(`
local core = require "spacenet.core"
assert(core.command("GETENV", "lualoader") == "./lualib/loader.lua",
	"GETENV lualoader mismatch: " .. tostring(core.command("GETENV", "lualoader")))
core.error("R7_ENV_OK")
core.command("ABORT")
`)},
		}
		opts := []spacenet.Option{
			spacenet.WithDisableOSFS(),
			spacenet.WithThreads(2),
			spacenet.WithOutput(logs),
			spacenet.WithLogOutput(logs),
			spacenet.WithFS(fs),
			spacenet.WithBootstrap("snlua env7"),
			spacenet.WithEnv("lualoader", "./lualib/loader.lua\x00suffix"),
		}
		if jit {
			opts = append(opts, spacenet.WithJIT())
		}
		n, err := spacenet.New(opts...)
		if err != nil {
			t.Fatalf("jit=%v New: %v", jit, err)
		}
		if err := n.Start(); err != nil {
			n.Close()
			t.Fatalf("jit=%v Start: %v", jit, err)
		}
		waitLogV02(t, logs, "R7_ENV_OK")
		if err := n.Close(); err != nil {
			t.Fatalf("jit=%v Close: %v", jit, err)
		}
		if strings.Contains(logs.String(), "Can't load") {
			t.Fatalf("jit=%v unexpected Can't load:\n%s", jit, logs.String())
		}
	}

	// 1b. WithEnv explicit empty / NUL-prefixed preload sets LUA_PRELOAD = "" (not nil),
	//     causing standard loader.lua to fail rather than silently skipping preload.
	for _, preVal := range []string{"", "\x00suffix"} {
		logs := &syncBufV02{}
		fs := fstest.MapFS{
			"service/pre_fail.lua": {Data: []byte(`local c = require "spacenet.core"; c.error("PRE_SKIPPED"); c.command("ABORT")`)},
		}
		n, err := spacenet.New(
			spacenet.WithDisableOSFS(),
			spacenet.WithThreads(2),
			spacenet.WithLogOutput(logs),
			spacenet.WithFS(fs),
			spacenet.WithBootstrap("snlua pre_fail"),
			spacenet.WithEnv("preload", preVal),
		)
		if err != nil {
			t.Fatalf("preload=%q New: %v", preVal, err)
		}
		if err := n.Start(); err != nil {
			n.Close()
			t.Fatalf("preload=%q Start: %v", preVal, err)
		}
		waitLogV02(t, logs, "loader.lua:43: cannot open :")
		if err := n.Close(); err != nil {
			t.Fatalf("preload=%q Close: %v", preVal, err)
		}
		if strings.Contains(logs.String(), "PRE_SKIPPED") {
			t.Fatalf("preload=%q silently skipped preload and ran service:\n%s", preVal, logs.String())
		}
	}

	// 2. intcommand / addresscommand edge cases, send/redirect dest NUL truncation,
	//    core.trace tag/user NUL truncation (while core.error keeps embedded NUL),
	//    and no duplicate package.preload for spacenet.codecache / spacenet.profile.
	customFS := fstest.MapFS{
		"lualib/r7_init_mod.lua": {Data: []byte(`
local spacenet = require "spacenet"
local M = { ready = false }
spacenet.init(function() M.ready = true end)
return M
`)},
		"service/r7_runtime.lua": {Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"

spacenet.start(function()
	-- 2a. num6: intcommand & addresscommand edge cases
	local function show(fn, key)
		local v = table.pack(pcall(fn, "GETENV", key))
		if not v[1] then return "err" end
		if v.n == 1 then return "none" end
		local n = v[2]
		if n ~= n then return "nan" end
		return math.type(n) .. "=" .. tostring(n)
	end
	local numCases = {
		{ "", "integer=0", "none" },
		{ " ", "err", "none" },
		{ "  ", "err", "none" },
		{ "\t", "err", "none" },
		{ "\n", "err", "none" },
		{ "  -42", "integer=-42", "none" },
		{ "010", "integer=8", "none" },
		{ "+008", "float=8.0", "none" },
		{ "0x1.8", "float=1.5", "none" },
		{ "-0xA.B", "float=-10.6875", "none" },
		{ "0x1.", "float=1.0", "none" },
		{ "0X.8", "float=0.5", "none" },
		{ "0x1p2", "float=4.0", "none" },
		{ "0x1.8p0", "float=1.5", "none" },
		{ "1e-2", "float=0.01", "none" },
		{ "0b101", "integer=5", "none" },
		{ "0o12", "err", "none" },
		{ "1_2", "err", "none" },
		{ "-0", "integer=0", "none" },
		{ "-0.0", "float=-0.0", "none" },
		{ "1e400", "float=inf", "none" },
		{ "1e-500", "float=0.0", "none" },
		{ "9223372036854775808", "integer=9223372036854775807", "none" },
		{ "-9223372036854775809", "integer=-9223372036854775808", "none" },
		{ "0x8000000000000000", "integer=9223372036854775807", "none" },
		{ "NaN", "nan", "none" },
		{ "Infinity", "float=inf", "none" },
		{ "-Inf", "float=-inf", "none" },
		{ "23 ", "err", "none" },
		{ ".125", "float=0.125", "none" },
		{ "0x", "err", "none" },
		{ "07.0", "float=7.0", "none" },
		{ "+", "err", "none" },
		{ ":", "err", "integer=0" },
		{ ":10", "err", "integer=16" },
		{ ":7fffffff", "err", "integer=2147483647" },
		{ ":ffffffff", "err", "integer=4294967295" },
		{ ":100000001", "err", "integer=1" },
		{ ":000000000001", "err", "integer=1" },
		{ ":nothex", "err", "none" },
		{ ":0x10", "err", "none" },
		{ "12345678901234567890123x", "err", "none" },
	}
	for i, tc in ipairs(numCases) do
		local key = "r7num" .. i
		core.command("SETENV", key .. " " .. tc[1])
		assert(core.command("GETENV", key) == tc[1], "GETENV roundtrip failed for " .. key)
		local gotInt = show(core.intcommand, key)
		local gotAddr = show(core.addresscommand, key)
		assert(gotInt == tc[2], string.format("intcommand(%q): got %s want %s", tc[1], gotInt, tc[2]))
		assert(gotAddr == tc[3], string.format("addresscommand(%q): got %s want %s", tc[1], gotAddr, tc[3]))
	end

	-- 2b. route6: send / redirect NUL-truncated destination with binary payload containing NUL
	local byname = ".route7"
	core.command("REG", byname)
	local me = spacenet.self()
	local address = core.command("REG")
	local got = {}
	local count = 0
	spacenet.register_protocol { name = "text", id = spacenet.PTYPE_TEXT, unpack = core.tostring }
	spacenet.dispatch("text", function(_, src, msg)
		local n = tonumber(msg:match("^%d+"))
		got[n] = (src == me and msg == n .. "\0body")
		count = count + 1
	end)
	local seq = 0
	for _, kind in ipairs { "name", "address" } do
		for _, suffix in ipairs { "", "\0suffix" } do
			local dest = (kind == "name" and byname or address) .. suffix
			if kind == "name" then
				assert(core.addresscommand("QUERY", dest) == me, "QUERY failed for " .. dest)
			end
			for _, op in ipairs { "send", "redirect" } do
				seq = seq + 1
				local text = seq .. "\0body"
				local r
				if op == "send" then
					r = core.send(dest, spacenet.PTYPE_TEXT, 0, text)
				else
					r = core.redirect(dest, me, spacenet.PTYPE_TEXT, 0, text)
				end
				assert(r == 0, string.format("route %d (%s/%s/%d) returned %s", seq, kind, op, #suffix, tostring(r)))
			end
		end
	end
	-- Empty / NUL-prefixed string destination must return 0 values (like skynet_sendname("")).
	assert(select("#", core.send("", spacenet.PTYPE_TEXT, 0, "")) == 0)
	assert(select("#", core.send("\0suffix", spacenet.PTYPE_TEXT, 0, "")) == 0)
	for _ = 1, 40 do
		if count == seq then break end
		spacenet.sleep(1)
	end
	assert(count == seq, "route7 received " .. count .. " want " .. seq)
	for i = 1, seq do
		assert(got[i], "route7 payload mismatch at " .. i)
	end

	-- 2c. trace6: core.trace truncates tag & user at NUL, while core.error keeps NUL
	core.trace("tn7\0tail", "un7\0tail")
	core.trace("tn7\0tail", "un7\0tail", 1)
	core.error("log7a\0tail")
	core.error("log7b\0tail", "end")

	-- 2d. reload6 & cc6: no duplicate package.preload for codecache/profile; core stays reloadable
	for _, kind in ipairs { "codecache", "profile" } do
		local name = "spacenet." .. kind
		local orig = require(name)
		assert(package.preload[name] == nil, name .. " must not be registered in package.preload")
		local savedLoadfile = loadfile
		if kind == "codecache" then
			loadfile = function() return 1 end
		end
		package.loaded[name] = nil
		local ok = pcall(require, name)
		package.loaded[name] = orig
		loadfile = savedLoadfile
		assert(not ok, name .. " must not be reconstructible after clearing package.loaded")
		if kind == "codecache" then
			assert(rawequal(orig.loadfile, loadfile), "codecache.loadfile must match original loadfile")
		else
			assert(rawequal(orig.wrap, coroutine.wrap), "profile.wrap must match coroutine.wrap")
		end
	end
	do
		local origCore = require "spacenet.core"
		assert(type(package.preload["spacenet.core"]) == "function")
		package.loaded["spacenet.core"] = nil
		local ok, reloaded = pcall(require, "spacenet.core")
		package.loaded["spacenet.core"] = origCore
		assert(ok and reloaded ~= origCore and rawequal(reloaded.unpack, origCore.unpack))
	end

	-- 2e. REG "." empty local name return + duplicate collision + NAME collision
	assert(core.command("REG", ".") == "", "REG '.' must return empty string")
	assert(core.command("QUERY", ".") == core.command("REG"), "QUERY '.' must find self")
	assert(core.command("REG", ".") == nil, "duplicate REG '.' must return nil")
	assert(core.command("NAME", ". " .. core.command("REG")) == nil, "duplicate NAME '.' must return nil")

	-- 2f. core.callback runs on dedicated non-main coroutine so unpack require+init works
	local sr = require "spacenet.require"
	local cbIsMain, cbInitReady, cbGot
	local cbDone = coroutine.running()
	spacenet.register_protocol {
		name = "r7custom",
		id = 200,
		pack = function(s) return s end,
		unpack = function(msg, sz)
			local _, ismain = coroutine.running()
			cbIsMain = ismain
			local mod = sr.require("r7_init_mod")
			cbInitReady = mod.ready
			return core.tostring(msg, sz)
		end,
		dispatch = function(_, _, text)
			cbGot = text
			spacenet.wakeup(cbDone)
		end,
	}
	core.send(spacenet.self(), 200, 0, "hello-cb")
	spacenet.wait(cbDone)
	assert(cbIsMain == false and cbInitReady == true and cbGot == "hello-cb",
		string.format("callback thread mismatch: ismain=%s ready=%s got=%s", tostring(cbIsMain), tostring(cbInitReady), tostring(cbGot)))

	spacenet.error("R7_RUNTIME_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBufV02{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithFS(customFS),
		spacenet.WithStart("r7_runtime"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLogV02(t, logs, "R7_RUNTIME_OK")
	out := logs.String()
	if strings.Contains(out, "lua call [") {
		t.Fatalf("r7_runtime errored:\n%s", out)
	}
	if !strings.Contains(out, "<TRACE tn7>") || strings.Contains(out, "tn7\x00") || strings.Contains(out, "un7\x00") {
		t.Fatalf("core.trace did not truncate tag/user at NUL:\n%q", out)
	}
	if !strings.Contains(out, "log7a\x00tail") || !strings.Contains(out, "log7b\x00tail end") {
		t.Fatalf("core.error must preserve embedded NUL bytes:\n%q", out)
	}
}

func TestLoadFileStdin(t *testing.T) {
	vfs := fstest.MapFS{
		"yield_named.lua": &fstest.MapFile{Data: []byte(`local msg = coroutine.yield("tick"); return msg, nil, 42`)},
	}
	node, err := runtime.NewNode(runtime.Config{
		FS: []fs.FS{vfs},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	s, err := moelua.New(moelua.WithNoEnv(), moelua.WithLibs(moelua.LibAll))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := node.InstallVFSLoaders(s); err != nil {
		t.Fatal(err)
	}

	// UTF-8 BOM + shebang + custom env via loadfile(nil, "t", env)
	s.SetInput(strings.NewReader("\xEF\xBB\xBF#!/usr/bin/env lua\nreturn tag .. ':' .. debug.getinfo(1, 'S').source\n"))
	res, err := s.DoString(`local fn = assert(loadfile(nil, "t", { tag = "ok", debug = debug })); return fn()`)
	if err != nil || len(res) != 1 {
		t.Fatalf("loadfile(nil) failed: res=%v err=%v", res, err)
	}
	if got, _ := s.ToString(res[0]); got != "ok:=stdin" {
		t.Fatalf("loadfile(nil) = %q, want %q", got, "ok:=stdin")
	}

	// Mode rejection on stdin
	s.SetInput(strings.NewReader("return 1\n"))
	res, err = s.DoString(`local fn, msg = loadfile(nil, "b"); return fn == nil and msg ~= nil`)
	if err != nil || len(res) != 1 || !res[0].IsTrue() {
		t.Fatalf("loadfile(nil, 'b') mode check failed: res=%v err=%v", res, err)
	}

	// dofile() without filename executes stdin (and ignores extra arguments)
	s.SetInput(strings.NewReader("return 21 + 21\n"))
	res, err = s.DoString(`return dofile(nil, "b")`)
	if err != nil || len(res) != 1 || res[0].Int() != 42 {
		t.Fatalf("dofile() stdin = (%v, %v), want 42", res, err)
	}

	// Yieldable dofile() via State.CallK on both stdin and named VFS files
	s.SetInput(strings.NewReader(`local msg = coroutine.yield("tick"); return msg, nil, 42`))
	if _, err := s.DoString(`
		for _, call in ipairs({ function() return dofile() end, function() return dofile("yield_named.lua") end }) do
			local co = coroutine.create(call)
			local ok1, v1 = coroutine.resume(co)
			assert(ok1 and v1 == "tick", "first yield mismatch: " .. tostring(v1))
			local ok2, a, b, c = coroutine.resume(co, "back")
			assert(ok2 and a == "back" and b == nil and c == 42, "resume returns mismatch")
		end
	`); err != nil {
		t.Fatalf("yieldable dofile failed: %v", err)
	}

	// Closed stdin stream returns "cannot read stdin" for both loadfile() and dofile()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	_ = pr.Close()
	s.SetInput(pr)
	if _, err := s.DoString(`
		local fn, lerr = loadfile()
		assert(fn == nil and lerr == "cannot read stdin", "loadfile err: " .. tostring(lerr))
		local ok, derr = pcall(dofile)
		assert(not ok and derr == "cannot read stdin", "dofile err: " .. tostring(derr))
	`); err != nil {
		t.Fatalf("closed stdin error check failed: %v", err)
	}

	// Stdin compile OOM: loadfile() returns (nil, "not enough memory"), dofile() raises it
	bigSrc := "return '" + strings.Repeat("a", 64*1024) + "'\n"
	prevLim := s.MemoryLimit()
	s.SetMemoryLimit(s.MemoryUsage() + 8*1024)
	s.SetInput(strings.NewReader(bigSrc))
	res, err = s.DoString(`local ok, fn, why = pcall(loadfile); return ok, fn, why`)
	s.SetMemoryLimit(prevLim)
	if err != nil || len(res) != 3 || !res[0].IsTrue() || !res[1].IsNil() {
		t.Fatalf("stdin OOM loadfile = (%v, %v), want (true, nil, not enough memory)", res, err)
	}
	if got, _ := s.ToString(res[2]); got != "not enough memory" {
		t.Fatalf("stdin OOM loadfile msg = %q, want %q", got, "not enough memory")
	}

	s.SetMemoryLimit(s.MemoryUsage() + 8*1024)
	s.SetInput(strings.NewReader(bigSrc))
	res, err = s.DoString(`local ok, why = pcall(dofile); return ok, why`)
	s.SetMemoryLimit(prevLim)
	if err != nil || len(res) != 2 || res[0].IsTrue() {
		t.Fatalf("stdin OOM dofile = (%v, %v), want (false, not enough memory)", res, err)
	}
	if got, _ := s.ToString(res[1]); got != "not enough memory" {
		t.Fatalf("stdin OOM dofile msg = %q, want %q", got, "not enough memory")
	}
}
