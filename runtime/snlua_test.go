package runtime_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
)

func TestCoreCommandsAndNumberParsing(t *testing.T) {
	customFS := fstest.MapFS{
		"service/cmd_numbers.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"

spacenet.start(function()
	-- 1. Strict 2-arg validation and C-string NUL truncation on command / addresscommand / intcommand.
	for _, fnName in ipairs { "command", "addresscommand" } do
		local fn = core[fnName]
		assert(pcall(fn, "REG"))
		assert(not pcall(fn, "REG", nil), fnName .. "(REG, nil) must error")
		assert(fn("REG\0more") ~= nil, fnName .. "(REG\\0more) must succeed")
		assert(fn("REG", ".ignored_" .. fnName, "extra") ~= nil)
		assert(fn("QUERY", ".ignored_" .. fnName) == nil, fnName .. " 3-arg REG must not register name")
		assert(fn("QUERY", ".logger\0suffix") ~= nil, fnName .. " QUERY must truncate NUL")
	end
	assert(core.intcommand("STARTTIME") ~= nil)
	assert(not pcall(core.intcommand, "STARTTIME", nil), "intcommand(STARTTIME, nil) must error")
	assert(core.intcommand("STARTTIME\0suffix") ~= nil)

	-- 2. Unified intcommand (strtoll/strtod) and addresscommand parsing table,
	--    including SETENV NUL truncation on raw value.
	local function show(fn, key)
		local v = table.pack(pcall(fn, "GETENV", key))
		if not v[1] then return "err" end
		if v.n == 1 then return "none" end
		local n = v[2]
		if n ~= n then return "nan" end
		return math.type(n) .. "=" .. tostring(n)
	end
	local cases = {
		{ "", "", "integer=0", "none" },
		{ " ", " ", "err", "none" },
		{ "  ", "  ", "err", "none" },
		{ "\t", "\t", "err", "none" },
		{ "\n", "\n", "err", "none" },
		{ " 23", " 23", "integer=23", "none" },
		{ "  -42", "  -42", "integer=-42", "none" },
		{ "07", "07", "integer=7", "none" },
		{ "010", "010", "integer=8", "none" },
		{ "0x10", "0x10", "integer=16", "none" },
		{ "0b101", "0b101", "integer=5", "none" },
		{ "0o12", "0o12", "err", "none" },
		{ "08", "08", "float=8.0", "none" },
		{ "+008", "+008", "float=8.0", "none" },
		{ "1e3", "1e3", "float=1000.0", "none" },
		{ "20.5", "20.5", "float=20.5", "none" },
		{ "15\0x", "15", "integer=15", "none" },
		{ "0x1.8", "0x1.8", "float=1.5", "none" },
		{ "-0xA.B", "-0xA.B", "float=-10.6875", "none" },
		{ "0x1.", "0x1.", "float=1.0", "none" },
		{ "0X.8", "0X.8", "float=0.5", "none" },
		{ "0x1p2", "0x1p2", "float=4.0", "none" },
		{ "0x1.8p0", "0x1.8p0", "float=1.5", "none" },
		{ "1e-2", "1e-2", "float=0.01", "none" },
		{ "1_0", "1_0", "err", "none" },
		{ "-0", "-0", "integer=0", "none" },
		{ "-0.0", "-0.0", "float=-0.0", "none" },
		{ "1e400", "1e400", "float=inf", "none" },
		{ "1e-500", "1e-500", "float=0.0", "none" },
		{ "9223372036854775808", "9223372036854775808", "integer=9223372036854775807", "none" },
		{ "-9223372036854775809", "-9223372036854775809", "integer=-9223372036854775808", "none" },
		{ "0x8000000000000000", "0x8000000000000000", "integer=9223372036854775807", "none" },
		{ "NaN", "NaN", "nan", "none" },
		{ "Infinity", "Infinity", "float=inf", "none" },
		{ "-Inf", "-Inf", "float=-inf", "none" },
		{ "23 ", "23 ", "err", "none" },
		{ ".125", ".125", "float=0.125", "none" },
		{ "0x", "0x", "err", "none" },
		{ "07.0", "07.0", "float=7.0", "none" },
		{ "+", "+", "err", "none" },
		{ ":", ":", "err", "integer=0" },
		{ ":10", ":10", "err", "integer=16" },
		{ ":7fffffff", ":7fffffff", "err", "integer=2147483647" },
		{ ":ffffffff", ":ffffffff", "err", "integer=4294967295" },
		{ ":100000001", ":100000001", "err", "integer=1" },
		{ ":000000000001", ":000000000001", "err", "integer=1" },
		{ ":nothex", ":nothex", "err", "none" },
		{ ":0x10", ":0x10", "err", "none" },
		{ "12345678901234567890123x", "12345678901234567890123x", "err", "none" },
	}
	for i, tc in ipairs(cases) do
		local key = "cmdnum_" .. i
		core.command("SETENV", key .. " " .. tc[1])
		local rawEnv = core.command("GETENV", key)
		assert(rawEnv == tc[2], string.format("GETENV(%q): got %q want %q", tc[1], tostring(rawEnv), tc[2]))
		local gotInt = show(core.intcommand, key)
		local gotAddr = show(core.addresscommand, key)
		assert(gotInt == tc[3], string.format("intcommand(%q): got %s want %s", tc[1], gotInt, tc[3]))
		assert(gotAddr == tc[4], string.format("addresscommand(%q): got %s want %s", tc[1], gotAddr, tc[4]))
	end

	spacenet.error("CMD_NUMBERS_OK")
	spacenet.exit()
end)
`)},
	}

	_, logs := startTestNode(t, "cmd_numbers", customFS)
	waitLog(t, logs, "CMD_NUMBERS_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("cmd_numbers errored:\n%s", logs.String())
	}
}

func TestSnluaWarnCallbackErrorAndSIG0OneShot(t *testing.T) {
	customFS := fstest.MapFS{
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
		"service/warn_sig0_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"

spacenet.start(function()
	-- 1. Warn framing edge cases + state machine (continued @off stays body, unknown @cmd ignored, per-service isolation).
	warn("a", "\n", "b")
	warn("Lua warning: ")
	warn("part1", "part2", "@off")
	warn("still_enabled_after_cont")
	warn("@unknown_ctrl")
	warn("still_enabled_after_unknown")

	local svcB = spacenet.newservice("warn_iso_b")
	warn("@off")
	warn("must_not_appear_while_off")
	assert(spacenet.call(svcB, "lua"))
	warn("@on")
	warn("re_enabled_ok")

	-- 2. Non-string error object thrown directly into core.callback's traceback handler.
	core.command("LAUNCH", "snlua cb_err_svc")
	spacenet.sleep(10)

	-- 3. One-shot SIG0: pcall catches "interrupted!" and clears the flag so subsequent code runs.
	local sigSender = spacenet.newservice("sig0_sender", spacenet.address(spacenet.self()))
	spacenet.send(sigSender, "lua", "fire")
	local okSig, errSig = pcall(function()
		local i = 0
		while true do
			i = i + 1
		end
	end)
	assert(not okSig and tostring(errSig):find("interrupted!", 1, true), "expected interrupted!, got: " .. tostring(errSig))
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

	_, logs := startTestNode(t, "warn_sig0_main", customFS, spacenet.WithThreads(4))
	waitLog(t, logs, "SIG0_ONESHOT_CONTINUED")
	waitLog(t, logs, "CB_NO_ERR_MSG_VERIFIED")

	out := logs.String()
	for _, want := range []string{
		"Lua warning< a",
		"Lua warning+ \n",
		"Lua warning> b",
		"Lua warning: Lua warning: ",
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

func TestSnluaRoutingTraceLogonPreloadAndCallbackThread(t *testing.T) {
	logDir := t.TempDir()
	customFS := fstest.MapFS{
		"lualib/cb_init_mod.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local M = { ready = false }
spacenet.init(function() M.ready = true end)
return M
`)},
		"service/route_trace_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"

spacenet.start(function()
	-- 1. unpackn with omitted and negative limit.
	local msg, sz = spacenet.pack(10, 20, 30)
	local off, a, b, d = core.unpackn(msg, sz, 0)
	assert(off == sz and a == 10 and b == 20 and d == 30, "unpackn omitted limit failed")
	local off2, a2, b2, d2 = core.unpackn(msg, sz, 0, -5)
	assert(off2 == sz and a2 == 10 and b2 == 20 and d2 == 30, "unpackn negative limit failed")
	core.trash(msg, sz)

	-- 2. send/redirect NUL-truncated destinations with NUL payloads + empty/NUL dest returns 0 values.
	local byname = ".route_target"
	core.command("REG", byname)
	local me = spacenet.self()
	local address = core.command("REG")
	local got = {}
	local count = 0
	spacenet.register_protocol { name = "text", id = spacenet.PTYPE_TEXT, unpack = core.tostring }
	spacenet.dispatch("text", function(_, src, payload)
		local n = tonumber(payload:match("^%d+"))
		got[n] = (src == me and payload == n .. "\0body")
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
	assert(select("#", core.send("", spacenet.PTYPE_TEXT, 0, "")) == 0)
	assert(select("#", core.send("\0suffix", spacenet.PTYPE_TEXT, 0, "")) == 0)
	for _ = 1, 40 do
		if count == seq then break end
		spacenet.sleep(1)
	end
	assert(count == seq, "route received " .. count .. " want " .. seq)
	for i = 1, seq do
		assert(got[i], "route payload mismatch at " .. i)
	end

	-- 3. Numeric string handle in send, LOGON/LOGOFF file format, and SIGNAL 1 memory dump.
	local echoGot
	spacenet.dispatch("lua", function(_, _, cmd, v)
		if cmd == "echo" then
			echoGot = v
		end
	end)
	local selfAddr = tostring(me)
	local selfHex = spacenet.address(me)
	core.command("LOGON", selfHex)
	local echoSess = core.send(selfAddr, spacenet.PTYPE_LUA, nil, spacenet.pack("echo", "hi"))
	assert(type(echoSess) == "number" and echoSess > 0, "numeric string send did not allocate session")
	core.command("SIGNAL", selfHex .. " 1")
	spacenet.sleep(5)
	assert(echoGot == "hi", "numeric string handle send not delivered: " .. tostring(echoGot))
	core.command("LOGOFF", selfHex)

	-- 4. trace() preserves '@' source prefix and truncates tag/user at NUL, while core.error keeps NUL.
	core.trace("TAG1", "hello", 1)
	core.trace("tn_tag\0tail", "un_user\0tail")
	core.trace("tn_tag\0tail", "un_user\0tail", 1)
	core.error("log_nul_a\0tail")
	core.error("log_nul_b\0tail", "end")

	-- 5. No duplicate package.preload for codecache/profile; core stays reloadable.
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

	-- 6. REG "." empty local name return + duplicate REG/NAME collision.
	assert(core.command("REG", ".") == "", "REG '.' must return empty string")
	assert(core.command("QUERY", ".") == address, "QUERY '.' must find self")
	assert(core.command("REG", ".") == nil, "duplicate REG '.' must return nil")
	assert(core.command("NAME", ". " .. address) == nil, "duplicate NAME '.' must return nil")

	-- 7. core.callback runs on dedicated non-main coroutine so unpack require+init works.
	local sr = require "spacenet.require"
	local cbIsMain, cbInitReady, cbGot
	local cbDone = coroutine.running()
	spacenet.register_protocol {
		name = "cb_custom",
		id = 200,
		pack = function(s) return s end,
		unpack = function(m, n)
			local _, ismain = coroutine.running()
			cbIsMain = ismain
			local mod = sr.require("cb_init_mod")
			cbInitReady = mod.ready
			return core.tostring(m, n)
		end,
		dispatch = function(_, _, text)
			cbGot = text
			spacenet.wakeup(cbDone)
		end,
	}
	core.send(me, 200, 0, "hello-cb")
	spacenet.wait(cbDone)
	assert(cbIsMain == false and cbInitReady == true and cbGot == "hello-cb",
		string.format("callback thread mismatch: ismain=%s ready=%s got=%s", tostring(cbIsMain), tostring(cbInitReady), tostring(cbGot)))

	spacenet.error("ROUTE_TRACE_OK")
	spacenet.exit()
end)
`)},
	}

	_, logs := startTestNode(t, "route_trace_main", customFS,
		spacenet.WithThreads(4),
		spacenet.WithEnv("logpath", logDir),
	)
	waitLog(t, logs, "ROUTE_TRACE_OK")

	out := logs.String()
	if strings.Contains(out, "lua call [") {
		t.Fatalf("route_trace_main errored:\n%s", out)
	}
	for _, want := range []string{
		"<TRACE TAG1>",
		"@./service/route_trace_main.lua:",
		"Current Memory ",
		"Open log file ",
		"Close log file :",
		"<TRACE tn_tag>",
		"log_nul_a\x00tail",
		"log_nul_b\x00tail end",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in logs:\n%s", want, out)
		}
	}
	if strings.Contains(out, "tn_tag\x00") || strings.Contains(out, "un_user\x00") {
		t.Fatalf("core.trace did not truncate tag/user at NUL:\n%q", out)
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
	if !strings.Contains(logContent, "6563686f") { // "echo" in hex
		t.Fatalf("LOGON file missing hex-encoded payload:\n%s", logContent)
	}
}

func TestLuaProfileAndWrapCleanup(t *testing.T) {
	t.Run("explicit_profile_with_node_profile_disabled", func(t *testing.T) {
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
		_, logs := startTestNode(t, "prof_disabled", memFS,
			spacenet.WithThreads(4),
			spacenet.WithDisableOSFS(),
			spacenet.WithEnv("profile", "false"),
		)
		waitLog(t, logs, "PROF_DISABLED_OK")
		if strings.Contains(logs.String(), "lua call [") {
			t.Fatalf("unexpected Lua error:\n%s", logs.String())
		}
	})

	t.Run("wrap_gc_and_close_cleanup", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/prof_wrap.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local prof = require "spacenet.profile"

spacenet.start(function()
	-- 1. coroutine.wrap GC release (zero Pin leak) + dead profiled coroutine does not poison resume.
	local weakWrap = setmetatable({}, { __mode = "v" })
	for i = 1, 200 do
		local w = coroutine.wrap(function(x)
			coroutine.yield(x + 1)
			return x + 2
		end)
		assert(w(i) == i + 1)
		assert(w() == i + 2)
		weakWrap[i] = w
	end
	collectgarbage("collect")
	collectgarbage("collect")
	local alive = 0
	for _ in pairs(weakWrap) do alive = alive + 1 end
	assert(alive == 0, "coroutine.wrap leaked wrapped closures/coroutines: alive=" .. alive)

	local errCo = coroutine.create(function()
		prof.start()
		error("boom")
	end)
	assert(coroutine.resume(errCo) == false)
	local okCo = coroutine.create(function() return 99 end)
	local okRes, valRes = coroutine.resume(okCo)
	assert(okRes and valRes == 99)

	-- 2. profile.wrap preserves original error object across failing __close,
	--    runs __close once, and does not re-close on dead calls.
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

	-- 3. Wrapped coroutine killed by external profile.resume executes pending __close once on wrapper retry.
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

	-- 4. Re-entrant call to active wrapped coroutine must not close it prematurely.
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

	-- 5. profile weak-key table releases finished coroutine after GC.
	local finished = coroutine.create(function() prof.start(); coroutine.yield(); return prof.stop() end)
	assert(coroutine.resume(finished))
	local okp, dt = coroutine.resume(finished)
	assert(okp and type(dt) == "number")
	local weak = setmetatable({ finished }, { __mode = "v" })
	finished = nil
	collectgarbage("collect")
	collectgarbage("collect")
	assert(weak[1] == nil, "profile held strong ref to finished coroutine")

	spacenet.error("PROF_WRAP_OK")
	spacenet.exit()
end)
`)},
		}
		_, logs := startTestNode(t, "prof_wrap", customFS)
		waitLog(t, logs, "PROF_WRAP_OK")
		if strings.Contains(logs.String(), "lua call [") {
			t.Fatalf("prof_wrap errored:\n%s", logs.String())
		}
	})
}

func TestCoreTokenGuards(t *testing.T) {
	customFS := fstest.MapFS{
		"service/token_guards.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"

spacenet.start(function()
	local received = {}
	spacenet.register_protocol { name = "text", id = spacenet.PTYPE_TEXT, unpack = core.tostring }
	spacenet.dispatch("text", function(_, _, payload)
		received[#received + 1] = payload
	end)
	local me = spacenet.self()

	local p1, sz1 = core.pack("valid")
	assert(pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p1, sz1), "valid KindMsgBuf send failed")
	assert(not pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p1, sz1), "core.send must reject consumed KindMsgBuf token")

	local p2, sz2 = core.pack("abc")
	assert(not pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p2, sz2 + 99), "core.send must reject oversized sz > len(buf)")
	assert(pcall(core.send, me, spacenet.PTYPE_TEXT, 0, p2, sz2), "p2 should remain valid after oversized rejection")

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

	spacenet.error("TOKEN_GUARDS_OK")
	spacenet.exit()
end)
`)},
	}

	_, logs := startTestNode(t, "token_guards", customFS)
	waitLog(t, logs, "TOKEN_GUARDS_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("token_guards errored:\n%s", logs.String())
	}
}

func TestEnvStringOwnershipAndLuaFloatFormat(t *testing.T) {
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

	_, logs := startTestNode(t, "env_reader", memFS, spacenet.WithDisableOSFS())
	waitLog(t, logs, "OWNERSHIP_FLOAT_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("unexpected Lua error:\n%s", logs.String())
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
				requireJIT(t)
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
					logs := &syncBuf{}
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
					waitLog(t, logs, "BUSY_READY")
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
