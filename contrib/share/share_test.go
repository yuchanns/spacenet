package share_test

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/contrib/share"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

const skynetAliasPreload = `
local function alias(name)
	if name == "skynet" or name:sub(1, 7) == "skynet." then
		return "spacenet" .. name:sub(7)
	end
	return name
end
local orig_require = _G.require
_G.require = function(name) return orig_require(alias(name)) end
local sr = orig_require("spacenet.require")
local orig_sr = sr.require
sr.require = function(name) return orig_sr(alias(name)) end
`

type onlyDirsFS struct {
	base fs.FS
	dirs []string
}

func (f onlyDirsFS) Open(name string) (fs.File, error) {
	if name == "." {
		return f.base.Open(name)
	}
	for _, d := range f.dirs {
		if name == d || strings.HasPrefix(name, d+"/") {
			return f.base.Open(name)
		}
	}
	return nil, fs.ErrNotExist
}

func jitSupported() bool {
	s, err := moelua.New(moelua.WithJIT())
	if err != nil {
		return false
	}
	defer s.Close()
	return s.JITEnabled()
}

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitLog(t *testing.T, buf *syncBuf, substr string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), substr) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %q\nlogs:\n%s", substr, buf.String())
}

func TestShareTableDatasheetMulticast(t *testing.T) {
	preloadFS := fstest.MapFS{
		"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)},
	}
	upstreamTestFS := onlyDirsFS{
		base: os.DirFS("../../third_party/skynet"),
		dirs: []string{"test"},
	}

	t.Run("sharetable_and_update", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/st_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local sharetable = require "spacenet.sharetable"

spacenet.start(function()
	sharetable.loadstring("cfg", "return { ver = 1, items = { a = 10, b = 20 }, fn = function(x) return x * 2 end }")
	local t = sharetable.query("cfg")
	assert(t.ver == 1 and t.items.a == 10 and t.fn(21) == 42)

	sharetable.loadtable("tbl", { hello = "spacenet", list = { 1, 2, 3 } })
	local t2 = sharetable.query("tbl")
	assert(t2.hello == "spacenet" and t2.list[3] == 3)

	-- Live hot-update via sharetable.update:
	-- 1. Upstream Skynet a2c00da parity: suspended coroutine holding a local bound
	--    before yield gets updated via sharetable.lua's positive-index getlocal walk.
	local function local_holder(...)
		local box = ...
		coroutine.yield("ready")
		return box.cfg.ver, box.cfg.items.a
	end
	local co_local = coroutine.create(local_holder)
	local okL1, stL1 = coroutine.resume(co_local, { cfg = t })
	assert(okL1 and stL1 == "ready")

	-- 2. Differential case vs Skynet a2c00da: hidden vararg read AFTER yield is NOT
	--    visited by upstream sharetable.lua's positive getlocal loop (or lco_stackvalues
	--    once yield results are consumed), so upstream returns 1, 10 rather than 2, 99.
	local function vararg_holder(...)
		coroutine.yield("ready")
		local box = ...
		return box.cfg.ver, box.cfg.items.a
	end
	local co_vararg = coroutine.create(vararg_holder)
	local ok1, st1 = coroutine.resume(co_vararg, { cfg = t })
	assert(ok1 and st1 == "ready")

	-- 3. Unstarted coroutine holding a private sharetable upvalue is updated via
	--    lco_stackvalues -> Thread.StackValues().
	local function make_unstarted(cfg)
		return coroutine.create(function()
			return cfg.ver, cfg.items.a
		end)
	end
	local co_unstarted = make_unstarted(t)

	sharetable.loadstring("cfg", "return { ver = 2, items = { a = 99 } }")
	sharetable.update("cfg")
	assert(t.ver == 2 and t.items.a == 99 and t.items.b == nil, "update failed: ver=" .. tostring(t.ver))

	local okL2, lv2, la2 = coroutine.resume(co_local)
	assert(okL2 and lv2 == 2 and la2 == 99, "suspended coroutine local container not updated: " .. tostring(lv2) .. "," .. tostring(la2))

	local ok2, v2, a2 = coroutine.resume(co_vararg)
	assert(ok2 and v2 == 1 and a2 == 10, "expected upstream a2c00da hidden-vararg behavior (1,10), got: " .. tostring(v2) .. "," .. tostring(a2))

	local okU, uv2, ua2 = coroutine.resume(co_unstarted)
	assert(okU and uv2 == 2 and ua2 == 99, "unstarted coroutine captured sharetable not updated: " .. tostring(uv2) .. "," .. tostring(ua2))

	-- Align with locked Skynet lua-sharetable.c:208-232: reject nil and string extra args
	-- with "Type invalid" (source string remains valid as arg #1), while boolean and number
	-- extra args forward cleanly.
	local stcore = require "spacenet.sharetable.core"
	local okNilArg, errNilArg = pcall(stcore.matrix, "return {}", nil, 42)
	assert(not okNilArg and tostring(errNilArg):find("Type invalid", 1, true), "nil extra arg must fail with Type invalid, got: " .. tostring(errNilArg))
	local okStrArg, errStrArg = pcall(stcore.matrix, "return {}", "extra")
	assert(not okStrArg and tostring(errStrArg):find("Type invalid", 1, true), "string extra arg must fail with Type invalid, got: " .. tostring(errStrArg))

	sharetable.loadstring("primargs", "local b, i, f = ...; return { b = b, i = i, f = f }", true, 42, 1.5)
	local tprim = sharetable.query("primargs")
	assert(tprim.b == true and tprim.i == 42 and tprim.f == 1.5, "boolean/number extra args not forwarded")

	spacenet.error("SHARETABLE_OK")
	spacenet.exit()
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(4),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("st_test"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		_ = node.Start()
		waitLog(t, logs, "SHARETABLE_OK")
	})

	t.Run("upstream_testdatasheet", func(t *testing.T) {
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
				logs := &syncBuf{}
				stdout := &syncBuf{}
				opts := []spacenet.Option{
					spacenet.WithThreads(4),
					spacenet.WithLogOutput(logs),
					spacenet.WithOutput(stdout),
					spacenet.WithContrib(share.New()),
					spacenet.WithFS(preloadFS),
					spacenet.WithFS(upstreamTestFS),
					spacenet.WithEnv("preload", "./skynet_alias.lua"),
					spacenet.WithStart("testdatasheet"),
				}
				if jit {
					opts = append(opts, spacenet.WithJIT())
				}
				node, err := spacenet.New(opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer node.Close()
				if err := node.Start(); err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().Add(10 * time.Second)
				for time.Now().Before(deadline) {
					out := stdout.String()
					if strings.Contains(out, "[3]\ta\t6") &&
						strings.Contains(out, "[3]\tc\t7") &&
						strings.Contains(out, "[3]\td\t8") {
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				out := stdout.String()
				for _, want := range []string{
					"[CHILD]\ta\t1",
					"[1]\ta\t1",
					"[1]\tb\t2",
					"[2]\tb\t4",
					"[2.c]\t1\t5",
					"[3]\ta\t6",
					"[3]\tc\t7",
					"[3]\td\t8",
				} {
					if !strings.Contains(out, want) {
						t.Fatalf("missing %q in testdatasheet stdout:\n%s\nlogs:\n%s", want, out, logs.String())
					}
				}
				if strings.Contains(logs.String(), "error :") || strings.Contains(logs.String(), "lua call [") {
					t.Fatalf("testdatasheet errored:\n%s", logs.String())
				}
			})
		}
	})

	t.Run("multicast_verified_delivery", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/mc_verify.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local mc = require "spacenet.multicast"
local mode, parent = ...

if mode == "sub" then
	parent = tonumber(parent)
	spacenet.start(function()
		spacenet.dispatch("lua", function(_, _, cmd, channel)
			assert(cmd == "init")
			local c = mc.new {
				channel = channel,
				dispatch = function(_, _, msg, num)
					spacenet.send(parent, "lua", "got", msg, num)
				end
			}
			c:subscribe()
			spacenet.ret(spacenet.pack())
		end)
	end)
else
	spacenet.start(function()
		local got = 0
		spacenet.dispatch("lua", function(_, _, cmd, msg, num)
			if cmd == "got" then
				assert(msg == "Hello Multicast" and num == 42)
				got = got + 1
				if got == 10 then
					spacenet.error("MULTICAST_ALL_10_OK")
				end
			end
		end)
		local ch = mc.new()
		for i = 1, 10 do
			local sub = spacenet.newservice("mc_verify", "sub", spacenet.self())
			spacenet.call(sub, "lua", "init", ch.channel)
		end
		ch:publish("Hello Multicast", 42)
	end)
end
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(4),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("mc_verify"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		_ = node.Start()
		waitLog(t, logs, "MULTICAST_ALL_10_OK")
		if strings.Contains(logs.String(), "error :") {
			t.Fatalf("multicast errored:\n%s", logs.String())
		}
	})

	t.Run("multicast_releases_refs_on_killed_subscriber", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/mc_drop.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local mc = require "spacenet.multicast"
local mode, parent = ...

if mode == "sub" then
	parent = tonumber(parent)
	spacenet.start(function()
		spacenet.dispatch("lua", function(_, _, cmd, channel)
			if cmd == "init" then
				local c = mc.new {
					channel = channel,
					dispatch = function(_, _, msg)
						spacenet.send(parent, "lua", "got", msg)
					end
				}
				c:subscribe()
				spacenet.retpack(true)
			elseif cmd == "busy_kill" then
				-- Hold the worker busy briefly so the published multicast message
				-- queues in this actor's mailbox, then exit without dispatching it.
				spacenet.retpack(true)
				spacenet.exit()
			end
		end)
	end)
else
	spacenet.start(function()
		local got = 0
		spacenet.dispatch("lua", function(_, _, cmd, msg)
			if cmd == "got" then
				got = got + 1
				if got == 2 then
					spacenet.error("MC_SURVIVOR_DONE")
				end
			end
		end)
		local ch = mc.new()
		local survivor = spacenet.newservice("mc_drop", "sub", spacenet.self())
		local deadBefore = spacenet.newservice("mc_drop", "sub", spacenet.self())
		local deadQueued = spacenet.newservice("mc_drop", "sub", spacenet.self())
		spacenet.call(survivor, "lua", "init", ch.channel)
		spacenet.call(deadBefore, "lua", "init", ch.channel)
		spacenet.call(deadQueued, "lua", "init", ch.channel)

		-- 1. Kill deadBefore without unsubscribing -> redirect fails with -1.
		spacenet.kill(deadBefore)
		spacenet.sleep(5)
		ch:publish("msg1:" .. string.rep("X", 4096))

		-- 2. Trigger deadQueued to exit concurrently with publish -> dropped from mailbox or failed redirect.
		spacenet.send(deadQueued, "lua", "busy_kill")
		ch:publish("msg2:" .. string.rep("Y", 4096))
	end)
end
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(4),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("mc_drop"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "MC_SURVIVOR_DONE")
		if strings.Contains(logs.String(), "error :") {
			t.Fatalf("multicast drop test errored:\n%s", logs.String())
		}

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if node.Runtime().Objs().Count(runtime.KindMulticastPkg) == 0 && node.Runtime().Msgs().Count() == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if pkgs := node.Runtime().Objs().Count(runtime.KindMulticastPkg); pkgs != 0 {
			t.Fatalf("expected 0 leaked multicast packages after killed subscribers, got %d", pkgs)
		}
		if msgs := node.Runtime().Msgs().Count(); msgs != 0 {
			t.Fatalf("expected 0 leaked multicast payload buffers after killed subscribers, got %d", msgs)
		}
	})

	t.Run("sharetable_shared_func_vfs_and_cancel", func(t *testing.T) {
		customFS := fstest.MapFS{
			"lualib/cfg_helper.lua": &fstest.MapFile{Data: []byte(`return { from_require = 100 }`)},
			"cfg/part.lua":          &fstest.MapFile{Data: []byte(`return { from_dofile = 200 }`)},
			"cfg/extra.lua":         &fstest.MapFile{Data: []byte(`return { from_loadfile = 300 }`)},
			"cfg/main.lua": &fstest.MapFile{Data: []byte(`
local helper = require "cfg_helper"
local part = dofile("cfg/part.lua")
local extra = assert(loadfile("cfg/extra.lua"))()
local f = function(x) return x + 1 end
return {
	sum = helper.from_require + part.from_dofile + extra.from_loadfile,
	fn = f,
	lookup = { [f] = "value" },
}
`)},
			"service/st_vfs_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local sharetable = require "spacenet.sharetable"

spacenet.start(function()
	sharetable.loadfile("cfg/main.lua")
	local t = sharetable.query("cfg/main.lua")
	assert(t.sum == 600, "unexpected sum: " .. tostring(t.sum))
	assert(t.fn(41) == 42, "unexpected fn result")
	assert(t.lookup[t.fn] == "value", "shared function identity was not preserved")
	spacenet.error("SHARETABLE_VFS_FUNC_OK")
	spacenet.exit()
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(4),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("st_vfs_test"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "SHARETABLE_VFS_FUNC_OK")
		if strings.Contains(logs.String(), "error :") {
			t.Fatalf("sharetable vfs/func test errored:\n%s", logs.String())
		}

		// Verify actor cancellation interrupts a non-terminating matrix builder on Close().
		hangFS := fstest.MapFS{
			"service/st_hang.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local sharetable = require "spacenet.sharetable"

spacenet.start(function()
	spacenet.error("STARTING_HANG_MATRIX")
	sharetable.loadstring("hang", "while true do end")
end)
`)},
		}
		hangLogs := &syncBuf{}
		hangNode, err := spacenet.New(
			spacenet.WithThreads(4),
			spacenet.WithLogOutput(hangLogs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(hangFS),
			spacenet.WithStart("st_hang"),
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := hangNode.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, hangLogs, "STARTING_HANG_MATRIX")
		time.Sleep(50 * time.Millisecond)

		closed := make(chan struct{})
		go func() {
			_ = hangNode.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatalf("node.Close() blocked indefinitely on non-terminating sharetable matrix\nlogs:\n%s", hangLogs.String())
		}
	})

	t.Run("sharetable_loadfile_bypasses_codecache", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "reload_cfg.lua")
		if err := os.WriteFile(cfgPath, []byte("return { ver = 1 }"), 0o600); err != nil {
			t.Fatal(err)
		}

		customFS := fstest.MapFS{
			"service/st_reload.lua": &fstest.MapFile{Data: []byte(fmt.Sprintf(`
local spacenet = require "spacenet"
local sharetable = require "spacenet.sharetable"
local cfg_path = %q

spacenet.start(function()
	sharetable.loadfile(cfg_path)
	local t = sharetable.query(cfg_path)
	assert(t.ver == 1, "expected ver=1, got " .. tostring(t.ver))

	-- Overwrite config file on disk while default codecache mode is ON.
	local f = assert(io.open(cfg_path, "wb"))
	f:write("return { ver = 2 }")
	f:close()

	sharetable.loadfile(cfg_path)
	sharetable.update(cfg_path)
	assert(t.ver == 2, "expected reloaded ver=2, got " .. tostring(t.ver))

	spacenet.error("SHARETABLE_RELOAD_OK")
	spacenet.exit()
end)
`, filepath.ToSlash(cfgPath)))},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(4),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("st_reload"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "SHARETABLE_RELOAD_OK")
		if strings.Contains(logs.String(), "error :") {
			t.Fatalf("sharetable reload test errored:\n%s", logs.String())
		}
	})

	t.Run("datasheet_releases_superseded_documents", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/ds_gc_child.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local datasheet = require "spacenet.datasheet"

spacenet.start(function()
	local view = datasheet.query("cfg")
	assert(view.ver == 1)
	spacenet.exit()
end)
`)},
			"service/ds_gc_consumer.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local datasheet = require "spacenet.datasheet"

spacenet.start(function()
	local view = datasheet.query("cfg")
	local sub = view.sub
	assert(view.ver == 1 and sub.x == 10)
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "wait_final" then
			local deadline = spacenet.now() + 300
			while view.ver ~= 12 and spacenet.now() < deadline do
				spacenet.sleep(2)
			end
			assert(view.ver == 12 and view.sub.x == 120, "unexpected final view: ver=" .. tostring(view.ver))
			collectgarbage("collect")
			spacenet.retpack(true)
		end
	end)
end)
`)},
			"service/ds_gc_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local builder = require "spacenet.datasheet.builder"

spacenet.start(function()
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "gc" then
			collectgarbage("collect")
			spacenet.retpack(true)
		end
	end)
	spacenet.register(".ds_gc_main")

	-- Builder + long-lived consumer + transient child consumer (verifying sheets.__gc -> close).
	builder.new("cfg", { ver = 1, sub = { x = 10 } })
	spacenet.newservice("ds_gc_child")
	local consumer = spacenet.newservice("ds_gc_consumer")
	spacenet.sleep(5)

	for i = 2, 12 do
		if i == 6 then
			builder.update("cfg", { ver = i, sub = i * 10 })
		else
			builder.update("cfg", { ver = i, sub = { x = i * 10 } })
		end
	end

	-- Updates with zero consumers.
	builder.new("unused", { v = 1 })
	for i = 2, 10 do
		builder.update("unused", { v = i })
	end

	assert(spacenet.call(consumer, "lua", "wait_final"))

	spacenet.sleep(20)
	collectgarbage("collect")
	collectgarbage("collect")

	-- Direct core.stringpointer + core.new: proxy keeps document alive after pointer handle is collected.
	local core = require "spacenet.datasheet.core"
	local dump = require "spacenet.datasheet.dump"
	local ptr = core.stringpointer(dump.dump({ direct = 77 }))
	local p = core.new(ptr)
	ptr = nil
	collectgarbage("collect")
	assert(p.direct == 77, "proxy should retain document after pointer handle is collected")
	p = nil
	collectgarbage("collect")
	collectgarbage("collect")

	spacenet.error("DATASHEET_GC_OK")
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(4),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("ds_gc_main"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "DATASHEET_GC_OK")
		if strings.Contains(logs.String(), "error :") {
			t.Fatalf("datasheet gc test errored:\n%s", logs.String())
		}

		// Only the latest versions of "cfg" and "unused" should remain live once
		// asynchronous datasheet release/collect notifications finish draining.
		deadline := time.Now().Add(3 * time.Second)
		for node.Runtime().Objs().Count(runtime.KindDatasheetDoc) != 2 && time.Now().Before(deadline) {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			_, _ = node.Call(ctx, ".ds_gc_main", "gc")
			cancel()
			time.Sleep(15 * time.Millisecond)
		}
		if got := node.Runtime().Objs().Count(runtime.KindDatasheetDoc); got != 2 {
			t.Fatalf("expected exactly 2 live datasheet documents after GC, got %d\nlogs:\n%s", got, logs.String())
		}

		// Closing the node runs remaining Lua finalizers and releases all documents.
		_ = node.Close()
		if after := node.Runtime().Objs().Count(runtime.KindDatasheetDoc); after != 0 {
			t.Fatalf("expected 0 live datasheet documents after node.Close(), got %d", after)
		}
	})

	t.Run("upstream_testsharetable", func(t *testing.T) {
		for _, mode := range []struct {
			name string
			jit  bool
		}{
			{name: "interp", jit: false},
			{name: "jit", jit: true},
		} {
			mode := mode
			t.Run(mode.name, func(t *testing.T) {
				if mode.jit && !jitSupported() {
					t.Skip("JIT disabled or unsupported in this build")
				}
				logs := &syncBuf{}
				stdout := &syncBuf{}
				opts := []spacenet.Option{
					spacenet.WithThreads(4),
					spacenet.WithLogOutput(logs),
					spacenet.WithOutput(stdout),
					spacenet.WithContrib(share.New()),
					spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
					spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
					spacenet.WithEnv("preload", "./skynet_alias.lua"),
					spacenet.WithStart("testsharetable"),
				}
				if mode.jit {
					opts = append(opts, spacenet.WithJIT())
				}
				node, err := spacenet.New(opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer node.Close()
				if err := node.Start(); err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().Add(8 * time.Second)
				for time.Now().Before(deadline) {
					out := stdout.String()
					if strings.Contains(out, "test queryall default") && strings.Contains(out, "test_three\tmessage\thello three") {
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				out := stdout.String()
				for _, want := range []string{
					"hello world\ttrue",
					"x\t1",
					"1\t1",
					"2\t2",
					"3\t3",
					"test_one\tmessage\thello one",
					"test_two\tmessage\thello two",
					"test queryall default",
					"test_three\tmessage\thello three",
				} {
					if !strings.Contains(out, want) {
						t.Fatalf("missing %q in testsharetable stdout:\n%s\nlogs:\n%s", want, out, logs.String())
					}
				}
				if strings.Contains(logs.String(), "lua call [") || strings.Contains(logs.String(), "launch error") {
					t.Fatalf("testsharetable errored:\n%s", logs.String())
				}
			})
		}
	})

	t.Run("upstream_testmulticast", func(t *testing.T) {
		for _, mode := range []struct {
			name string
			jit  bool
		}{
			{name: "interp", jit: false},
			{name: "jit", jit: true},
		} {
			mode := mode
			t.Run(mode.name, func(t *testing.T) {
				if mode.jit && !jitSupported() {
					t.Skip("JIT disabled or unsupported in this build")
				}
				logs := &syncBuf{}
				stdout := &syncBuf{}
				opts := []spacenet.Option{
					spacenet.WithThreads(4),
					spacenet.WithLogOutput(logs),
					spacenet.WithOutput(stdout),
					spacenet.WithContrib(share.New()),
					spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
					spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
					spacenet.WithEnv("preload", "./skynet_alias.lua"),
					spacenet.WithStart("testmulticast"),
				}
				if mode.jit {
					opts = append(opts, spacenet.WithJIT())
				}
				node, err := spacenet.New(opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer node.Close()
				if err := node.Start(); err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().Add(8 * time.Second)
				for time.Now().Before(deadline) {
					if strings.Count(stdout.String(), "Hello World") >= 10 {
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				out := stdout.String()
				if got := strings.Count(out, "Hello World"); got != 10 {
					t.Fatalf("expected 10 multicast deliveries in testmulticast, got %d:\n%s\nlogs:\n%s", got, out, logs.String())
				}
				if strings.Contains(logs.String(), "lua call [") || strings.Contains(logs.String(), "launch error") {
					t.Fatalf("testmulticast errored:\n%s", logs.String())
				}
			})
		}
	})

	t.Run("upstream_testmulticast2", func(t *testing.T) {
		for _, mode := range []struct {
			name string
			jit  bool
		}{
			{name: "interp", jit: false},
			{name: "jit", jit: true},
		} {
			mode := mode
			t.Run(mode.name, func(t *testing.T) {
				if mode.jit && !jitSupported() {
					t.Skip("JIT disabled or unsupported in this build")
				}
				logs := &syncBuf{}
				stdout := &syncBuf{}
				driverFS := fstest.MapFS{
					"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)},
					// Minimal idle console service so unmodified testmulticast2.lua can launch "console".
					"service/console.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function() end)
`)},
					"service/mc2_driver.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local dc = require "spacenet.datacenter"
spacenet.start(function()
	spacenet.newservice("testmulticast")
	while not dc.get("MCCHANNEL") do
		spacenet.sleep(2)
	end
	spacenet.newservice("testmulticast2")
end)
`)},
				}
				opts := []spacenet.Option{
					spacenet.WithThreads(4),
					spacenet.WithLogOutput(logs),
					spacenet.WithOutput(stdout),
					spacenet.WithContrib(share.New()),
					spacenet.WithFS(driverFS),
					spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
					spacenet.WithEnv("preload", "./skynet_alias.lua"),
					spacenet.WithStart("mc2_driver"),
				}
				if mode.jit {
					opts = append(opts, spacenet.WithJIT())
				}
				node, err := spacenet.New(opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer node.Close()
				if err := node.Start(); err != nil {
					t.Fatal(err)
				}
				parseOutput := func(out string) (remoteStart, remoteChannel, localFirst bool, remoteFirst, remoteSecond int) {
					for _, line := range strings.Split(out, "\n") {
						line = strings.TrimSuffix(line, "\r")
						if line == "remote start" {
							remoteStart = true
							continue
						}
						fields := strings.Split(line, "\t")
						switch {
						case len(fields) >= 2 && fields[0] == "remote channel" && fields[1] != "":
							remoteChannel = true
						case len(fields) == 4 && fields[0] == "======>" && fields[3] == "Remote message":
							localFirst = true
						case len(fields) == 2 && strings.Contains(fields[0], " <=== "):
							switch fields[1] {
							case "Remote message":
								remoteFirst++
							case "Remote message2":
								remoteSecond++
							}
						}
					}
					return
				}
				isComplete := func(out string) bool {
					remoteStart, remoteChannel, localFirst, remoteFirst, remoteSecond := parseOutput(out)
					return remoteStart && remoteChannel && localFirst && remoteFirst >= 10 && remoteSecond >= 10
				}
				deadline := time.Now().Add(8 * time.Second)
				for !isComplete(stdout.String()) && time.Now().Before(deadline) {
					time.Sleep(15 * time.Millisecond)
				}
				out := stdout.String()
				if !isComplete(out) {
					remoteStart, remoteChannel, localFirst, remoteFirst, remoteSecond := parseOutput(out)
					t.Fatalf("incomplete testmulticast2 output (remoteStart=%v remoteChannel=%v localFirst=%v remoteFirst=%d remoteSecond=%d):\n%s\nlogs:\n%s",
						remoteStart, remoteChannel, localFirst, remoteFirst, remoteSecond, out, logs.String())
				}
				if strings.Contains(logs.String(), "lua call [") || strings.Contains(logs.String(), "launch error") {
					t.Fatalf("testmulticast2 errored:\n%s", logs.String())
				}
			})
		}
	})

	t.Run("sharetable_readonly_identity_size_and_mc_bounds", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/st_parity.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local sharetable = require "spacenet.sharetable"
local stcore = require "spacenet.sharetable.core"
local mccore = require "spacenet.multicast.core"

spacenet.start(function()
	-- 1. Read-only proxy rejects mutation with Skynet's exact error message
	sharetable.loadtable("cfg_ro", {
		a = 1,
		nested = { payload = string.rep("X", 4096) },
	})
	local t1 = sharetable.query("cfg_ro")
	assert(t1.a == 1 and #t1.nested.payload == 4096)
	local okMut, errMut = pcall(function() t1.a = 99 end)
	assert(not okMut and tostring(errMut):find("attempt to change a shared table", 1, true), "expected read-only error, got: " .. tostring(errMut))
	local okNestedMut = pcall(function() t1.nested.payload = "bad" end)
	assert(not okNestedMut, "nested shared table must also be read-only")

	-- 2. Per-state proxy identity preserved on same matrix + recursive matrix:size()
	--    + float values preserve float subtype while float keys normalize to integers
	local m = stcore.matrix("return { big = string.rep('A', 8192), sub = { 1, 2, 3 }, one = 1.0, bigf = 4611686018427387904.0, negzero = -0.0, [1.0] = 'k1' }")
	local sz = m:size()
	assert(sz >= 8192, "matrix:size() must include recursive string/table bytes, got: " .. tostring(sz))
	local p1 = stcore.clone(m:getptr())
	local p2 = stcore.clone(m:getptr())
	assert(p1 == p2, "cloning identical pointer in same state must preserve proxy identity")
	assert(#p1.sub == 3 and p1.sub[2] == 2)
	assert(math.type(p1.one) == "float" and p1.one == 1.0, "1.0 must remain float, got: " .. tostring(math.type(p1.one)))
	assert(math.type(p1.bigf) == "float" and p1.bigf * 2 > 0, "4611686018427387904.0 must remain float and not wrap on *2")
	assert(math.type(p1.negzero) == "float" and (1 / p1.negzero) == -math.huge, "-0.0 must preserve float sign")
	assert(p1[1] == "k1" and p1[1.0] == "k1", "float key 1.0 must match integer key 1")
	m:close()

	-- 3. multicast.core strict argument & double-close validation
	local okBadBind = pcall(mccore.bind, "notptr", 1)
	assert(not okBadBind, "mc.bind invalid pointer must error")
	local msg, msz = spacenet.pack("hello")
	local p = mccore.pack(msg, msz)
	local box = mccore.bind(p, 1)
	mccore.close(box)
	local okDoubleClose = pcall(mccore.close, box)
	assert(not okDoubleClose, "double mc.close must error")

	spacenet.error("SHARE_PARITY_OK")
	spacenet.exit()
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(2),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("st_parity"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "SHARE_PARITY_OK")
		if strings.Contains(logs.String(), "lua call [") {
			t.Fatalf("share parity test errored:\n%s", logs.String())
		}
	})

	t.Run("v02_upvalue_dump_stackvalues_and_upvalueid_guards", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/st_v02.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local stcore = require "spacenet.sharetable.core"

spacenet.start(function()
	-- 1. With _G.debug and _G.string.dump removed inside matrix source:
	--    - function with nil-valued upvalue MUST still be rejected
	--    - function with 0 upvalues MUST succeed and execute 9 + 1 == 10 in caller state
	local okNilUp, errNilUp = pcall(stcore.matrix, [[
		_G.debug = nil
		_G.string.dump = nil
		local u = nil
		return { bad = function() return u end }
	]])
	assert(not okNilUp and tostring(errNilUp):find("upvalue", 1, true), "nil-valued upvalue must be rejected: " .. tostring(errNilUp))

	local m = stcore.matrix([[
		_G.debug = nil
		_G.string.dump = nil
		return { add1 = function(x) return x + 1 end }
	]])
	local cloned = stcore.clone(m:getptr())
	assert(cloned.add1(9) == 10, "cloned 0-upvalue function failed")
	m:close()

	-- 2. stackvalues uses native State.CurrentThread() + Thread.StackValues()
	--    (immune to _G.coroutine.running / _G.debug tampering).
	local savedCoroRunning = coroutine.running
	local savedDebug = _G.debug
	local co = coroutine.create(function()
		local x = { secret = 1 }
		coroutine.yield("paused")
		return x.secret
	end)
	local okR, stR = coroutine.resume(co)
	assert(okR and stR == "paused")
	local entryFn = function() return 42 end
	local unstarted = coroutine.create(entryFn)

	coroutine.running = function() return co end
	_G.debug = nil
	-- Running thread returns 0 directly without checking arg 2.
	assert(stcore.stackvalues(savedCoroRunning()) == 0)
	-- Non-running thread validates arg 2 is a table.
	local okBadArg2 = pcall(stcore.stackvalues, co, "not_a_table")
	assert(not okBadArg2, "stackvalues must check arg 2 is table for non-running thread")
	-- Unstarted coroutine exposes its entry closure at index 1.
	local outUnstarted = {}
	assert(stcore.stackvalues(unstarted, outUnstarted) == 1 and outUnstarted[1] == entryFn)
	-- resume consumed the yielded values, leaving no results to copy here.
	local out = {}
	assert(stcore.stackvalues(co, out) == 0 and next(out) == nil)
	coroutine.running = savedCoroRunning
	_G.debug = savedDebug

	-- 3. debug.upvalueid is rejected as matrix extra arg and captured value.
	local uv = 1
	local function holder() return uv end
	local uvID = debug.upvalueid(holder, 1)
	local okUvArg = pcall(stcore.matrix, "return {}", uvID)
	assert(not okUvArg, "matrix must reject debug.upvalueid extra arg")
	local okUvCap = pcall(stcore.matrix, [[
		local z = 1
		local function g() return z end
		return { id = debug.upvalueid(g, 1) }
	]])
	assert(not okUvCap, "matrix must reject debug.upvalueid in table")

	spacenet.error("SHARE_V02_OK")
	spacenet.exit()
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(2),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("st_v02"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "SHARE_V02_OK")
		if strings.Contains(logs.String(), "lua call [") {
			t.Fatalf("share v02 test errored:\n%s", logs.String())
		}
	})

	t.Run("r2_matrix_errors_and_wrong_kind_token_guards", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/st_r2.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
local stcore = require "spacenet.sharetable.core"
local mccore = require "spacenet.multicast.core"

spacenet.start(function()
	-- 1. sharetable.matrix translates child VM errors onto caller State before child Close
	--    (matching lua-sharetable.c:235-239).
	local okNum, errNum = pcall(stcore.matrix, "error(123, 0)")
	assert(not okNum and type(errNum) == "string" and errNum == "123", "number error mismatch: " .. tostring(errNum))

	local okTbl, errTbl = pcall(stcore.matrix, "error({}, 0)")
	assert(not okTbl and type(errTbl) == "string" and errTbl == "<no error object>", "table error mismatch: " .. tostring(errTbl))

	local okStr, errStr = pcall(stcore.matrix, "error('matrix-unique', 0)")
	assert(not okStr and type(errStr) == "string" and errStr == "matrix-unique" and #errStr == 13, "string error corrupted: " .. tostring(errStr))

	-- 1b. Matrix argument validation priority, Lua function rejection, float/bool/nometa errors,
	--     and C-string NUL boundaries (matching lua-sharetable.c:175, 199, 208-239).
	local okPrio, errPrio = pcall(stcore.matrix, "local =", nil)
	assert(not okPrio and tostring(errPrio):find("Type invalid", 1, true), "extra arg check must precede source compile, got: " .. tostring(errPrio))

	local okLuaFn, errLuaFn = pcall(stcore.matrix, "return {}", function() end)
	assert(not okLuaFn and tostring(errLuaFn):find("Only support light C function", 1, true), "Lua closure must report light C function error, got: " .. tostring(errLuaFn))

	local okNulErr, errNul = pcall(stcore.matrix, "error('abc\\0def', 0)")
	assert(not okNulErr and errNul == "abc", "matrix error must stop at first NUL, got: " .. tostring(errNul))

	local mNulSrc = stcore.matrix("return { x = 25 }\0 trailing garbage")
	assert(stcore.clone(mNulSrc:getptr()).x == 25, "matrix source must stop at first NUL")
	mNulSrc:close()

	local okFloatErr, errFloat = pcall(stcore.matrix, "error(3.0, 0)")
	assert(not okFloatErr and errFloat == "3.0", "float error mismatch: " .. tostring(errFloat))
	local okBoolErr, errBool = pcall(stcore.matrix, "error(false, 0)")
	assert(not okBoolErr and errBool == "<no error object>", "bool error mismatch: " .. tostring(errBool))
	local okNoMeta, errNoMeta = pcall(stcore.matrix, "error(setmetatable({}, { __tostring = function() error('CONVERT', 0) end }), 0)")
	assert(not okNoMeta and errNoMeta == "<no error object>", "__tostring must not run on matrix error: " .. tostring(errNoMeta))

	-- Bridged spacenet.unpack inside matrix rejects oversized sz.
	local upTok, upSz = core.pack(789)
	assert(not pcall(stcore.matrix, "local f, p, n = ...; return { x = f(p, n) }", core.unpack, upTok, upSz + 1), "matrix unpack must reject oversized sz")
	local mUnpack = stcore.matrix("local f, p, n = ...; return { x = f(p, n) }", core.unpack, upTok, upSz)
	assert(stcore.clone(mUnpack:getptr()).x == 789)
	mUnpack:close()
	core.trash(upTok, upSz)

	-- 2. Wrong-kind sharematrix token rejected by core.send and mc.pack; consumed/oversized
	--    KindMsgBuf tokens rejected by mc.pack; mc.pack transfers ownership so repack/trash fail
	--    while the packed multicast payload stays readable until mc.bind(box, 0).
	local stats = {}
	spacenet.register_protocol { name = "text", id = spacenet.PTYPE_TEXT, unpack = core.tostring }
	spacenet.dispatch("text", function(_, _, payload)
		stats[#stats + 1] = #payload
	end)
	local me = spacenet.self()
	local m = stcore.matrix("return { x = 3 }")
	assert(not pcall(core.send, me, spacenet.PTYPE_TEXT, 0, m:getptr(), 1), "core.send must reject KindShareMatrix")
	assert(not pcall(mccore.pack, m:getptr(), 1), "mc.pack must reject KindShareMatrix")
	m:close()

	local tok, sz = core.pack("hello")
	assert(not pcall(mccore.pack, tok, sz + 10), "mc.pack must reject oversized sz")
	assert(pcall(core.send, me, spacenet.PTYPE_TEXT, 0, tok, sz))
	assert(not pcall(mccore.pack, tok, sz), "mc.pack must reject consumed KindMsgBuf token")

	local mp, msz = core.pack("mc-owned")
	local mbox, mboxSz = mccore.pack(mp, msz)
	assert(not pcall(mccore.pack, mp, msz), "double mc.pack on same buffer must fail")
	assert(not pcall(core.trash, mp, msz), "core.trash on already mc.pack'd buffer must fail")
	local _, mdata, mdlen = mccore.unpack(mbox, mboxSz)
	assert(core.unpack(mdata, mdlen) == "mc-owned", "mc payload corrupted after failed repack/trash")
	mccore.bind(mbox, 0)

	spacenet.sleep(5)
	assert(#stats == 1, "expected exactly 1 delivered message, got " .. tostring(#stats))

	spacenet.error("ST_R2_OK")
	spacenet.exit()
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(2),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("st_r2"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "ST_R2_OK")
		if strings.Contains(logs.String(), "lua call [") {
			t.Fatalf("st_r2 errored:\n%s", logs.String())
		}
	})

	t.Run("r2_abort_then_close_matrix_busy_loop", func(t *testing.T) {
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
							"service/matrix_busy.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local stcore = require "spacenet.sharetable.core"
spacenet.start(function()
	spacenet.error("MATRIX_BUSY_READY")
	pcall(stcore.matrix, "while true do end")
end)
`)},
						}
						logs := &syncBuf{}
						opts := []spacenet.Option{
							spacenet.WithThreads(2),
							spacenet.WithLogOutput(logs),
							spacenet.WithContrib(share.New()),
							spacenet.WithFS(customFS),
							spacenet.WithStart("matrix_busy"),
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
						waitLog(t, logs, "MATRIX_BUSY_READY")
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
							t.Fatalf("Node shutdown (%s, %s) hung on sharetable.matrix busy loop\nlogs:\n%s", mode, order, logs.String())
						}
					})
				}
			})
		}
	})

	t.Run("r2_datasheet_update_oom_atomicity", func(t *testing.T) {
		// Preload a Go test helper that invokes fn(...) under a tight MoeLua memory
		// limit (MemoryUsage() + headroom) and returns (ok, errKindOrMsg).
		limitPreload := func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
			fn, err := s.NewFunc("test_limit", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
				headroom, err := st.CheckInteger(args, 1)
				if err != nil {
					return nil, err
				}
				if len(args) < 2 {
					return nil, fmt.Errorf("missing target function")
				}
				prev := st.MemoryLimit()
				st.SetMemoryLimit(st.MemoryUsage() + headroom)
				res, callErr := st.CallProtected(args[1], moelua.Nil(), args[2:]...)
				st.SetMemoryLimit(prev)
				if callErr != nil {
					kind, _ := moelua.ErrorKindOf(callErr)
					ev, serr := st.NewString(callErr.Error())
					if serr != nil {
						return nil, serr
					}
					return []moelua.Value{moelua.Bool(false), moelua.Int(int64(kind)), ev}, nil
				}
				out := make([]moelua.Value, 1+len(res))
				out[0] = moelua.Bool(true)
				copy(out[1:], res)
				return out, nil
			})
			if err != nil {
				return nil, err
			}
			return []moelua.Value{fn}, nil
		}

		customFS := fstest.MapFS{
			"service/ds_oom_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local ds = require "spacenet.datasheet.core"
local dump = require "spacenet.datasheet.dump"
local run_limit = require "test_limit"

local function make_doc(n)
	local o = { ver = n, nums = { 10, 20, 30 } }
	for j = 1, 16 do
		o[j] = { ver = n }
	end
	return ds.stringpointer(dump.dump(o))
end

spacenet.start(function()
	-- 1. Repeat 30 rounds of limit(0, ds.update, p, b): every OOM must leave
	--    p.ver == 1, ds.new(a) == p, all 16 subtables + arrInt subtable intact,
	--    and allow clean update once memory is restored.
	for round = 1, 30 do
		local a, b = make_doc(1), make_doc(2)
		local p = ds.new(a)
		local saved = {}
		assert(p.ver == 1 and p.nums[1] == 10 and p.nums[3] == 30)
		for j = 1, 16 do
			saved[j] = p[j]
			assert(p[j].ver == 1)
		end
		collectgarbage("collect")
		collectgarbage("collect")
		local ok, kind, why = run_limit(0, ds.update, p, b)
		assert(not ok and kind == 3, "round " .. round .. " expected ErrorMemory(3), got ok=" .. tostring(ok) .. " kind=" .. tostring(kind) .. " err=" .. tostring(why))
		assert(p.ver == 1, "round " .. round .. " corrupted p.ver=" .. tostring(p.ver))
		assert(ds.new(a) == p, "round " .. round .. " lost ds.new(a) identity")
		assert(p.nums[1] == 10 and p.nums[3] == 30, "round " .. round .. " corrupted dense int array")
		for j = 1, 16 do
			assert(p[j] == saved[j] and saved[j].ver == 1, "round " .. round .. " corrupted subtable " .. j)
		end
		-- Retry after restoring limit must succeed cleanly.
		ds.update(p, b)
		assert(p.ver == 2 and ds.new(b) == p)
		for j = 1, 16 do
			assert(p[j] == saved[j] and saved[j].ver == 2, "round " .. round .. " post-retry update failed at " .. j)
		end
		collectgarbage("collect")
		collectgarbage("collect")
	end

	-- 2. Stepped headroom scan (0..4096 step 64) to exercise partial-allocation rollback paths.
	local sawFail, sawPass = false, false
	for budget = 0, 4096, 64 do
		local a, b = make_doc(1), make_doc(2)
		local p = ds.new(a)
		local saved = {}
		assert(p.ver == 1 and p.nums[2] == 20)
		for j = 1, 16 do
			saved[j] = p[j]
			assert(p[j].ver == 1)
		end
		collectgarbage("collect")
		collectgarbage("collect")
		local ok, kind, why = run_limit(budget, ds.update, p, b)
		if ok then
			sawPass = true
			assert(p.ver == 2 and ds.new(b) == p)
			for j = 1, 16 do
				assert(p[j] == saved[j] and saved[j].ver == 2)
			end
		else
			sawFail = true
			assert(kind == 3, "budget " .. budget .. " expected ErrorMemory(3), got kind=" .. tostring(kind) .. " err=" .. tostring(why))
			assert(p.ver == 1 and ds.new(a) == p, "budget " .. budget .. " corrupted old view")
			for j = 1, 16 do
				assert(p[j] == saved[j] and saved[j].ver == 1, "budget " .. budget .. " corrupted subtable " .. j)
			end
			ds.update(p, b)
			assert(p.ver == 2 and ds.new(b) == p)
		end
	end
	assert(sawFail and sawPass, "expected both OOM rollback and full commit in budget scan")

	-- 3. Single-table document OOM scan (verifies tempRoots spill anchor when targets == 1).
	for budget = 0, 1024, 64 do
		local a = ds.stringpointer(dump.dump({ ver = 1 }))
		local b = ds.stringpointer(dump.dump({ ver = 2 }))
		local p = ds.new(a)
		assert(p.ver == 1)
		collectgarbage("collect")
		collectgarbage("collect")
		local ok, kind = run_limit(budget, ds.update, p, b)
		if ok then
			assert(p.ver == 2 and ds.new(b) == p)
		else
			assert(kind == 3 and p.ver == 1 and ds.new(a) == p)
			ds.update(p, b)
			assert(p.ver == 2 and ds.new(b) == p)
		end
	end

	-- 4. First-load proxy OOM rollback atomicity (SetMetatable(nil) failure must roll back copyTable).
	local sawFirstFail, sawFirstPass = false, false
	for budget = 0, 1024, 16 do
		local a = ds.stringpointer(dump.dump({ ver = 1 }))
		local p = ds.new(a)
		collectgarbage("collect")
		collectgarbage("collect")
		local ok, kind = run_limit(budget, function() return p.ver end)
		if ok then
			sawFirstPass = true
			assert(rawget(p, "ver") == 1 and getmetatable(p) == nil)
		else
			sawFirstFail = true
			assert(kind == 3, "first-load OOM expected ErrorMemory(3), got " .. tostring(kind))
			assert(next(p) == nil, "budget " .. budget .. " leaked populated fields on first-load OOM")
			assert(type(getmetatable(p)) == "table", "budget " .. budget .. " dropped proxy metatable on first-load OOM")
			assert(ds.new(a) == p, "budget " .. budget .. " broke ds.new(a) identity on first-load OOM")
			assert(p.ver == 1 and getmetatable(p) == nil, "budget " .. budget .. " failed clean retry after first-load OOM")
		end
	end
	assert(sawFirstFail and sawFirstPass, "expected both OOM rollback and pass in first-load scan")

	spacenet.error("DS_OOM_ATOMIC_OK")
	spacenet.exit()
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(2),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithContrib(contrib.New("test_limit", contrib.WithPreload("test_limit", limitPreload))),
			spacenet.WithFS(customFS),
			spacenet.WithStart("ds_oom_test"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "DS_OOM_ATOMIC_OK")
		if strings.Contains(logs.String(), "lua call [") {
			t.Fatalf("ds_oom_test errored:\n%s", logs.String())
		}
	})

	t.Run("r4_matrix_unpack_and_multicast_isolation", func(t *testing.T) {
		customFS := fstest.MapFS{
			"service/r4_share.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
local stcore = require "spacenet.sharetable.core"
local mccore = require "spacenet.multicast.core"

spacenet.start(function()
	-- 1. matrix bridged unpack uses stable host identity even if package.loaded["spacenet.core"].unpack is mutated.
	local unpack0 = core.unpack
	local p, n = core.pack(342)
	local m1 = stcore.matrix("local f, p, n = ...; return { x = f(p, n) }", unpack0, p, n)
	assert(stcore.clone(m1:getptr()).x == 342)
	m1:close()

	core.unpack = type
	local m2 = stcore.matrix("local f, p, n = ...; return { x = f(p, n) }", unpack0, p, n)
	assert(stcore.clone(m2:getptr()).x == 342, "local alias of core.unpack must remain recognized")
	m2:close()
	assert(not pcall(stcore.matrix, "local f, p, n = ...; return { x = f(p, n) }", type, p, n),
		"arbitrary native function must be rejected even after mutating core.unpack")
	core.unpack = unpack0

	-- 2. matrix bridged unpack requires integer arg #2 (rejects missing/nil) and handles empty 0-byte payload.
	assert(not pcall(core.unpack, p), "core.unpack must reject missing size")
	assert(not pcall(core.unpack, p, nil), "core.unpack must reject nil size")
	assert(not pcall(stcore.matrix, "local f, p = ...; return { x = f(p) }", unpack0, p),
		"matrix unpack must reject missing size")
	assert(not pcall(stcore.matrix, "local f, p = ...; return { x = f(p, nil) }", unpack0, p),
		"matrix unpack must reject nil size")
	core.trash(p, n)

	local ep, en = core.pack()
	assert(en == 0 and select("#", core.unpack(ep, en)) == 0)
	local mEmpty = stcore.matrix("local f, p, n = ...; return { cnt = select('#', f(p, n)) }", unpack0, ep, en)
	assert(stcore.clone(mEmpty:getptr()).cnt == 0, "matrix unpack must return 0 values for empty pack()")
	mEmpty:close()
	core.trash(ep, en)

	-- 3. matrix bridged unpack supports borrowed KindDispatchSlot inside dispatch callbacks.
	local gotBorrowed, gotEmpty
	spacenet.register_protocol {
		name = "raw_r4",
		id = 240,
		pack = core.pack,
		unpack = function(msg, sz)
			local m = stcore.matrix("local f, p, n = ...; return { cnt = select('#', f(p, n)), v = f(p, n) }", unpack0, msg, sz)
			local t = stcore.clone(m:getptr())
			m:close()
			return t.cnt, t.v
		end,
	}
	spacenet.dispatch("raw_r4", function(_, _, cnt, v)
		if cnt == 0 then gotEmpty = 0 else gotBorrowed = v end
	end)
	local me = spacenet.self()
	local dp, dn = core.pack(259)
	core.send(me, 240, 0, dp, dn)
	local dp0, dn0 = core.pack()
	core.send(me, 240, 0, dp0, dn0)
	spacenet.sleep(5)
	assert(gotBorrowed == 259, "matrix unpack must support borrowed KindDispatchSlot, got " .. tostring(gotBorrowed))
	assert(gotEmpty == 0, "matrix unpack must support empty KindDispatchSlot, got " .. tostring(gotEmpty))

	-- 4. Multicast subscriber borrowed token (KindMulticastBuf) is read-only:
	--    readable by core.unpack/core.tostring/matrix/mc.packremote, rejected by mc.pack/core.trash/core.send.
	local box, nb = mccore.pack(core.pack(567))
	local h, r, s = mccore.unpack(box, nb)
	assert(mccore.bind(box, 2) == h)
	assert(core.unpack(r, s) == 567)
	assert(type(core.tostring(r, s)) == "string")
	local mMC = stcore.matrix("local f, p, n = ...; return { v = f(p, n) }", unpack0, r, s)
	assert(stcore.clone(mMC:getptr()).v == 567)
	mMC:close()
	assert(not pcall(mccore.pack, r, s), "mc.pack must reject subscriber KindMulticastBuf")
	assert(not pcall(core.trash, r, s), "core.trash must reject subscriber KindMulticastBuf")
	assert(not pcall(core.send, me, 240, 0, r, s), "core.send must reject subscriber KindMulticastBuf")
	mccore.close(h)
	assert(core.unpack(r, s) == 567, "second subscriber must still read 567 intact")
	mccore.close(h)
	assert(not pcall(core.unpack, r, s), "read token must fail after last mc.close")

	local rdata, rsz = mccore.remote(mccore.pack(core.pack(889)))
	assert(core.unpack(rdata, rsz) == 889)
	core.trash(rdata, rsz)

	-- 5. Reloading spacenet.core reuses one stable unpack handle per service (no handle accumulation).
	do
		local orig = core
		local weak = setmetatable({}, { __mode = "v" })
		for i = 1, 32 do
			package.loaded["spacenet.core"] = nil
			local mod = require "spacenet.core"
			weak[i] = mod.unpack
		end
		package.loaded["spacenet.core"] = orig
		collectgarbage("collect")
		collectgarbage("collect")
		local n, distinct = 0, {}
		for _, v in pairs(weak) do
			n = n + 1
			distinct[v] = true
		end
		local u = 0
		for _ in pairs(distinct) do u = u + 1 end
		assert(n == 32 and u == 1, string.format("expected 32 refs to 1 stable unpack fn, got n=%d u=%d", n, u))
		local rp, rsz2 = orig.pack(27)
		local rm = stcore.matrix("local f, p, n = ...; return { x = f(p, n) }", orig.unpack, rp, rsz2)
		assert(stcore.clone(rm:getptr()).x == 27)
		rm:close()
		orig.trash(rp, rsz2)
	end

	spacenet.error("R4_SHARE_OK")
	spacenet.exit()
end)
`)},
		}
		logs := &syncBuf{}
		node, err := spacenet.New(
			spacenet.WithThreads(2),
			spacenet.WithLogOutput(logs),
			spacenet.WithContrib(share.New()),
			spacenet.WithFS(customFS),
			spacenet.WithStart("r4_share"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer node.Close()
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		waitLog(t, logs, "R4_SHARE_OK")
		if strings.Contains(logs.String(), "lua call [") {
			t.Fatalf("r4_share errored:\n%s", logs.String())
		}
		if err := node.Close(); err != nil {
			t.Fatalf("node.Close failed: %v", err)
		}
		if n := node.Runtime().Objs().Count(runtime.KindMulticastPkg); n != 0 {
			t.Fatalf("leaked KindMulticastPkg count=%d", n)
		}
		if n := node.Runtime().Objs().Count(runtime.KindMulticastBuf); n != 0 {
			t.Fatalf("leaked KindMulticastBuf count=%d", n)
		}
		if n := node.Runtime().Msgs().Count(); n != 0 {
			t.Fatalf("leaked KindMsgBuf count=%d", n)
		}
	})
}
