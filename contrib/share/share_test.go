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
	s := moelua.New(moelua.WithJIT())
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

	-- Live hot-update via sharetable.update, including suspended coroutine vararg container
	local function vararg_holder(...)
		coroutine.yield("ready")
		local box = ...
		return box.cfg.ver, box.cfg.items.a
	end
	local co = coroutine.create(vararg_holder)
	local ok1, st1 = coroutine.resume(co, { cfg = t })
	assert(ok1 and st1 == "ready")

	sharetable.loadstring("cfg", "return { ver = 2, items = { a = 99 } }")
	sharetable.update("cfg")
	assert(t.ver == 2 and t.items.a == 99 and t.items.b == nil, "update failed: ver=" .. tostring(t.ver))

	local ok2, v2, a2 = coroutine.resume(co)
	assert(ok2 and v2 == 2 and a2 == 99, "suspended coroutine vararg container not updated: " .. tostring(v2) .. "," .. tostring(a2))

	sharetable.loadstring("nilargs", "local a, b = ...; return { a = a == nil, b = b }", nil, 42)
	local tnil = sharetable.query("nilargs")
	assert(tnil.a == true and tnil.b == 42, "nil argument position not preserved")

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
					st := moelua.New(moelua.WithJIT())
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
				deadline := time.Now().Add(8 * time.Second)
				for time.Now().Before(deadline) {
					out := stdout.String()
					if strings.Count(out, "Remote message2") >= 10 && strings.Contains(out, "======>") {
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				out := stdout.String()
				for _, want := range []string{
					"remote start",
					"remote channel\t",
					"======>",
					"Remote message",
					"Remote message2",
				} {
					if !strings.Contains(out, want) {
						t.Fatalf("missing %q in testmulticast2 stdout:\n%s\nlogs:\n%s", want, out, logs.String())
					}
				}
				if got := strings.Count(out, "Remote message2"); got < 10 {
					t.Fatalf("expected >=10 'Remote message2' deliveries, got %d:\n%s", got, out)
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
	local okBadRef = pcall(mccore.bind, spacenet.pack("x"), 0)
	assert(not okBadRef, "mc.bind ref <= 0 must error")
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
}
