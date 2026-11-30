package spacenet_test

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
)

const skynetAliasPreload = `
local function alias(name)
	if name == "skynet" or name:sub(1, 7) == "skynet." then
		return "spacenet" .. name:sub(7)
	end
	return name
end

local orig_require = _G.require
_G.require = function(name)
	return orig_require(alias(name))
end

local sr = orig_require("spacenet.require")
local orig_sr = sr.require
sr.require = function(name)
	return orig_sr(alias(name))
end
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

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitForLog(t *testing.T, buf *syncBuffer, substr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), substr) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for log %q\n--- captured logs ---\n%s", substr, buf.String())
}

func newCoreTestNode(t *testing.T, startSvc string, extra ...spacenet.Option) (*spacenet.Node, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	opts := []spacenet.Option{
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithStart(startSvc),
	}
	opts = append(opts, extra...)
	node, err := spacenet.New(opts...)
	if err != nil {
		t.Fatalf("spacenet.New: %v", err)
	}
	t.Cleanup(func() {
		_ = node.Close()
	})
	return node, logs
}

func TestCoreBootstrapAndGoLuaRPC(t *testing.T) {
	customFS := fstest.MapFS{
		"service/go_rpc_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"

spacenet.start(function()
	spacenet.dispatch("lua", function(session, source, cmd, a, b)
		if cmd == "add" then
			spacenet.retpack(a + b, "ok")
		elseif cmd == "ping" then
			spacenet.retpack("pong:" .. tostring(a))
		end
	end)
	spacenet.register(".calc")
	spacenet.error("GO_RPC_READY")
end)
`)},
	}

	node, logs := newCoreTestNode(t, "go_rpc_main", spacenet.WithFS(customFS))
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitForLog(t, logs, "GO_RPC_READY", 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := node.Call(ctx, ".calc", "add", 19, 23)
	if err != nil {
		t.Fatalf("Call add: %v", err)
	}
	if len(res) != 2 || res[0].(int64) != 42 || res[1].(string) != "ok" {
		t.Fatalf("unexpected add response: %#v", res)
	}

	res2, err := node.Call(ctx, ".calc", "ping", "spacenet")
	if err != nil {
		t.Fatalf("Call ping: %v", err)
	}
	if len(res2) != 1 || res2[0].(string) != "pong:spacenet" {
		t.Fatalf("unexpected ping response: %#v", res2)
	}
}

func TestUpstreamCoreSkynetTests(t *testing.T) {
	upstreamFS := onlyDirsFS{
		base: os.DirFS("third_party/skynet"),
		dirs: []string{"test", "examples"},
	}
	preloadFS := fstest.MapFS{
		"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)},
	}
	upstreamOpts := []spacenet.Option{
		spacenet.WithFS(preloadFS),
		spacenet.WithFS(upstreamFS),
		spacenet.WithEnv("preload", "./skynet_alias.lua"),
		spacenet.WithEnv("luaservice", "./service/?.lua;./test/?.lua;./examples/?.lua"),
	}

	cases := []struct {
		name      string
		start     string
		expectLog string
		timeout   time.Duration
		extra     []spacenet.Option
	}{
		{
			name:      "testunpackn",
			start:     "testunpackn",
			expectLog: "skynet.unpackn tests passed",
			timeout:   5 * time.Second,
		},
		{
			name:      "testwarn",
			start:     "testwarn",
			expectLog: "error inside __gc",
			timeout:   5 * time.Second,
		},
		{
			name:      "testmemlimit",
			start:     "testmemlimit",
			expectLog: "Set memory limit to 1.00 M",
			timeout:   5 * time.Second,
		},
		{
			name:      "testselect",
			start:     "testselect",
			expectLog: "ping in CALL 20",
			timeout:   8 * time.Second,
		},
		{
			name:      "testtimeout",
			start:     "testtimeout",
			expectLog: "4 ",
			timeout:   8 * time.Second,
		},
		{
			name:      "testterm",
			start:     "testterm",
			expectLog: "unblock the unexisted service call",
			timeout:   5 * time.Second,
		},
		{
			name:      "testtobeclosed",
			start:     "testtobeclosed",
			expectLog: "closemeta:skynet.exit",
			timeout:   5 * time.Second,
		},
		{
			name:      "testdeadcall",
			start:     "testdeadcall",
			expectLog: "KILL self",
			timeout:   5 * time.Second,
		},
		{
			name:      "testcoroutine_profile",
			start:     "testcoroutine",
			expectLog: "KILL self",
			timeout:   10 * time.Second,
		},
		{
			name:      "testdatacenter",
			start:     "testdatacenter",
			expectLog: "LAUNCH snlua testdatacenter",
			timeout:   5 * time.Second,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			opts := append(append([]spacenet.Option{}, upstreamOpts...), tc.extra...)
			node, logs := newCoreTestNode(t, tc.start, opts...)
			if err := node.Start(); err != nil {
				t.Fatal(err)
			}
			waitForLog(t, logs, tc.expectLog, tc.timeout)

			out := logs.String()
			if tc.name == "testwarn" {
				if !strings.Contains(out, "Lua warning: test warning") {
					t.Fatalf("missing single-part warning:\n%s", out)
				}
				if !strings.Contains(out, "Lua warning< multi-part ") || !strings.Contains(out, "Lua warning+ test ") || !strings.Contains(out, "Lua warning> warning") {
					t.Fatalf("missing multi-part warning:\n%s", out)
				}
				if strings.Contains(out, "INVISIBLE warning") {
					t.Fatalf("warn(@off) failed to suppress warning:\n%s", out)
				}
			}
			if tc.name == "testmemlimit" {
				waitForLog(t, logs, "not enough memory", 5*time.Second)
			}
			if tc.name == "testtobeclosed" {
				for _, want := range []string{"closemeta:stack_raise_error", "closemeta:dispatch_error", "closemeta:session_id_coroutine_wait", "closemeta:session_id_coroutine_call"} {
					if !strings.Contains(out, want) {
						t.Fatalf("missing %s in testtobeclosed output:\n%s", want, out)
					}
				}
			}
		})
	}
}

func TestEndlessLoopDetectionAndSignal0(t *testing.T) {
	customFS := fstest.MapFS{
		"service/loop_driver.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"

local mode = ...
if mode == "worker" then
	spacenet.start(function()
		spacenet.dispatch("lua", function()
			local ok, err = pcall(function()
				local i = 0
				while true do
					i = i + 1
				end
			end)
			spacenet.error("LOOP_INTERRUPTED", ok, tostring(err))
			spacenet.retpack(ok, tostring(err))
		end)
	end)
else
	spacenet.start(function()
		local w = spacenet.newservice("loop_driver", "worker")
		spacenet.fork(function()
			spacenet.call(w, "lua")
			spacenet.error("DRIVER_DONE")
			spacenet.exit()
		end)
		spacenet.sleep(30)
		spacenet.send(".launcher", "lua", "LIST")
		-- Send signal 0 to interrupt endless loop
		local c = require "spacenet.core"
		c.command("SIGNAL", spacenet.address(w) .. " 0")
	end)
end
`)},
	}

	node, logs := newCoreTestNode(t, "loop_driver",
		spacenet.WithFS(customFS),
		spacenet.WithMonitorInterval(100*time.Millisecond),
	)
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitForLog(t, logs, "maybe in an endless loop", 5*time.Second)
	waitForLog(t, logs, "LOOP_INTERRUPTED false", 5*time.Second)
	waitForLog(t, logs, "DRIVER_DONE", 5*time.Second)
}

func TestCodeCacheClearAndMode(t *testing.T) {
	customFS := fstest.MapFS{
		"service/cache_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local cc = require "spacenet.codecache"

spacenet.start(function()
	assert(cc.mode() == "ON")
	assert(cc.mode("EXIST") == "EXIST")
	assert(cc.mode("OFF") == "OFF")
	assert(cc.mode("ON") == "ON")
	cc.clear()
	spacenet.error("CODECACHE_OK")
	spacenet.exit()
end)
`)},
	}
	node, logs := newCoreTestNode(t, "cache_test", spacenet.WithFS(customFS))
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitForLog(t, logs, "CODECACHE_OK", 5*time.Second)
}

func TestLoadFileWithEnvAndMetaPairsUnderGCPressure(t *testing.T) {
	// Generate a multi-function Lua chunk large enough to accumulate significant
	// GC debt during s.Load(ch), then loadfile(path, "t", env)() repeatedly in a
	// loop so post-call GC steps fire inside debug.setupvalue.
	var chunk strings.Builder
	chunk.WriteString("local M = {}\n")
	for i := 0; i < 32; i++ {
		chunk.WriteString("local function f")
		chunk.WriteString(strings.Repeat("x", 8))
		chunk.WriteString(string(rune('a'+i%26)) + string(rune('a'+i/26)))
		chunk.WriteString("(n) return n + 1 end\n")
	}
	chunk.WriteString("function M.run(x) local function inner(y) return y * 2 end return inner(x) + tag end\nreturn M\n")

	customFS := fstest.MapFS{
		"lualib/gc_chunk.lua": &fstest.MapFile{Data: []byte(chunk.String())},
		"service/gc_pin_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"

spacenet.start(function()
	for i = 1, 40 do
		local env = setmetatable({ tag = i }, { __index = _G })
		local m = assert(loadfile("lualib/gc_chunk.lua", "t", env))()
		assert(m.run(10) == 20 + i)
	end

	-- Exercise custom __pairs iterator closure + fresh key/value under GC pressure.
	local proxy = setmetatable({}, {
		__pairs = function()
			local n = 0
			return function(_, prev)
				n = n + 1
				if n > 200 then return nil end
				return "k_" .. n, { v = string.rep("z", 128) }
			end, {}, nil
		end,
	})
	local msg, sz = spacenet.pack(proxy)
	local unpacked = spacenet.unpack(msg, sz)
	assert(unpacked["k_1"].v == string.rep("z", 128))
	assert(unpacked["k_200"].v == string.rep("z", 128))

	spacenet.error("GC_PIN_OK")
	spacenet.exit()
end)
`)},
	}

	node, logs := newCoreTestNode(t, "gc_pin_test", spacenet.WithFS(customFS))
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitForLog(t, logs, "GC_PIN_OK", 8*time.Second)
}

func TestQueueAndServiceDebugInfo(t *testing.T) {
	customFS := fstest.MapFS{
		"service/queue_worker.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local queue = require "spacenet.queue"

local cs = queue()
local active = 0
local max_active = 0
local order = {}

spacenet.info_func(function()
	return { count = #order, max_active = max_active }
end)

spacenet.start(function()
	spacenet.dispatch("lua", function(_, _, cmd, id)
		if cmd == "step" then
			cs(function()
				active = active + 1
				if active > max_active then
					max_active = active
				end
				spacenet.sleep(2)
				order[#order + 1] = id
				active = active - 1
			end)
			spacenet.retpack(true)
		elseif cmd == "result" then
			spacenet.retpack(max_active, table.concat(order, ","))
		end
	end)
end)
`)},
		"service/queue_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"

spacenet.start(function()
	local w = spacenet.uniqueservice("queue_worker")
	assert(spacenet.queryservice("queue_worker") == w)

	local done = 0
	local main_co = coroutine.running()
	for i = 1, 5 do
		spacenet.fork(function()
			assert(spacenet.call(w, "lua", "step", i))
			done = done + 1
			if done == 5 then
				spacenet.wakeup(main_co)
			end
		end)
	end
	if done < 5 then
		spacenet.wait(main_co)
	end

	local max_active, seq = spacenet.call(w, "lua", "result")
	assert(max_active == 1, "queue failed mutual exclusion: max_active=" .. tostring(max_active))
	assert(seq == "1,2,3,4,5", "queue broke FIFO order: " .. tostring(seq))

	local info = spacenet.call(w, "debug", "INFO")
	assert(info.count == 5 and info.max_active == 1, "unexpected debug INFO")

	spacenet.error("QUEUE_INFO_OK")
	spacenet.exit()
end)
`)},
	}

	node, logs := newCoreTestNode(t, "queue_main", spacenet.WithFS(customFS))
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitForLog(t, logs, "QUEUE_INFO_OK", 8*time.Second)
}
