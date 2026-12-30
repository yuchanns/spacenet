package spacenet_test

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"regexp"
	"strconv"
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

func jitSupported() bool {
	s, err := moelua.New(moelua.WithJIT())
	if err != nil {
		return false
	}
	defer s.Close()
	return s.JITEnabled()
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, logs, stdout *syncBuffer, check func(logs, stdout string) bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check(logs.String(), stdout.String()) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s\n--- captured logs ---\n%s\n--- captured stdout ---\n%s", desc, logs.String(), stdout.String())
}

func assertNoUnexpectedLuaErrors(t *testing.T, logs string, allowedSubstrs ...string) {
	t.Helper()
	lines := strings.Split(logs, "\n")
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if !strings.Contains(line, "lua call [") && !strings.Contains(line, "launch error") && !strings.Contains(line, "Can't load") {
			continue
		}
		// Include contiguous stack traceback lines belonging to this error entry.
		end := i + 1
		for end < len(lines) && !strings.HasPrefix(lines[end], "[:") {
			end++
		}
		block := strings.Join(lines[i:end], "\n")
		allowed := false
		for _, sub := range allowedSubstrs {
			if strings.Contains(block, sub) {
				allowed = true
				break
			}
		}
		if !allowed {
			t.Fatalf("unexpected Lua error block %q in logs:\n%s", block, logs)
		}
		i = end - 1
	}
}

func findLaunchedHandle(logs, svc string) string {
	re := regexp.MustCompile(`^(\[:[0-9a-fA-F]{8}\]) LAUNCH snlua ` + regexp.QuoteMeta(svc) + `(?:\s|$)`)
	for _, line := range strings.Split(logs, "\n") {
		if m := re.FindStringSubmatch(line); m != nil {
			return m[1]
		}
	}
	return ""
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
		"service/fwd_probe.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
require "spacenet.manager"

spacenet.start(function()
	spacenet.register(".fwd")
	local pushes = {}
	core.callback(function(typ, msg, sz, session, source)
		local nonNull = (typ == spacenet.PTYPE_LUA) and pcall(core.unpackn, msg, 0, 0) or false
		assert(pcall(core.trash, msg, sz), "trash failed")
		if nonNull then assert(not pcall(core.trash, msg, sz), "expected live MsgBuf") end
		if typ == 86 then error("after-trash") end
		if typ == spacenet.PTYPE_LUA then
			if session == 0 then
				pushes[#pushes + 1] = (nonNull and "N:" or "0:") .. sz
			elseif sz > 0 then
				core.send(source, spacenet.PTYPE_RESPONSE, session, core.pack(table.concat(pushes, ",")))
			else
				core.send(source, spacenet.PTYPE_RESPONSE, session, core.pack(nonNull, sz))
			end
		end
	end, true)
	spacenet.error("FWD_READY")
end)
`)},
		"service/go_rpc_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"
require "spacenet.manager"

spacenet.start(function()
	spacenet.newservice("fwd_probe")
	spacenet.dispatch("lua", function(session, source, cmd, a, b)
		if cmd == "add" then
			spacenet.retpack(a + b, "ok")
		elseif cmd == "ping" then
			spacenet.retpack("pong:" .. tostring(a))
		elseif cmd == "fwd_lua" then
			local n0, s0 = spacenet.unpack(spacenet.rawcall(".fwd", "lua", core.pack()))
			local ns, ss = spacenet.unpack(spacenet.rawcall(".fwd", "lua", ""))
			spacenet.retpack(n0, s0, ns, ss)
		end
	end)
	spacenet.register(".calc")
	spacenet.error("GO_RPC_READY")
end)
`)},
	}

	node, logs := newCoreTestNode(t, "go_rpc_main", spacenet.WithFS(customFS))
	rt := node.Runtime()
	var drops atomic.Int32
	for _, typ := range []uint8{82, 83, 84, 85, 86, runtime.PTypeLua} {
		rt.RegisterDropHandler(typ, func(*runtime.Message) { drops.Add(1) })
	}
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitForLog(t, logs, "GO_RPC_READY", 5*time.Second)
	waitForLog(t, logs, "FWD_READY", 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := node.Call(ctx, ".calc", "add", 19, 23)
	if err != nil || len(res) != 2 || res[0].(int64) != 42 || res[1].(string) != "ok" {
		t.Fatalf("Call add = (%#v, %v)", res, err)
	}
	res2, err := node.Call(ctx, ".calc", "ping", "spacenet")
	if err != nil || len(res2) != 1 || res2[0].(string) != "pong:spacenet" {
		t.Fatalf("Call ping = (%#v, %v)", res2, err)
	}

	// 0-arg forwarding parity: PackGoValues() returns non-nil empty slice; Lua pack()
	// and Go Call/Send forward non-NULL 0-byte token while Lua "" forwards NULL,0.
	if p0, err := runtime.PackGoValues(); err != nil || p0 == nil || len(p0) != 0 {
		t.Fatalf("PackGoValues() = (%v, %v), want non-nil empty slice", p0, err)
	}
	if fl, err := node.Call(ctx, ".calc", "fwd_lua"); err != nil || len(fl) != 4 || fl[0] != true || fl[1] != int64(0) || fl[2] != false || fl[3] != int64(0) {
		t.Fatalf("fwd_lua = (%#v, %v), want [true 0 false 0]", fl, err)
	}
	if fg, err := node.Call(ctx, ".fwd"); err != nil || len(fg) != 2 || fg[0] != true || fg[1] != int64(0) {
		t.Fatalf("Go 0-arg Call(.fwd) = (%#v, %v), want [true 0]", fg, err)
	}
	if err := node.Send(".fwd"); err != nil {
		t.Fatalf("Go 0-arg Send(.fwd): %v", err)
	}
	if hits, err := node.Call(ctx, ".fwd", "hits"); err != nil || len(hits) != 1 || hits[0] != "N:0" {
		t.Fatalf("Go 0-arg Send(.fwd) hits = (%#v, %v), want [N:0]", hits, err)
	}

	// Forward-mode idle SIGNAL 0 drops undelivered messages without leaking tokens;
	// post-delivery callback error (typ 86) must not invoke dropHandler.
	fwdH := rt.Handles().FindName("fwd")
	barrier := func() {
		t.Helper()
		bctx, bcancel := context.WithTimeout(ctx, time.Second)
		defer bcancel()
		if _, err := node.Call(bctx, ".fwd"); err != nil {
			t.Fatalf("barrier call failed: %v", err)
		}
	}
	for _, m := range []runtime.Message{
		{Type: 82, Data: []byte("data")},
		{Type: 83, Data: []byte{}},
		{Type: 84, Payload: "evt"},
		{Type: 85, Data: []byte("own"), OwnedToken: rt.Msgs().Alloc([]byte("own"))},
	} {
		rt.Command(nil, "SIGNAL", ".fwd 0")
		if !rt.PushTypedMessage(fwdH, m) {
			t.Fatalf("push typ=%d failed", m.Type)
		}
		barrier()
	}
	rt.Command(nil, "SIGNAL", ".fwd 0")
	rctx, rcancel := context.WithTimeout(ctx, 500*time.Millisecond)
	_, rerr := node.Call(rctx, ".fwd", 1)
	rcancel()
	if rerr == nil || !strings.Contains(rerr.Error(), "PTYPE_ERROR") {
		t.Fatalf("idle SIGNAL 0 RPC err = %v, want PTYPE_ERROR", rerr)
	}
	barrier()
	if !rt.PushTypedMessage(fwdH, runtime.Message{Type: 86, Data: []byte("post")}) {
		t.Fatal("push typ=86 failed")
	}
	barrier()
	if gotMsgs, gotObjs, gotDrops := rt.Msgs().Count(), rt.Objs().Count(runtime.KindSocketEvt), drops.Load(); gotMsgs != 0 || gotObjs != 0 || gotDrops != 5 {
		t.Fatalf("after SIGNAL 0 + post-delivery error: msgs=%d objs=%d drops=%d, want 0/0/5", gotMsgs, gotObjs, gotDrops)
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
		name          string
		start         string
		timeout       time.Duration
		extra         []spacenet.Option
		allowedErrors []string
		waitDone      func(logs, stdout string) bool
		verify        func(t *testing.T, logs, stdout string)
	}{
		{
			name:    "testunpackn",
			start:   "testunpackn",
			timeout: 5 * time.Second,
			waitDone: func(logs, stdout string) bool {
				h := findLaunchedHandle(logs, "testunpackn")
				return h != "" && strings.Contains(logs, h+" KILL self")
			},
			verify: func(t *testing.T, logs, stdout string) {
				if !strings.Contains(logs, "skynet.unpackn tests passed") {
					t.Fatalf("missing unpackn pass marker:\n%s", logs)
				}
			},
		},
		{
			name:    "testwarn",
			start:   "testwarn",
			timeout: 5 * time.Second,
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(logs, "error inside __gc")
			},
			verify: func(t *testing.T, logs, stdout string) {
				if !strings.Contains(logs, "Lua warning: test warning") {
					t.Fatalf("missing single-part warning:\n%s", logs)
				}
				if !strings.Contains(logs, "Lua warning< multi-part ") || !strings.Contains(logs, "Lua warning+ test ") || !strings.Contains(logs, "Lua warning> warning") {
					t.Fatalf("missing multi-part warning:\n%s", logs)
				}
				if strings.Contains(logs, "INVISIBLE warning") {
					t.Fatalf("warn(@off) failed to suppress warning:\n%s", logs)
				}
			},
		},
		{
			name:          "testmemlimit",
			start:         "testmemlimit",
			timeout:       5 * time.Second,
			allowedErrors: []string{"not enough memory"},
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(logs, "Set memory limit to 1.00 M") && strings.Contains(logs, "not enough memory")
			},
		},
		{
			name:          "testselect",
			start:         "testselect",
			timeout:       8 * time.Second,
			allowedErrors: []string{"testselect.lua:15: ERROR"},
			waitDone: func(logs, stdout string) bool {
				h := findLaunchedHandle(logs, "testselect")
				return h != "" && strings.Contains(logs, h+" KILL self")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{"RESP SLEEP 1", "RESP SLEEP 6", "Error", "Ping : PING", "Timeout : true", "ping in CALL 10", "ping in CALL 20"} {
					if !strings.Contains(logs, want) {
						t.Fatalf("missing %q in testselect logs:\n%s", want, logs)
					}
				}
			},
		},
		{
			name:    "testtimeout",
			start:   "testtimeout",
			timeout: 8 * time.Second,
			waitDone: func(logs, stdout string) bool {
				h := findLaunchedHandle(logs, "testtimeout")
				return h != "" && strings.Contains(logs, h+" KILL self")
			},
			verify: func(t *testing.T, logs, stdout string) {
				h := findLaunchedHandle(logs, "testtimeout")
				if h == "" {
					t.Fatalf("missing testtimeout handle:\n%s", logs)
				}
				if !strings.Contains(logs, h+" false") || !strings.Contains(logs, h+" true") {
					t.Fatalf("missing timeout/success markers for %s:\n%s", h, logs)
				}
				ts := make([]int64, 4)
				for i := 1; i <= 4; i++ {
					re := regexp.MustCompile(regexp.QuoteMeta(h) + ` ` + strconv.Itoa(i) + ` (\d+)`)
					m := re.FindStringSubmatch(logs)
					if m == nil {
						t.Fatalf("missing timestamp step %d for %s:\n%s", i, h, logs)
					}
					v, err := strconv.ParseInt(m[1], 10, 64)
					if err != nil {
						t.Fatalf("parse timestamp step %d: %v", i, err)
					}
					ts[i-1] = v
				}
				if ts[1]-ts[0] < 80 || ts[2]-ts[1] < 35 || ts[3]-ts[2] < 80 {
					t.Fatalf("unexpected testtimeout intervals %v:\n%s", ts, logs)
				}
			},
		},
		{
			name:    "testterm",
			start:   "testterm",
			timeout: 5 * time.Second,
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(logs, "unblock the unexisted service call")
			},
		},
		{
			name:          "testtobeclosed",
			start:         "testtobeclosed",
			timeout:       5 * time.Second,
			allowedErrors: []string{"testtobeclosed.lua"},
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(logs, "closemeta:skynet.exit")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{"closemeta:stack_raise_error", "closemeta:dispatch_error", "closemeta:session_id_coroutine_wait", "closemeta:session_id_coroutine_call"} {
					if !strings.Contains(logs, want) {
						t.Fatalf("missing %s in testtobeclosed output:\n%s", want, logs)
					}
				}
			},
		},
		{
			name:    "testdeadcall",
			start:   "testdeadcall",
			timeout: 8 * time.Second,
			waitDone: func(logs, stdout string) bool {
				// Phase 2 ("dead" worker sleeps 100 ticks after main exited and prints "return\tfalse").
				return strings.Contains(stdout, "return\tfalse")
			},
			verify: func(t *testing.T, logs, stdout string) {
				if !strings.Contains(stdout, "====>") {
					t.Fatalf("missing phase 1 worker call output:\nstdout:\n%s\nlogs:\n%s", stdout, logs)
				}
				if !strings.Contains(stdout, "false\t") {
					t.Fatalf("missing phase 1 pcall failure:\nstdout:\n%s\nlogs:\n%s", stdout, logs)
				}
			},
		},
		{
			name:    "testcoroutine_profile",
			start:   "testcoroutine",
			timeout: 12 * time.Second,
			waitDone: func(logs, stdout string) bool {
				h := findLaunchedHandle(logs, "testcoroutine")
				return h != "" && strings.Contains(logs, h+" KILL self")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{
					"Main thead :",
					"main step\tbegin",
					"main thread\t1",
					"main thread\t2",
					"main thread\t3",
					"main step\tend",
					"main thread time:",
					"close\ttrue",
					"status thread\t4",
					"status thread\t5",
					"status thread\tnil",
				} {
					if !strings.Contains(stdout, want) {
						t.Fatalf("missing %q in testcoroutine stdout:\n%s\nlogs:\n%s", want, stdout, logs)
					}
				}
			},
		},
		{
			name:    "testdatacenter",
			start:   "testdatacenter",
			timeout: 8 * time.Second,
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(stdout, "\t1>\tbingo")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{
					"world",
					"====1==== wait hello",
					"\t1>\tworld",
					"====1==== wait key.foobar",
					"\t1>\tfalse",
					"====2==== set key.foobar",
					"\t1>\tbingo",
				} {
					if !strings.Contains(stdout, want) {
						t.Fatalf("missing %q in testdatacenter stdout:\n%s\nlogs:\n%s", want, stdout, logs)
					}
				}
			},
		},
		{
			name:    "time",
			start:   "time",
			timeout: 8 * time.Second,
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(stdout, "in 100\t")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{"in 1\t", "in 2\t", "in 3\t", "in 4\t", "in 100\t"} {
					if !strings.Contains(stdout, want) {
						t.Fatalf("missing %q in time stdout:\n%s\nlogs:\n%s", want, stdout, logs)
					}
				}
				lines := strings.Split(strings.TrimSpace(stdout), "\n")
				if len(lines) < 7 {
					t.Fatalf("expected >=7 lines in time stdout:\n%s", stdout)
				}
				st, err := strconv.ParseInt(strings.TrimSpace(lines[0]), 10, 64)
				if err != nil || st < 1700000000 {
					t.Fatalf("invalid starttime %q in time stdout:\n%s", lines[0], stdout)
				}
			},
		},
		{
			name:    "testtimer",
			start:   "testtimer",
			timeout: 15 * time.Second,
			waitDone: func(logs, stdout string) bool {
				h := findLaunchedHandle(logs, "testtimer")
				return h != "" && strings.Contains(logs, h+" KILL self")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{
					"test timeout 10",
					"session = ",
					"test sleep\t1\t",
					"test sleep\t10\t",
					"Hello World",
				} {
					if !strings.Contains(stdout, want) {
						t.Fatalf("missing %q in testtimer stdout:\n%s\nlogs:\n%s", want, stdout, logs)
					}
				}
				if got := strings.Count(stdout, "\nBREAK\n"); got != 5 {
					t.Fatalf("expected 5 BREAK wakeups in testtimer, got %d:\n%s", got, stdout)
				}
				// Unwoken skynet.sleep(100) returns 0 values so print() emits an empty line
				// for iterations 6..10.
				for i := 6; i <= 10; i++ {
					want := "\n" + strconv.Itoa(i) + "\t"
					if !strings.Contains(stdout, want) {
						t.Fatalf("missing iteration %d in testtimer stdout:\n%s", i, stdout)
					}
				}
				if strings.Contains(stdout, "Test timer exit") {
					t.Fatalf("code after skynet.exit() must not execute:\n%s", stdout)
				}
			},
		},
		{
			name:    "testresponse",
			start:   "testresponse",
			timeout: 8 * time.Second,
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(stdout, "5\tend\t")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for i := 1; i <= 5; i++ {
					prefix := strconv.Itoa(i)
					for _, phase := range []string{"\tcall\t", "\tresponse\t", "\tend\t"} {
						want := prefix + phase
						if !strings.Contains(stdout, want) {
							t.Fatalf("missing %q in testresponse stdout:\n%s\nlogs:\n%s", want, stdout, logs)
						}
					}
				}
			},
		},
		{
			name:    "testservice",
			start:   "testservice/init",
			timeout: 8 * time.Second,
			extra: []spacenet.Option{
				spacenet.WithEnv("lua_path", "./lualib/?.lua;./lualib/?/init.lua;./test/testservice/?.lua"),
			},
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(stdout, "db10\t19\t20")
			},
			verify: func(t *testing.T, logs, stdout string) {
				for i := 1; i <= 10; i++ {
					want := "db" + strconv.Itoa(i) + "\t" + strconv.Itoa(2*i-1) + "\t" + strconv.Itoa(2*i)
					if !strings.Contains(stdout, want) {
						t.Fatalf("missing %q in testservice stdout:\n%s\nlogs:\n%s", want, stdout, logs)
					}
				}
				if !strings.Contains(logs, "Service Init") {
					t.Fatalf("missing 'Service Init' in testservice logs:\n%s", logs)
				}
			},
		},
		{
			name:    "testdeadloop",
			start:   "testdeadloop",
			timeout: 5 * time.Second,
			extra: []spacenet.Option{
				spacenet.WithMonitorInterval(100 * time.Millisecond),
			},
			waitDone: func(logs, stdout string) bool {
				if findLaunchedHandle(logs, "testdeadloop") == "" {
					return false
				}
				time.Sleep(180 * time.Millisecond)
				return true
			},
			verify: func(t *testing.T, logs, stdout string) {
				if strings.Contains(logs, "maybe in an endless loop") {
					t.Fatalf("yielding sleep(0) loop must not trigger false endless-loop warning:\n%s", logs)
				}
			},
		},
		{
			name:    "testecho",
			start:   "testecho",
			timeout: 120 * time.Second,
			waitDone: func(logs, stdout string) bool {
				return strings.Count(stdout, "qps =") >= 2
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{
					"call salve\t100000\ttimes in queue",
					"call salve\t100000\ttimes in parallel, worker = \t10",
				} {
					if !strings.Contains(stdout, want) {
						t.Fatalf("missing %q in testecho stdout:\n%s\nlogs:\n%s", want, stdout, logs)
					}
				}
			},
		},
		{
			name:    "testoverload",
			start:   "testoverload",
			timeout: 60 * time.Second,
			extra: []spacenet.Option{
				spacenet.WithMonitorInterval(25 * time.Millisecond),
			},
			allowedErrors: []string{"interrupted"},
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(logs, "May overload, message queue length =") &&
					strings.Contains(logs, "for loop begin") &&
					(strings.Contains(logs, "maybe in an endless loop") || strings.Contains(logs, "for loop end"))
			},
			verify: func(t *testing.T, logs, stdout string) {
				for _, want := range []string{
					"overload test 1",
					"overload test 20",
					"endless test n=1000000000",
					"maybe in an endless loop",
				} {
					if !strings.Contains(logs, want) {
						t.Fatalf("missing %q in testoverload logs:\n%s", want, logs)
					}
				}
			},
		},
		{
			name:    "testendless",
			start:   "testendless",
			timeout: 60 * time.Second,
			extra: []spacenet.Option{
				spacenet.WithMonitorInterval(25 * time.Millisecond),
			},
			allowedErrors: []string{"interrupted"},
			waitDone: func(logs, stdout string) bool {
				return strings.Contains(logs, "maybe in an endless loop") &&
					strings.Contains(stdout, "Endless = \t1") &&
					strings.Contains(stdout, "Cost time = ")
			},
		},
	}

	modes := []struct {
		name string
		jit  bool
	}{
		{name: "interp", jit: false},
		{name: "jit", jit: true},
	}

	for _, mode := range modes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			if mode.jit && !jitSupported() {
				t.Skip("JIT disabled or unsupported in this build")
			}
			for _, tc := range cases {
				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					stdout := &syncBuffer{}
					opts := append([]spacenet.Option{spacenet.WithOutput(stdout)}, upstreamOpts...)
					if mode.jit {
						opts = append(opts, spacenet.WithJIT())
					}
					opts = append(opts, tc.extra...)
					node, logs := newCoreTestNode(t, tc.start, opts...)
					if err := node.Start(); err != nil {
						t.Fatal(err)
					}
					waitForCondition(t, tc.timeout, tc.name+" completion", logs, stdout, tc.waitDone)
					assertNoUnexpectedLuaErrors(t, logs.String(), tc.allowedErrors...)
					if tc.verify != nil {
						tc.verify(t, logs.String(), stdout.String())
					}
				})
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
		"service/cache_other.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local cc = require "spacenet.codecache"

spacenet.start(function()
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "mode" then
			spacenet.retpack(cc.mode())
		end
	end)
end)
`)},
		"service/cache_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local cc = require "spacenet.codecache"

spacenet.start(function()
	local other = spacenet.newservice("cache_other")
	assert(cc.mode() == "ON")
	assert(cc.mode("EXIST") == nil, "setting codecache.mode must return 0 values")
	assert(cc.mode() == "EXIST")
	assert(cc.mode("OFF") == nil)
	assert(cc.mode() == "OFF")
	-- Per-service isolation: changing this service to OFF must NOT alter other service's mode.
	assert(spacenet.call(other, "lua", "mode") == "ON", "codecache.mode leaked across services")
	assert(cc.mode("ON") == nil)
	assert(cc.mode() == "ON")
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
