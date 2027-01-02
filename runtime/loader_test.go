package runtime_test

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	stdruntime "runtime"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime"
)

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
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), substr) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %q\nlogs:\n%s", substr, buf.String())
}

func requireJIT(t *testing.T) {
	t.Helper()
	st, err := moelua.New(moelua.WithJIT())
	if err != nil {
		t.Fatalf("moelua.New(WithJIT): %v", err)
	}
	ok := st.JITEnabled()
	st.Close()
	if !ok {
		t.Skip("JIT disabled or unsupported in this build")
	}
}

func startTestNode(t *testing.T, startSvc string, fsys fs.FS, extra ...spacenet.Option) (*spacenet.Node, *syncBuf) {
	t.Helper()
	logs := &syncBuf{}
	opts := []spacenet.Option{
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithFS(fsys),
		spacenet.WithStart(startSvc),
	}
	opts = append(opts, extra...)
	node, err := spacenet.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	return node, logs
}

func TestLoadFileEnvModeCacheAndSearchPath(t *testing.T) {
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

	bomShebang := append([]byte{0xEF, 0xBB, 0xBF}, []byte("#!/usr/bin/env lua\nreturn marker\n")...)
	customFS := fstest.MapFS{
		"lualib/env_probe.lua":   &fstest.MapFile{Data: []byte(`return marker, 10, 20`)},
		"lualib/shebang_bin.lua": &fstest.MapFile{Data: shebangBin},
		"vf-data.lua":            &fstest.MapFile{Data: bomShebang},
		"vf-cold.lua":            &fstest.MapFile{Data: bomShebang},
		"service/loader_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local cc = require "spacenet.codecache"

spacenet.start(function()
	-- 1. loadfile/dofile ignore tampered _G.debug, enforce mode/env/nil-env,
	--    support shebang+binary chunks, and rebind env on cache hit without re-checking mode.
	local saved_debug = _G.debug
	_G.debug = nil

	cc.mode("OFF")
	local fnEmpty, errEmpty = loadfile("lualib/env_probe.lua", "")
	assert(fnEmpty == nil and errEmpty ~= nil, "mode '' must reject text chunk")
	local fnBin, errBin = loadfile("lualib/env_probe.lua", "b")
	assert(fnBin == nil and errBin ~= nil, "mode 'b' must reject text chunk")

	local fnCustom = assert(loadfile("lualib/env_probe.lua", "t", { marker = "ENV_A" }))
	local m1, n1, n2 = fnCustom()
	assert(m1 == "ENV_A" and n1 == 10 and n2 == 20, "custom env loadfile mismatch")

	local fnNilEnv = assert(loadfile("lualib/env_probe.lua", "t", nil))
	local okNilEnv = pcall(fnNilEnv)
	assert(not okNilEnv, "explicit nil env must fail global lookup")

	local bfn = assert(loadfile("lualib/shebang_bin.lua", "b"))
	assert(bfn() == 777, "shebang + binary chunk loadfile failed")

	cc.mode("ON")
	local fnCached1 = assert(loadfile("lualib/env_probe.lua", "t", { marker = "CACHE_1" }))
	assert(fnCached1() == "CACHE_1")
	local fnCached2 = assert(loadfile("lualib/env_probe.lua", "b", { marker = "CACHE_2" }))
	assert(fnCached2() == "CACHE_2", "cache hit should clone without re-checking mode")

	_G.marker = "DOFILE_M"
	local d1, d2, d3 = dofile("lualib/env_probe.lua")
	assert(d1 == "DOFILE_M" and d2 == 10 and d3 == 20, "dofile multi-return failed")
	_G.marker = nil
	_G.debug = saved_debug

	-- 2. loadfile C-string NUL boundaries for filename and mode across OFF/EXIST/ON/EXIST.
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

	-- 3. codecache.loadfile identity, raw filename cache keys, package.searchpath NUL/empty/semicolon,
	--    and searcher captured package upvalue.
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

	spacenet.error("LOADER_TEST_OK")
	spacenet.exit()
end)
`)},
	}

	_, logs := startTestNode(t, "loader_test", customFS)
	waitLog(t, logs, "LOADER_TEST_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("loader_test errored:\n%s", logs.String())
	}

	// Direct Go CodeCache.LoadChunk and LayeredFS.LoadChunkUncachedMode handle
	// explicit empty mode after NUL truncation ("\x00t") consistently across all policies.
	vfs := runtime.NewLayeredFS("", true, fstest.MapFS{"t.lua": {Data: []byte("return 37")}})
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
		_, err := vfs.LoadChunkUncachedMode("t.lua", tc.mode)
		if (err == nil) != tc.wantOK {
			t.Fatalf("LoadChunkUncachedMode(%q): got ok=%v err=%v, want %v", tc.mode, err == nil, err, tc.wantOK)
		}
		for _, policy := range []runtime.CodeCacheMode{runtime.CodeCacheOFF, runtime.CodeCacheEXIST, runtime.CodeCacheON} {
			cc := runtime.NewCodeCache(vfs)
			_, err := cc.LoadChunk("t.lua", tc.mode, policy)
			if (err == nil) != tc.wantOK {
				t.Fatalf("LoadChunk(%q, %s): got ok=%v err=%v, want %v", tc.mode, policy, err == nil, err, tc.wantOK)
			}
		}
	}

	// On Unix, distinct disk files "dir/data.lua" and "dir\data.lua" must not collide in CodeCache.
	if stdruntime.GOOS != "windows" {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "sub", "data.lua"), []byte("return 17\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, `sub\data.lua`), []byte("return 41\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		diskFS := runtime.NewLayeredFS(dir, false)
		s, err := moelua.New()
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		for _, policy := range []runtime.CodeCacheMode{runtime.CodeCacheOFF, runtime.CodeCacheEXIST, runtime.CodeCacheON} {
			cc := runtime.NewCodeCache(diskFS)
			ch1, err := cc.LoadChunk("sub/data.lua", "t", runtime.CodeCacheON)
			if err != nil {
				t.Fatalf("LoadChunk(sub/data.lua): %v", err)
			}
			ch2, err := cc.LoadChunk(`sub\data.lua`, "t", policy)
			if err != nil {
				t.Fatalf("LoadChunk(sub\\data.lua, %s): %v", policy, err)
			}
			fn1, err := s.Load(ch1)
			if err != nil {
				t.Fatal(err)
			}
			v1, err := s.Call(fn1)
			if err != nil || len(v1) != 1 || v1[0].Int() != 17 {
				t.Fatalf("sub/data.lua want 17, got %v err=%v", v1, err)
			}
			fn2, err := s.Load(ch2)
			if err != nil {
				t.Fatal(err)
			}
			v2, err := s.Call(fn2)
			if err != nil || len(v2) != 1 || v2[0].Int() != 41 {
				t.Fatalf("sub\\data.lua (%s) want 41, got %v err=%v", policy, v2, err)
			}
		}
	}
}

func TestLoaderEnvNULAndPreload(t *testing.T) {
	// 1. WithEnv lualoader with NUL suffix boots service cleanly in both interp and JIT modes.
	for _, jit := range []bool{false, true} {
		mode := "interp"
		if jit {
			mode = "jit"
		}
		t.Run("lualoader_nul/"+mode, func(t *testing.T) {
			if jit {
				requireJIT(t)
			}
			logs := &syncBuf{}
			fsys := fstest.MapFS{
				"service/env_loader.lua": {Data: []byte(`
local core = require "spacenet.core"
assert(core.command("GETENV", "lualoader") == "./lualib/loader.lua",
	"GETENV lualoader mismatch: " .. tostring(core.command("GETENV", "lualoader")))
core.error("LOADER_ENV_OK")
core.command("ABORT")
`)},
			}
			opts := []spacenet.Option{
				spacenet.WithDisableOSFS(),
				spacenet.WithThreads(2),
				spacenet.WithOutput(logs),
				spacenet.WithLogOutput(logs),
				spacenet.WithFS(fsys),
				spacenet.WithBootstrap("snlua env_loader"),
				spacenet.WithEnv("lualoader", "./lualib/loader.lua\x00suffix"),
			}
			if jit {
				opts = append(opts, spacenet.WithJIT())
			}
			n, err := spacenet.New(opts...)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := n.Start(); err != nil {
				_ = n.Close()
				t.Fatalf("Start: %v", err)
			}
			waitLog(t, logs, "LOADER_ENV_OK")
			if err := n.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if strings.Contains(logs.String(), "Can't load") {
				t.Fatalf("unexpected Can't load:\n%s", logs.String())
			}
		})
	}

	// 2. WithEnv explicit empty / NUL-prefixed preload sets LUA_PRELOAD = "" (not nil),
	//    causing standard loader.lua to fail rather than silently skipping preload.
	for _, tc := range []struct {
		name   string
		preVal string
	}{
		{"empty", ""},
		{"nul_prefix", "\x00suffix"},
	} {
		t.Run("preload_"+tc.name, func(t *testing.T) {
			logs := &syncBuf{}
			fsys := fstest.MapFS{
				"service/pre_fail.lua": {Data: []byte(`local c = require "spacenet.core"; c.error("PRE_SKIPPED"); c.command("ABORT")`)},
			}
			n, err := spacenet.New(
				spacenet.WithDisableOSFS(),
				spacenet.WithThreads(2),
				spacenet.WithLogOutput(logs),
				spacenet.WithFS(fsys),
				spacenet.WithBootstrap("snlua pre_fail"),
				spacenet.WithEnv("preload", tc.preVal),
			)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := n.Start(); err != nil {
				_ = n.Close()
				t.Fatalf("Start: %v", err)
			}
			waitLog(t, logs, "cannot open :")
			if err := n.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			out := logs.String()
			if !strings.Contains(out, "loader.lua:") || strings.Contains(out, "PRE_SKIPPED") {
				t.Fatalf("preload=%q did not fail inside loader.lua before service ran:\n%s", tc.preVal, out)
			}
		})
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
