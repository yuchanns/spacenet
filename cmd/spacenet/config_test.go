package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	stdruntime "runtime"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
)

func TestParseConfigFileIncludeAndEnv(t *testing.T) {
	t.Setenv("SPACENET_TEST_HOST", "127.0.0.1")

	dir := t.TempDir()
	subDir := filepath.Join(dir, "conf")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	baseCfg := `
thread = 4
harbor = 2
host = "$SPACENET_TEST_HOST"
enabled = true
`
	if err := os.WriteFile(filepath.Join(subDir, "base.lua"), []byte(baseCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	mainCfg := `
include "conf/base.lua"
start = "app_main"
ratio = 1.5
`
	mainPath := filepath.Join(dir, "config.lua")
	if err := os.WriteFile(mainPath, []byte(mainCfg), 0o644); err != nil {
		t.Fatal(err)
	}

	env, err := parseConfigFile(mainPath)
	if err != nil {
		t.Fatalf("parseConfigFile failed: %v", err)
	}
	want := map[string]string{
		"thread":  "4",
		"harbor":  "2",
		"host":    "127.0.0.1",
		"enabled": "true",
		"start":   "app_main",
		"ratio":   "1.5",
	}
	for k, w := range want {
		if got := env[k]; got != w {
			t.Errorf("env[%q] = %q, want %q", k, got, w)
		}
	}
}

func TestLoadConfigFileAppliesOptions(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.lua")
	cfg := `
thread = 3
harbor = 1
start = "custom_start"
custom_key = "custom_val"
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}

	opts, err := loadConfigFile(cfgPath)
	if err != nil {
		t.Fatalf("loadConfigFile failed: %v", err)
	}
	node, err := spacenet.New(opts...)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer node.Close()

	if v, ok := node.GetEnv("start"); !ok || v != "custom_start" {
		t.Fatalf("start = %q (%v), want custom_start", v, ok)
	}
	if v, ok := node.GetEnv("custom_key"); !ok || v != "custom_val" {
		t.Fatalf("custom_key = %q (%v), want custom_val", v, ok)
	}
}

type syncLogBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestLoadConfigFileNULTruncatedLuaLoaderBootsService(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "launch_nul.conf")
	cfg := `
thread = 2
harbor = 0
bootstrap = "snlua boot_nul"
lualoader = "./lualib/loader.lua\0suffix"
`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}

	opts, err := loadConfigFile(cfgPath)
	if err != nil {
		t.Fatalf("loadConfigFile failed: %v", err)
	}
	logs := &syncLogBuf{}
	fs := fstest.MapFS{
		"service/boot_nul.lua": {Data: []byte(`
local core = require "spacenet.core"
assert(core.command("GETENV", "lualoader") == "./lualib/loader.lua")
core.error("CLI_LOADER_NUL_OK")
core.command("ABORT")
`)},
	}
	opts = append(opts,
		spacenet.WithDisableOSFS(),
		spacenet.WithOutput(logs),
		spacenet.WithLogOutput(logs),
		spacenet.WithFS(fs),
	)
	node, err := spacenet.New(opts...)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := node.Start(); err != nil {
		node.Close()
		t.Fatalf("Start failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := node.Wait(ctx); err != nil {
		node.Close()
		t.Fatalf("Wait failed: %v\nlogs:\n%s", err, logs.String())
	}
	if err := node.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, "CLI_LOADER_NUL_OK") || strings.Contains(out, "Can't load") {
		t.Fatalf("unexpected CLI boot output:\n%s", out)
	}
}

func TestLoadConfigFileNumberFormatAndPreloadSemantics(t *testing.T) {
	dir := t.TempDir()

	// 1. Numeric config values preserve Lua lua_tostring formatting via State.FormatValue
	//    so GETENV + intcommand retain float type, exponent, and negative zero sign.
	numCfgPath := filepath.Join(dir, "num.conf")
	numCfg := `
thread = 2
harbor = 0
bootstrap = "snlua check_num"
one = 1.0
micro = 1e-7
big = 1e20
negative = -0.0
exact = 1.2345678901234567
ratio = 1.5
count = 42
`
	if err := os.WriteFile(numCfgPath, []byte(numCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	opts, err := loadConfigFile(numCfgPath)
	if err != nil {
		t.Fatalf("loadConfigFile(num.conf): %v", err)
	}
	logs := &syncLogBuf{}
	fs := fstest.MapFS{
		"service/check_num.lua": {Data: []byte(`
local core = require "spacenet.core"
local cases = {
	{ "one", "1.0", "float", "0x1p+0" },
	{ "micro", "1e-07", "float", "0x1.ad7f29abcaf48p-24" },
	{ "big", "1e+20", "float", "0x1.5af1d78b58c4p+66" },
	{ "negative", "-0.0", "float", "-0x0p+0" },
	{ "exact", "1.2345678901234567", "float", "0x1.3c0ca428c59fbp+0" },
	{ "ratio", "1.5", "float", "0x1.8p+0" },
	{ "count", "42", "integer", "0x1.5p+5" },
}
for _, tc in ipairs(cases) do
	local raw = core.command("GETENV", tc[1])
	local val = core.intcommand("GETENV", tc[1])
	assert(raw == tc[2], string.format("%s raw=%q want=%q", tc[1], tostring(raw), tc[2]))
	assert(math.type(val) == tc[3], string.format("%s type=%s want=%s", tc[1], tostring(math.type(val)), tc[3]))
	assert(string.format("%a", val) == tc[4], string.format("%s hex=%s want=%s", tc[1], string.format("%a", val), tc[4]))
end
assert(LUA_PRELOAD == nil, "unset preload must yield LUA_PRELOAD == nil")
core.error("CLI_NUM_OK")
core.command("ABORT")
`)},
	}
	opts = append(opts, spacenet.WithDisableOSFS(), spacenet.WithOutput(logs), spacenet.WithLogOutput(logs), spacenet.WithFS(fs))
	node, err := spacenet.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(); err != nil {
		node.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := node.Wait(ctx); err != nil {
		cancel()
		node.Close()
		t.Fatalf("Wait(num.conf): %v\n%s", err, logs.String())
	}
	cancel()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "CLI_NUM_OK") {
		t.Fatalf("missing CLI_NUM_OK:\n%s", logs.String())
	}

	// 2. Explicit empty / NUL-prefixed preload sets LUA_PRELOAD = "" (standard loader fails
	//    on empty path instead of silently skipping preload); valid preload with NUL suffix runs.
	preloadCases := []struct {
		name      string
		line      string
		wantOK    bool
		wantPre   bool
		wantError string
	}{
		{name: "empty", line: `preload = ""`, wantOK: false, wantError: "loader.lua:43: cannot open :"},
		{name: "nul", line: `preload = "\0suffix"`, wantOK: false, wantError: "loader.lua:43: cannot open :"},
		{name: "tail", line: `preload = "pre8.lua\0suffix"`, wantOK: true, wantPre: true},
	}
	for _, tc := range preloadCases {
		pPath := filepath.Join(dir, "pre_"+tc.name+".conf")
		pCfg := "thread = 2\nharbor = 0\nbootstrap = \"snlua svc_pre\"\n" + tc.line + "\n"
		if err := os.WriteFile(pPath, []byte(pCfg), 0o644); err != nil {
			t.Fatal(err)
		}
		popts, err := loadConfigFile(pPath)
		if err != nil {
			t.Fatalf("%s loadConfigFile: %v", tc.name, err)
		}
		plogs := &syncLogBuf{}
		pfs := fstest.MapFS{
			"pre8.lua": {Data: []byte(`local core = require "spacenet.core"; core.error("PRE8_LOADED")`)},
			"service/svc_pre.lua": {Data: []byte(`
local core = require "spacenet.core"
core.error("SVC_PRE_RAN")
core.command("ABORT")
`)},
		}
		popts = append(popts, spacenet.WithDisableOSFS(), spacenet.WithOutput(plogs), spacenet.WithLogOutput(plogs), spacenet.WithFS(pfs))
		pn, err := spacenet.New(popts...)
		if err != nil {
			t.Fatalf("%s New: %v", tc.name, err)
		}
		if err := pn.Start(); err != nil {
			pn.Close()
			t.Fatalf("%s Start: %v", tc.name, err)
		}
		pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = pn.Wait(pctx)
		pcancel()
		if err := pn.Close(); err != nil {
			t.Fatalf("%s Close: %v", tc.name, err)
		}
		out := plogs.String()
		if tc.wantOK {
			if !strings.Contains(out, "SVC_PRE_RAN") || (tc.wantPre && !strings.Contains(out, "PRE8_LOADED")) {
				t.Fatalf("%s expected preload+service to run:\n%s", tc.name, out)
			}
		} else {
			if strings.Contains(out, "SVC_PRE_RAN") || !strings.Contains(out, tc.wantError) {
				t.Fatalf("%s expected loader failure %q without running service:\n%s", tc.name, tc.wantError, out)
			}
		}
	}
}

func TestLoadConfigFileThreadAndHarborOptIntAndCLIOverride(t *testing.T) {
	prevProcs := stdruntime.GOMAXPROCS(6)
	defer stdruntime.GOMAXPROCS(prevProcs)

	dir := t.TempDir()
	cases := []struct {
		name           string
		threadExpr     string
		harborExpr     string
		overrideThread int
		wantEnvThread  string
		wantEnvHarbor  string
		wantWorkers    int
		wantHarbor     uint8
		wantAddrHex    string
		wantProbeRem   bool
	}{
		{"int", "2", "7", 0, "2", "7", 2, 7, "07000002", false},
		{"float", "2.0", "7.0", 0, "2.0", "7.0", 2, 7, "07000002", false},
		{"expr", "6/2", "14/2", 0, "3.0", "7.0", 3, 7, "07000002", false},
		{"frac", "2.75", "7.75", 0, "2.75", "7.75", 2, 7, "07000002", false},
		{"quoted", `"2.0"`, `"7.0"`, 0, "2.0", "7.0", 2, 7, "07000002", false},
		{"zero", "2.0", "0.0", 0, "2.0", "0.0", 2, 0, "00000002", true},
		{"padded", `"002"`, `"007"`, 0, "002", "007", 2, 7, "07000002", false},
		{"space", `" 2"`, `" 7"`, 0, " 2", " 7", 2, 7, "07000002", false},
		{"nul", `"2.0\0tail"`, `"7.0\0tail"`, 0, "2.0", "7.0", 2, 7, "07000002", false},
		{"exponent", `"2e1"`, `"7e1"`, 0, "2e1", "7e1", 2, 7, "07000002", false},
		{"override", "2.0", "7.0", 5, "5", "7.0", 5, 7, "07000002", false},
	}

	for _, tc := range cases {
		cfgPath := filepath.Join(dir, "cfg_"+tc.name+".conf")
		cfgText := fmt.Sprintf("thread = %s\nharbor = %s\nbootstrap = \"snlua svc_cfg\"\n", tc.threadExpr, tc.harborExpr)
		if err := os.WriteFile(cfgPath, []byte(cfgText), 0o644); err != nil {
			t.Fatal(err)
		}
		opts, err := loadConfigFile(cfgPath)
		if err != nil {
			t.Fatalf("%s loadConfigFile: %v", tc.name, err)
		}
		if tc.overrideThread > 0 {
			opts = append(opts, spacenet.WithThreads(tc.overrideThread))
		}
		logs := &syncLogBuf{}
		fs := fstest.MapFS{
			"service/svc_cfg.lua": {Data: []byte(fmt.Sprintf(`
local core = require "spacenet.core"
local self = core.addresscommand("REG")
local hb, selfRemote = core.harbor(self)
local _, probeRemote = core.harbor(0x07000002)
assert(core.command("GETENV", "thread") == %q, "GETENV thread=" .. tostring(core.command("GETENV", "thread")))
assert(core.command("GETENV", "harbor") == %q, "GETENV harbor=" .. tostring(core.command("GETENV", "harbor")))
assert(string.format("%%08x", self) == %q, "self=" .. string.format("%%08x", self))
assert(hb == %d and not selfRemote, "hb=" .. tostring(hb))
assert(probeRemote == %v, "probeRemote=" .. tostring(probeRemote))
core.error("CFG8_OK")
core.command("ABORT")
`, tc.wantEnvThread, tc.wantEnvHarbor, tc.wantAddrHex, tc.wantHarbor, tc.wantProbeRem))},
		}
		opts = append(opts, spacenet.WithDisableOSFS(), spacenet.WithOutput(logs), spacenet.WithLogOutput(logs), spacenet.WithFS(fs))
		node, err := spacenet.New(opts...)
		if err != nil {
			t.Fatalf("%s New: %v", tc.name, err)
		}
		workers := reflect.ValueOf(node.Runtime()).Elem().FieldByName("monitors").Len()
		if workers != tc.wantWorkers {
			node.Close()
			t.Fatalf("%s workers = %d, want %d", tc.name, workers, tc.wantWorkers)
		}
		if gotHarbor := node.Runtime().Handles().Harbor(); gotHarbor != tc.wantHarbor {
			node.Close()
			t.Fatalf("%s harbor = %d, want %d", tc.name, gotHarbor, tc.wantHarbor)
		}
		if err := node.Start(); err != nil {
			node.Close()
			t.Fatalf("%s Start: %v", tc.name, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := node.Wait(ctx); err != nil {
			cancel()
			node.Close()
			t.Fatalf("%s Wait: %v\n%s", tc.name, err, logs.String())
		}
		cancel()
		if err := node.Close(); err != nil {
			t.Fatalf("%s Close: %v", tc.name, err)
		}
		if !strings.Contains(logs.String(), "CFG8_OK") {
			t.Fatalf("%s missing CFG8_OK:\n%s", tc.name, logs.String())
		}
	}

	// thread = 0.25 parses decimal prefix 0 and must be rejected (matching skynet_main.c:160-164).
	tinyPath := filepath.Join(dir, "cfg_tiny.conf")
	if err := os.WriteFile(tinyPath, []byte("thread = 0.25\nharbor = 7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tinyOpts, err := loadConfigFile(tinyPath)
	if err != nil {
		t.Fatalf("tiny loadConfigFile: %v", err)
	}
	if node, err := spacenet.New(tinyOpts...); err == nil {
		node.Close()
		t.Fatal("expected thread = 0.25 to fail initialization")
	}

	// Real CLI run() with -threads=5 overrides thread=2.0 while preserving harbor=7.0.
	cliDir := t.TempDir()
	cliCfgPath := filepath.Join(cliDir, "override.conf")
	if err := os.WriteFile(cliCfgPath, []byte("thread = 2.0\nharbor = 7.0\nbootstrap = \"snlua cli_ovr\"\nluaservice = \"./?.lua;./service/?.lua\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "cli_ovr.lua"), []byte(`
local core = require "spacenet.core"
local self = core.addresscommand("REG")
local _, probeRemote = core.harbor(0x07000002)
assert(core.command("GETENV", "thread") == "5")
assert(core.command("GETENV", "harbor") == "7.0")
assert(string.format("%08x", self) == "07000002")
assert(not probeRemote)
core.error("CLI_OVR_OK")
core.command("ABORT")
`), 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if code := run(ctx, []string{"-threads=5", "-basedir=" + cliDir, cliCfgPath}, &stdout, &stderr); code != 0 {
		t.Fatalf("run(-threads=5) code=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "CLI_OVR_OK") {
		t.Fatalf("run(-threads=5) missing CLI_OVR_OK:\nstdout=%s\nstderr=%s", stdout.String(), stderr.String())
	}
}

func TestLoadConfigFileTimeoutDecimalPrefixAndProfileOptBoolean(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name           string
		profileLine    string
		delayExpr      string
		wantEnvProfile string
		wantEnvDelay   string
		wantIntOK      bool
		wantProfileOn  bool
	}{
		{"base", "profile = false", "2", "false", "2", true, false},
		{"delay_float", "profile = false", "2.0", "false", "2.0", true, false},
		{"delay_expr", "profile = false", "6/3", "false", "2.0", true, false},
		{"ratio", "profile = false", "2.75", "false", "2.75", false, false},
		{"profile_float", "profile = 0.0", "2", "0.0", "2", true, false},
		{"both", "profile = 0/2", "4/2", "0.0", "2.0", true, false},
		{"integer_zero", "profile = 0", "2", "0", "2", true, false},
		{"on", "profile = true", "2", "true", "2", true, true},
		{"default", "", "2", "true", "2", true, true},
		{"quoted", `profile = "0.0"`, `"2.0"`, "0.0", "2.0", true, false},
		{"one", "profile = 1", "2", "1", "2", true, false},
		{"empty", `profile = ""`, "2", "", "2", true, false},
		{"nul", `profile = "true\0tail"`, `"2\0ends"`, "true", "2", true, true},
		// R11: TIMEOUT narrows decimal prefix to signed int32 matching cmd_timeout (skynet_server.c:396),
		// so 2147483648 / 2147483648.0 / 4294967295.0 become negative and deliver immediately.
		{"large_int", "profile = true", `"2147483648"`, "true", "2147483648", true, true},
		{"large_float", "profile = true", `"2147483648.0"`, "true", "2147483648.0", true, true},
		{"large_u32", "profile = false", `"4294967295.0"`, "false", "4294967295.0", true, false},
	}

	for _, tc := range cases {
		cfgPath := filepath.Join(dir, "cmd9_"+tc.name+".conf")
		cfgText := fmt.Sprintf("thread = 2\nharbor = 0\ndelay = %s\n%s\nbootstrap = \"snlua svc_cmd9\"\n", tc.delayExpr, tc.profileLine)
		if err := os.WriteFile(cfgPath, []byte(cfgText), 0o644); err != nil {
			t.Fatal(err)
		}
		opts, err := loadConfigFile(cfgPath)
		if err != nil {
			t.Fatalf("%s loadConfigFile: %v", tc.name, err)
		}
		logs := &syncLogBuf{}
		fs := fstest.MapFS{
			"service/svc_cmd9.lua": {Data: []byte(fmt.Sprintf(`
local core = require "spacenet.core"
local delay = core.command("GETENV", "delay")
local prof = core.command("GETENV", "profile")
assert(prof == %q, "GETENV profile=" .. tostring(prof))
assert(delay == %q, "GETENV delay=" .. tostring(delay))
local sess = core.command("TIMEOUT", delay)
assert(sess ~= nil, "command(TIMEOUT, delay) must return session")
local okInt, alt = pcall(core.intcommand, "TIMEOUT", delay)
assert(okInt == %v, "intcommand(TIMEOUT) ok=" .. tostring(okInt))
if okInt then
	assert(alt ~= nil, "intcommand(TIMEOUT) must return session")
end
local stop = assert(core.intcommand("TIMEOUT", 8))
local gotCmd, gotInt = false, false
core.callback(function(ty, _, _, id)
	assert(ty == 1)
	if id == stop then
		assert(gotCmd, "command(TIMEOUT) callback did not fire")
		assert(gotInt == %v, "intcommand(TIMEOUT) callback mismatch: " .. tostring(gotInt))
		local statTime = core.command("STAT", "time")
		if %v then
			assert(statTime ~= "0", "expected profiling enabled, got STAT time=0")
		else
			assert(statTime == "0", "expected profiling disabled (STAT time=0), got " .. tostring(statTime))
		end
		core.error("CMD9_OK")
		core.command("ABORT")
	elseif id == tonumber(sess) then
		gotCmd = true
	elseif okInt and id == alt then
		gotInt = true
	end
end)
`, tc.wantEnvProfile, tc.wantEnvDelay, tc.wantIntOK, tc.wantIntOK, tc.wantProfileOn))},
		}
		opts = append(opts, spacenet.WithDisableOSFS(), spacenet.WithOutput(logs), spacenet.WithLogOutput(logs), spacenet.WithFS(fs))
		node, err := spacenet.New(opts...)
		if err != nil {
			t.Fatalf("%s New: %v", tc.name, err)
		}
		if err := node.Start(); err != nil {
			node.Close()
			t.Fatalf("%s Start: %v", tc.name, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := node.Wait(ctx); err != nil {
			cancel()
			node.Close()
			t.Fatalf("%s Wait: %v\n%s", tc.name, err, logs.String())
		}
		cancel()
		if err := node.Close(); err != nil {
			t.Fatalf("%s Close: %v", tc.name, err)
		}
		if !strings.Contains(logs.String(), "CMD9_OK") {
			t.Fatalf("%s missing CMD9_OK:\n%s", tc.name, logs.String())
		}
	}
}
