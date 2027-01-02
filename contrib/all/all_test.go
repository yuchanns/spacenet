package all_test

import (
	"bytes"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/contrib/all"
	"github.com/yuchanns/spacenet/contrib/socket"
	"github.com/yuchanns/spacenet/contrib/sproto"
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

func waitLog(t *testing.T, buf *syncBuf, substr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), substr) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %q\nlogs:\n%s", substr, buf.String())
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestZeroBloatModularity(t *testing.T) {
	checkDeps := func(dir string, forbidden []string) {
		t.Helper()
		cmd := exec.Command("go", "list", "-deps", ".")
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps in %s failed: %v\n%s", dir, err, out)
		}
		deps := make(map[string]bool)
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			deps[strings.TrimSpace(line)] = true
		}
		for _, bad := range forbidden {
			for d := range deps {
				if d == bad || strings.HasPrefix(d, bad+"/") {
					t.Errorf("module %s unexpectedly depends on %q (matched %q)", dir, d, bad)
				}
			}
		}
	}

	// Core must have zero networking, TLS/cipher/hash, or contrib dependencies.
	// (moelua's stdlib uses crypto/rand for math.randomseed default entropy.)
	checkDeps("../..", []string{
		"net",
		"crypto/tls",
		"crypto/x509",
		"crypto/aes",
		"crypto/des",
		"crypto/md5",
		"crypto/sha1",
		"crypto/hmac",
		"github.com/yuchanns/spacenet/contrib",
	})

	// contrib/sproto must have zero net/TLS/socket dependencies.
	checkDeps("../sproto", []string{
		"net",
		"crypto/tls",
		"crypto/x509",
		"github.com/yuchanns/spacenet/contrib/socket",
		"github.com/yuchanns/spacenet/contrib/http",
	})

	// contrib/crypt must have zero net/socket/tls dependencies.
	checkDeps("../crypt", []string{
		"net",
		"crypto/tls",
		"github.com/yuchanns/spacenet/contrib/socket",
		"github.com/yuchanns/spacenet/contrib/http",
	})

	// contrib/socket must not pull in contrib/crypt or contrib/http.
	checkDeps("../socket", []string{
		"github.com/yuchanns/spacenet/contrib/crypt",
		"github.com/yuchanns/spacenet/contrib/http",
	})

	// contrib/http must not pull in contrib/socket or contrib/crypt.
	checkDeps("../http", []string{
		"github.com/yuchanns/spacenet/contrib/socket",
		"github.com/yuchanns/spacenet/contrib/crypt",
	})

	// contrib/share must not pull in contrib/sproto or networking.
	checkDeps("../share", []string{
		"net",
		"github.com/yuchanns/spacenet/contrib/sproto",
		"github.com/yuchanns/spacenet/contrib/socket",
	})
}

func TestUpstreamGameServerWatchdogAgentSproto(t *testing.T) {
	gatePort := freeTCPPort(t)
	examplesFS := onlyDirsFS{
		base: os.DirFS("../../third_party/skynet"),
		dirs: []string{"examples"},
	}

	// Server uses unmodified upstream third_party/skynet/examples/{protoloader,simpledb,watchdog,agent,proto}.lua
	// via a user-side preload alias script.
	srvFS := fstest.MapFS{
		"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)},
		"service/game_srv_main.lua": &fstest.MapFile{Data: []byte(fmt.Sprintf(`
local spacenet = require "spacenet"
spacenet.start(function()
	spacenet.uniqueservice("protoloader")
	spacenet.newservice("simpledb")
	local watchdog = spacenet.newservice("watchdog")
	spacenet.call(watchdog, "lua", "start", {
		address = "127.0.0.1",
		port = %d,
		maxclient = 64,
		nodelay = true,
	})
	spacenet.error("GAME_SERVER_READY")
end)
`, gatePort))},
	}

	srvLogs := &syncBuf{}
	srvNode, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(srvLogs),
		spacenet.WithContrib(socket.New(), sproto.New()),
		spacenet.WithFS(srvFS),
		spacenet.WithFS(examplesFS),
		spacenet.WithEnv("preload", "./skynet_alias.lua"),
		spacenet.WithEnv("luaservice", "./service/?.lua;./examples/?.lua"),
		spacenet.WithEnv("lua_path", "./lualib/?.lua;./lualib/?/init.lua;./examples/?.lua"),
		spacenet.WithStart("game_srv_main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer srvNode.Close()
	if err := srvNode.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, srvLogs, "GAME_SERVER_READY", 15*time.Second)

	// Client node speaks 2-byte big-endian framed sproto against upstream watchdog+agent.
	cliFS := fstest.MapFS{
		"service/game_cli.lua": &fstest.MapFile{Data: []byte(fmt.Sprintf(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"
local sproto = require "sproto"
local proto = require "proto"

local function send_pkg(fd, data)
	socket.write(fd, string.pack(">s2", data))
end

local function recv_pkg(fd)
	local hdr = assert(socket.read(fd, 2))
	local sz = string.unpack(">H", hdr)
	return assert(socket.read(fd, sz))
end

spacenet.start(function()
	local host = sproto.new(proto.s2c):host "package"
	local req = host:attach(sproto.new(proto.c2s))
	local fd = assert(socket.open("127.0.0.1", %d))

	local function rpc(name, args, session)
		send_pkg(fd, req(name, args, session))
		while true do
			local pkt = recv_pkg(fd)
			local t, a, b = host:dispatch(pkt)
			if t == "RESPONSE" and a == session then
				return b
			end
			-- ignore server-initiated heartbeat REQUEST packets
		end
	end

	local h = rpc("handshake", nil, 1)
	assert(h and h.msg and h.msg:find("Welcome to skynet"), "unexpected handshake: " .. tostring(h and h.msg))

	send_pkg(fd, req("set", { what = "hero", value = "Motoko" }, 2))
	local g
	local sess = 3
	for _ = 1, 50 do
		g = rpc("get", { what = "hero" }, sess)
		sess = sess + 1
		if g and g.result == "Motoko" then
			break
		end
		spacenet.sleep(5)
	end
	assert(g and g.result == "Motoko", "unexpected get result: " .. tostring(g and g.result))

	send_pkg(fd, req("quit", nil, sess))
	socket.close(fd)
	spacenet.error("GAME_CLIENT_OK")
	spacenet.exit()
end)
`, gatePort))},
	}

	cliLogs := &syncBuf{}
	cliNode, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(cliLogs),
		spacenet.WithContrib(socket.New(), sproto.New()),
		spacenet.WithFS(cliFS),
		spacenet.WithFS(examplesFS),
		spacenet.WithEnv("lua_path", "./lualib/?.lua;./lualib/?/init.lua;./examples/?.lua"),
		spacenet.WithStart("game_cli"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cliNode.Close()
	if err := cliNode.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, cliLogs, "GAME_CLIENT_OK", 15*time.Second)
}

func TestAllContribsAndScale1000ConcurrentGameAgents(t *testing.T) {
	const numAgents = 1000

	customFS := fstest.MapFS{
		"service/scale_agent.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local id = tonumber(...)
local x, y = id, id * 2

spacenet.start(function()
	spacenet.dispatch("lua", function(_, _, cmd, dx, dy)
		if cmd == "move" then
			x = x + dx
			y = y + dy
			spacenet.ret(spacenet.pack(id, x, y))
		elseif cmd == "stop" then
			spacenet.ret(spacenet.pack(true))
			spacenet.exit()
		end
	end)
end)
`)},
		"service/scale_main.lua": &fstest.MapFile{Data: []byte(fmt.Sprintf(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"
local crypt = require "spacenet.crypt"
local http = require "spacenet.http"
local cluster = require "spacenet.cluster"
local sharetable = require "spacenet.sharetable"
local sproto = require "sproto"

spacenet.start(function()
	-- Verify every bundled contrib loads cleanly together in the same VM.
	assert(type(socket.listen) == "function")
	assert(type(crypt.sha1) == "function")
	assert(type(http.listen) == "function")
	assert(type(http.get) == "function")
	assert(type(http.ws.connect) == "function")
	assert(type(cluster.open) == "function")
	assert(type(sharetable.loadtable) == "function")
	assert(type(sproto.parse) == "function")
	spacenet.error("ALL_CONTRIBS_OK")

	local agents = {}
	for i = 1, %d do
		agents[i] = spacenet.newservice("scale_agent", i)
	end
	spacenet.error("SPAWN_1000_DONE")

	-- Fan out concurrent RPCs to all 1,000 isolated Lua VM actors.
	local done = 0
	local main_co = coroutine.running()
	for i = 1, %d do
		spacenet.fork(function()
			local rid, rx, ry = spacenet.call(agents[i], "lua", "move", 3, 5)
			assert(rid == i and rx == i + 3 and ry == i * 2 + 5)
			done = done + 1
			if done == %d then
				spacenet.wakeup(main_co)
			end
		end)
	end
	if done < %d then
		spacenet.wait(main_co)
	end
	spacenet.error("RPC_1000_DONE")

	for i = 1, %d do
		spacenet.call(agents[i], "lua", "stop")
	end
	spacenet.error("STOP_1000_DONE")
	spacenet.exit()
end)
`, numAgents, numAgents, numAgents, numAgents, numAgents))},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(8),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(all.Contribs()...),
		spacenet.WithFS(customFS),
		spacenet.WithStart("scale_main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}

	waitLog(t, logs, "ALL_CONTRIBS_OK", 10*time.Second)
	waitLog(t, logs, "SPAWN_1000_DONE", 90*time.Second)
	waitLog(t, logs, "RPC_1000_DONE", 90*time.Second)
	waitLog(t, logs, "STOP_1000_DONE", 90*time.Second)
}
