package socket_test

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"io/fs"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/contrib/socket"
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
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), substr) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %q\nlogs:\n%s", substr, buf.String())
}

func TestTCPEchoTransferPauseAndUDP(t *testing.T) {
	customFS := fstest.MapFS{
		"service/sock_suite.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

local mode, arg1 = ...
if mode == "echo_agent" then
	local fd = tonumber(arg1)
	spacenet.start(function()
		socket.start(fd)
		socket.write(fd, "WELCOME\n")
		while true do
			local line = socket.readline(fd, "\n")
			if not line then
				socket.close(fd)
				spacenet.exit()
				return
			end
			socket.write(fd, "ECHO:" .. line .. "\n")
			if line == "BYE" then
				socket.close(fd)
				spacenet.exit()
				return
			end
		end
	end)
else
	spacenet.start(function()
		-- 1. TCP listen on ephemeral port 0 + transfer accepted fd to agent service
		local lid, ip, port = socket.listen("127.0.0.1", 0)
		assert(port > 0, "ephemeral port must be > 0")
		socket.start(lid, function(id, addr)
			spacenet.newservice("sock_suite", "echo_agent", id)
		end)

		local cfd = assert(socket.open("127.0.0.1", port))
		assert(socket.readline(cfd, "\n") == "WELCOME")
		socket.write(cfd, "hello\n")
		assert(socket.readline(cfd, "\n") == "ECHO:hello")
		socket.pause(cfd)
		socket.write(cfd, "BYE\n")
		assert(socket.readline(cfd, "\n") == "ECHO:BYE")
		socket.close(cfd)
		socket.close(lid)

		-- 2. UDP echo (IPv4)
		local got = 0
		local done = coroutine.running()
		local transient = socket.udp(function() end, "127.0.0.1", 0)
		socket.close(transient)
		local srv2
		srv2 = socket.udp(function(str, from)
			local host, p = socket.udp_address(from)
			assert(host == "127.0.0.1" and p > 0)
			socket.sendto(srv2, from, "PONG:" .. str)
		end, "127.0.0.1", 18765)
		local kind
		for _, row in ipairs(socket.netstat()) do
			if row.id == srv2 then kind = row.type; break end
		end
		assert(kind == "UDP")

		local cli = socket.udp(function(str, from)
			assert(str == "PONG:ping")
			got = got + 1
			if got == 3 then
				spacenet.wakeup(done)
			end
		end)
		socket.udp_connect(cli, "127.0.0.1", 18765)
		for i = 1, 3 do
			socket.write(cli, "ping")
		end
		spacenet.wait(done)
		socket.close(cli)
		socket.close(srv2)

		spacenet.error("SOCKET_SUITE_OK")
		spacenet.exit()
	end)
end
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("sock_suite"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "SOCKET_SUITE_OK")
}

func TestDNSResolverWithMockUDPServer(t *testing.T) {
	// Spin up an offline in-process mock UDP DNS server responding 127.0.0.42 to any A query.
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	dnsPort := pc.LocalAddr().(*net.UDPAddr).Port

	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := pc.ReadFrom(buf)
			if rerr != nil {
				return
			}
			if n < 12 {
				continue
			}
			// Build minimal valid DNS response copying question section.
			resp := make([]byte, 0, n+16)
			resp = append(resp, buf[0], buf[1])            // TID
			resp = append(resp, 0x81, 0x80)                // QR=1, RD=1, RA=1
			resp = append(resp, 0x00, 0x01, 0x00, 0x01)    // QDCOUNT=1, ANCOUNT=1
			resp = append(resp, 0x00, 0x00, 0x00, 0x00)    // NSCOUNT=0, ARCOUNT=0
			resp = append(resp, buf[12:n]...)              // Question
			resp = append(resp, 0xc0, 0x0c)                // Name ptr to offset 12
			resp = binary.BigEndian.AppendUint16(resp, 1)  // TYPE A
			resp = binary.BigEndian.AppendUint16(resp, 1)  // CLASS IN
			resp = binary.BigEndian.AppendUint32(resp, 60) // TTL 60s
			resp = binary.BigEndian.AppendUint16(resp, 4)  // RDLENGTH 4
			resp = append(resp, 127, 0, 0, 42)             // 127.0.0.42
			_, _ = pc.WriteTo(resp, addr)
		}
	}()

	customFS := fstest.MapFS{
		"service/dns_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local dns = require "spacenet.dns"

spacenet.start(function()
	local port = tonumber(spacenet.getenv("mock_dns_port"))
	dns.DEFAULT_HOSTS = nil
	dns.server("127.0.0.1", port)
	local ip, ips = dns.resolve("spacenet.example")
	assert(ip == "127.0.0.42", "unexpected ip: " .. tostring(ip))
	assert(ips[1] == "127.0.0.42")
	spacenet.error("DNS_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("mock_dns_port", strconv.Itoa(dnsPort)),
		spacenet.WithStart("dns_test"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "DNS_OK")
}

func TestNetpackAndGateServer(t *testing.T) {
	customFS := fstest.MapFS{
		"service/gate_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"
local netpack = require "spacenet.netpack"

spacenet.start(function()
	local msg, sz = netpack.pack("hello-frame")
	local raw = netpack.tostring(msg, sz)
	assert(#raw == 2 + #"hello-frame")
	assert(raw:sub(3) == "hello-frame")

	-- Launch embedded gate service on port 18888 via gateserver.lua
	local gate = spacenet.newservice("gate")
	spacenet.call(gate, "lua", "open", {
		address = "127.0.0.1",
		port = 18888,
		maxclient = 64,
		nodelay = true,
	})
	spacenet.error("GATE_OPEN_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("gate_test"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "GATE_OPEN_OK")
}

// TestGateClientResetReclaimsSlots verifies that TCP reset errors preserve the
// socket entry long enough for gateserver's ERROR -> socketdriver.shutdown(fd)
// to emit CLOSE and decrement client_number.
func TestGateClientResetReclaimsSlots(t *testing.T) {
	// Pick an ephemeral free port, then release it for gate to bind.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gatePort := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()

	customFS := fstest.MapFS{
		"service/reset_gate.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local gateserver = require "snax.gateserver"

local handler = {}
local opens, closes = 0, 0
function handler.connect(fd, addr)
	opens = opens + 1
	gateserver.openclient(fd)
	spacenet.error("GATE_CONN_" .. opens)
end
function handler.disconnect(fd)
	closes = closes + 1
	spacenet.error("GATE_DISC_" .. closes)
end
function handler.message(fd, msg, sz)
	local netpack = require "spacenet.netpack"
	netpack.tostring(msg, sz)
end
function handler.error(fd, msg)
	spacenet.error("GATE_ERR:" .. tostring(msg))
end

gateserver.start(handler)
`)},
		"service/reset_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	local gate = spacenet.newservice("reset_gate")
	spacenet.call(gate, "lua", "open", {
		address = "127.0.0.1",
		port = tonumber(spacenet.getenv("gate_port")),
		maxclient = 2,
		nodelay = true,
	})
	spacenet.error("RESET_GATE_READY")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("gate_port", strconv.Itoa(gatePort)),
		spacenet.WithStart("reset_main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "RESET_GATE_READY")

	// Trigger 4 sequential TCP resets against a gate with maxclient=2.
	// If client_number leaked on reset, connections 2..4 would be rejected.
	for i := 1; i <= 4; i++ {
		conn, derr := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(gatePort)), 2*time.Second)
		if derr != nil {
			t.Fatalf("dial %d: %v", i, derr)
		}
		waitLog(t, logs, "GATE_CONN_"+strconv.Itoa(i))
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetLinger(0)
		}
		_ = conn.Close()
		waitLog(t, logs, "GATE_DISC_"+strconv.Itoa(i))
	}
}

// TestWriteOverloadWarningAndRecovery verifies that exceeding the write queue
// warning threshold emits a positive WARNING followed by a recovery WARNING (size 0)
// once drained, and resets the threshold for subsequent overload episodes.
func TestWriteOverloadWarningAndRecovery(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port

	holdRead := make(chan struct{})
	go func() {
		conn, aerr := ln.Accept()
		if aerr != nil {
			return
		}
		defer conn.Close()
		<-holdRead
		_, _ = io.Copy(io.Discard, conn)
	}()

	customFS := fstest.MapFS{
		"service/warn_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

spacenet.start(function()
	local port = tonumber(spacenet.getenv("warn_port"))
	local id = assert(socket.open("127.0.0.1", port))
	local got_pos = 0
	local got_zero = 0
	local done = coroutine.running()
	socket.warning(id, function(fd, size)
		if size > 0 then
			got_pos = got_pos + 1
		elseif size == 0 then
			got_zero = got_zero + 1
			spacenet.wakeup(done)
		end
	end)

	-- Writes below Skynet's 1 MiB WARNING_SIZE must NOT trigger a warning.
	socket.write(id, string.rep("y", 128 * 1024))
	assert(got_pos == 0, "128 KiB write must not exceed 1 MiB WARNING_SIZE")

	-- Episode 1: a single 1152 KiB write deterministically exceeds WARNING_SIZE (1 MiB).
	local chunk = string.rep("x", 1152 * 1024)
	socket.write(id, chunk)
	spacenet.error("WARN_ENQUEUED")
	if got_zero < 1 then
		spacenet.wait(done)
	end
	assert(got_pos >= 1, "expected positive warning in episode 1")
	assert(got_zero >= 1, "expected zero recovery warning in episode 1")

	-- Episode 2: threshold must have reset so another 1152 KiB write warns and recovers again.
	local prev_pos, prev_zero = got_pos, got_zero
	socket.write(id, chunk)
	if got_zero <= prev_zero then
		spacenet.wait(done)
	end
	assert(got_pos > prev_pos, "expected positive warning after threshold reset")
	assert(got_zero > prev_zero, "expected zero recovery warning after threshold reset")
	socket.close(id)
	spacenet.error("WARN_RECOVERY_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("warn_port", strconv.Itoa(port)),
		spacenet.WithStart("warn_test"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "WARN_ENQUEUED")
	close(holdRead)
	waitLog(t, logs, "WARN_RECOVERY_OK")
}

// TestBindNonZeroFDRejectedAndOrphanListenerRetired verifies both:
//  1. socketdriver.bind(nonzero) fails explicitly rather than returning a broken ID.
//  2. When a listener's owning actor exits, a subsequent accept closes the child
//     and retires the orphaned listener.
func TestBindNonZeroFDRejectedAndOrphanListenerRetired(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()

	customFS := fstest.MapFS{
		"service/orphan_owner.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"
local driver = require "spacenet.socketdriver"

spacenet.start(function()
	local ok, err = pcall(driver.bind, 99)
	assert(not ok, "expected bind(99) to fail")
	spacenet.error("BIND_NONZERO_ERR_OK")

	local port = tonumber(spacenet.getenv("orphan_port"))
	local lid = socket.listen("127.0.0.1", port)
	socket.start(lid, function() end)
	spacenet.error("ORPHAN_LISTENING")
	-- Exit without closing lid so the listener becomes orphaned.
	spacenet.exit()
end)
`)},
		"service/orphan_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	spacenet.newservice("orphan_owner")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("orphan_port", strconv.Itoa(port)),
		spacenet.WithStart("orphan_main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "BIND_NONZERO_ERR_OK")
	waitLog(t, logs, "ORPHAN_LISTENING")
	// Wait briefly for orphan_owner to finish exiting.
	time.Sleep(150 * time.Millisecond)

	// Dialing the orphaned listener should trigger undeliverable ACCEPT, close the
	// accepted child immediately, and retire the listener.
	conn, derr := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 2*time.Second)
	if derr == nil {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		var b [1]byte
		_, rerr := conn.Read(b[:])
		_ = conn.Close()
		if rerr == nil {
			t.Fatal("expected orphaned child connection to be closed")
		}
	}

	// Listener must now be retired, so another dial must fail.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c2, err2 := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 200*time.Millisecond)
		if err2 != nil {
			return
		}
		_ = c2.Close()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("orphaned listener remained open after undeliverable accept")
}

// TestUDPConnectCapturesPeerAtEnqueue verifies that calling udp_connect to switch
// destinations does not redirect datagrams that were already enqueued for the prior peer.
func TestUDPConnectCapturesPeerAtEnqueue(t *testing.T) {
	pcA, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pcA.Close()
	pcB, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pcB.Close()

	portA := pcA.LocalAddr().(*net.UDPAddr).Port
	portB := pcB.LocalAddr().(*net.UDPAddr).Port

	gotA := make(chan string, 16)
	gotB := make(chan string, 16)
	readLoop := func(pc net.PacketConn, ch chan string) {
		buf := make([]byte, 2048)
		for {
			n, _, rerr := pc.ReadFrom(buf)
			if rerr != nil {
				return
			}
			ch <- string(buf[:n])
		}
	}
	go readLoop(pcA, gotA)
	go readLoop(pcB, gotB)

	customFS := fstest.MapFS{
		"service/udp_cap.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

spacenet.start(function()
	local portA = tonumber(spacenet.getenv("udp_port_a"))
	local portB = tonumber(spacenet.getenv("udp_port_b"))
	local cli = socket.udp(function() end)
	socket.udp_connect(cli, "127.0.0.1", portA)
	for i = 1, 5 do
		socket.write(cli, "FOR_A_" .. i)
	end
	-- Switch peer immediately while the above writes are still queued in writerLoop.
	socket.udp_connect(cli, "127.0.0.1", portB)
	for i = 1, 5 do
		socket.write(cli, "FOR_B_" .. i)
	end
	spacenet.sleep(20)
	socket.close(cli)
	spacenet.error("UDP_CAP_DONE")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("udp_port_a", strconv.Itoa(portA)),
		spacenet.WithEnv("udp_port_b", strconv.Itoa(portB)),
		spacenet.WithStart("udp_cap"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "UDP_CAP_DONE")

	drain := func(ch chan string, wantPrefix string, wantCount int) {
		t.Helper()
		seen := 0
		timeout := time.After(2 * time.Second)
		for seen < wantCount {
			select {
			case msg := <-ch:
				if !strings.HasPrefix(msg, wantPrefix) {
					t.Fatalf("misrouted datagram: got %q on peer expecting %q", msg, wantPrefix)
				}
				seen++
			case <-timeout:
				t.Fatalf("timed out waiting for %d datagrams with prefix %q (got %d)", wantCount, wantPrefix, seen)
			}
		}
	}
	drain(gotA, "FOR_A_", 5)
	drain(gotB, "FOR_B_", 5)
}

func TestBindStdinRegularFile(t *testing.T) {
	tmp, err := os.CreateTemp(t.TempDir(), "stdin-*.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tmp.WriteString("hello-stdin\nsecond-line\n"); err != nil {
		_ = tmp.Close()
		t.Fatal(err)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		_ = tmp.Close()
		t.Fatal(err)
	}
	origStdin := os.Stdin
	os.Stdin = tmp
	t.Cleanup(func() {
		os.Stdin = origStdin
		_ = tmp.Close()
	})

	customFS := fstest.MapFS{
		"service/stdin_file.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

spacenet.start(function()
	local id = socket.stdin()
	local l1 = socket.readline(id, "\n")
	local l2 = socket.readline(id, "\n")
	local l3 = socket.readline(id, "\n")
	assert(l1 == "hello-stdin", "unexpected l1: " .. tostring(l1))
	assert(l2 == "second-line", "unexpected l2: " .. tostring(l2))
	assert(l3 == false, "expected EOF after regular file, got: " .. tostring(l3))
	spacenet.error("STDIN_FILE_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("stdin_file"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "STDIN_FILE_OK")
}

// TestTCPHalfCloseReadPreservesWriteSide verifies that when a client sends a
// request and half-closes its write side (CloseWrite), socket.readall returns
// the full request and the server can still write its response before closing.
func TestTCPHalfCloseReadPreservesWriteSide(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()

	customFS := fstest.MapFS{
		"service/halfclose_srv.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

spacenet.start(function()
	local port = tonumber(spacenet.getenv("hc_port"))
	local lid = socket.listen("127.0.0.1", port)
	socket.start(lid, function(fd, addr)
		socket.start(fd)
		local req = socket.readall(fd)
		assert(req == "HALF_CLOSE_REQ", "unexpected req: " .. tostring(req))
		local ok = socket.write(fd, "HALF_CLOSE_RESP")
		assert(ok, "write after peer EOF must succeed")
		socket.close(fd)
		socket.close(lid)
		spacenet.error("HALFCLOSE_SRV_OK")
		spacenet.exit()
	end)
	spacenet.error("HALFCLOSE_READY")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("hc_port", strconv.Itoa(port)),
		spacenet.WithStart("halfclose_srv"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "HALFCLOSE_READY")

	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("HALF_CLOSE_REQ")); err != nil {
		t.Fatal(err)
	}
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read response after half-close: %v", err)
	}
	if string(resp) != "HALF_CLOSE_RESP" {
		t.Fatalf("unexpected response %q", string(resp))
	}
	waitLog(t, logs, "HALFCLOSE_SRV_OK")
}

// TestUDPConnectTransfersOwnershipToNewService verifies that when a UDP socket
// is abandoned by one service and passed to another service calling
// socket.udp_connect(id, host, port, cb), datagrams are delivered to the new owner.
func TestUDPConnectTransfersOwnershipToNewService(t *testing.T) {
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	echoPort := pc.LocalAddr().(*net.UDPAddr).Port

	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := pc.ReadFrom(buf)
			if rerr != nil {
				return
			}
			_, _ = pc.WriteTo(append([]byte("ECHO:"), buf[:n]...), addr)
		}
	}()

	customFS := fstest.MapFS{
		"service/udp_handoff.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

local mode, idArg, portArg = ...
if mode == "receiver" then
	local id = tonumber(idArg)
	local port = tonumber(portArg)
	spacenet.start(function()
		local done = coroutine.running()
		socket.udp_connect(id, "127.0.0.1", port, function(str)
			assert(str == "ECHO:HANDOFF_PING", "unexpected udp reply: " .. tostring(str))
			spacenet.wakeup(done)
		end)
		socket.write(id, "HANDOFF_PING")
		spacenet.wait(done)
		socket.close(id)
		spacenet.error("UDP_HANDOFF_OK")
		spacenet.exit()
	end)
else
	spacenet.start(function()
		local port = tonumber(spacenet.getenv("udp_echo_port"))
		local id = socket.udp(function()
			error("old owner should not receive datagram after handoff")
		end)
		socket.abandon(id)
		spacenet.newservice("udp_handoff", "receiver", id, port)
		spacenet.exit()
	end)
end
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("udp_echo_port", strconv.Itoa(echoPort)),
		spacenet.WithStart("udp_handoff"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "UDP_HANDOFF_OK")
}

// TestBindStdinCloseReopenPipe verifies that closing a bound stdin socket stops
// its reader without consuming input intended for a subsequently reopened socket.stdin().
func TestBindStdinCloseReopenPipe(t *testing.T) {
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	origStdin := os.Stdin
	os.Stdin = pr
	t.Cleanup(func() {
		os.Stdin = origStdin
		_ = pw.Close()
		_ = pr.Close()
	})

	customFS := fstest.MapFS{
		"service/stdin_reopen.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

spacenet.start(function()
	local id1 = socket.stdin()
	socket.close(id1)
	local id2 = socket.stdin()
	spacenet.error("STDIN_REOPEN_READY")
	local line = socket.readline(id2, "\n")
	assert(line == "for-second-stdin", "unexpected line: " .. tostring(line))
	socket.close(id2)
	spacenet.error("STDIN_REOPEN_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("stdin_reopen"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "STDIN_REOPEN_READY")
	if _, err := pw.WriteString("for-second-stdin\n"); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "STDIN_REOPEN_OK")
}

// TestSocketParityHardening verifies Skynet socket_server.c/lua-socket.c edge cases:
// - start(invalid_id) emits SOCKET_ERR instead of hanging
// - write on listen socket returns false without breaking listener
// - close() with pending writes emits SOCKET_CLOSE immediately while draining writes
// - negative size checks on socketdriver.push/pop and netpack.pack/tostring
// - netstat LISTEN sock includes :port
// - udp_address rejects invalid protocol byte
// - numeric write payload coerced to string
func TestSocketParityHardening(t *testing.T) {
	// Slow TCP receiver for graceful-close drain verification.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	slowPort := ln.Addr().(*net.TCPAddr).Port

	allowDrain := make(chan struct{})
	drainedBytes := make(chan int, 1)
	go func() {
		conn, aerr := ln.Accept()
		if aerr != nil {
			drainedBytes <- -1
			return
		}
		defer conn.Close()
		<-allowDrain
		n, _ := io.Copy(io.Discard, conn)
		drainedBytes <- int(n)
	}()

	customFS := fstest.MapFS{
		"service/sock_parity.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"
local driver = require "spacenet.socketdriver"
local netpack = require "spacenet.netpack"

spacenet.start(function()
	-- 1. start(invalid_id) must fail with SOCKET_ERR, not hang forever
	local okStart, errStart = socket.start(999999)
	assert(okStart == nil and errStart == "invalid socket", "unexpected start(invalid): " .. tostring(okStart) .. "," .. tostring(errStart))

	-- 2. LISTEN netstat sock includes :port, and write on listener returns false cleanly
	local lid, ip, port = socket.listen("127.0.0.1", 0)
	local foundSock
	for _, item in ipairs(socket.netstat()) do
		if item.id == lid then
			foundSock = item.sock
		end
	end
	assert(foundSock == ip .. ":" .. port, "expected LISTEN sock host:port, got: " .. tostring(foundSock))
	assert(socket.write(lid, "bad") == false, "write on listen socket must return false")
	local accepted = 0
	local gotNumPayload
	local acceptDone = coroutine.running()
	socket.start(lid, function(cfd)
		accepted = accepted + 1
		socket.start(cfd)
		gotNumPayload = socket.readline(cfd, "\n")
		socket.close(cfd)
		spacenet.wakeup(acceptDone)
	end)
	-- Numeric payload coercion via socket.write (Lua 5.5 integer & float formatting)
	local c1 = assert(socket.open("127.0.0.1", port))
	assert(socket.write(c1, {12345, ":", 1.0, "\n"}))
	spacenet.wait(acceptDone)
	assert(accepted == 1 and gotNumPayload == "12345:1.0", "listener broken or numeric write failed: " .. tostring(gotNumPayload))
	socket.close(c1)
	socket.close(lid)

	-- 3. Negative size validation on buffer and netpack (no panic)
	local sb = driver.buffer()
	local pool = {}
	local p, sz = driver.str2p("abcd")
	local okNegPush = pcall(driver.push, sb, pool, p, -1)
	assert(not okNegPush, "push with negative size must fail")
	driver.drop(p, sz)
	local okNegPop = pcall(driver.pop, sb, pool, -5)
	assert(not okNegPop, "pop with negative size must fail")
	local p2, sz2 = driver.str2p("abcd")
	local okNegPack = pcall(netpack.pack, p2, -1)
	assert(not okNegPack, "netpack.pack with negative size must fail")
	local okNegToStr = pcall(netpack.tostring, p2, -1)
	assert(not okNegToStr, "netpack.tostring with negative size must fail")
	driver.drop(p2, sz2)

	-- 4. udp_address rejects invalid protocol tag; listen backlog, udp_listen(0), udp_send invalid addr
	local okBadUDP = pcall(driver.udp_address, "\x99\x00\x50\x7f\x00\x00\x01")
	assert(not okBadUDP, "udp_address must reject unknown protocol byte")
	for _, badBacklog in ipairs({ "x", false, 2.5 }) do
		assert(not pcall(driver.listen, "127.0.0.1", 0, badBacklog), "listen must reject backlog " .. tostring(badBacklog))
	end
	for _, goodBacklog in ipairs({ 10, "8" }) do
		local blid = assert(driver.listen("127.0.0.1", 0, goodBacklog))
		driver.close(blid)
	end
	assert(not pcall(driver.udp_listen, "127.0.0.1", 0), "udp_listen port 0 must fail")
	local ufd = assert(driver.udp("127.0.0.1", 0))
	assert(driver.udp_send(ufd, "bad-addr", "hi") == false, "udp_send invalid addr must return false")
	local up, usz = driver.str2p("msg")
	assert(driver.udp_send(ufd, "bad-addr", up, usz) == false, "udp_send invalid addr with MsgBuf must return false")
	assert(not pcall(driver.drop, up, usz), "udp_send invalid addr must release MsgBuf")
	driver.close(ufd)

	-- 5. close() with large pending write returns SOCKET_CLOSE immediately while draining
	local slowPort = tonumber(spacenet.getenv("slow_port"))
	local sc = assert(socket.open("127.0.0.1", slowPort))
	local big = string.rep("Z", 512 * 1024)
	for i = 1, 8 do
		assert(socket.write(sc, big))
	end
	socket.close(sc)
	spacenet.error("CLOSE_RETURNED_IMMEDIATELY")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("slow_port", strconv.Itoa(slowPort)),
		spacenet.WithStart("sock_parity"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	// socket.close(sc) MUST return BEFORE we release allowDrain!
	waitLog(t, logs, "CLOSE_RETURNED_IMMEDIATELY")
	close(allowDrain)
	select {
	case got := <-drainedBytes:
		const want = 8 * 512 * 1024
		if got != want {
			t.Fatalf("expected peer to receive %d drained bytes after close(), got %d", want, got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for graceful close write drain")
	}
}

func TestUpstreamTestSocket(t *testing.T) {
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
				spacenet.WithContrib(socket.New()),
				spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
				spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
				spacenet.WithEnv("preload", "./skynet_alias.lua"),
				spacenet.WithStart("testsocket"),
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
				if strings.Contains(stdout.String(), "Listen socket :\t127.0.0.1\t8001") {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if !strings.Contains(stdout.String(), "Listen socket :\t127.0.0.1\t8001") {
				t.Fatalf("testsocket did not listen on 127.0.0.1:8001\nstdout:\n%s\nlogs:\n%s", stdout.String(), logs.String())
			}

			conn, err := net.DialTimeout("tcp", "127.0.0.1:8001", 3*time.Second)
			if err != nil {
				t.Fatalf("dial testsocket failed: %v", err)
			}
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			br := bufio.NewReader(conn)
			banner, err := br.ReadString('\n')
			if err != nil || banner != "Hello Skynet\n" {
				_ = conn.Close()
				t.Fatalf("unexpected testsocket banner %q err=%v", banner, err)
			}
			if _, err := conn.Write([]byte("echo-line\n")); err != nil {
				_ = conn.Close()
				t.Fatal(err)
			}
			echoed, err := br.ReadString('\n')
			if err != nil || echoed != "echo-line\n" {
				_ = conn.Close()
				t.Fatalf("unexpected testsocket echo %q err=%v", echoed, err)
			}
			_ = conn.Close()

			// Wait for the spawned testsocket agent instance to log both the connection and its own exit.
			agentDone := func() bool {
				out := logs.String()
				var agentHandle string
				for _, line := range strings.Split(out, "\n") {
					line = strings.TrimSuffix(line, "\r")
					if h, _, ok := strings.Cut(line, " LAUNCH snlua testsocket agent "); ok && h != "" {
						agentHandle = h
						break
					}
				}
				if agentHandle == "" || !strings.Contains(stdout.String(), "connect from ") {
					return false
				}
				wantKill := agentHandle + " KILL self"
				for _, line := range strings.Split(out, "\n") {
					if strings.TrimSuffix(line, "\r") == wantKill {
						return true
					}
				}
				return false
			}
			agentDeadline := time.Now().Add(5 * time.Second)
			for !agentDone() && time.Now().Before(agentDeadline) {
				time.Sleep(15 * time.Millisecond)
			}
			if !agentDone() {
				t.Fatalf("testsocket agent did not connect and exit cleanly:\nstdout:\n%s\nlogs:\n%s", stdout.String(), logs.String())
			}
			if strings.Contains(logs.String(), "lua call [") || strings.Contains(logs.String(), "launch error") {
				t.Fatalf("testsocket errored:\n%s", logs.String())
			}
		})
	}
}

func TestUpstreamTestUDP(t *testing.T) {
	// Probe IPv6 loopback availability; testudp.lua binds both 127.0.0.1:8765 and [::1]:8766.
	hasIPv6 := false
	if pc, err := net.ListenPacket("udp6", "[::1]:0"); err == nil {
		hasIPv6 = true
		_ = pc.Close()
	}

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
				spacenet.WithContrib(socket.New()),
				spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
				spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
				spacenet.WithEnv("preload", "./skynet_alias.lua"),
				spacenet.WithStart("testudp"),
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
				v4OK := strings.Contains(out, "client v4 recv\tOK hello 20")
				v6OK := !hasIPv6 || strings.Contains(out, "client recv v6 response str:OK hello 20")
				if v4OK && v6OK {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			out := stdout.String()
			if !strings.Contains(out, "server v4 recv\thello 1") || !strings.Contains(out, "client v4 recv\tOK hello 20") {
				t.Fatalf("missing IPv4 UDP traffic in testudp:\nstdout:\n%s\nlogs:\n%s", out, logs.String())
			}
			if hasIPv6 {
				if !strings.Contains(out, "server_v6 recv str:hello 1") || !strings.Contains(out, "client recv v6 response str:OK hello 20") {
					t.Fatalf("missing IPv6 UDP traffic in testudp:\nstdout:\n%s\nlogs:\n%s", out, logs.String())
				}
				if strings.Contains(logs.String(), "lua call [") || strings.Contains(logs.String(), "launch error") {
					t.Fatalf("testudp errored:\n%s", logs.String())
				}
			}
			// Explicitly close before next subtest rebinds 8765/8766.
			_ = node.Close()
		})
	}
}

// TestUpstreamTestDNSOnline runs unmodified third_party/skynet/test/testdns.lua
// (which queries external internet domains github.com/stackoverflow.com/lua.com)
// when SPACENET_ONLINE_TESTS=1 is explicitly set.
func TestUpstreamTestDNSOnline(t *testing.T) {
	if os.Getenv("SPACENET_ONLINE_TESTS") == "" {
		t.Skip("set SPACENET_ONLINE_TESTS=1 to run upstream testdns.lua against external internet DNS")
	}
	logs := &syncBuf{}
	stdout := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithOutput(stdout),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
		spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
		spacenet.WithEnv("preload", "./skynet_alias.lua"),
		spacenet.WithStart("testdns"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		out := stdout.String()
		if strings.Contains(out, "github.com\t") && strings.Contains(out, "stackoverflow.com\t") && strings.Contains(out, "lua.com\t") {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for testdns.lua\nstdout:\n%s\nlogs:\n%s", stdout.String(), logs.String())
}

// TestNetpackToStringTokenGuards verifies netpack.tostring rejects debug.upvalueid,
// already-freed buffers, and oversized lengths, while accepting nil/valid buffers
// and freeing valid message tokens on success.
func TestNetpackToStringTokenGuards(t *testing.T) {
	customFS := fstest.MapFS{
		"service/np_guard.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local np = require "spacenet.netpack"
local sd = require "spacenet.socketdriver"

spacenet.start(function()
	local v = 1
	local uv = debug.upvalueid(function() return v end, 1)
	assert(not pcall(np.tostring, uv, 1), "netpack.tostring must reject debug.upvalueid")

	assert(np.tostring(nil, 0) == "", "netpack.tostring(nil, 0) should return empty string")

	local tok, sz = sd.str2p("hello")
	assert(not pcall(np.tostring, tok, sz + 10), "netpack.tostring must reject oversized sz")
	-- Oversized rejection must not have freed tok.
	assert(np.tostring(tok, sz) == "hello", "valid netpack.tostring failed")
	-- Consumed token must now be rejected.
	assert(not pcall(np.tostring, tok, sz), "netpack.tostring must reject freed token")

	-- netpack.pack must reject oversized, stale, and debug.upvalueid tokens (no silent empty 2B pack).
	local pt, psz = sd.str2p("abc")
	assert(not pcall(np.pack, pt, psz + 1), "netpack.pack must reject oversized sz")
	local pk, pksz = np.pack(pt, psz)
	assert(np.tostring(pk, pksz):sub(3) == "abc")
	assert(not pcall(sd.drop, pt, psz + 1), "sd.drop must reject oversized sz without freeing")
	sd.drop(pt, psz)
	assert(not pcall(sd.drop, pt, psz), "sd.drop must reject stale token")
	assert(not pcall(np.pack, pt, psz), "netpack.pack must reject stale token")
	assert(not pcall(np.pack, uv, 1), "netpack.pack must reject debug.upvalueid")

	-- Null lightuserdata (and nil) with non-zero length rejected by netpack.tostring & sd.send.
	local sb, spool = sd.buffer(), {}
	for _ = 1, 16 do sd.push(sb, spool, sd.str2p("k")) end
	local zeroPtr = spool[1]
	assert(sd.readall(sb, spool) == string.rep("k", 16))
	assert(np.tostring(zeroPtr, 0) == "", "netpack.tostring(null, 0) should return empty string")
	assert(not pcall(np.tostring, zeroPtr, 1), "netpack.tostring(null, 1) must fail")
	assert(not pcall(np.tostring, nil, 1), "netpack.tostring(nil, 1) must fail")
	assert(not pcall(sd.send, -1, zeroPtr, 1), "socketdriver.send(-1, null, 1) must fail")
	local okZ0, retZ0 = pcall(sd.send, -1, zeroPtr, 0)
	assert(okZ0 and retZ0 == false, "socketdriver.send(-1, null, 0) should report closed fd false")

	-- Two-pass socketdriver.send table traversal on closed fd (-1).
	local function sendProbe(changed)
		local seen = {}
		local tbl = setmetatable({}, {
			__index = function(_, i)
				seen[#seen + 1] = i
				if i == 1 then
					if changed and #seen > 2 then return "longer" else return "xy" end
				end
			end,
		})
		local ok, ret = pcall(sd.send, -1, tbl)
		return ok, ret, table.concat(seen, ",")
	end
	local ok1, ret1, s1 = sendProbe(false)
	assert(ok1 and ret1 == false and s1 == "1,2,1,2", "stable send mismatch: " .. tostring(ok1) .. "," .. tostring(ret1) .. "," .. s1)
	local ok2, ret2, s2 = sendProbe(true)
	assert(not ok2 and ret2 == "Invalid strings table" and s2 == "1,2,1", "mutated send mismatch: " .. tostring(ok2) .. "," .. tostring(ret2) .. "," .. s2)

	spacenet.error("NP_GUARD_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("np_guard"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "NP_GUARD_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("np_guard errored:\n%s", logs.String())
	}
}
