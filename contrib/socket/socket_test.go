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

func requireJIT(t *testing.T) {
	t.Helper()
	s, err := moelua.New(moelua.WithJIT())
	if err != nil {
		t.Fatalf("moelua.New(WithJIT): %v", err)
	}
	ok := s.JITEnabled()
	s.Close()
	if !ok {
		t.Skip("JIT disabled or unsupported in this build")
	}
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

func waitLogTimeout(t *testing.T, buf *syncBuf, substr string, timeout time.Duration) {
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

func waitLog(t *testing.T, buf *syncBuf, substr string) {
	t.Helper()
	waitLogTimeout(t, buf, substr, 8*time.Second)
}

func startSocketNodeWithContrib(t *testing.T, startSvc string, fsys fs.FS, sockContrib spacenet.Option, extra ...spacenet.Option) (*spacenet.Node, *syncBuf) {
	t.Helper()
	logs := &syncBuf{}
	opts := []spacenet.Option{
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		sockContrib,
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

func startSocketNode(t *testing.T, startSvc string, fsys fs.FS, extra ...spacenet.Option) (*spacenet.Node, *syncBuf) {
	t.Helper()
	return startSocketNodeWithContrib(t, startSvc, fsys, spacenet.WithContrib(socket.New()), extra...)
}

func startUpstreamSocketNode(t *testing.T, startSvc string, threads int, jit bool) (*spacenet.Node, *syncBuf, *syncBuf) {
	t.Helper()
	logs := &syncBuf{}
	stdout := &syncBuf{}
	opts := []spacenet.Option{
		spacenet.WithThreads(threads),
		spacenet.WithLogOutput(logs),
		spacenet.WithOutput(stdout),
		spacenet.WithContrib(socket.New()),
		spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
		spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
		spacenet.WithEnv("preload", "./skynet_alias.lua"),
		spacenet.WithStart(startSvc),
	}
	if jit {
		opts = append(opts, spacenet.WithJIT())
	}
	node, err := spacenet.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	return node, logs, stdout
}

// withTempStdin swaps os.Stdin for f and registers cleanup BEFORE any node
// started afterwards so node.Close() always runs before os.Stdin is restored.
func withTempStdin(t *testing.T, f *os.File, closers ...io.Closer) {
	t.Helper()
	origStdin := os.Stdin
	os.Stdin = f
	t.Cleanup(func() {
		os.Stdin = origStdin
		for _, c := range closers {
			_ = c.Close()
		}
	})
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

	_, logs := startSocketNode(t, "sock_suite", customFS, spacenet.WithThreads(4))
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

	_, logs := startSocketNode(t, "dns_test", customFS, spacenet.WithEnv("mock_dns_port", strconv.Itoa(dnsPort)))
	waitLog(t, logs, "DNS_OK")
}

// TestGateClientResetReclaimsSlots opens the embedded gate service (gateserver.lua)
// and verifies that TCP reset errors preserve the socket entry long enough for
// gateserver's ERROR -> socketdriver.shutdown(fd) to emit CLOSE and decrement client_number.
func TestGateClientResetReclaimsSlots(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gatePort := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()

	customFS := fstest.MapFS{
		"service/reset_main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	local gate = spacenet.newservice("gate")
	local opens, closes = 0, 0
	spacenet.dispatch("lua", function(_, _, cmd, subcmd, fd)
		if cmd == "socket" then
			if subcmd == "open" then
				opens = opens + 1
				spacenet.call(gate, "lua", "accept", fd)
				spacenet.error("GATE_CONN_" .. opens)
			elseif subcmd == "close" then
				closes = closes + 1
				spacenet.error("GATE_DISC_" .. closes)
			elseif subcmd == "error" then
				spacenet.error("GATE_ERR:" .. tostring(fd))
			end
		end
	end)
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

	_, logs := startSocketNode(t, "reset_main", customFS,
		spacenet.WithThreads(4),
		spacenet.WithEnv("gate_port", strconv.Itoa(gatePort)),
	)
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

	_, logs := startSocketNode(t, "warn_test", customFS, spacenet.WithEnv("warn_port", strconv.Itoa(port)))
	waitLog(t, logs, "WARN_ENQUEUED")
	close(holdRead)
	waitLog(t, logs, "WARN_RECOVERY_OK")
}

// TestOrphanListenerRetired verifies that when a listener's owning actor exits,
// a subsequent accept closes the child and retires the orphaned listener.
func TestOrphanListenerRetired(t *testing.T) {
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

spacenet.start(function()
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

	_, logs := startSocketNode(t, "orphan_main", customFS, spacenet.WithEnv("orphan_port", strconv.Itoa(port)))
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

	_, logs := startSocketNode(t, "udp_cap", customFS,
		spacenet.WithEnv("udp_port_a", strconv.Itoa(portA)),
		spacenet.WithEnv("udp_port_b", strconv.Itoa(portB)),
	)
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
	withTempStdin(t, tmp, tmp)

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

	_, logs := startSocketNode(t, "stdin_file", customFS)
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

	_, logs := startSocketNode(t, "halfclose_srv", customFS, spacenet.WithEnv("hc_port", strconv.Itoa(port)))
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

	_, logs := startSocketNode(t, "udp_handoff", customFS, spacenet.WithEnv("udp_echo_port", strconv.Itoa(echoPort)))
	waitLog(t, logs, "UDP_HANDOFF_OK")
}

// TestBindStdinCloseReopenPipe verifies that closing a bound stdin socket stops
// its reader without consuming input intended for a subsequently reopened socket.stdin().
func TestBindStdinCloseReopenPipe(t *testing.T) {
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	withTempStdin(t, pr, pw, pr)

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

	_, logs := startSocketNode(t, "stdin_reopen", customFS)
	waitLog(t, logs, "STDIN_REOPEN_READY")
	if _, err := pw.WriteString("for-second-stdin\n"); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "STDIN_REOPEN_OK")
}

// TestSocketListenerBoundsUDPAndGracefulDrain verifies socket_server.c / lua-socket.c
// validation and lifecycle behavior across listeners, UDP arguments, bind(nonzero),
// numeric write coercion, and non-blocking graceful close write drain.
func TestSocketListenerBoundsUDPAndGracefulDrain(t *testing.T) {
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
		"service/sock_bounds.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"
local driver = require "spacenet.socketdriver"

spacenet.start(function()
	-- 1. bind(nonzero) and start(invalid_id) fail cleanly without hanging.
	assert(not pcall(driver.bind, 99), "expected bind(99) to fail")
	local okStart, errStart = socket.start(999999)
	assert(okStart == nil and errStart == "invalid socket", "unexpected start(invalid): " .. tostring(okStart) .. "," .. tostring(errStart))

	-- 2. LISTEN netstat sock includes :port, write on listener returns false, numeric write coerces to Lua 5.5 string.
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
	local c1 = assert(socket.open("127.0.0.1", port))
	assert(socket.write(c1, {12345, ":", 1.0, "\n"}))
	spacenet.wait(acceptDone)
	assert(accepted == 1 and gotNumPayload == "12345:1.0", "listener broken or numeric write failed: " .. tostring(gotNumPayload))
	socket.close(c1)
	socket.close(lid)

	-- 3. UDP argument validation and listen backlog checks.
	assert(not pcall(driver.udp_address, "\x99\x00\x50\x7f\x00\x00\x01"), "udp_address must reject unknown protocol byte")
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

	-- 4. close() with large pending write returns SOCKET_CLOSE immediately while draining.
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

	_, logs := startSocketNode(t, "sock_bounds", customFS,
		spacenet.WithThreads(4),
		spacenet.WithEnv("slow_port", strconv.Itoa(slowPort)),
	)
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
		t.Run(mode.name, func(t *testing.T) {
			if mode.jit {
				requireJIT(t)
			}
			_, logs, stdout := startUpstreamSocketNode(t, "testsocket", 4, mode.jit)

			waitLog(t, stdout, "Listen socket :\t127.0.0.1\t8001")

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
		t.Run(mode.name, func(t *testing.T) {
			if mode.jit {
				requireJIT(t)
			}
			_, logs, stdout := startUpstreamSocketNode(t, "testudp", 4, mode.jit)

			udpComplete := func(out string) bool {
				v4OK := strings.Contains(out, "server v4 recv\thello 1") && strings.Contains(out, "client v4 recv\tOK hello 20")
				v6OK := !hasIPv6 || (strings.Contains(out, "server_v6 recv str:hello 1") && strings.Contains(out, "client recv v6 response str:OK hello 20"))
				return v4OK && v6OK
			}
			deadline := time.Now().Add(8 * time.Second)
			for !udpComplete(stdout.String()) && time.Now().Before(deadline) {
				time.Sleep(15 * time.Millisecond)
			}
			out := stdout.String()
			if !udpComplete(out) {
				t.Fatalf("incomplete UDP traffic in testudp (hasIPv6=%v):\nstdout:\n%s\nlogs:\n%s", hasIPv6, out, logs.String())
			}
			if strings.Contains(logs.String(), "lua call [") || strings.Contains(logs.String(), "launch error") {
				t.Fatalf("testudp errored:\n%s", logs.String())
			}
		})
	}
}

func TestUpstreamTestSocketClose(t *testing.T) {
	_, logs, stdout := startUpstreamSocketNode(t, "testsocketclose", 2, false)
	waitLogTimeout(t, stdout, "PASS: close a socket from two coroutines", 15*time.Second)
	if strings.Contains(logs.String(), "lua call [") || strings.Contains(logs.String(), "launch error") {
		t.Fatalf("testsocketclose errored:\n%s", logs.String())
	}
}

// TestUpstreamTestDNSOnline runs unmodified third_party/skynet/test/testdns.lua
// (which queries external internet domains github.com/stackoverflow.com/lua.com)
// when SPACENET_ONLINE_TESTS=1 is explicitly set.
func TestUpstreamTestDNSOnline(t *testing.T) {
	if os.Getenv("SPACENET_ONLINE_TESTS") == "" {
		t.Skip("set SPACENET_ONLINE_TESTS=1 to run upstream testdns.lua against external internet DNS")
	}
	_, logs, stdout := startUpstreamSocketNode(t, "testdns", 2, false)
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

// TestNetpackAndSocketDriverTokenGuards verifies netpack and socketdriver token
// ownership, negative/oversized bounds, null/nil guards, and two-pass send table
// traversal (including real TCP payload delivery for metamethod tables).
func TestNetpackAndSocketDriverTokenGuards(t *testing.T) {
	// Real loopback TCP receiver to verify exact bytes sent from a two-pass __index table.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	recvCh := make(chan string, 1)
	go func() {
		conn, aerr := ln.Accept()
		if aerr != nil {
			recvCh <- ""
			return
		}
		defer conn.Close()
		data, _ := io.ReadAll(conn)
		recvCh <- string(data)
	}()
	recvPort := ln.Addr().(*net.TCPAddr).Port

	customFS := fstest.MapFS{
		"service/token_guard.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"
local np = require "spacenet.netpack"
local sd = require "spacenet.socketdriver"

spacenet.start(function()
	local v = 1
	local uv = debug.upvalueid(function() return v end, 1)

	-- 1. netpack framing content/length + bad lengths (negative, oversized), stale, nil/null, upvalueid.
	local frameMsg, frameSz = np.pack("hello-frame")
	local rawFrame = np.tostring(frameMsg, frameSz)
	assert(#rawFrame == 2 + #"hello-frame" and rawFrame:sub(3) == "hello-frame", "netpack framing mismatch")

	assert(not pcall(np.tostring, uv, 1), "netpack.tostring must reject debug.upvalueid")
	assert(np.tostring(nil, 0) == "", "netpack.tostring(nil, 0) should return empty string")
	assert(not pcall(np.tostring, nil, 1), "netpack.tostring(nil, 1) must fail")

	local tok, sz = sd.str2p("hello")
	for _, badSz in ipairs({ -1, sz + 10 }) do
		assert(not pcall(np.tostring, tok, badSz), "netpack.tostring must reject bad sz " .. tostring(badSz))
	end
	assert(np.tostring(tok, sz) == "hello", "valid netpack.tostring failed after rejected bad sizes")
	assert(not pcall(np.tostring, tok, sz), "netpack.tostring must reject freed token")

	local pt, psz = sd.str2p("abc")
	for _, badSz in ipairs({ -1, psz + 1 }) do
		assert(not pcall(np.pack, pt, badSz), "netpack.pack must reject bad sz " .. tostring(badSz))
	end
	local pk, pksz = np.pack(pt, psz)
	assert(np.tostring(pk, pksz):sub(3) == "abc")
	assert(not pcall(sd.drop, pt, psz + 1), "sd.drop must reject oversized sz without freeing")
	sd.drop(pt, psz)
	assert(not pcall(sd.drop, pt, psz), "sd.drop must reject stale token")
	assert(not pcall(np.pack, pt, psz), "netpack.pack must reject stale token")
	assert(not pcall(np.pack, uv, 1), "netpack.pack must reject debug.upvalueid")

	-- 2. socketdriver buffer negative size checks + null lightuserdata guards.
	local sb, spool = sd.buffer(), {}
	local bp, bsz = sd.str2p("abcd")
	assert(not pcall(sd.push, sb, spool, bp, -1), "push with negative size must fail")
	sd.drop(bp, bsz)
	assert(not pcall(sd.pop, sb, spool, -5), "pop with negative size must fail")

	for _ = 1, 16 do sd.push(sb, spool, sd.str2p("k")) end
	local zeroPtr = spool[1]
	assert(sd.readall(sb, spool) == string.rep("k", 16))
	assert(np.tostring(zeroPtr, 0) == "", "netpack.tostring(null, 0) should return empty string")
	assert(not pcall(np.tostring, zeroPtr, 1), "netpack.tostring(null, 1) must fail")
	assert(not pcall(sd.send, -1, zeroPtr, 1), "socketdriver.send(-1, null, 1) must fail")
	local okZ0, retZ0 = pcall(sd.send, -1, zeroPtr, 0)
	assert(okZ0 and retZ0 == false, "socketdriver.send(-1, null, 0) should report closed fd false")

	-- 3. Two-pass socketdriver.send table traversal:
	--    (a) real TCP socket delivers exact "xy" payload from __index metamethod
	--    (b) closed fd (-1) still runs two-pass extraction before returning false
	--    (c) mutated table between passes errors with "Invalid strings table"
	local function makeSendTable(changed)
		local seen = {}
		local tbl = setmetatable({}, {
			__index = function(_, i)
				seen[#seen + 1] = i
				if i == 1 then
					if changed and #seen > 2 then return "longer" else return "xy" end
				end
			end,
		})
		return tbl, seen
	end

	local recvPort = tonumber(spacenet.getenv("recv_port"))
	local liveFd = assert(socket.open("127.0.0.1", recvPort))
	local liveTbl, liveSeen = makeSendTable(false)
	assert(sd.send(liveFd, liveTbl) == true, "live two-pass send failed")
	assert(table.concat(liveSeen, ",") == "1,2,1,2", "live two-pass order mismatch: " .. table.concat(liveSeen, ","))
	socket.close(liveFd)

	local closedTbl, closedSeen = makeSendTable(false)
	local ok1, ret1 = pcall(sd.send, -1, closedTbl)
	assert(ok1 and ret1 == false and table.concat(closedSeen, ",") == "1,2,1,2",
		"stable closed send mismatch: " .. tostring(ok1) .. "," .. tostring(ret1) .. "," .. table.concat(closedSeen, ","))

	local mutTbl, mutSeen = makeSendTable(true)
	local ok2, ret2 = pcall(sd.send, -1, mutTbl)
	assert(not ok2 and ret2 == "Invalid strings table" and table.concat(mutSeen, ",") == "1,2,1",
		"mutated send mismatch: " .. tostring(ok2) .. "," .. tostring(ret2) .. "," .. table.concat(mutSeen, ","))

	spacenet.error("TOKEN_GUARD_OK")
	spacenet.exit()
end)
`)},
	}

	_, logs := startSocketNode(t, "token_guard", customFS, spacenet.WithEnv("recv_port", strconv.Itoa(recvPort)))
	waitLog(t, logs, "TOKEN_GUARD_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("token_guard errored:\n%s", logs.String())
	}
	select {
	case got := <-recvCh:
		if got != "xy" {
			t.Fatalf("real receiver got %q from two-pass __index send table, want \"xy\"", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for real receiver payload from two-pass __index send table")
	}
}
