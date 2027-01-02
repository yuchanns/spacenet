package socket_test

import (
	"bytes"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
	socketContrib "github.com/yuchanns/spacenet/contrib/socket"
)

func TestSocketHardeningOptionsAndCoalescedWrites(t *testing.T) {
	// 1. Read idle timeout triggers SocketTypeError on stalled peer, and coalesced burst writes arrive in order.
	srvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer srvLn.Close()

	burstCh := make(chan []byte, 1)
	go func() {
		// Conn 1: stalls without sending anything so client read idle timeout fires.
		c1, err := srvLn.Accept()
		if err == nil {
			defer c1.Close()
			_, _ = io.Copy(io.Discard, c1)
		}
	}()

	burstLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer burstLn.Close()
	go func() {
		c2, err := burstLn.Accept()
		if err != nil {
			return
		}
		defer c2.Close()
		data, _ := io.ReadAll(c2)
		burstCh <- data
	}()

	stallAddr := srvLn.Addr().(*net.TCPAddr)
	burstAddr := burstLn.Addr().(*net.TCPAddr)

	customFS := fstest.MapFS{
		"service/socket_opts_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local socket = require "spacenet.socket"

spacenet.start(function()
	-- 1. Read idle timeout closes stalled connection cleanly.
	local stall_port = tonumber(spacenet.getenv("stall_port"))
	local fd1 = assert(socket.open("127.0.0.1", stall_port))
	local data, err = socket.read(fd1, 4)
	assert(data == false, "expected idle timeout error, got: " .. tostring(data))
	socket.close(fd1)

	-- 2. Coalesced burst writes arrive intact and in order, while exceeding maxWriteQueueBytes returns false.
	local burst_port = tonumber(spacenet.getenv("burst_port"))
	local fd2 = assert(socket.open("127.0.0.1", burst_port))
	for i = 1, 100 do
		assert(socket.write(fd2, string.format("%04d|", i)))
	end
	local okBig = socket.write(fd2, string.rep("Z", 8192))
	assert(okBig == false, "write exceeding maxWriteQueueBytes must return false")
	socket.close(fd2)

	spacenet.error("SOCKET_OPTS_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(socketContrib.New(
			socketContrib.WithReadIdleTimeout(150*time.Millisecond),
			socketContrib.WithWriteTimeout(2*time.Second),
			socketContrib.WithMaxWriteQueueBytes(4096),
		)),
		spacenet.WithFS(customFS),
		spacenet.WithEnv("stall_port", strings.Split(stallAddr.String(), ":")[1]),
		spacenet.WithEnv("burst_port", strings.Split(burstAddr.String(), ":")[1]),
		spacenet.WithStart("socket_opts_test"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(logs.String(), "SOCKET_OPTS_OK") {
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(logs.String(), "SOCKET_OPTS_OK") {
		t.Fatalf("timeout waiting for SOCKET_OPTS_OK\nlogs:\n%s", logs.String())
	}

	var want bytes.Buffer
	for i := 1; i <= 100; i++ {
		want.WriteString(strings.Repeat("0", 4-len(itoa(i))) + itoa(i) + "|")
	}
	select {
	case got := <-burstCh:
		if !bytes.Equal(got, want.Bytes()) {
			t.Fatalf("coalesced write mismatch: got len=%d want len=%d", len(got), want.Len())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for coalesced burst data")
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func TestUpstreamTestSocketClose(t *testing.T) {
	logs := &syncBuf{}
	stdout := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithOutput(stdout),
		spacenet.WithContrib(socketContrib.New()),
		spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
		spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
		spacenet.WithEnv("preload", "./skynet_alias.lua"),
		spacenet.WithStart("testsocketclose"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(stdout.String(), "PASS: close a socket from two coroutines") {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for testsocketclose\nstdout:\n%s\nlogs:\n%s", stdout.String(), logs.String())
}
