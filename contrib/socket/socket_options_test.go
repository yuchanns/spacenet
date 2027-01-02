package socket_test

import (
	"bytes"
	"fmt"
	"io"
	"net"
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

	_, logs := startSocketNodeWithContrib(t, "socket_opts_test", customFS,
		spacenet.WithContrib(socketContrib.New(
			socketContrib.WithReadIdleTimeout(150*time.Millisecond),
			socketContrib.WithWriteTimeout(2*time.Second),
			socketContrib.WithMaxWriteQueueBytes(4096),
		)),
		spacenet.WithEnv("stall_port", strings.Split(stallAddr.String(), ":")[1]),
		spacenet.WithEnv("burst_port", strings.Split(burstAddr.String(), ":")[1]),
	)
	waitLogTimeout(t, logs, "SOCKET_OPTS_OK", 10*time.Second)

	var want bytes.Buffer
	for i := 1; i <= 100; i++ {
		fmt.Fprintf(&want, "%04d|", i)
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
