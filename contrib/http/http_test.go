package http_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	stdhttp "net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/coder/websocket"
	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	sphttp "github.com/yuchanns/spacenet/contrib/http"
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

type testPKI struct {
	caPEM     string
	serverCRT string
	serverKEY string
	clientCRT string
	clientKEY string
	caPool    *x509.CertPool
}

func generateTestPKI(t *testing.T) testPKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "spacenet-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))

	issue := func(serial int64, cn string, ext []x509.ExtKeyUsage, ips []net.IP, dns []string) (string, string) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  ext,
			IPAddresses:  ips,
			DNSNames:     dns,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		kDER, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
			string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kDER}))
	}

	sCRT, sKEY := issue(2, "127.0.0.1", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, []net.IP{net.ParseIP("127.0.0.1")}, []string{"localhost"})
	cCRT, cKEY := issue(3, "spacenet-client", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, nil, nil)

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(caPEM)) {
		t.Fatal("failed to add CA cert")
	}
	return testPKI{
		caPEM:     caPEM,
		serverCRT: sCRT,
		serverKEY: sKEY,
		clientCRT: cCRT,
		clientKEY: cKEY,
		caPool:    pool,
	}
}

func TestHTTPServerClientAndURL(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local http = require "spacenet.http"

spacenet.start(function()
	-- 1. URL helpers (net/url backed)
	local u = assert(http.url.parse("https://user:pw@[::1]:8443/a+b/c%20d?flag&a=1&a=2&eq=x=y#frag"))
	assert(u.scheme == "https" and u.hostname == "::1" and u.port == "8443")
	assert(u.path == "/a+b/c d", "unexpected path: " .. tostring(u.path))
	assert(u.fragment == "frag" and u.user == "user:pw")
	local q = assert(http.url.parse_query(u.query))
	assert(q.flag == "" and q.eq == "x=y" and type(q.a) == "table" and q.a[1] == "1" and q.a[2] == "2")
	assert(http.url.encode_query({ b = "2", a = { "1", "3" } }) == "a=1&a=3&b=2")
	local bad_u, bad_err = http.url.parse("http://127.0.0.1/%ZZ")
	assert(bad_u == nil and type(bad_err) == "string")
	assert(http.url.unescape("hello+world%21") == "hello world!")
	assert(http.url.path_unescape("a+b%20c") == "a+b c")

	-- 2. HTTP server with methods, headers, redirects, error sanitization, body limit
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/echo" then
			res:header("X-Method", req.method)
			res:header("X-Host", req.host)
			res:add_header("Set-Cookie", "a=1")
			res:add_header("Set-Cookie", "b=2")
			res:send(200, req.method .. ":" .. req.body .. ":" .. (req.query_params.k or ""))
		elseif req.path == "/a+b/space here" then
			return 201, "plus-ok", { ["X-Short"] = "yes" }
		elseif req.path == "/redir" then
			res:send(302, "", { Location = "/target" })
		elseif req.path == "/target" then
			return 200, "arrived"
		elseif req.path == "/slow" then
			spacenet.sleep(30)
			return 200, "slow-done"
		elseif req.path == "/boom" then
			error("SECRET_INTERNAL_TOKEN_999")
		else
			return 404, "missing"
		end
	end, {
		max_body_bytes = 64,
	}))
	local base = "http://" .. srv:addr()

	-- POST + custom headers + Host override + multi-value Set-Cookie
	local r1 = assert(http.post(base .. "/echo?k=v1", "payload", {
		headers = { Host = "custom.local", ["X-Test"] = "1" },
	}))
	assert(r1.status == 200 and r1.body == "POST:payload:v1", "r1: " .. tostring(r1.body))
	assert(r1.headers["x-method"] == "POST" and r1.headers["x-host"] == "custom.local")
	assert(type(r1.headers["set-cookie"]) == "table" and #r1.headers["set-cookie"] == 2)

	-- PUT / PATCH / DELETE / HEAD
	assert(assert(http.put(base .. "/echo", "u")).body == "PUT:u:")
	assert(assert(http.patch(base .. "/echo", "p")).body == "PATCH:p:")
	assert(assert(http.delete(base .. "/echo")).body == "DELETE::")
	local rh = assert(http.head(base .. "/echo"))
	assert(rh.status == 200 and rh.body == "")

	-- '+' preserved in path + return shorthand
	local rp = assert(http.get(base .. "/a+b/space%20here"))
	assert(rp.status == 201 and rp.body == "plus-ok" and rp.headers["x-short"] == "yes")

	-- Redirects: default follow vs opt-out
	local rf = assert(http.get(base .. "/redir"))
	assert(rf.status == 200 and rf.body == "arrived")
	local rnf = assert(http.get(base .. "/redir", { follow_redirects = false }))
	assert(rnf.status == 302 and rnf.headers["location"] == "/target")

	-- Server max_body_bytes -> 413
	local r413 = assert(http.post(base .. "/echo", string.rep("x", 128)))
	assert(r413.status == 413, "expected 413, got " .. tostring(r413.status))

	-- Client max_body_bytes rejection
	local rbig, rbig_err = http.post(base .. "/echo", string.rep("a", 40), { max_body_bytes = 10 })
	assert(rbig == nil and rbig_err and rbig_err:find("max_body_bytes"), "expected client max_body_bytes err: " .. tostring(rbig_err))

	-- Client timeout_ms
	local rt, rt_err = http.get(base .. "/slow", { timeout_ms = 50 })
	assert(rt == nil and rt_err ~= nil, "expected timeout error")

	-- Error sanitization: Lua error must not leak internal secret to client
	local r500 = assert(http.get(base .. "/boom"))
	assert(r500.status == 500 and not r500.body:find("SECRET_INTERNAL_TOKEN_999"), "500 leaked error: " .. tostring(r500.body))

	assert(srv:close())
	spacenet.error("CORE_HTTP_ALL_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "CORE_HTTP_ALL_OK", 15*time.Second)
}

func TestHTTPSHTTP2MTLSAndH2C(t *testing.T) {
	pki := generateTestPKI(t)

	customFS := fstest.MapFS{
		"certs/ca.pem":     &fstest.MapFile{Data: []byte(pki.caPEM)},
		"certs/server.crt": &fstest.MapFile{Data: []byte(pki.serverCRT)},
		"certs/server.key": &fstest.MapFile{Data: []byte(pki.serverKEY)},
		"service/main.lua": &fstest.MapFile{Data: []byte(fmt.Sprintf(`
local spacenet = require "spacenet"
require "spacenet.manager"
local http = require "spacenet.http"

local CA_PEM = %q
local CLIENT_CRT = %q
local CLIENT_KEY = %q

spacenet.start(function()
	-- 1. HTTPS + HTTP/2 server loading certs from SpaceNet VFS
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		assert(req.tls == true)
		res:send(200, req.proto .. ":" .. req.path)
	end, {
		tls = { cert_file = "certs/server.crt", key_file = "certs/server.key" },
	}))
	local https_url = "https://" .. srv:addr()

	-- Default TLS verification MUST reject untrusted self-signed CA!
	local bad_resp, bad_err = http.get(https_url .. "/untrusted")
	assert(bad_resp == nil and bad_err ~= nil, "expected TLS verify failure without CA")

	-- Trusted via VFS ca_file -> succeeds with HTTP/2!
	local ok1 = assert(http.get(https_url .. "/vfs-ca", {
		tls = { ca_file = "certs/ca.pem" },
	}))
	assert(ok1.status == 200 and ok1.proto == "HTTP/2.0" and ok1.body == "HTTP/2.0:/vfs-ca",
		"unexpected h2 resp: " .. tostring(ok1.proto) .. " " .. tostring(ok1.body))

	-- Trusted via inline ca_pem
	local ok2 = assert(http.get(https_url .. "/pem-ca", {
		tls = { ca_pem = CA_PEM },
	}))
	assert(ok2.status == 200 and ok2.body == "HTTP/2.0:/pem-ca")

	-- Explicit insecure_skip_verify opt-in works
	local ok3 = assert(http.get(https_url .. "/skip", {
		tls = { insecure_skip_verify = true },
	}))
	assert(ok3.status == 200 and ok3.body == "HTTP/2.0:/skip")

	-- 2. mTLS server requiring verified client certificate
	local mtls_srv = assert(http.listen("127.0.0.1:0", function(req, res)
		return 200, "mtls-ok:" .. req.proto
	end, {
		tls = {
			cert_file = "certs/server.crt",
			key_file = "certs/server.key",
			client_ca_file = "certs/ca.pem",
			client_auth = "verify",
		},
	}))
	local mtls_url = "https://" .. mtls_srv:addr()

	local no_cert, no_cert_err = http.get(mtls_url .. "/deny", {
		tls = { ca_pem = CA_PEM },
	})
	assert(no_cert == nil and no_cert_err ~= nil, "expected mTLS rejection without client cert")

	local with_cert = assert(http.get(mtls_url .. "/allow", {
		tls = { ca_pem = CA_PEM, cert_pem = CLIENT_CRT, key_pem = CLIENT_KEY },
	}))
	assert(with_cert.status == 200 and with_cert.body == "mtls-ok:HTTP/2.0")

	-- 3. Unencrypted HTTP/2 (h2c) server for Go client check
	local h2c_srv = assert(http.listen("127.0.0.1:0", function(req, res)
		return 200, "h2c:" .. req.proto .. ":" .. req.path
	end, { h2c = true }))

	spacenet.error("H2C_ADDR=" .. h2c_srv:addr())
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "stop" then
			srv:close()
			mtls_srv:close()
			h2c_srv:close()
			spacenet.ret(spacenet.pack("stopped"))
			spacenet.exit()
		end
	end)
	spacenet.register(".tls_main")
	spacenet.error("TLS_HTTP2_OK")
end)
`, pki.caPEM, pki.clientCRT, pki.clientKEY))},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "TLS_HTTP2_OK", 15*time.Second)

	// Extract H2C_ADDR and verify unencrypted HTTP/2 from Go stdlib client.
	var h2cAddr string
	for _, line := range strings.Split(logs.String(), "\n") {
		if idx := strings.Index(line, "H2C_ADDR="); idx >= 0 {
			h2cAddr = strings.TrimSpace(line[idx+len("H2C_ADDR="):])
		}
	}
	if h2cAddr == "" {
		t.Fatalf("missing H2C_ADDR in logs:\n%s", logs.String())
	}

	var protos stdhttp.Protocols
	protos.SetUnencryptedHTTP2(true)
	h2cClient := &stdhttp.Client{
		Timeout: 5 * time.Second,
		Transport: &stdhttp.Transport{
			Protocols: &protos,
		},
	}
	resp, err := h2cClient.Get("http://" + h2cAddr + "/hello")
	if err != nil {
		t.Fatalf("Go h2c GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || resp.Proto != "HTTP/2.0" || string(body) != "h2c:HTTP/2.0:/hello" {
		t.Fatalf("unexpected h2c response: status=%d proto=%s body=%q", resp.StatusCode, resp.Proto, string(body))
	}

	if _, err := node.Call(context.Background(), ".tls_main", "stop"); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
}

func TestSSEStreamingAndClientDisconnect(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local http = require "spacenet.http"

spacenet.start(function()
	local disconnected = false

	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/sse" then
			assert(res:sse_start())
			assert(res:sse_comment("hello\ninjected"))
			assert(res:sse_event("tick\r\n", "line1\nline2", "42", 1500))
			assert(res:sse_event("done", "bye", "43"))
			res:close()
		elseif req.path == "/sse-abort" then
			res:on_close(function()
				disconnected = true
				spacenet.error("SSE_ON_CLOSE_FIRED")
			end)
			assert(res:sse_start())
			assert(res:sse_event("ready", "1"))
			for i = 2, 100 do
				spacenet.sleep(5)
				if res:is_closed() then
					break
				end
				local ok = res:sse_event("beat", tostring(i))
				if not ok then
					break
				end
			end
		elseif req.path == "/upload" then
			local total = 0
			while true do
				local chunk, err = req:read(8192)
				assert(err == nil, "req:read err: " .. tostring(err))
				if chunk == nil then
					break
				end
				total = total + #chunk
			end
			res:send(200, "bytes=" .. tostring(total))
		end
	end, {
		stream_request_body = true,
		max_body_bytes = 2 * 1024 * 1024,
	}))
	local base = "http://" .. srv:addr()

	-- 1. Lua streaming client reads SSE events from Lua SSE server
	local st = assert(http.get(base .. "/sse", { stream = true }))
	assert(st.status == 200)
	assert(st.headers["content-type"]:find("text/event-stream", 1, true))
	local buf = {}
	while true do
		local chunk, err = st:read(4096)
		assert(err == nil, "st:read err: " .. tostring(err))
		if chunk == nil then break end
		buf[#buf + 1] = chunk
	end
	st:close()
	local full = table.concat(buf)
	assert(full:find(": helloinjected\n\n", 1, true), "bad sse comment: " .. full)
	assert(full:find("id: 42\nevent: tick\nretry: 1500\ndata: line1\ndata: line2\n\n", 1, true), "bad sse event: " .. full)
	assert(full:find("id: 43\nevent: done\ndata: bye\n\n", 1, true), "missing done event: " .. full)

	-- 2. Streamed request body upload (256 KiB)
	local payload = string.rep("0123456789abcdef", 16384)
	local up = assert(http.post(base .. "/upload", payload))
	assert(up.status == 200 and up.body == "bytes=" .. tostring(#payload), "upload mismatch: " .. tostring(up.body))

	-- 3. Expose SSE abort endpoint to Go client so we verify immediate disconnect cancellation
	spacenet.error("SSE_ADDR=" .. srv:addr())
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "check" then
			spacenet.ret(spacenet.pack(disconnected))
		elseif cmd == "stop" then
			srv:close()
			spacenet.ret(spacenet.pack("ok"))
			spacenet.exit()
		end
	end)
	spacenet.register(".sse_main")
	spacenet.error("SSE_READY")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "SSE_READY", 15*time.Second)

	var addr string
	for _, line := range strings.Split(logs.String(), "\n") {
		if idx := strings.Index(line, "SSE_ADDR="); idx >= 0 {
			addr = strings.TrimSpace(line[idx+len("SSE_ADDR="):])
		}
	}
	if addr == "" {
		t.Fatalf("missing SSE_ADDR in logs:\n%s", logs.String())
	}

	// Open SSE stream, verify first event arrives immediately (headers flushed before closing),
	// then drop client connection and verify on_close fires on Lua server.
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := stdhttp.NewRequestWithContext(ctx, stdhttp.MethodGet, "http://"+addr+"/sse-abort", nil)
	resp, err := stdhttp.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE GET failed: %v", err)
	}
	reader := bufio.NewReader(resp.Body)
	line1, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(line1, "event: ready") {
		t.Fatalf("expected immediate SSE event, got %q err=%v", line1, err)
	}
	cancel()
	_ = resp.Body.Close()

	waitLog(t, logs, "SSE_ON_CLOSE_FIRED", 5*time.Second)
	if _, err := node.Call(context.Background(), ".sse_main", "stop"); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
}

func TestSamePortWebSocketAndWSS(t *testing.T) {
	pki := generateTestPKI(t)

	customFS := fstest.MapFS{
		"certs/ca.pem":     &fstest.MapFile{Data: []byte(pki.caPEM)},
		"certs/server.crt": &fstest.MapFile{Data: []byte(pki.serverCRT)},
		"certs/server.key": &fstest.MapFile{Data: []byte(pki.serverKEY)},
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local http = require "spacenet.http"

spacenet.start(function()
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/health" then
			return 200, "ok:" .. req.proto
		elseif req.path == "/ws" then
			-- Pre-101 auth rejection preserving HTTP 401 + header + body
			if req.headers["authorization"] ~= "Bearer token123" then
				res:send(401, "missing token", { ["WWW-Authenticate"] = 'Bearer realm="bcs"' })
				return
			end
			local max_sz = tonumber(req.query_params.max) or (1024 * 1024)
			local ws, err = res:upgrade({
				subprotocols = { "starlink.v2", "chat" },
				max_message_bytes = max_sz,
			})
			if not ws then
				return
			end
			assert(ws:subprotocol() == "starlink.v2")
			while true do
				local msg, binary = ws:receive()
				if msg == nil then
					break
				end
				if msg == "CLOSE_4001" then
					ws:close(4001, "auth revoked")
					break
				elseif msg == "CLOSE_1000" then
					ws:close(1000)
					break
				elseif msg == "DELAY" then
					spacenet.sleep(15)
					ws:send("delayed-ok", false)
				else
					ws:send(msg, binary)
				end
			end
		else
			return 404, "not found"
		end
	end, {
		tls = { cert_file = "certs/server.crt", key_file = "certs/server.key" },
	}))

	local addr = srv:addr()
	local tls_opt = { ca_file = "certs/ca.pem" }

	-- 1. Regular HTTPS request on the SAME port (HTTP/2)
	local health = assert(http.get("https://" .. addr .. "/health", { tls = tls_opt }))
	assert(health.status == 200 and health.body == "ok:HTTP/2.0", "health: " .. tostring(health.body))

	-- 2. Pre-101 rejection preserves HTTP 401 status and headers
	local unauth, uerr, uresp = http.ws.connect("wss://" .. addr .. "/ws", {
		subprotocols = { "starlink.v2" },
		tls = tls_opt,
	})
	assert(unauth == nil and uerr ~= nil and uresp ~= nil, "expected 401 ws rejection")
	assert(uresp.status == 401, "expected 401, got " .. tostring(uresp.status))
	assert(uresp.headers["www-authenticate"] == 'Bearer realm="bcs"', "missing www-authenticate")

	-- 3. Authenticated WSS on SAME port: subprotocol, binary NUL, 512 KiB (>256 KiB), ping, timeout, concurrent sends
	local ws = assert(http.ws.connect("wss://" .. addr .. "/ws", {
		headers = { Authorization = "Bearer token123" },
		subprotocols = { "starlink.v2" },
		max_message_bytes = 2 * 1024 * 1024,
		heartbeat_ms = 100,
		pong_timeout_ms = 2000,
		tls = tls_opt,
	}))
	assert(ws:subprotocol() == "starlink.v2")

	-- Explicit ping
	assert(ws:ping(2000))

	-- Binary frame containing NUL bytes + 512 KiB large payload
	local bin_payload = "\0\1\2\255" .. string.rep("B", 512 * 1024)
	assert(ws:send(bin_payload, true))
	local got_bin, is_bin = ws:receive(5000)
	assert(is_bin == true and got_bin == bin_payload, "binary 512KiB echo mismatch")

	-- Non-destructive receive(timeout_ms) leaves socket alive
	assert(ws:send("DELAY", false))
	local tmsg, terr = ws:receive(30)
	assert(tmsg == nil and terr == "timeout" and not ws:is_closed(), "expected non-destructive timeout")
	local delayed, dbin = ws:receive(2000)
	assert(delayed == "delayed-ok" and dbin == false, "socket must stay alive after receive timeout: " .. tostring(delayed))

	-- Concurrent sends from multiple coroutines while receiving
	local expected = {}
	for i = 1, 8 do
		expected["c-" .. i] = true
		spacenet.fork(function()
			assert(ws:send("c-" .. i, false))
		end)
	end
	for _ = 1, 8 do
		local m, b = ws:receive(5000)
		assert(b == false and expected[m], "unexpected concurrent msg: " .. tostring(m))
		expected[m] = nil
	end

	-- Custom 4001 close code + reason
	assert(ws:send("CLOSE_4001", false))
	local cmsg, creason, ccode = ws:receive(5000)
	assert(cmsg == nil and ccode == 4001 and creason == "auth revoked",
		"expected 4001/auth revoked, got " .. tostring(ccode) .. " / " .. tostring(creason))
	assert(ws:is_closed())

	-- 4. 2-byte close code 1000 (empty reason)
	local ws2 = assert(http.ws.connect("wss://" .. addr .. "/ws", {
		headers = { Authorization = "Bearer token123" },
		subprotocols = { "starlink.v2" },
		tls = tls_opt,
	}))
	assert(ws2:send("CLOSE_1000", false))
	local c2, r2, code2 = ws2:receive(5000)
	assert(c2 == nil and code2 == 1000, "expected close code 1000, got " .. tostring(code2) .. " " .. tostring(r2))

	-- 5. Server max_message_bytes -> 1009 StatusMessageTooBig
	local ws3 = assert(http.ws.connect("wss://" .. addr .. "/ws?max=128", {
		headers = { Authorization = "Bearer token123" },
		subprotocols = { "starlink.v2" },
		tls = tls_opt,
	}))
	ws3:send(string.rep("Z", 512), false)
	local c3, r3, code3 = ws3:receive(5000)
	assert(c3 == nil and code3 == 1009, "expected 1009 too big, got " .. tostring(code3) .. " " .. tostring(r3))

	assert(srv:close())
	spacenet.error("WS_WSS_ALL_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "WS_WSS_ALL_OK", 20*time.Second)
}

func TestGoNewHandlerBridge(t *testing.T) {
	customFS := fstest.MapFS{
		"service/web.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local tag = ...
spacenet.start(function()
	spacenet.dispatch("lua", function(_, _, req)
		if req.path == "/boom" then
			error("SECRET_BRIDGE_INTERNAL_ERR")
		end
		spacenet.ret(spacenet.pack(201,
			tag .. ":" .. req.method .. ":" .. req.path .. ":" .. req.raw_path .. ":" .. req.body .. ":" .. tostring(req.tls) .. ":" .. (req.remote_addr ~= "" and "has_ip" or ""),
			{
				["X-Worker"] = tag,
				["Set-Cookie"] = { "c1=1", "c2=2" },
			}))
	end)
	spacenet.register("." .. tag)
	spacenet.error("WEB_READY_" .. tag)
end)
`)},
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	spacenet.newservice("web", "w1")
	spacenet.newservice("web", "w2")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "WEB_READY_w1", 10*time.Second)
	waitLog(t, logs, "WEB_READY_w2", 10*time.Second)

	// 1. Dynamic target routing + multi-value headers + max body bytes
	srv := httptest.NewServer(sphttp.NewHandler(node, "",
		sphttp.WithMaxBodyBytes(32),
		sphttp.WithTargetFunc(func(r *stdhttp.Request) string {
			if strings.HasPrefix(r.URL.Path, "/v2") {
				return ".w2"
			}
			return ".w1"
		}),
	))
	defer srv.Close()

	resp, err := stdhttp.Post(srv.URL+"/v2/a%20b", "text/plain", strings.NewReader("hi"))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 201 || string(body) != "w2:POST:/v2/a b:/v2/a%20b:hi:false:has_ip" {
		t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, string(body))
	}
	if len(resp.Header.Values("Set-Cookie")) != 2 || resp.Header.Get("X-Worker") != "w2" {
		t.Fatalf("unexpected headers: %#v", resp.Header)
	}

	// 2. MaxBodyBytes -> 413
	bigResp, err := stdhttp.Post(srv.URL+"/v1/big", "text/plain", strings.NewReader(strings.Repeat("x", 64)))
	if err != nil {
		t.Fatal(err)
	}
	_ = bigResp.Body.Close()
	if bigResp.StatusCode != stdhttp.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", bigResp.StatusCode)
	}

	// 3. Safe default 502 (never leak internal error details)
	r502, err := stdhttp.Get(srv.URL + "/boom")
	if err != nil {
		t.Fatal(err)
	}
	b502, _ := io.ReadAll(r502.Body)
	_ = r502.Body.Close()
	if r502.StatusCode != stdhttp.StatusBadGateway || strings.Contains(string(b502), "SECRET_BRIDGE_INTERNAL_ERR") {
		t.Fatalf("expected safe 502, got %d %q", r502.StatusCode, string(b502))
	}

	// 4. Custom error handler
	var gotErr error
	customErrSrv := httptest.NewServer(sphttp.NewHandler(node, ".w1",
		sphttp.WithErrorHandler(func(w stdhttp.ResponseWriter, r *stdhttp.Request, err error) {
			gotErr = err
			w.WriteHeader(stdhttp.StatusTeapot)
			_, _ = w.Write([]byte("custom"))
		}),
	))
	defer customErrSrv.Close()
	rt, err := stdhttp.Get(customErrSrv.URL + "/boom")
	if err != nil {
		t.Fatal(err)
	}
	_ = rt.Body.Close()
	if rt.StatusCode != stdhttp.StatusTeapot || gotErr == nil {
		t.Fatalf("expected 418 + captured error, got %d err=%v", rt.StatusCode, gotErr)
	}

	// 5. Payload exceeding runtime.MaxMessageSize maps cleanly to 413
	unbounded := httptest.NewServer(sphttp.NewHandler(node, ".w1", sphttp.WithMaxBodyBytes(0)))
	defer unbounded.Close()
	huge := strings.Repeat("a", runtime.MaxMessageSize+16)
	rh, err := stdhttp.Post(unbounded.URL+"/huge", "application/octet-stream", strings.NewReader(huge))
	if err != nil {
		t.Fatal(err)
	}
	_ = rh.Body.Close()
	if rh.StatusCode != stdhttp.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 on ErrMessageTooLarge, got %d", rh.StatusCode)
	}
}

func TestActorExitAndNodeCloseCleanup(t *testing.T) {
	customFS := fstest.MapFS{
		"service/ephemeral.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local http = require "spacenet.http"

spacenet.start(function()
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/hang" then
			spacenet.error("HANG_RECEIVED")
			spacenet.sleep(1000)
			res:send(200, "never")
		else
			res:send(200, "alive")
		end
	end))
	spacenet.error("EPH_ADDR=" .. srv:addr())
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "die" then
			spacenet.ret(spacenet.pack("bye"))
			spacenet.exit()
		end
	end)
	spacenet.register(".eph")
	spacenet.error("EPH_READY")
end)
`)},
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
spacenet.start(function()
	spacenet.newservice("ephemeral")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "EPH_READY", 10*time.Second)

	var addr string
	for _, line := range strings.Split(logs.String(), "\n") {
		if idx := strings.Index(line, "EPH_ADDR="); idx >= 0 {
			addr = strings.TrimSpace(line[idx+len("EPH_ADDR="):])
		}
	}
	if addr == "" {
		t.Fatalf("missing EPH_ADDR:\n%s", logs.String())
	}

	// Start an in-flight request that sleeps inside the Lua actor, then kill the actor.
	errCh := make(chan error, 1)
	statusCh := make(chan int, 1)
	go func() {
		client := &stdhttp.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + addr + "/hang")
		if err != nil {
			errCh <- err
			return
		}
		_ = resp.Body.Close()
		statusCh <- resp.StatusCode
	}()
	waitLog(t, logs, "HANG_RECEIVED", 5*time.Second)

	if _, err := node.Call(context.Background(), ".eph", "die"); err != nil {
		t.Fatalf("die call failed: %v", err)
	}

	// In-flight request must fail/complete fast (503 or connection reset), never wait 10s.
	select {
	case code := <-statusCh:
		if code != stdhttp.StatusServiceUnavailable {
			t.Fatalf("expected 503 after actor exit, got %d", code)
		}
	case err := <-errCh:
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("in-flight request hung after actor exit: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight request to abort after actor exit")
	}

	// Verify listener closed cleanly (subsequent dial must fail).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if dialErr != nil {
			return
		}
		_ = conn.Close()
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("listener at %s remained open after owning actor exited", addr)
}

func TestCodexRegressionEdgeCases(t *testing.T) {
	pki := generateTestPKI(t)

	customFS := fstest.MapFS{
		"certs/ca.pem":     &fstest.MapFile{Data: []byte(pki.caPEM)},
		"certs/server.crt": &fstest.MapFile{Data: []byte(pki.serverCRT)},
		"certs/server.key": &fstest.MapFile{Data: []byte(pki.serverKEY)},
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local http = require "spacenet.http"

spacenet.start(function()
	-- 1. Base TLS requires mTLS and skips client cert verify, but per-listener
	-- client_auth = "none" and per-request insecure_skip_verify = false override both.
	local tls_srv = assert(http.listen("127.0.0.1:0", function(req, res)
		return 200, "no-mtls-ok"
	end, {
		tls = {
			cert_file = "certs/server.crt",
			key_file = "certs/server.key",
			client_auth = "none",
		},
	}))
	-- Inheriting base InsecureSkipVerify = true succeeds without CA
	local r_inherit = assert(http.get("https://" .. tls_srv:addr() .. "/check"))
	assert(r_inherit.status == 200 and r_inherit.body == "no-mtls-ok", "base InsecureSkipVerify inheritance failed")
	-- Explicit insecure_skip_verify = false MUST re-enable verification and reject untrusted CA
	local r_strict, r_strict_err = http.get("https://" .. tls_srv:addr() .. "/check", {
		tls = { insecure_skip_verify = false },
	})
	assert(r_strict == nil and r_strict_err ~= nil, "explicit insecure_skip_verify=false did not re-enable cert verification")
	-- Explicit insecure_skip_verify = false + trusted CA succeeds
	local r_tls = assert(http.get("https://" .. tls_srv:addr() .. "/check", {
		tls = { insecure_skip_verify = false, ca_file = "certs/ca.pem" },
	}))
	assert(r_tls.status == 200 and r_tls.body == "no-mtls-ok", "client_auth=none override failed")
	assert(tls_srv:close())

	-- 1b. Preserving base ClientAuth when listener omits client_auth and client_ca_*
	local preserve_srv = assert(http.listen("127.0.0.1:0", function(req, res)
		return 200, "preserve-base-ok"
	end, {
		tls = {
			cert_file = "certs/server.crt",
			key_file = "certs/server.key",
		},
	}))
	-- Base config has ClientAuth=RequireAndVerifyClientCert, so omitting client cert must fail.
	local r_mtls_fail, r_mtls_err = http.get("https://" .. preserve_srv:addr() .. "/check", {
		tls = { insecure_skip_verify = false, ca_file = "certs/ca.pem" },
	})
	assert(r_mtls_fail == nil and r_mtls_err ~= nil, "expected inherited mTLS enforcement")
	assert(preserve_srv:close())

	-- 2. Full-duplex HTTP/1.1 streaming + WS handshake header forwarding + <close> error unwind
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/duplex" then
			assert(res:start_stream(200, { ["X-Duplex"] = "1" }))
			assert(res:write("hdr-sent:"))
			local parts = {}
			while true do
				local chunk, err = req:read(1024)
				assert(err == nil, "duplex req:read err: " .. tostring(err))
				if chunk == nil then break end
				parts[#parts + 1] = chunk
			end
			assert(res:write(table.concat(parts)))
			res:close()
		elseif req.path == "/ws" then
			res:header("X-Handshake", "forwarded")
			local ws, err = res:upgrade({ subprotocols = { "app.v1" } })
			if not ws then return end
			local msg, bin = ws:receive(5000)
			if msg ~= nil then
				ws:send("ok:" .. msg, bin)
			end
			ws:close(1000)
		end
	end, { stream_request_body = true }))

	-- Verify <close> on Server and WebSocket discards error argument on error unwind
	-- and preserves the original error rather than masking it with a secondary __close error.
	local ok_srv_unwind, err_srv_unwind = pcall(function()
		local tmp_srv <close> = assert(http.listen("127.0.0.1:0", function() return 200, "x" end))
		error("unwind-server", 0)
	end)
	assert(not ok_srv_unwind and err_srv_unwind == "unwind-server",
		"expected original unwind-server error, got: " .. tostring(err_srv_unwind))

	local ok_ws_unwind, err_ws_unwind = pcall(function()
		local ws <close> = assert(http.ws.connect("ws://" .. srv:addr() .. "/ws", { subprotocols = { "app.v1" } }))
		error("unwind-ws", 0)
	end)
	assert(not ok_ws_unwind and err_ws_unwind == "unwind-ws",
		"expected original unwind-ws error, got: " .. tostring(err_ws_unwind))

	spacenet.error("EDGE_ADDR=" .. srv:addr())
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "stop" then
			srv:close()
			spacenet.ret(spacenet.pack("ok"))
			spacenet.exit()
		end
	end)
	spacenet.register(".edge_main")
	spacenet.error("EDGE_READY")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New(sphttp.WithBaseTLSConfig(&tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true,
			ClientCAs:          pki.caPool,
			ClientAuth:         tls.RequireAndVerifyClientCert,
		}))),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "EDGE_READY", 15*time.Second)

	var addr string
	for _, line := range strings.Split(logs.String(), "\n") {
		if idx := strings.Index(line, "EDGE_ADDR="); idx >= 0 {
			addr = strings.TrimSpace(line[idx+len("EDGE_ADDR="):])
		}
	}
	if addr == "" {
		t.Fatalf("missing EDGE_ADDR:\n%s", logs.String())
	}

	// Verify WS handshake header forwarding on 101 response.
	wsCtx, wsCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer wsCancel()
	conn, wsResp, err := websocket.Dial(wsCtx, "ws://"+addr+"/ws", &websocket.DialOptions{
		Subprotocols: []string{"app.v1"},
	})
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	if wsResp.Header.Get("X-Handshake") != "forwarded" {
		t.Fatalf("X-Handshake = %q, want forwarded", wsResp.Header.Get("X-Handshake"))
	}
	_ = conn.Write(wsCtx, websocket.MessageText, []byte("hi"))
	_, got, err := conn.Read(wsCtx)
	if err != nil || string(got) != "ok:hi" {
		t.Fatalf("ws echo = %q err=%v", string(got), err)
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")

	// Verify HTTP/1.1 full-duplex: server flushes headers + first chunk before client closes request pipe!
	pr, pw := io.Pipe()
	req, _ := stdhttp.NewRequest(stdhttp.MethodPost, "http://"+addr+"/duplex", pr)
	respCh := make(chan *stdhttp.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		r, e := stdhttp.DefaultClient.Do(req)
		if e != nil {
			errCh <- e
			return
		}
		respCh <- r
	}()
	var duplexResp *stdhttp.Response
	select {
	case duplexResp = <-respCh:
	case e := <-errCh:
		t.Fatalf("duplex request failed: %v", e)
	case <-time.After(3 * time.Second):
		t.Fatal("duplex response headers blocked waiting for request body")
	}
	if duplexResp.Header.Get("X-Duplex") != "1" {
		t.Fatalf("missing X-Duplex header")
	}
	// Now write request body AFTER response headers already arrived!
	go func() {
		_, _ = pw.Write([]byte("duplex-body"))
		_ = pw.Close()
	}()
	body, err := io.ReadAll(duplexResp.Body)
	_ = duplexResp.Body.Close()
	if err != nil || string(body) != "hdr-sent:duplex-body" {
		t.Fatalf("duplex body = %q err=%v", string(body), err)
	}

	if _, err := node.Call(context.Background(), ".edge_main", "stop"); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
}

func TestConcurrentFullDuplexAndServerShutdownWS(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local http = require "spacenet.http"

spacenet.start(function()
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/concurrent" then
			assert(res:start_stream(200, { ["X-Concurrent"] = "1" }))
			local read_done = false
			local read_buf = {}
			spacenet.fork(function()
				while true do
					local chunk, err = req:read(1024)
					assert(err == nil, "concurrent req:read err: " .. tostring(err))
					if chunk == nil then
						break
					end
					read_buf[#read_buf + 1] = chunk
				end
				read_done = true
			end)
			-- Give forked req:read() time to block on the paused client upload,
			-- then write response data concurrently while req:read() is still blocked.
			spacenet.sleep(3)
			assert(res:write("early-push:"))
			while not read_done do
				spacenet.sleep(1)
			end
			assert(res:write("got:" .. table.concat(read_buf)))
			res:close()
		elseif req.path == "/early-finish" then
			-- Start a req:read() that blocks on an unfinished upload, then finish response early.
			spacenet.fork(function()
				req:read(1024)
			end)
			spacenet.sleep(3)
			res:send(200, "early-done")
		elseif req.path == "/ws-hold" then
			local ws = assert(res:upgrade())
			ws:send("ready", false)
			ws:receive()
		end
	end, { stream_request_body = true }))

	spacenet.error("CONC_ADDR=" .. srv:addr())
	spacenet.dispatch("lua", function(_, _, cmd)
		if cmd == "close_server" then
			local ok, err = srv:close(1000)
			spacenet.ret(spacenet.pack(ok, err))
			spacenet.exit()
		end
	end)
	spacenet.register(".conc_main")
	spacenet.error("CONC_READY")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "CONC_READY", 15*time.Second)

	var addr string
	for _, line := range strings.Split(logs.String(), "\n") {
		if idx := strings.Index(line, "CONC_ADDR="); idx >= 0 {
			addr = strings.TrimSpace(line[idx+len("CONC_ADDR="):])
		}
	}
	if addr == "" {
		t.Fatalf("missing CONC_ADDR:\n%s", logs.String())
	}

	// 1. Concurrent req:read() blocked on paused upload MUST NOT block res:write().
	pr, pw := io.Pipe()
	req, _ := stdhttp.NewRequest(stdhttp.MethodPost, "http://"+addr+"/concurrent", pr)
	respCh := make(chan *stdhttp.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		r, e := stdhttp.DefaultClient.Do(req)
		if e != nil {
			errCh <- e
			return
		}
		respCh <- r
	}()
	var resp *stdhttp.Response
	select {
	case resp = <-respCh:
	case e := <-errCh:
		t.Fatalf("concurrent duplex failed: %v", e)
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent duplex headers blocked by req:read()")
	}
	earlyBuf := make([]byte, len("early-push:"))
	readCh := make(chan error, 1)
	go func() {
		_, e := io.ReadFull(resp.Body, earlyBuf)
		readCh <- e
	}()
	select {
	case e := <-readCh:
		if e != nil || string(earlyBuf) != "early-push:" {
			t.Fatalf("early-push read failed: %q err=%v", string(earlyBuf), e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("res:write() blocked while req:read() waited on paused upload")
	}
	go func() {
		_, _ = pw.Write([]byte("late-upload"))
		_ = pw.Close()
	}()
	tail, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || string(tail) != "got:late-upload" {
		t.Fatalf("concurrent tail = %q err=%v", string(tail), err)
	}

	// 2. Early res:send() while req:read() is blocked must unblock cleanly without hanging.
	pr2, pw2 := io.Pipe()
	defer pw2.Close()
	req2, _ := stdhttp.NewRequest(stdhttp.MethodPost, "http://"+addr+"/early-finish", pr2)
	resp2Ch := make(chan *stdhttp.Response, 1)
	err2Ch := make(chan error, 1)
	go func() {
		r, e := stdhttp.DefaultClient.Do(req2)
		if e != nil {
			err2Ch <- e
			return
		}
		resp2Ch <- r
	}()
	select {
	case r2 := <-resp2Ch:
		b2, _ := io.ReadAll(r2.Body)
		_ = r2.Body.Close()
		if r2.StatusCode != 200 || string(b2) != "early-done" {
			t.Fatalf("early-finish = %d %q", r2.StatusCode, string(b2))
		}
	case e := <-err2Ch:
		t.Fatalf("early-finish failed: %v", e)
	case <-time.After(3 * time.Second):
		t.Fatal("early-finish hung waiting on blocked req:read()")
	}

	// 3. Server shutdown cleanly closes active upgraded WebSockets without hanging.
	wsCtx, wsCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer wsCancel()
	wsConn, _, err := websocket.Dial(wsCtx, "ws://"+addr+"/ws-hold", nil)
	if err != nil {
		t.Fatalf("ws-hold dial failed: %v", err)
	}
	_, readyMsg, err := wsConn.Read(wsCtx)
	if err != nil || string(readyMsg) != "ready" {
		t.Fatalf("ws-hold ready = %q err=%v", string(readyMsg), err)
	}
	wsClosedCh := make(chan error, 1)
	go func() {
		_, _, e := wsConn.Read(wsCtx)
		wsClosedCh <- e
	}()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer closeCancel()
	if _, err := node.Call(closeCtx, ".conc_main", "close_server"); err != nil {
		t.Fatalf("close_server failed or hung: %v", err)
	}
	select {
	case e := <-wsClosedCh:
		if e == nil {
			t.Fatal("expected ws-hold to close on server shutdown")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("active websocket stayed open after server shutdown")
	}
}

func TestBaseTLSClientAuthPreservedWithoutOverride(t *testing.T) {
	pki := generateTestPKI(t)
	customFS := fstest.MapFS{
		"certs/ca.pem":     &fstest.MapFile{Data: []byte(pki.caPEM)},
		"certs/server.crt": &fstest.MapFile{Data: []byte(pki.serverCRT)},
		"certs/server.key": &fstest.MapFile{Data: []byte(pki.serverKEY)},
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local http = require "spacenet.http"

spacenet.start(function()
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		return 200, "optional-mtls-ok"
	end, {
		tls = {
			cert_file = "certs/server.crt",
			key_file = "certs/server.key",
		},
	}))
	-- Base config uses VerifyClientCertIfGiven with ClientCAs; omitting client cert must still succeed.
	local r = assert(http.get("https://" .. srv:addr() .. "/ok", {
		tls = { ca_file = "certs/ca.pem" },
	}))
	assert(r.status == 200 and r.body == "optional-mtls-ok", "unexpected resp: " .. tostring(r.body))
	assert(srv:close())
	spacenet.error("BASE_CLIENT_AUTH_PRESERVED_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New(sphttp.WithBaseTLSConfig(&tls.Config{
			MinVersion: tls.VersionTLS12,
			ClientCAs:  pki.caPool,
			ClientAuth: tls.VerifyClientCertIfGiven,
		}))),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "BASE_CLIENT_AUTH_PRESERVED_OK", 10*time.Second)
}

func TestStreamAbortOnCloseAndConcurrentReadCleanup(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local http = require "spacenet.http"

spacenet.start(function()
	-- 1. Forced server shutdown timeout aborting active SSE MUST fire on_close exactly once
	-- and set is_closed(); graceful res:close() and upgraded WS MUST NOT fire on_close.
	local sse_on_close_count = 0
	local sse_is_closed = false
	local sse_started = false
	local graceful_on_close_count = 0
	local ws_on_close_count = 0

	local srv1 = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/graceful" then
			res:on_close(function()
				graceful_on_close_count = graceful_on_close_count + 1
			end)
			assert(res:sse_start())
			assert(res:write("ok"))
			assert(res:close())
			return
		elseif req.path == "/ws" then
			res:on_close(function()
				ws_on_close_count = ws_on_close_count + 1
			end)
			local ws = assert(res:upgrade())
			ws:send("hi", false)
			ws:receive(2000)
			return
		end
		res:on_close(function()
			sse_on_close_count = sse_on_close_count + 1
		end)
		assert(res:sse_start())
		assert(res:sse_event("open", "1"))
		sse_started = true
		-- Park handler without writing until forced server shutdown aborts the exchange.
		for _ = 1, 200 do
			if res:is_closed() then
				sse_is_closed = true
				break
			end
			spacenet.sleep(2)
		end
	end))

	local rg = assert(http.get("http://" .. srv1:addr() .. "/graceful"))
	assert(rg.status == 200 and rg.body == "ok")
	local ws_chk = assert(http.ws.connect("ws://" .. srv1:addr() .. "/ws"))
	assert(ws_chk:receive(2000) == "hi")

	local st1 = assert(http.get("http://" .. srv1:addr() .. "/sse", { stream = true }))
	local first_chunk = assert(st1:read(1024))
	assert(first_chunk:find("event: open", 1, true), "unexpected first SSE chunk: " .. tostring(first_chunk))
	while not sse_started do
		spacenet.sleep(1)
	end
	-- Shutdown with a short timeout so Shutdown expires and calls abortExchanges + Close.
	local ok_close = srv1:close(50)
	assert(not ok_close, "expected shutdown timeout error on active SSE stream")
	-- Drain client side until EOF/error.
	st1:read(1024)
	st1:close()
	ws_chk:close_now()

	for _ = 1, 100 do
		if sse_on_close_count > 0 and sse_is_closed then
			break
		end
		spacenet.sleep(2)
	end
	spacenet.sleep(5)
	assert(sse_on_close_count == 1, "expected SSE on_close count 1, got " .. tostring(sse_on_close_count))
	assert(sse_is_closed, "SSE res:is_closed() remained false after forced shutdown abort")
	assert(graceful_on_close_count == 0, "graceful res:close() must not fire on_close, got " .. tostring(graceful_on_close_count))
	assert(ws_on_close_count == 0, "upgraded WS must not fire HTTP res:on_close, got " .. tostring(ws_on_close_count))

	-- 2. Rejected concurrent client StreamResponse:read must NOT mark _closed or skip close cleanup.
	local server_saw_client_close = false
	local srv2 = assert(http.listen("127.0.0.1:0", function(req, res)
		res:on_close(function()
			server_saw_client_close = true
		end)
		assert(res:sse_start())
		assert(res:sse_event("first", "hello"))
		-- Hold stream open without writing so client read #1 blocks, then wait for client close.
		for _ = 1, 200 do
			if res:is_closed() then
				break
			end
			spacenet.sleep(2)
		end
	end))

	local st2 = assert(http.get("http://" .. srv2:addr() .. "/hold", { stream = true }))
	local c1 = assert(st2:read(1024))
	assert(c1:find("event: first", 1, true))

	local read1_done = false
	spacenet.fork(function()
		st2:read(1024)
		read1_done = true
	end)
	-- Let read #1 enter Go body.Read(), then issue a concurrent read #2 which must be rejected.
	spacenet.sleep(3)
	local c2, err2 = st2:read(1024)
	assert(c2 == nil and err2 == "concurrent read on response stream", "expected concurrent read err, got: " .. tostring(err2))

	-- Because read #2 was rejected synchronously, st2 MUST NOT be marked closed yet;
	-- explicit st2:close() MUST close the underlying HTTP body so both read #1 and server unwind!
	st2:close()
	for _ = 1, 100 do
		if read1_done and server_saw_client_close then
			break
		end
		spacenet.sleep(2)
	end
	assert(read1_done, "blocked read #1 did not unblock after st2:close() following concurrent read rejection")
	assert(server_saw_client_close, "server did not see client disconnect after st2:close() following concurrent read rejection")

	assert(srv2:close(1000))
	spacenet.error("STREAM_CLEANUP_REGRESSION_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "STREAM_CLEANUP_REGRESSION_OK", 15*time.Second)
}

func TestSlowWSCloseShutdownAndGC(t *testing.T) {
	for _, tc := range []struct {
		name      string
		useGC     bool
		fillQueue bool
	}{
		{"close-idle", false, false},
		{"close-queued", false, true},
		{"gc-queued", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := &syncBuf{}
			node, err := spacenet.New(
				spacenet.WithThreads(3),
				spacenet.WithLogOutput(logs),
				spacenet.WithContrib(sphttp.New()),
				spacenet.WithStart("close_test"),
				spacenet.WithFS(fstest.MapFS{
					"service/close_test.lua": {Data: []byte(`
local sn = require "spacenet.manager"
local http = require "spacenet.http"
sn.start(function()
	local active
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		active = assert(res:upgrade({}))
		assert(active:send("ready"))
		sn.sleep(700)
	end))
	sn.dispatch("lua", function(_, _, cmd)
		if cmd == "addr" then
			sn.retpack(srv:addr())
		elseif cmd == "ping" then
			sn.retpack("pong")
		elseif cmd == "begin" then
			sn.fork(function() active:close(1000, "goodbye") end)
			sn.sleep(8)
			sn.retpack("started")
		elseif cmd == "gc" then
			srv = nil
			collectgarbage("collect")
			collectgarbage("collect")
			sn.retpack("collected")
		else
			sn.retpack(srv:close(50))
		end
	end)
	sn.register(".closer")
	sn.error("CLOSER_READY")
end)
`)},
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer node.Close()
			if err := node.Start(); err != nil {
				t.Fatal(err)
			}
			waitLog(t, logs, "CLOSER_READY", 5*time.Second)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			call := func(cmd string) []any {
				v, e := node.Call(ctx, ".closer", cmd)
				if e != nil {
					t.Fatalf("%s: %v", cmd, e)
				}
				return v
			}

			addr := call("addr")[0].(string)
			ws, _, err := websocket.Dial(ctx, "ws://"+addr, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.CloseNow()
			if _, payload, err := ws.Read(ctx); err != nil || string(payload) != "ready" {
				t.Fatalf("read ready = %q err=%v", string(payload), err)
			}
			if tc.fillQueue {
				for i := 0; i < 66; i++ {
					if err := ws.Write(ctx, websocket.MessageText, []byte("hello")); err != nil {
						t.Fatal(err)
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
			// Stop reading on the client so the server's ws:close handshake waits for peer ACK.
			call("begin")

			start := time.Now()
			accepted := make(chan bool, 1)
			time.AfterFunc(250*time.Millisecond, func() {
				c, dialErr := net.DialTimeout("tcp", addr, 150*time.Millisecond)
				if dialErr == nil {
					_ = c.Close()
				}
				accepted <- dialErr == nil
			})

			var res []any
			if tc.useGC {
				res = call("gc")
			} else {
				res = call("stop")
			}
			elapsed := time.Since(start)

			// Verify actor stays responsive immediately after GC / shutdown.
			if pong := call("ping"); len(pong) == 0 || pong[0] != "pong" {
				t.Fatalf("actor unresponsive after %s: %v", tc.name, pong)
			}
			if <-accepted {
				t.Fatalf("listener still accepted TCP connections 250ms after %s", tc.name)
			}
			if elapsed > time.Second {
				t.Fatalf("%s blocked for %s (want < 1s)", tc.name, elapsed)
			}
			if !tc.useGC {
				ok, _ := res[0].(bool)
				if tc.fillQueue && ok {
					t.Fatalf("expected srv:close(50) timeout error on stalled WS close handshake, got %v", res)
				}
				if !tc.fillQueue && !ok {
					t.Fatalf("expected srv:close(50) success on idle WS, got %v", res)
				}
			}
		})
	}
}

func TestPrematureWakeupAndSSEExceptionOnClose(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local sn = require "spacenet.manager"
local http = require "spacenet.http"

sn.start(function()
	-- 1. Premature spacenet.wakeup(reader) during ws:receive() must not drop frames.
	local ws_srv = assert(http.listen("127.0.0.1:0", function(_, res)
		local ws = assert(res:upgrade())
		sn.sleep(10)
		assert(ws:send("one"))
		assert(ws:send("two"))
		ws:close(4001, "bye")
	end))
	local ws = assert(http.ws.connect("ws://" .. ws_srv:addr()))
	local first_msg, first_done = nil, false
	local reader = sn.fork(function()
		first_msg = ws:receive(1000)
		first_done = true
	end)
	sn.sleep(2)
	sn.wakeup(reader)
	sn.sleep(2)
	assert(not first_done, "premature wakeup returned early from ws:receive()")
	for _ = 1, 150 do
		if first_done then
			break
		end
		sn.sleep(1)
	end
	assert(first_done and first_msg == "one", "premature wakeup dropped first ws frame: " .. tostring(first_msg))
	local second_msg = ws:receive(1000)
	assert(second_msg == "two", "expected second ws frame 'two', got: " .. tostring(second_msg))
	local third_msg, third_reason, third_code = ws:receive(1000)
	assert(third_msg == nil and third_code == 4001 and third_reason == "bye",
		"expected 4001/bye, got " .. tostring(third_code) .. "/" .. tostring(third_reason))
	ws:close_now()
	assert(ws_srv:close(500))

	-- 2. Premature spacenet.wakeup during StreamResponse:read + SSE handler exception on_close.
	local seen = {}
	local sse_srv = assert(http.listen("127.0.0.1:0", function(req, res)
		local path = req.path
		res:on_close(function()
			seen[path] = (seen[path] or 0) + 1
		end)
		if path == "/ws-exc" then
			local w = assert(res:upgrade())
			w:close_now()
			error("post-upgrade error", 0)
		end
		assert(res:sse_start())
		if path == "/exception" then
			error("stream handler failed", 0)
		end
		if path == "/normal" then
			return
		end
		for _ = 1, 150 do
			if res:is_closed() then
				break
			end
			sn.sleep(1)
		end
	end))
	local base = "http://" .. sse_srv:addr()

	local st_exc = assert(http.get(base .. "/exception", { stream = true }))
	st_exc:read()
	st_exc:close()
	local r_norm = assert(http.get(base .. "/normal"))
	assert(r_norm.status == 200)
	local ws_exc = assert(http.ws.connect("ws://" .. sse_srv:addr() .. "/ws-exc"))
	ws_exc:receive(500)
	ws_exc:close_now()

	local st_wake = assert(http.get(base .. "/interrupted", { stream = true }))
	local read_done = false
	local co = sn.fork(function()
		st_wake:read()
		read_done = true
	end)
	sn.sleep(3)
	sn.wakeup(co)
	sn.sleep(3)
	st_wake:close()
	for _ = 1, 80 do
		if read_done and (seen["/interrupted"] or 0) == 1 then
			break
		end
		sn.sleep(1)
	end
	assert(read_done, "interrupted stream reader did not finish on st:close()")
	assert(seen["/interrupted"] == 1, "expected /interrupted on_close=1, got " .. tostring(seen["/interrupted"]))
	assert(seen["/exception"] == 1, "expected /exception on_close=1, got " .. tostring(seen["/exception"]))
	assert((seen["/normal"] or 0) == 0, "expected /normal on_close=0, got " .. tostring(seen["/normal"]))
	assert((seen["/ws-exc"] or 0) == 0, "expected /ws-exc on_close=0, got " .. tostring(seen["/ws-exc"]))

	assert(sse_srv:close(500))
	sn.error("WAKE_AND_EXC_REGRESSION_OK")
	sn.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "WAKE_AND_EXC_REGRESSION_OK", 15*time.Second)
}

type dataAndErrReader struct {
	step int
}

func (r *dataAndErrReader) Read(p []byte) (int, error) {
	r.step++
	switch r.step {
	case 1:
		return 0, nil // valid io.Reader no-progress read
	case 2:
		n := copy(p, "partial-chunk")
		return n, errors.New("stream transport reset")
	default:
		return 0, io.EOF
	}
}

func (r *dataAndErrReader) Close() error { return nil }

type emptyZeroReader struct{}

func (emptyZeroReader) Read([]byte) (int, error) { return 0, nil }
func (emptyZeroReader) Close() error             { return nil }

type roundTripFunc func(*stdhttp.Request) (*stdhttp.Response, error)

func (f roundTripFunc) RoundTrip(r *stdhttp.Request) (*stdhttp.Response, error) { return f(r) }

func TestRespStreamPreservesReadErrorAlongsideData(t *testing.T) {
	customClient := &stdhttp.Client{
		Transport: roundTripFunc(func(req *stdhttp.Request) (*stdhttp.Response, error) {
			var body io.ReadCloser = &dataAndErrReader{}
			if req.URL.Path == "/stall" {
				body = emptyZeroReader{}
			}
			return &stdhttp.Response{
				StatusCode: stdhttp.StatusOK,
				Status:     "200 OK",
				Proto:      "HTTP/1.1",
				Header:     stdhttp.Header{"Content-Type": {"text/plain"}},
				Body:       body,
				Request:    req,
			}, nil
		}),
	}
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local sn = require "spacenet.manager"
local http = require "spacenet.http"

sn.start(function()
	local st = assert(http.get("http://example.invalid/stream", { stream = true }))
	local chunk, err1 = st:read(64)
	assert(chunk == "partial-chunk" and err1 == nil, "unexpected first read: " .. tostring(chunk) .. " / " .. tostring(err1))
	local chunk2, err2 = st:read(64)
	assert(chunk2 == nil and type(err2) == "string" and err2:find("stream transport reset", 1, true),
		"expected preserved read error on second read, got: " .. tostring(chunk2) .. " / " .. tostring(err2))
	st:close()

	local st2 = assert(http.get("http://example.invalid/stall", { stream = true }))
	local c3, err3 = st2:read(64)
	assert(c3 == nil and type(err3) == "string" and err3:find("multiple Read calls return no data or error", 1, true),
		"expected ErrNoProgress on stuck (0, nil) reader, got: " .. tostring(c3) .. " / " .. tostring(err3))
	st2:close()

	sn.error("DATA_AND_ERR_STREAM_OK")
	sn.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New(sphttp.WithHTTPClient(customClient))),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "DATA_AND_ERR_STREAM_OK", 10*time.Second)
}

func jitSupported() bool {
	s, err := moelua.New(moelua.WithJIT())
	if err != nil {
		return false
	}
	defer s.Close()
	return s.JITEnabled()
}

func TestHandlerKillthreadCleanup(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local sn <const> = require "spacenet.manager"
local http <const> = require "spacenet.http"

sn.start(function()
	-- 1. Client disconnects; on_close terminates waiting handler via killthread.
	--    Response table must be released from exchanges and GC'd (0/12 retained).
	local refs = setmetatable({}, { __mode = "v" })
	local ended = 0
	local srv1 = assert(http.listen("127.0.0.1:0", function(req, res)
		local co = coroutine.running()
		local kill = req.path == "/kill"
		refs[req.path .. req.query] = res
		res:on_close(function()
			if kill then
				assert(sn.killthread(co) == co)
			else
				assert(sn.wakeup(co))
			end
			ended = ended + 1
		end)
		assert(res:sse_start())
		sn.wait()
	end))
	local base1 = "http://" .. srv1:addr()
	for _, mode in ipairs({ "/wake", "/kill" }) do
		for i = 1, 12 do
			local before = ended
			local st = assert(http.get(base1 .. mode .. "?" .. i, { stream = true, timeout_ms = 2000 }))
			sn.sleep(1)
			st:close()
			for _ = 1, 60 do
				if ended > before then break end
				sn.sleep(1)
			end
			assert(ended == before + 1, "expected on_close for " .. mode .. "?" .. i)
		end
	end
	assert(srv1:close(500), "srv1 close failed")
	sn.sleep(4)
	for _ = 1, 4 do collectgarbage("collect") end
	for _, prefix in ipairs({ "/wake", "/kill" }) do
		local retained = 0
		for i = 1, 12 do
			if refs[prefix .. i] then retained = retained + 1 end
		end
		assert(retained == 0, "retained " .. prefix .. "=" .. retained)
	end

	-- 2. Handler killed while client SSE stream is still live must abort exchange
	--    (client reads EOF before srv:close), fire on_close once, and normal return fires 0.
	local handler_co, callbacks
	local srv2 = assert(http.listen("127.0.0.1:0", function(_, res)
		handler_co = coroutine.running()
		res:on_close(function() callbacks = callbacks + 1 end)
		assert(res:sse_start())
		sn.wait()
	end))
	for _, how in ipairs({ "return", "kill" }) do
		callbacks = 0
		local st = assert(http.get("http://" .. srv2:addr(), { stream = true, timeout_ms = 2000 }))
		local done = false
		local got_chunk, got_err
		sn.fork(function()
			got_chunk, got_err = st:read()
			done = true
		end)
		sn.sleep(4)
		if how == "kill" then
			assert(sn.killthread(handler_co) == handler_co)
		else
			assert(sn.wakeup(handler_co))
		end
		for _ = 1, 40 do
			if done then break end
			sn.sleep(1)
		end
		assert(done, "client read did not finish for " .. how)
		if how == "kill" then
			assert(got_chunk == nil and got_err ~= nil, "expected aborted stream error for kill, got chunk=" .. tostring(got_chunk) .. " err=" .. tostring(got_err))
			assert(callbacks == 1, "expected 1 on_close on killthread, got " .. callbacks)
			assert(srv2:close(300), "srv2 close failed after killthread")
		else
			assert(got_chunk == nil and got_err == nil, "expected clean EOF for " .. how .. ": " .. tostring(got_err))
			assert(callbacks == 0, "expected 0 on_close on normal return, got " .. callbacks)
		end
		st:close()
	end

	sn.error("KILLTHREAD_CLEANUP_OK")
	sn.exit()
end)
`)},
	}

	for _, jit := range []bool{false, true} {
		mode := "interp"
		if jit {
			mode = "jit"
		}
		t.Run(mode, func(t *testing.T) {
			if jit && !jitSupported() {
				t.Skip("MoeLua JIT not available in this build")
			}
			logs := &syncBuf{}
			opts := []spacenet.Option{
				spacenet.WithThreads(2),
				spacenet.WithLogOutput(logs),
				spacenet.WithContrib(sphttp.New()),
				spacenet.WithFS(customFS),
				spacenet.WithStart("main"),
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
			waitLog(t, logs, "KILLTHREAD_CLEANUP_OK", 15*time.Second)
		})
	}
}

func TestPausedConsumerKillthreadAbort(t *testing.T) {
	for _, tc := range []struct {
		name  string
		proto string
		mode  string
	}{
		{name: "h2c_sse", proto: "h2c", mode: "sse"},
		{name: "http1_sse", proto: "http1", mode: "sse"},
		{name: "h2c_send", proto: "h2c", mode: "send"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handlerBody := `
	assert(res:sse_start())
	local chunk = string.rep("x", 32768)
	for i = 1, 512 do
		if not res:sse_event("chunk", chunk, i) then break end
		writes = i
	end`
			wantCT := "text/event-stream"
			if tc.mode == "send" {
				handlerBody = `
	writes = 1
	assert(res:send(200, string.rep("a", 131072), { ["Content-Type"] = "application/octet-stream" }))`
				wantCT = "application/octet-stream"
			}
			customFS := fstest.MapFS{
				"service/main.lua": &fstest.MapFile{Data: []byte(`
local sn <const> = require "spacenet.manager"
local http <const> = require "spacenet.http"

sn.start(function()
	local co, callbacks, writes, finished = nil, 0, 0, false
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/ok" then return "online" end
		co = coroutine.running()
		res:on_close(function() callbacks = callbacks + 1 end)
` + handlerBody + `
		finished = true
	end, { h2c = true }))
	sn.dispatch("lua", function(_, _, key)
		if key == "addr" then sn.retpack(srv:addr())
		elseif key == "stats" then sn.retpack(writes, callbacks, finished)
		elseif key == "kill" then sn.retpack(sn.killthread(co) == co)
		elseif key == "stop" then sn.retpack(srv:close(500)) end
	end)
	sn.register(".bp")
	sn.error("BP_READY")
end)
`)},
			}

			logs := &syncBuf{}
			node, err := spacenet.New(
				spacenet.WithThreads(3),
				spacenet.WithLogOutput(logs),
				spacenet.WithContrib(sphttp.New()),
				spacenet.WithFS(customFS),
				spacenet.WithStart("main"),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer node.Close()
			if err := node.Start(); err != nil {
				t.Fatal(err)
			}
			waitLog(t, logs, "BP_READY", 10*time.Second)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			call := func(key string) []any {
				v, err := node.Call(ctx, ".bp", key)
				if err != nil {
					t.Fatalf("call %s: %v", key, err)
				}
				return v
			}

			addr := "http://" + call("addr")[0].(string)
			var protos stdhttp.Protocols
			if tc.proto == "h2c" {
				protos.SetUnencryptedHTTP2(true)
			} else {
				protos.SetHTTP1(true)
			}
			tr := &stdhttp.Transport{
				Protocols: &protos,
				HTTP2:     &stdhttp.HTTP2Config{MaxReceiveBufferPerStream: 65536},
			}
			defer tr.CloseIdleConnections()
			client := &stdhttp.Client{Timeout: 8 * time.Second, Transport: tr}

			st, err := client.Get(addr + "/stream")
			if err != nil {
				t.Fatalf("GET /stream: %v", err)
			}
			defer st.Body.Close()
			if !strings.HasPrefix(st.Header.Get("Content-Type"), wantCT) {
				t.Fatalf("Content-Type = %q, want prefix %q", st.Header.Get("Content-Type"), wantCT)
			}
			prev := call("stats")
			for i := 0; i < 20; i++ {
				time.Sleep(50 * time.Millisecond)
				cur := call("stats")
				if cur[0] == prev[0] && cur[0] != int64(0) {
					break
				}
				prev = cur
			}
			if prev[2] != false || prev[0] == int64(0) {
				t.Fatalf("producer did not block under backpressure: %+v", prev)
			}
			if killed := call("kill"); killed[0] != true {
				t.Fatalf("killthread failed: %+v", killed)
			}
			time.Sleep(250 * time.Millisecond)

			okResp, err := client.Get(addr + "/ok")
			if err != nil {
				t.Fatalf("GET /ok: %v", err)
			}
			body, err := io.ReadAll(okResp.Body)
			_ = okResp.Body.Close()
			if err != nil || string(body) != "online" {
				t.Fatalf("GET /ok = %q err=%v", string(body), err)
			}
			stopRes := call("stop")
			if stopRes[0] != true {
				t.Fatalf("srv:close(500) failed after aborting backpressured write: %+v", stopRes)
			}
			stats := call("stats")
			if stats[1] != int64(1) {
				t.Fatalf("expected 1 on_close callback, got %+v", stats)
			}
		})
	}
}

func TestQueuedStreamStartKillthreadReturns503(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local sn <const> = require "spacenet.manager"
local http <const> = require "spacenet.http"

sn.start(function()
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/normal" then
			assert(res:start_stream(201, { ["X-Begun"] = "yes" }))
			return
		end
		if req.path == "/after-headers" then
			assert(res:start_stream(201, { ["X-Begun"] = "yes" }))
			local co = coroutine.running()
			sn.fork(function() sn.killthread(co) end)
			sn.sleep(50)
			return
		end
		local co = coroutine.running()
		sn.fork(function() sn.killthread(co) end)
		if req.path == "/send" then
			res:send(202, "ok")
		elseif req.path == "/start" then
			res:start_stream(201, { ["X-Begun"] = "yes" })
		else
			res:sse_start()
		end
	end, { h2c = true }))
	sn.dispatch("lua", function(_, _, key)
		if key == "addr" then sn.retpack(srv:addr())
		elseif key == "stop" then sn.retpack(srv:close(500)) end
	end)
	sn.register(".qs")
	sn.error("QS_READY")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "QS_READY", 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	addrRes, err := node.Call(ctx, ".qs", "addr")
	if err != nil {
		t.Fatal(err)
	}
	baseURL := "http://" + addrRes[0].(string)

	for _, proto := range []string{"http1", "h2c"} {
		t.Run(proto, func(t *testing.T) {
			var protos stdhttp.Protocols
			if proto == "h2c" {
				protos.SetUnencryptedHTTP2(true)
			} else {
				protos.SetHTTP1(true)
			}
			tr := &stdhttp.Transport{Protocols: &protos}
			defer tr.CloseIdleConnections()
			client := &stdhttp.Client{Timeout: 5 * time.Second, Transport: tr}

			for _, p := range []string{"/normal", "/after-headers", "/send", "/start", "/sse"} {
				for i := 0; i < 20; i++ {
					resp, err := client.Post(baseURL+p, "text/plain", strings.NewReader("x"))
					if err != nil {
						if p == "/normal" {
							t.Fatalf("%s %s #%d: %v", proto, p, i, err)
						}
						// killthread during/after headers aborts the stream via ErrAbortHandler or SetWriteDeadline.
						continue
					}
					body, rerr := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					if p == "/normal" {
						if rerr != nil || resp.StatusCode != 201 || resp.Header.Get("X-Begun") != "yes" {
							t.Fatalf("%s %s #%d = %d hdr=%v err=%v", proto, p, i, resp.StatusCode, resp.Header, rerr)
						}
						continue
					}
					if p == "/after-headers" {
						if resp.StatusCode != 201 || resp.Header.Get("X-Begun") != "yes" || rerr == nil {
							t.Fatalf("%s %s #%d expected aborted 201 stream, got status=%d hdr=%v err=%v", proto, p, i, resp.StatusCode, resp.Header, rerr)
						}
						continue
					}
					if resp.StatusCode == 503 {
						if rerr != nil {
							t.Fatalf("%s %s #%d 503 read: %v", proto, p, i, rerr)
						}
						continue
					}
					switch p {
					case "/send":
						if resp.StatusCode == 202 && (rerr != nil || string(body) == "ok") {
							continue
						}
					case "/start":
						if resp.StatusCode == 201 && resp.Header.Get("X-Begun") == "yes" {
							continue
						}
					case "/sse":
						if resp.StatusCode == 200 && strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
							continue
						}
					}
					t.Fatalf("%s %s #%d got unexpected response: status=%d ct=%q body=%q err=%v", proto, p, i, resp.StatusCode, resp.Header.Get("Content-Type"), string(body), rerr)
				}
			}
		})
	}
	stopRes, err := node.Call(ctx, ".qs", "stop")
	if err != nil || stopRes[0] != true {
		t.Fatalf("stop = %+v err=%v", stopRes, err)
	}
}

func TestSendClientDisconnectFiresOnClose(t *testing.T) {
	const bodySize = 131072
	for _, proto := range []struct {
		name string
		h2c  bool
	}{
		{name: "h2c", h2c: true},
		{name: "http1", h2c: false},
	} {
		for _, path := range []string{"ok", "send", "auto"} {
			t.Run(proto.name+"/"+path, func(t *testing.T) {
				streamReq := !proto.h2c && path != "ok"
				customFS := fstest.MapFS{
					"service/main.lua": &fstest.MapFile{Data: []byte(fmt.Sprintf(`
local sn <const> = require "spacenet.manager"
local http <const> = require "spacenet.http"

sn.start(function()
	local calls, done, ok, closed = 0, false, false, false
	local entered, gate = false, nil
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/ping" then return "online" end
		res:on_close(function() calls = calls + 1 end)
		if req.method == "POST" then
			entered = true
			gate = coroutine.running()
			sn.wait()
		end
		local body = string.rep("x", %d)
		if req.path == "/auto" then
			return 200, body
		end
		ok = res:send(200, body)
		closed = res:is_closed()
		done = true
	end, { h2c = true, stream_request_body = %t }))
	sn.dispatch("lua", function(_, _, key)
		if key == "addr" then sn.retpack(srv:addr())
		elseif key == "entered" then sn.retpack(entered)
		elseif key == "release" then
			if gate then
				local co = gate
				gate = nil
				sn.wakeup(co)
			end
			sn.retpack(true)
		elseif key == "stats" then sn.retpack(calls, done, ok or false, closed)
		elseif key == "stop" then sn.retpack(srv:close(2000)) end
	end)
	sn.register(".disc")
	sn.error("DISC_READY")
end)
`, bodySize, streamReq))},
				}

				logs := &syncBuf{}
				node, err := spacenet.New(
					spacenet.WithThreads(3),
					spacenet.WithLogOutput(logs),
					spacenet.WithContrib(sphttp.New()),
					spacenet.WithFS(customFS),
					spacenet.WithStart("main"),
				)
				if err != nil {
					t.Fatal(err)
				}
				defer node.Close()
				if err := node.Start(); err != nil {
					t.Fatal(err)
				}
				waitLog(t, logs, "DISC_READY", 10*time.Second)

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				call := func(key string) []any {
					v, err := node.Call(ctx, ".disc", key)
					if err != nil {
						t.Fatalf("call %s: %v", key, err)
					}
					return v
				}

				rawAddr := call("addr")[0].(string)
				addr := "http://" + rawAddr
				var protos stdhttp.Protocols
				if proto.h2c {
					protos.SetUnencryptedHTTP2(true)
				} else {
					protos.SetHTTP1(true)
				}
				tr := &stdhttp.Transport{
					Protocols: &protos,
					HTTP2:     &stdhttp.HTTP2Config{MaxReceiveBufferPerStream: 65536},
				}
				defer tr.CloseIdleConnections()
				client := &stdhttp.Client{Timeout: 5 * time.Second, Transport: tr}

				if streamReq {
					conn, err := net.DialTimeout("tcp", rawAddr, 5*time.Second)
					if err != nil {
						t.Fatalf("dial %s: %v", rawAddr, err)
					}
					if tc, ok := conn.(*net.TCPConn); ok {
						if err := tc.SetLinger(0); err != nil {
							_ = conn.Close()
							t.Fatalf("SetLinger(0): %v", err)
						}
					}
					reqLine := fmt.Sprintf("POST /%s HTTP/1.1\r\nHost: localhost\r\nContent-Length: 10\r\n\r\n", path)
					if _, err := io.WriteString(conn, reqLine); err != nil {
						_ = conn.Close()
						t.Fatalf("write request: %v", err)
					}
					deadline := time.Now().Add(5 * time.Second)
					for call("entered")[0] != true {
						if time.Now().After(deadline) {
							_ = conn.Close()
							t.Fatal("handler did not enter")
						}
						time.Sleep(5 * time.Millisecond)
					}
					_ = conn.Close()
					time.Sleep(50 * time.Millisecond)
					if before := call("stats"); before[0] != int64(0) || before[1] != false {
						t.Fatalf("expected exchange still open before cmdResSend, got %+v", before)
					}
					call("release")
					time.Sleep(150 * time.Millisecond)
				} else {
					resp, err := client.Get(addr + "/" + path)
					if err != nil {
						t.Fatalf("GET /%s: %v", path, err)
					}
					if path == "ok" {
						body, rerr := io.ReadAll(resp.Body)
						_ = resp.Body.Close()
						if rerr != nil || len(body) != bodySize {
							t.Fatalf("GET /ok body len=%d err=%v", len(body), rerr)
						}
					} else {
						time.Sleep(60 * time.Millisecond)
						_ = resp.Body.Close()
						time.Sleep(150 * time.Millisecond)
					}
				}

				ping, err := client.Get(addr + "/ping")
				if err != nil {
					t.Fatalf("GET /ping: %v", err)
				}
				_, _ = io.ReadAll(ping.Body)
				_ = ping.Body.Close()

				if stop := call("stop"); stop[0] != true {
					t.Fatalf("stop = %+v", stop)
				}
				stats := call("stats")
				if path == "ok" {
					if stats[0] != int64(0) || stats[1] != true || stats[2] != true || stats[3] != true {
						t.Fatalf("ok stats = %+v", stats)
					}
					return
				}
				if path == "send" && (stats[1] != true || stats[2] != false || stats[3] != true) {
					t.Fatalf("%s/%s expected write failure stats, got %+v", proto.name, path, stats)
				}
				if stats[0] != int64(1) {
					t.Fatalf("%s/%s expected 1 on_close callback after client disconnect, got %+v", proto.name, path, stats)
				}
			})
		}
	}
}

func TestSyncPreWriteClientDisconnectFiresOnClose(t *testing.T) {
	for _, proto := range []struct {
		name string
		h2c  bool
	}{
		{name: "h2c", h2c: true},
		{name: "http1", h2c: false},
	} {
		paths := []string{"ok", "retry", "send", "auto", "stream", "chunk", "finish", "req_read"}
		if !proto.h2c {
			paths = append(paths, "upgrade")
		}
		for _, path := range paths {
			t.Run(proto.name+"/"+path, func(t *testing.T) {
				streamReq := path == "req_read"
				customFS := fstest.MapFS{
					"service/main.lua": &fstest.MapFile{Data: []byte(fmt.Sprintf(`
local sn <const> = require "spacenet.manager"
local http <const> = require "spacenet.http"

sn.start(function()
	local calls, done, ok, err, closed = 0, false, false, nil, false
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/ping" then return "online" end
		res:on_close(function() calls = calls + 1 end)
		if req.path == "/chunk" or req.path == "/finish" then
			assert(res:sse_start())
		end
		if req.path ~= "/ok" and req.path ~= "/retry" then
			sn.error("PREPARE")
			-- Busy-wait without yielding so evExchangeClosed stays queued in the actor mailbox.
			local untilTick = sn.now() + 25
			while sn.now() < untilTick do end
		end
		if req.path == "/retry" then
			local badOk, badErr = res:send(200, 123)
			assert(badOk == false and badErr == "response body must be a string", "unexpected bad send: " .. tostring(badErr))
			assert(res:is_closed() == false and calls == 0, "retryable arg error must not close response")
			ok, err = res:send(200, "ready")
		elseif req.path == "/auto" then
			return 200, "ready"
		elseif req.path == "/chunk" then
			ok, err = res:sse_event("done", "ready")
		elseif req.path == "/finish" then
			ok, err = res:close()
		elseif req.path == "/upgrade" then
			ok, err = res:upgrade()
		elseif req.path == "/req_read" then
			ok, err = req:read()
		elseif req.path == "/stream" then
			ok, err = res:start_stream(200)
			if ok then ok, err = res:write("ready") end
		else
			ok, err = res:send(200, "ready")
		end
		closed = res:is_closed()
		done = true
	end, { h2c = true, stream_request_body = %t }))
	sn.dispatch("lua", function(_, _, key)
		if key == "addr" then sn.retpack(srv:addr())
		elseif key == "stats" then sn.retpack(calls, done, ok or false, tostring(err), closed)
		elseif key == "stop" then sn.retpack(srv:close(500)) end
	end)
	sn.register(".prewrite")
	sn.error("PREWRITE_READY")
end)
`, streamReq))},
				}

				logs := &syncBuf{}
				node, err := spacenet.New(
					spacenet.WithThreads(3),
					spacenet.WithLogOutput(logs),
					spacenet.WithContrib(sphttp.New()),
					spacenet.WithFS(customFS),
					spacenet.WithStart("main"),
				)
				if err != nil {
					t.Fatal(err)
				}
				defer node.Close()
				if err := node.Start(); err != nil {
					t.Fatal(err)
				}
				waitLog(t, logs, "PREWRITE_READY", 10*time.Second)

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				call := func(key string) []any {
					v, err := node.Call(ctx, ".prewrite", key)
					if err != nil {
						t.Fatalf("call %s: %v", key, err)
					}
					return v
				}

				addr := "http://" + call("addr")[0].(string)
				var protos stdhttp.Protocols
				if proto.h2c {
					protos.SetUnencryptedHTTP2(true)
				} else {
					protos.SetHTTP1(true)
				}
				tr := &stdhttp.Transport{
					Protocols: &protos,
					HTTP2:     &stdhttp.HTTP2Config{MaxReceiveBufferPerStream: 65536},
				}
				defer tr.CloseIdleConnections()
				client := &stdhttp.Client{Timeout: 5 * time.Second, Transport: tr}

				reqCtx, cancelReq := context.WithCancel(ctx)
				defer cancelReq()
				req, err := stdhttp.NewRequestWithContext(reqCtx, stdhttp.MethodGet, addr+"/"+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				got := make(chan error, 1)
				go func() {
					if path == "upgrade" {
						conn, _, derr := websocket.Dial(reqCtx, "ws"+strings.TrimPrefix(addr, "http")+"/upgrade", &websocket.DialOptions{HTTPClient: client})
						if conn != nil {
							_ = conn.CloseNow()
						}
						got <- derr
						return
					}
					resp, derr := client.Do(req)
					if derr == nil {
						body, rerr := io.ReadAll(resp.Body)
						_ = resp.Body.Close()
						if rerr != nil {
							derr = rerr
						} else if resp.StatusCode != stdhttp.StatusOK || string(body) != "ready" {
							derr = fmt.Errorf("unexpected status=%d body=%q", resp.StatusCode, body)
						}
					}
					got <- derr
				}()

				if path != "ok" && path != "retry" {
					waitLog(t, logs, "PREPARE", 5*time.Second)
					cancelReq()
					if derr := <-got; !errors.Is(derr, context.Canceled) {
						t.Fatalf("%s/%s expected context.Canceled, got %v", proto.name, path, derr)
					}
					time.Sleep(350 * time.Millisecond)
				} else {
					if derr := <-got; derr != nil {
						t.Fatalf("%s/%s request failed: %v", proto.name, path, derr)
					}
				}

				ping, err := client.Get(addr + "/ping")
				if err != nil {
					t.Fatalf("GET /ping: %v", err)
				}
				_, _ = io.ReadAll(ping.Body)
				_ = ping.Body.Close()

				if stop := call("stop"); stop[0] != true {
					t.Fatalf("stop = %+v", stop)
				}
				stats := call("stats")
				if path == "ok" || path == "retry" {
					if stats[0] != int64(0) || stats[1] != true || stats[2] != true || stats[4] != true {
						t.Fatalf("%s/%s stats = %+v", proto.name, path, stats)
					}
					return
				}
				if path != "auto" && path != "finish" {
					if stats[1] != true || stats[2] != false || stats[3] != "http exchange closed" || stats[4] != true {
						t.Fatalf("%s/%s expected closed error stats, got %+v", proto.name, path, stats)
					}
				}
				if stats[0] != int64(1) {
					t.Fatalf("%s/%s expected 1 on_close callback after sync disconnect, got %+v", proto.name, path, stats)
				}
				if path == "finish" && stats[4] != true {
					t.Fatalf("%s/%s expected closed=true, got %+v", proto.name, path, stats)
				}
			})
		}
	}
}

func TestAutoSendRejectedAndPostHeadersAbort(t *testing.T) {
	customFS := fstest.MapFS{
		"service/main.lua": &fstest.MapFile{Data: []byte(`
local sn <const> = require "spacenet.manager"
local http <const> = require "spacenet.http"

sn.start(function()
	local counts = { body = 0, header = 0, stream_err = 0 }
	local srv = assert(http.listen("127.0.0.1:0", function(req, res)
		if req.path == "/bad-body" then
			res:on_close(function() counts.body = counts.body + 1 end)
			return 200, {}
		elseif req.path == "/bad-header" then
			res:on_close(function() counts.header = counts.header + 1 end)
			return 200, "ok", { [1] = "bad" }
		elseif req.path == "/stream-err" then
			res:on_close(function() counts.stream_err = counts.stream_err + 1 end)
			assert(res:start_stream(200))
			assert(res:write("partial"))
			error("boom after flush")
		end
		return 200, "ok"
	end, { h2c = true }))
	sn.dispatch("lua", function(_, _, key)
		if key == "addr" then sn.retpack(srv:addr())
		elseif key == "counts" then sn.retpack(counts.body, counts.header, counts.stream_err)
		elseif key == "stop" then sn.retpack(srv:close(1000)) end
	end)
	sn.register(".abort")
	sn.error("ABORT_READY")
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(3),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sphttp.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("main"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "ABORT_READY", 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	call := func(key string) []any {
		v, err := node.Call(ctx, ".abort", key)
		if err != nil {
			t.Fatalf("call %s: %v", key, err)
		}
		return v
	}
	addr := "http://" + call("addr")[0].(string)

	for _, proto := range []struct {
		name string
		h2c  bool
	}{
		{name: "http1", h2c: false},
		{name: "h2c", h2c: true},
	} {
		t.Run(proto.name, func(t *testing.T) {
			var protos stdhttp.Protocols
			if proto.h2c {
				protos.SetUnencryptedHTTP2(true)
			} else {
				protos.SetHTTP1(true)
			}
			tr := &stdhttp.Transport{Protocols: &protos}
			defer tr.CloseIdleConnections()
			client := &stdhttp.Client{Timeout: 5 * time.Second, Transport: tr}

			for _, p := range []string{"/bad-body", "/bad-header"} {
				resp, err := client.Get(addr + p)
				if err != nil {
					t.Fatalf("GET %s: %v", p, err)
				}
				_, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if rerr != nil || resp.StatusCode != stdhttp.StatusInternalServerError {
					t.Fatalf("GET %s = %d err=%v, want 500", p, resp.StatusCode, rerr)
				}
			}

			resp, err := client.Get(addr + "/stream-err")
			if err == nil {
				body, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if rerr == nil {
					t.Fatalf("GET /stream-err succeeded with clean EOF status=%d body=%q; want transport abort", resp.StatusCode, body)
				}
			}
		})
	}

	if stop := call("stop"); stop[0] != true {
		t.Fatalf("stop = %+v", stop)
	}
	counts := call("counts")
	if counts[0] != int64(2) || counts[1] != int64(2) || counts[2] != int64(2) {
		t.Fatalf("counts = %+v, want [2 2 2]", counts)
	}
}
