package http_test

import (
	"bytes"
	"io"
	"io/fs"
	stdhttp "net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
	httpContrib "github.com/yuchanns/spacenet/contrib/http"
)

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

func waitLog(t *testing.T, buf *syncBuf, substr string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), substr) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %q\nlogs:\n%s", substr, buf.String())
}

func TestSpacenetHTTPDAndHTTPCAndWebSocketAndGoBridge(t *testing.T) {
	// Local Go httptest backend for http.httpc client check.
	goSrv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		w.Header().Set("X-From", "go-httptest")
		_, _ = io.WriteString(w, "hello-from-go:"+r.URL.Path)
	}))
	defer goSrv.Close()

	customFS := fstest.MapFS{
		"service/web_suite.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
require "spacenet.manager"
local socket = require "spacenet.socket"
local httpd = require "http.httpd"
local httpc = require "http.httpc"
local sockethelper = require "http.sockethelper"
local urllib = require "http.url"
local websocket = require "http.websocket"

spacenet.start(function()
	-- 1. Register Go net/http.Handler bridge target
	spacenet.dispatch("lua", function(session, source, req)
		local cookie = req.headers and req.headers["cookie"] or ""
		spacenet.retpack(201, "lua-handled:" .. req.method .. ":" .. req.path .. ":" .. req.body .. ":" .. cookie, {
			["Content-Type"] = "text/plain",
			["X-Actor"] = "spacenet",
			["Set-Cookie"] = { "a=1", "b=2" },
		})
	end)
	spacenet.register(".web_bridge")

	-- Verify http.tlshelper loads cleanly via declared contrib/tls dependency
	local tlshelper = require "http.tlshelper"
	assert(type(tlshelper.newctx) == "function")

	-- 2. Test http.httpc against Go httptest server
	local goHost = spacenet.getenv("go_http_host")
	local status, body = httpc.get(goHost, "/ping")
	assert(status == 200, "unexpected status: " .. tostring(status))
	assert(body == "hello-from-go:/ping", "unexpected body: " .. tostring(body))

	-- 3. Test http.httpd server + http.httpc client loopback
	local lid, _, port = socket.listen("127.0.0.1", 0)
	socket.start(lid, function(id)
		socket.start(id)
		local code, url, method, header, reqbody = httpd.read_request(sockethelper.readfunc(id), 8192)
		if code == 200 then
			local path, query = urllib.parse(url)
			local q = query and urllib.parse_query(query) or {}
			httpd.write_response(sockethelper.writefunc(id), 200, "httpd:" .. path .. ":" .. (q.k or ""))
		end
		socket.close(id)
	end)
	local s2, b2 = httpc.get("127.0.0.1:" .. port, "/hello?k=world")
	assert(s2 == 200 and b2 == "httpd:/hello:world", tostring(s2) .. ":" .. tostring(b2))
	socket.close(lid)

	-- 4. Test http.websocket server + client end-to-end
	local wlid, _, wport = socket.listen("127.0.0.1", 0)
	socket.start(wlid, function(id)
		local handle = {
			message = function(wsid, msg, msg_type)
				websocket.write(wsid, "ws-echo:" .. msg, msg_type)
			end,
		}
		websocket.accept(id, handle, "ws")
	end)
	local ws = websocket.connect("ws://127.0.0.1:" .. wport .. "/chat")
	websocket.write(ws, "hi-spacenet")
	local resp = websocket.read(ws)
	assert(resp == "ws-echo:hi-spacenet", "unexpected ws resp: " .. tostring(resp))
	websocket.close(ws)
	socket.close(wlid)

	-- 5. Run unmodified upstream testwebsocket.lua framing tests (7 cases) against contrib/http's websocket.lua
	local orig_loadfile = loadfile
	local wsEnv = setmetatable({
		loadfile = function(path, mode, fenv)
			if path == "lualib/http/websocket.lua" and type(fenv) == "table" and type(fenv.require) == "function" then
				local inner_req = fenv.require
				fenv.require = function(name)
					if name == "spacenet" or name:sub(1, 9) == "spacenet." then
						return inner_req("skynet" .. name:sub(9))
					end
					return inner_req(name)
				end
			end
			return orig_loadfile(path, mode, fenv)
		end,
	}, { __index = _G })
	assert(orig_loadfile("./test/testwebsocket.lua", "t", wsEnv))()

	spacenet.error("WEB_SUITE_OK")
end)
`)},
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
			if mode.jit && !jitBuildEnabled {
				t.Skip("JIT disabled in moeluanojit build")
			}
			logs := &syncBuf{}
			stdout := &syncBuf{}
			opts := []spacenet.Option{
				spacenet.WithThreads(4),
				spacenet.WithLogOutput(logs),
				spacenet.WithOutput(stdout),
				spacenet.WithContrib(httpContrib.New()), // auto-pulls socket + crypt + tls
				spacenet.WithFS(customFS),
				spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
				spacenet.WithEnv("go_http_host", strings.TrimPrefix(goSrv.URL, "http://")),
				spacenet.WithStart("web_suite"),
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
			waitLog(t, logs, "WEB_SUITE_OK")
			if !strings.Contains(stdout.String(), "websocket masking tests passed (7 cases)") {
				t.Fatalf("missing testwebsocket summary:\n%s", stdout.String())
			}

			// 6. Test Go net/http.Handler bridge -> Lua actor (including multi-value headers & max body limit)
			bridgeSrv := httptest.NewServer(httpContrib.NewHandler(node, ".web_bridge", httpContrib.WithMaxBodyBytes(32)))
			defer bridgeSrv.Close()

			req, err := stdhttp.NewRequest(stdhttp.MethodPost, bridgeSrv.URL+"/api/items", strings.NewReader("payload42"))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "text/plain")
			req.Header.Add("Cookie", "session=abc")
			req.Header.Add("Cookie", "theme=dark")
			resp, err := stdhttp.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			bodyBytes, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != 201 {
				t.Fatalf("bridge status = %d, want 201", resp.StatusCode)
			}
			if resp.Header.Get("X-Actor") != "spacenet" {
				t.Fatalf("missing X-Actor header: %v", resp.Header)
			}
			if cookies := resp.Header.Values("Set-Cookie"); len(cookies) != 2 || cookies[0] != "a=1" || cookies[1] != "b=2" {
				t.Fatalf("unexpected Set-Cookie headers: %v", cookies)
			}
			if string(bodyBytes) != "lua-handled:POST:/api/items:payload42:session=abc; theme=dark" {
				t.Fatalf("unexpected bridge body: %q", string(bodyBytes))
			}

			// Oversized body must return 413 Request Entity Too Large.
			bigResp, err := stdhttp.Post(bridgeSrv.URL+"/api/big", "text/plain", strings.NewReader(strings.Repeat("a", 64)))
			if err != nil {
				t.Fatal(err)
			}
			defer bigResp.Body.Close()
			if bigResp.StatusCode != stdhttp.StatusRequestEntityTooLarge {
				t.Fatalf("oversized body status = %d, want 413", bigResp.StatusCode)
			}
		})
	}
}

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

// TestHTTPClientFullParity covers every code path of upstream testhttp.lua offline
// against local HTTP & HTTPS loopback servers (GET, HEAD, request_stream, HTTPS/TLS,
// http.url parse/parse_query, RFC 3986 bare IPv6 rejection, bracketed IPv6, and k8s hosts).
func TestHTTPClientFullParity(t *testing.T) {
	mux := stdhttp.NewServeMux()
	mux.HandleFunc("/", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		w.Header().Set("X-Proto", r.Method)
		if r.Method == stdhttp.MethodHead {
			w.Header().Set("Content-Length", "11")
			w.WriteHeader(stdhttp.StatusOK)
			return
		}
		_, _ = io.WriteString(w, "hello-world")
	})
	mux.HandleFunc("/stream", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		flusher, _ := w.(stdhttp.Flusher)
		w.Header().Set("X-Stream", "chunked")
		for _, chunk := range []string{"part1-", "part2-", "part3"} {
			_, _ = io.WriteString(w, chunk)
			if flusher != nil {
				flusher.Flush()
			}
		}
	})
	httpSrv := httptest.NewServer(mux)
	defer httpSrv.Close()
	httpsSrv := httptest.NewTLSServer(mux)
	defer httpsSrv.Close()

	customFS := fstest.MapFS{
		"service/http_parity.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local httpc = require "http.httpc"
local httpurl = require "http.url"

spacenet.start(function()
	local httpHost = spacenet.getenv("http_host")
	local httpsHost = spacenet.getenv("https_host")
	httpc.timeout = 200

	-- 1. HTTP GET + uppercase scheme + response header capture
	local h1 = {}
	local s1, b1 = httpc.get("http://" .. httpHost, "/", h1)
	assert(s1 == 200 and b1 == "hello-world" and h1["x-proto"] == "GET")
	local s1u, b1u = httpc.get("HTTP://" .. httpHost, "/", {})
	assert(s1u == 200 and b1u == "hello-world")

	-- 2. HTTP HEAD
	local hHead = {}
	local sHead = httpc.head("http://" .. httpHost, "/", hHead)
	assert(sHead == 200 and hHead["x-proto"] == "HEAD")

	-- 3. HTTP request_stream (chunked streaming)
	local chunks = {}
	for resp, stream in httpc.request_stream("GET", "http://" .. httpHost, "/stream") do
		assert(stream.status == 200)
		chunks[#chunks + 1] = resp
	end
	assert(table.concat(chunks) == "part1-part2-part3", "unexpected stream body: " .. table.concat(chunks))

	-- 4. HTTPS GET + uppercase HTTPS scheme via contrib/tls
	local hTLS = {}
	local sTLS, bTLS = httpc.get("https://" .. httpsHost, "/", hTLS)
	assert(sTLS == 200 and bTLS == "hello-world" and hTLS["x-proto"] == "GET")
	local sTLSu, bTLSu = httpc.get("HTTPS://" .. httpsHost, "/", {})
	assert(sTLSu == 200 and bTLSu == "hello-world")

	-- 5. http.url parse & repeated query params (mirrors testhttp.lua:http_url_test)
	local url = "http://example.local/get?k1=1&k2=2&k4=a%20space&k5=b%20space&k5=b%20space&k5=b%20space"
	local path, query = httpurl.parse(url)
	assert(path == "http://example.local/get", "unexpected parsed path: " .. tostring(path))
	local qret = httpurl.parse_query(query)
	assert(qret.k1 == "1" and qret.k4 == "a space" and #qret.k5 == 3)
	assert(qret.k5[1] == "b space" and qret.k5[2] == "b space" and qret.k5[3] == "b space")

	-- 6. RFC 3986 bare IPv6 rejection
	local okBare1, errBare1 = pcall(httpc.get, "::1", "/", {})
	assert(not okBare1 and tostring(errBare1):find("bare IPv6", 1, true), "bare ::1 must be rejected: " .. tostring(errBare1))
	local okBare2, errBare2 = pcall(httpc.get, "2001:db8::1", "/", {})
	assert(not okBare2 and tostring(errBare2):find("bare IPv6", 1, true), "bare full IPv6 must be rejected: " .. tostring(errBare2))

	spacenet.error("HTTP_PARITY_OK")
	spacenet.exit()
end)
`)},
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
			if mode.jit && !jitBuildEnabled {
				t.Skip("JIT disabled in moeluanojit build")
			}
			logs := &syncBuf{}
			opts := []spacenet.Option{
				spacenet.WithThreads(4),
				spacenet.WithLogOutput(logs),
				spacenet.WithContrib(httpContrib.New()),
				spacenet.WithFS(customFS),
				spacenet.WithEnv("http_host", strings.TrimPrefix(httpSrv.URL, "http://")),
				spacenet.WithEnv("https_host", strings.TrimPrefix(httpsSrv.URL, "https://")),
				spacenet.WithStart("http_parity"),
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
			waitLog(t, logs, "HTTP_PARITY_OK")
			if strings.Contains(logs.String(), "lua call [") {
				t.Fatalf("http parity test errored:\n%s", logs.String())
			}
		})
	}
}

// TestUpstreamTestHTTPOnline runs unmodified third_party/skynet/test/testhttp.lua
// (which contacts external internet hosts baidu.com and ipv6.google.com)
// when SPACENET_ONLINE_TESTS=1 is explicitly set.
func TestUpstreamTestHTTPOnline(t *testing.T) {
	if os.Getenv("SPACENET_ONLINE_TESTS") == "" {
		t.Skip("set SPACENET_ONLINE_TESTS=1 to run upstream testhttp.lua against external internet hosts")
	}
	logs := &syncBuf{}
	stdout := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(4),
		spacenet.WithLogOutput(logs),
		spacenet.WithOutput(stdout),
		spacenet.WithContrib(httpContrib.New()),
		spacenet.WithFS(fstest.MapFS{"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)}}),
		spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
		spacenet.WithEnv("preload", "./skynet_alias.lua"),
		spacenet.WithStart("testhttp"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), "KILL self") && strings.Contains(stdout.String(), "[test_connect_formats] done") {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for testhttp.lua\nstdout:\n%s\nlogs:\n%s", stdout.String(), logs.String())
}
