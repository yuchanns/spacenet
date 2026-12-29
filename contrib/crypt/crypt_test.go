package crypt_test

import (
	"bytes"
	"io/fs"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/contrib/crypt"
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

func TestNativeCryptAndMD5(t *testing.T) {
	customFS := fstest.MapFS{
		"service/crypt_native.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local crypt = require "spacenet.crypt"
local md5 = require "md5"

spacenet.start(function()
	local k1 = crypt.randomkey()
	local k2 = crypt.randomkey()
	local e1 = crypt.dhexchange(k1)
	local e2 = crypt.dhexchange(k2)
	assert(crypt.dhsecret(e2, k1) == crypt.dhsecret(e1, k2))

	local a = crypt.hashkey("alice")
	local b = crypt.hashkey("bob")
	local h1 = crypt.hmac64_md5(a, b)
	local m = md5.sum((a..b):rep(3))
	local h2 = crypt.xor_str(m:sub(1,8), m:sub(9,16))
	assert(h1 == h2)

	assert(crypt.hexdecode(crypt.hexencode("\x00\x01\xfe\xff")) == "\x00\x01\xfe\xff")
	assert(crypt.base64decode(crypt.base64encode("spacenet-moelua")) == "spacenet-moelua")
	assert(md5.sumhexa("hello") == "5d41402abc4b2a76b9719d911017c592")
	local enc = md5.crypt("secret payload", "mykey", "12345678")
	assert(md5.decrypt(enc, "mykey") == "secret payload")

	spacenet.error("CRYPT_NATIVE_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(crypt.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("crypt_native"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "CRYPT_NATIVE_OK")
}

func jitSupported() bool {
	s, err := moelua.New(moelua.WithJIT())
	if err != nil {
		return false
	}
	defer s.Close()
	return s.JITEnabled()
}

func TestUpstreamCryptAndSHA1Vectors(t *testing.T) {
	customFS := fstest.MapFS{
		"skynet_alias.lua": &fstest.MapFile{Data: []byte(skynetAliasPreload)},
		"service/crypt_suite.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"

spacenet.start(function()
	-- Run unmodified upstream testcrypt.lua and 199-vector SHA1/HMAC-SHA1 suite via user preload alias.
	dofile("./test/testcrypt.lua")
	assert(loadfile("./test/testsha.lua"))()

	spacenet.error("CRYPT_ALL_PASSED")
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
			if mode.jit && !jitSupported() {
				t.Skip("JIT disabled or unsupported in this build")
			}
			logs := &syncBuf{}
			stdout := &syncBuf{}
			opts := []spacenet.Option{
				spacenet.WithThreads(2),
				spacenet.WithLogOutput(logs),
				spacenet.WithOutput(stdout),
				spacenet.WithContrib(crypt.New()),
				spacenet.WithFS(customFS),
				spacenet.WithFS(onlyDirsFS{base: os.DirFS("../../third_party/skynet"), dirs: []string{"test"}}),
				spacenet.WithEnv("preload", "./skynet_alias.lua"),
				spacenet.WithStart("crypt_suite"),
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
			waitLog(t, logs, "CRYPT_ALL_PASSED")
			if !strings.Contains(stdout.String(), "199") {
				t.Fatalf("expected all 199 SHA1 vectors to execute:\n%s", stdout.String())
			}
			if strings.Contains(logs.String(), "lua call [") {
				t.Fatalf("crypt suite errored:\n%s", logs.String())
			}
		})
	}
}

func TestCryptStdlibEdgeCases(t *testing.T) {
	customFS := fstest.MapFS{
		"service/crypt_edge.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local crypt = require "spacenet.crypt"
local md5core = require "md5.core"

spacenet.start(function()
	-- 1. Hex encode/decode round-trip across 0..256 bytes + uppercase + error wording
	local raw = {}
	for i = 0, 255 do raw[#raw + 1] = string.char(i) end
	local allBytes = table.concat(raw)
	for n = 0, 256 do
		local sub = allBytes:sub(1, n)
		local h = crypt.hexencode(sub)
		assert(#h == n * 2 and crypt.hexdecode(h) == sub and crypt.hexdecode(h:upper()) == sub)
	end
	local okOdd, errOdd = pcall(crypt.hexdecode, "abc")
	assert(not okOdd and tostring(errOdd):find("Invalid hex text size 3", 1, true), tostring(errOdd))
	local okBad, errBad = pcall(crypt.hexdecode, "zz")
	assert(not okBad and tostring(errBad):find("Invalid hex text", 1, true), tostring(errBad))

	-- 2. Base64 encode/decode + Skynet lenient rules (missing padding, non-alphabet skipping,
	--    concatenated 4-char groups) + strict unused-bit & invalid-padding rejection
	for n = 0, 256 do
		local sub = allBytes:sub(1, n)
		assert(crypt.base64decode(crypt.base64encode(sub)) == sub)
	end
	assert(crypt.base64decode("QQ") == "A")
	assert(crypt.base64decode("QUI") == "AB")
	assert(crypt.base64decode("Q Q =\n=") == "A")
	assert(crypt.base64decode("QQ==QQ==") == "AA")
	for _, bad in ipairs({"QR==", "QUJ=", "===", "   ", "QQ==\n"}) do
		local ok, err = pcall(crypt.base64decode, bad)
		assert(not ok and tostring(err):find("Invalid base64 text", 1, true), bad .. " -> " .. tostring(err))
	end

	-- 3. md5.exor equal-length XOR + mismatch error
	assert(md5core.exor("\x0f\xf0\xaa", "\xff\x0f\x55") == "\xf0\xff\xff")
	assert(not pcall(md5core.exor, "ab", "a"))

	-- 4. DH exchange / secret including x >= dhPrime boundary (0xffffffffffffffff)
	local k1 = "\xff\xff\xff\xff\xff\xff\xff\xff"
	local k2 = "\x01\x02\x03\x04\x05\x06\x07\x08"
	local p1 = crypt.dhexchange(k1)
	local p2 = crypt.dhexchange(k2)
	assert(crypt.dhsecret(p1, k2) == crypt.dhsecret(p2, k1))

	spacenet.error("CRYPT_STDLIB_EDGE_OK")
	spacenet.exit()
end)
`)},
	}
	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(crypt.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("crypt_edge"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "CRYPT_STDLIB_EDGE_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("crypt edge test errored:\n%s", logs.String())
	}
}
