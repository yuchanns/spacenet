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
		t.Run(mode.name, func(t *testing.T) {
			if mode.jit {
				requireJIT(t)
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
local md5 = require "md5"
local md5core = require "md5.core"

spacenet.start(function()
	-- 1. DH exchange/secret with random keys and x >= dhPrime boundary (0xffffffffffffffff).
	for _, pair in ipairs({
		{ crypt.randomkey(), crypt.randomkey() },
		{ "\xff\xff\xff\xff\xff\xff\xff\xff", "\x01\x02\x03\x04\x05\x06\x07\x08" },
	}) do
		local e1, e2 = crypt.dhexchange(pair[1]), crypt.dhexchange(pair[2])
		assert(crypt.dhsecret(e2, pair[1]) == crypt.dhsecret(e1, pair[2]))
	end

	-- 2. hmac64_md5, md5.sumhexa, md5.crypt/decrypt, and md5.exor.
	local a, b = crypt.hashkey("alice"), crypt.hashkey("bob")
	local m = md5.sum((a .. b):rep(3))
	assert(crypt.hmac64_md5(a, b) == crypt.xor_str(m:sub(1, 8), m:sub(9, 16)))
	assert(md5.sumhexa("hello") == "5d41402abc4b2a76b9719d911017c592")
	assert(md5.decrypt(md5.crypt("secret payload", "mykey", "12345678"), "mykey") == "secret payload")
	assert(md5core.exor("\x0f\xf0\xaa", "\xff\x0f\x55") == "\xf0\xff\xff")
	assert(not pcall(md5core.exor, "ab", "a"))

	-- 3. Hex & Base64 round-trip across 0..256 bytes + lenient rules & error wording.
	local raw = {}
	for i = 0, 255 do raw[#raw + 1] = string.char(i) end
	local allBytes = table.concat(raw)
	for n = 0, 256 do
		local sub = allBytes:sub(1, n)
		local h = crypt.hexencode(sub)
		assert(#h == n * 2 and crypt.hexdecode(h) == sub and crypt.hexdecode(h:upper()) == sub)
		assert(crypt.base64decode(crypt.base64encode(sub)) == sub)
	end
	for _, tc in ipairs({
		{ "abc", "Invalid hex text size 3" },
		{ "zz", "Invalid hex text" },
	}) do
		local ok, err = pcall(crypt.hexdecode, tc[1])
		assert(not ok and tostring(err):find(tc[2], 1, true), tc[1] .. " -> " .. tostring(err))
	end
	for _, tc in ipairs({
		{ "QQ", "A" },
		{ "QUI", "AB" },
		{ "Q Q =\n=", "A" },
		{ "QQ==QQ==", "AA" },
	}) do
		assert(crypt.base64decode(tc[1]) == tc[2], "base64decode(" .. tc[1] .. ")")
	end
	for _, bad in ipairs({ "QR==", "QUJ=", "===", "   ", "QQ==\n" }) do
		local ok, err = pcall(crypt.base64decode, bad)
		assert(not ok and tostring(err):find("Invalid base64 text", 1, true), bad .. " -> " .. tostring(err))
	end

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
