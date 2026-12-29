package sproto_test

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/contrib/sproto"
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

func TestSprotoEncodeDecodeRPCAndEmptyResponse(t *testing.T) {
	customFS := fstest.MapFS{
		"service/sp_test.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local sproto = require "sproto"
local sprotoparser = require "sprotoparser"
local sprotoloader = require "sprotoloader"

spacenet.start(function()
	local schema = sprotoparser.parse [[
.package {
	type 0 : integer
	session 1 : integer
}

.Phone {
	number 0 : string
	type 1 : integer
}

.Person {
	name 0 : string
	id 1 : integer
	email 2 : string
	phone 3 : *Phone
	scores 4 : *integer
	price 5 : integer(2)
	ratio 6 : double
	active 7 : boolean
	flags 8 : *boolean
	tags 9 : *string
	by_id 10 : *Phone(type)
}

foobar 1 {
	request {
		what 0 : string
	}
	response {
		ok 0 : boolean
		reply 1 : string
	}
}

ping 2 {
	response nil
}
]]

	-- Save & reload via sprotoloader (verifies per-node slot isolation)
	sprotoloader.save(schema, 1)
	local sp = sprotoloader.load(1)

	-- Full struct encode / pack / unpack / decode round-trip
	local person = {
		name = "Alice",
		id = 1000000000001, -- 64-bit integer
		email = "alice@spacenet.dev",
		phone = {
			{ number = "123-456", type = 1 },
			{ number = "789-012", type = 2 },
		},
		scores = { 10, -5, 1000000000002 },
		price = 19.95,
		ratio = 0.618,
		active = true,
		flags = { true, false, true },
		tags = { "hero", "mage" },
		by_id = {
			[1] = { number = "111", type = 1 },
			[2] = { number = "222", type = 2 },
		},
	}

	local bin = sp:encode("Person", person)
	local packed = sproto.pack(bin)
	local unpacked = sproto.unpack(packed)
	local decoded = sp:decode("Person", unpacked)
	local pdec = sp:pdecode("Person", sp:pencode("Person", person))
	assert(pdec.name == "Alice" and pdec.id == 1000000000001)

	assert(decoded.name == "Alice")
	assert(decoded.id == 1000000000001)
	assert(decoded.phone[2].number == "789-012")
	assert(decoded.scores[2] == -5 and decoded.scores[3] == 1000000000002)
	assert(math.abs(decoded.price - 19.95) < 0.001)
	assert(math.abs(decoded.ratio - 0.618) < 1e-9)
	assert(decoded.active == true)
	assert(decoded.flags[1] == true and decoded.flags[2] == false and decoded.flags[3] == true)
	assert(decoded.tags[2] == "mage")
	assert(decoded.by_id[1].number == "111" and decoded.by_id[2].number == "222")

	-- RPC host + attach (including empty response sentinel LightUDToken(0)!)
	local host = sp:host("package")
	local reqFn = host:attach(sp)

	local pkt1 = reqFn("foobar", { what = "hello" }, 1)
	local typ, name, args, respFn = host:dispatch(pkt1)
	assert(typ == "REQUEST" and name == "foobar" and args.what == "hello")
	local respPkt1 = respFn({ ok = true, reply = "world" })
	local rtyp, rses, rargs = host:dispatch(respPkt1)
	assert(rtyp == "RESPONSE" and rses == 1 and rargs.ok == true and rargs.reply == "world")

	-- Test 'response nil' (confirm protocol relying on truthy LightUDToken(0))
	local pkt2 = reqFn("ping", nil, 2)
	local t2, n2, _, respFn2 = host:dispatch(pkt2)
	assert(t2 == "REQUEST" and n2 == "ping" and respFn2 ~= nil)
	local respPkt2 = respFn2()
	local rt2, rs2 = host:dispatch(respPkt2)
	assert(rt2 == "RESPONSE" and rs2 == 2)

	-- Default table generation
	local def = sp:default("Person")
	assert(def.name == "" and def.id == 0 and def.active == false)

	-- Chained __index lookup (object -> class -> base)
	local base = { number = "999-000", type = 7 }
	local cls = setmetatable({}, { __index = base })
	local obj = setmetatable({}, { __index = cls })
	local chainedDec = sp:decode("Phone", sp:encode("Phone", obj))
	assert(chainedDec.number == "999-000" and chainedDec.type == 7, "chained __index failed")

	-- Non-table nested struct and struct-array element must error, not silently omit
	local okNested = pcall(function() sp:encode("Person", { name = "bad", phone = { 17 } }) end)
	assert(not okNested, "expected error for scalar struct array element")
	local okSubSchema = sprotoparser.parse [[
.Child { id 0 : integer }
.Root { child 0 : Child }
]]
	local sp2 = sproto.new(okSubSchema)
	local okScalarStruct = pcall(function() sp2:encode("Root", { child = 17 }) end)
	assert(not okScalarStruct, "expected error for scalar nested struct")

	-- Schema inline uint16 tag overflow must be rejected
	local okTagOverflow = pcall(sprotoparser.parse, ".Bad { x 32768 : integer }")
	assert(not okTagOverflow, "expected error for overflowing field tag 32768")
	local okProtoOverflow = pcall(sprotoparser.parse, "badproto 32768 { response nil }")
	assert(not okProtoOverflow, "expected error for overflowing protocol tag 32768")

	spacenet.error("SPROTO_ALL_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sproto.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("sp_test"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "SPROTO_ALL_OK")
}

// TestSprotoParityHardening verifies lsproto.c alignment:
// - metamethod-respecting array encoding (__index proxies such as sharetable/datasheet)
// - __newindex dispatch when decoding into a caller-provided table
// - int64 overflow rejection on float64 values (plain and decimal integer)
// - sproto.core.dumpproto output format
// - ENCODE_MAXSIZE (16 MiB) enforcement
// - saveproto/loadproto strict slot index validation
func TestSprotoParityHardening(t *testing.T) {
	customFS := fstest.MapFS{
		"service/sp_parity.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local sproto = require "sproto"
local core = require "sproto.core"
local sprotoparser = require "sprotoparser"

spacenet.start(function()
	local binSchema = sprotoparser.parse [[
.Item {
	id 0 : integer
	name 1 : string
}
.Payload {
	ints 0 : *integer
	dbls 1 : *double
	bools 2 : *boolean
	strs 3 : *string
	items 4 : *Item
	big 5 : integer
	dec 6 : integer(2)
	blob 7 : string
}
echo 1 {
	request Payload
	response nil
}
]]
	local sp = sproto.new(binSchema)

	-- 1. dumpproto writes schema summary to node Output
	core.dumpproto(sp.__cobj)

	-- 2. Array encoding through empty proxy tables with __index metamethod
	local function roProxy(t)
		return setmetatable({}, {
			__index = function(_, k) return t[k] end,
		})
	end
	local proxyInput = roProxy({
		ints = roProxy({ 10, -20, 5000000000 }),
		dbls = roProxy({ 1.5, 2.5 }),
		bools = roProxy({ true, false, true }),
		strs = roProxy({ "alpha", "beta" }),
		items = roProxy({
			roProxy({ id = 1, name = "sword" }),
			roProxy({ id = 2, name = "shield" }),
		}),
		big = 42,
		dec = 12.34,
	})
	local enc = sp:encode("Payload", proxyInput)
	local dec = sp:decode("Payload", enc)
	assert(dec.ints[1] == 10 and dec.ints[2] == -20 and dec.ints[3] == 5000000000, "proxy int array mismatch")
	assert(dec.dbls[1] == 1.5 and dec.dbls[2] == 2.5, "proxy double array mismatch")
	assert(dec.bools[1] == true and dec.bools[2] == false and dec.bools[3] == true, "proxy bool array mismatch")
	assert(dec.strs[1] == "alpha" and dec.strs[2] == "beta", "proxy string array mismatch")
	assert(dec.items[1].name == "sword" and dec.items[2].id == 2, "proxy struct array mismatch")
	assert(dec.big == 42 and math.abs(dec.dec - 12.34) < 0.001, "proxy scalar mismatch")

	-- 3. Decode into caller-supplied table with __newindex metamethod
	local recorded = {}
	local sink = setmetatable({}, {
		__newindex = function(_, k, v)
			recorded[k] = v
		end,
	})
	local tp = core.querytype(sp.__cobj, "Payload")
	local outTbl, nread = core.decode(tp, enc, sink)
	assert(outTbl == sink and nread == #enc)
	assert(recorded.big == 42 and recorded.strs[2] == "beta" and recorded.items[1].name == "sword", "__newindex did not intercept decode")

	-- 4. Float-to-int64 overflow must error cleanly (both plain and decimal)
	local okHuge = pcall(function() sp:encode("Payload", { big = 1e20 }) end)
	assert(not okHuge, "1e20 must fail integer encode")
	local okNegHuge = pcall(function() sp:encode("Payload", { big = -1e20 }) end)
	assert(not okNegHuge, "-1e20 must fail integer encode")
	local okDecOverflow = pcall(function() sp:encode("Payload", { dec = 1e20 }) end)
	assert(not okDecOverflow, "1e20 must fail decimal encode")

	-- 5. ENCODE_MAXSIZE (16 MiB) enforced on encode, pack, and unpack
	local huge = string.rep("A", 16 * 1024 * 1024 + 64)
	local okHugeEnc = pcall(function() sp:encode("Payload", { blob = huge }) end)
	assert(not okHugeEnc, "encode > 16 MiB must fail")
	local okHugePack = pcall(sproto.pack, huge)
	assert(not okHugePack, "pack > 16 MiB must fail")
	-- 2 MiB + 16 zero bytes unpacks to > 16 MiB
	local zeroBomb = string.rep("\0", 2 * 1024 * 1024 + 16)
	local okHugeUnpack = pcall(sproto.unpack, zeroBomb)
	assert(not okHugeUnpack, "unpack > 16 MiB must fail")

	-- 6. saveproto / loadproto reject non-integer slot indices
	local okBadSave = pcall(core.saveproto, sp.__cobj, "notanint")
	assert(not okBadSave, "saveproto non-int slot must fail")
	local okBadLoad = pcall(core.loadproto, 1.5)
	assert(not okBadLoad, "loadproto non-int slot must fail")

	spacenet.error("SPROTO_PARITY_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	out := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithOutput(out),
		spacenet.WithContrib(sproto.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("sp_parity"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "SPROTO_PARITY_OK")
	dumpOut := out.String()
	for _, want := range []string{"=== 2 types ===", "Payload", "\tints (0) *integer", "=== 1 protocol ===", "echo (1) request:Payload response nil"} {
		if !strings.Contains(dumpOut, want) {
			t.Fatalf("dumpproto output missing %q:\n%s", want, dumpOut)
		}
	}
}

// TestSprotoV02UpgradeParity verifies Section 3 & 4 requirements on MoeLua v0.2.0-alpha.3:
// - 130-hop __index and __newindex proxy chains (exceeding removed 100-hop hand-written loop)
// - __index / __newindex cycle detection and metamethod error propagation
// - map encoding (vName before kName on reused map_entry) & missing key/value decode errors
// - non-map *Struct(mainindex) missing main index decode error
// - embedded NUL bytes and debug.upvalueid rejection
func TestSprotoV02UpgradeParity(t *testing.T) {
	customFS := fstest.MapFS{
		"service/sp_v02.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local sproto = require "sproto"
local core = require "sproto.core"
local sprotoparser = require "sprotoparser"

spacenet.start(function()
	local binSchema = sprotoparser.parse [[
.KV {
	key 0 : string
	value 1 : string
}
.Item {
	id 0 : integer
	name 1 : string
}
.Msg {
	text 0 : string
	kv 1 : *KV()
	by_id 2 : *Item(id)
}
]]
	local sp = sproto.new(binSchema)
	local tp = core.querytype(sp.__cobj, "Msg")

	-- 1. 130-hop __index proxy chain (previously failed at hand-written 100-hop cap)
	local leaf = { text = "deep\0nul\0payload" }
	local cur = leaf
	for _ = 1, 130 do
		cur = setmetatable({}, { __index = cur })
	end
	local encDeep = sp:encode("Msg", cur)
	local decDeep = sp:decode("Msg", encDeep)
	assert(decDeep.text == "deep\0nul\0payload", "130-hop __index or embedded NUL mismatch")

	-- 2. 130-hop __newindex proxy chain on decode target
	local sinkLeaf = {}
	local sinkCur = sinkLeaf
	for _ = 1, 130 do
		sinkCur = setmetatable({}, { __newindex = sinkCur })
	end
	local outTbl = core.decode(tp, encDeep, sinkCur)
	assert(outTbl == sinkCur and sinkLeaf.text == "deep\0nul\0payload", "130-hop __newindex failed")

	-- 3. __index and __newindex cycles error cleanly
	local idxLoop = {}
	setmetatable(idxLoop, { __index = idxLoop })
	local okIdxLoop = pcall(function() sp:encode("Msg", idxLoop) end)
	assert(not okIdxLoop, "__index cycle must error")

	local niLoop = {}
	setmetatable(niLoop, { __newindex = niLoop })
	local okNiLoop = pcall(function() core.decode(tp, encDeep, niLoop) end)
	assert(not okNiLoop, "__newindex cycle must error")

	-- 4. Metamethod error propagation during encode & decode
	local errIdx = setmetatable({}, { __index = function() error("BOOM_INDEX") end })
	local okErrIdx, msgErrIdx = pcall(function() sp:encode("Msg", errIdx) end)
	assert(not okErrIdx and tostring(msgErrIdx):find("BOOM_INDEX", 1, true), "encode __index error not propagated")

	local errNi = setmetatable({}, { __newindex = function() error("BOOM_NEWINDEX") end })
	local okErrNi, msgErrNi = pcall(function() core.decode(tp, encDeep, errNi) end)
	assert(not okErrNi and tostring(msgErrNi):find("BOOM_NEWINDEX", 1, true), "decode __newindex error not propagated")

	-- 5. Map encode & decode round-trip + embedded NUL + missing key/value detection
	local mapEnc = sp:encode("Msg", {
		kv = { ["k\0a"] = "v\01", ["k\0b"] = "v\02" },
		by_id = { [10] = { id = 10, name = "ten" }, [20] = { id = 20, name = "twenty" } },
	})
	local mapDec = sp:decode("Msg", mapEnc)
	assert(mapDec.kv["k\0a"] == "v\01" and mapDec.kv["k\0b"] == "v\02", "map NUL round-trip failed")
	assert(mapDec.by_id[10].name == "ten" and mapDec.by_id[20].name == "twenty", "mainindex round-trip failed")

	-- Encode raw struct with missing key or value in map array, then decode as map -> must error
	local rawSchema = sprotoparser.parse [[
.KV {
	key 0 : string
	value 1 : string
}
.Item {
	id 0 : integer
	name 1 : string
}
.MsgRaw {
	text 0 : string
	kv 1 : *KV
	by_id 2 : *Item
}
]]
	local spRaw = sproto.new(rawSchema)
	local badMapMissingKey = spRaw:encode("MsgRaw", { kv = { { key = "ok", value = "v1" }, { value = "orphan" } } })
	local okMissingKey, errMissingKey = pcall(function() sp:decode("Msg", badMapMissingKey) end)
	assert(not okMissingKey and tostring(errMissingKey):find("key field", 1, true), "missing map key must fail: " .. tostring(errMissingKey))

	local badMapMissingVal = spRaw:encode("MsgRaw", { kv = { { key = "ok", value = "v1" }, { key = "orphan" } } })
	local okMissingVal, errMissingVal = pcall(function() sp:decode("Msg", badMapMissingVal) end)
	assert(not okMissingVal and tostring(errMissingVal):find("value field", 1, true), "missing map value must fail: " .. tostring(errMissingVal))

	local badMainIdx = spRaw:encode("MsgRaw", { by_id = { { name = "no_id" } } })
	local okMissingMain, errMissingMain = pcall(function() sp:decode("Msg", badMainIdx) end)
	assert(not okMissingMain and tostring(errMissingMain):find("main index", 1, true), "missing mainindex must fail: " .. tostring(errMissingMain))

	-- 6. debug.upvalueid must be rejected as sproto_type (not treated as LightUDToken(0))
	local up = 1
	local function f() return up end
	local uvID = debug.upvalueid(f, 1)
	local okUvEnc = pcall(core.encode, uvID, nil)
	assert(not okUvEnc, "sproto.encode must reject debug.upvalueid")
	local okUvDec = pcall(core.decode, uvID, "")
	assert(not okUvDec, "sproto.decode must reject debug.upvalueid")

	-- 7. Batch __pairs iteration under GC pressure (constant temp roots, no leaks)
	local batch = setmetatable({}, {
		__pairs = function()
			local i = 0
			return function()
				i = i + 1
				if i > 200 then return nil end
				if i % 50 == 0 then collectgarbage("step", 1) end
				return "key_" .. i, "val_" .. i
			end
		end,
	})
	local batchDec = sp:decode("Msg", sp:encode("Msg", { kv = batch }))
	assert(batchDec.kv["key_1"] == "val_1" and batchDec.kv["key_200"] == "val_200")

	-- 8. Decode error passthrough (preserve thrown table identity and raw string without
	--    "decode error: " prefix, while keeping binary wire format errors prefixed).
	local sp2 = sproto.parse [[
		.T {
			a 0 : *integer
			d 1 : double
			c 2 : integer(2)
			b 3 : *double
		}
	]]
	local marker = {}
	local wire = sp2:encode("T", { a = { 7 } })
	local okTblDec, whyTblDec = pcall(sp2.decode, sp2, "T", wire, setmetatable({}, {
		__newindex = function() error(marker, 0) end,
	}))
	assert(not okTblDec and rawequal(whyTblDec, marker), "decode must preserve thrown table identity")

	local okStrDec, whyStrDec = pcall(sp2.decode, sp2, "T", wire, setmetatable({}, {
		__newindex = function() error("WRITE", 0) end,
	}))
	assert(not okStrDec and whyStrDec == "WRITE", "decode must not prefix Lua string error, got: " .. tostring(whyStrDec))

	local okTblEnc, whyTblEnc = pcall(sp2.encode, sp2, "T", setmetatable({}, {
		__index = function() error(marker, 0) end,
	}))
	assert(not okTblEnc and rawequal(whyTblEnc, marker), "encode must preserve thrown table identity")

	local okTrunc, whyTrunc = pcall(sp2.decode, sp2, "T", "\x01")
	assert(not okTrunc and tostring(whyTrunc):find("decode error:", 1, true), "truncated wire should still report decode error: " .. tostring(whyTrunc))

	-- 9. Normal array __pairs invocation + lua_tonumber semantics for double / integer(n).
	local okPairsErr, whyPairsErr = pcall(sp2.encode, sp2, "T", {
		a = setmetatable({ 5 }, { __pairs = function() error("PAIRS-CALLED", 0) end }),
	})
	assert(not okPairsErr and tostring(whyPairsErr):find("PAIRS-CALLED", 1, true), "normal array __pairs not called: " .. tostring(whyPairsErr))

	local hits = 0
	local objPairs = sp2:decode("T", sp2:encode("T", {
		a = setmetatable({ 55 }, { __pairs = function(t) hits = hits + 1; return next, t, nil end }),
	}))
	assert(hits == 1 and objPairs.a[1] == 55, "expected __pairs called once and element 55")

	local dBad = sp2:decode("T", sp2:encode("T", { d = "bad" }))
	assert(dBad.d == 0.0, "non-number double should default to 0.0")
	local cBad = sp2:decode("T", sp2:encode("T", { c = "bad" }))
	assert(cBad.c == 0.0, "non-number decimal integer(2) should default to 0.0")
	local bBad = sp2:decode("T", sp2:encode("T", { b = { false } }))
	assert(bBad.b[1] == 0.0, "non-number *double element should default to 0.0")
	local coerced = sp2:decode("T", sp2:encode("T", { a = { "010" }, d = "0.5", c = "3.125", b = { "1.125" } }))
	assert(coerced.a[1] == 10 and coerced.d == 0.5 and coerced.c == 3.13 and coerced.b[1] == 1.125)
	-- Plain integer remains strict and decimal overflow still errors.
	assert(not pcall(sp2.encode, sp2, "T", { a = { "bad" } }), "plain integer must still reject non-integer")
	assert(not pcall(sp2.encode, sp2, "T", { c = 1e20 }), "decimal overflow must still error")

	-- 10. Normal array __pairs retains first 3 return values (dropping 4th) until
	--     next array or end of enclosing struct encoding, then releases for GC;
	--     non-table without __pairs is rejected; readBuf rejects oversized lengths.
	local sp3 = sproto.parse [[
		.S {
			a 0 : *integer
			k 1 : integer
		}
	]]
	do
		local weak = setmetatable({}, { __mode = "v" })
		local function mask()
			collectgarbage("collect")
			collectgarbage("collect")
			local n = 0
			for i = 1, 4 do
				if weak[i] then n = n + 2 ^ (i - 1) end
			end
			return math.tointeger(n)
		end
		local arr = setmetatable({}, {
			__pairs = function()
				local f, s, k, extra = function() end, {}, {}, {}
				weak[1], weak[2], weak[3], weak[4] = f, s, k, extra
				return f, s, k, extra
			end,
			__index = function(_, i)
				if i == 1 then return mask() end
			end,
		})
		local outer = setmetatable({ a = arr }, { __index = function() return mask() end })
		local dec = sp3:decode("S", sp3:encode("S", outer))
		assert(dec.a[1] == 7 and dec.k == 7 and mask() == 0,
			string.format("expected pairs retention 7,7,0, got %s,%s,%s", tostring(dec.a[1]), tostring(dec.k), tostring(mask())))
	end
	do
		local weak = setmetatable({}, { __mode = "v" })
		local arr = setmetatable({}, {
			__pairs = function()
				local state = { 73 }
				weak[1] = state
				return next, state, nil
			end,
			__index = function(_, i)
				if i ~= 1 then return nil end
				collectgarbage("collect")
				collectgarbage("collect")
				return weak[1] and weak[1][1] or 0
			end,
		})
		local dec = sp3:decode("S", sp3:encode("S", { a = arr }))
		assert(dec.a[1] == 73, "expected __pairs state kept alive across GC (73), got " .. tostring(dec.a[1]))
		collectgarbage("collect")
		collectgarbage("collect")
		assert(weak[1] == nil, "__pairs state leaked after encode")
	end
	-- Normal array without __pairs rejects non-table values (matching lsproto.c:244).
	assert(not pcall(sp3.encode, sp3, "S", { a = 123 }), "normal array must reject non-table")

	-- sproto.pack/unpack/decode reject oversized declared lightuserdata lengths.
	local snCore = require "spacenet.core"
	local pWire = sp3:encode("S", { k = 17 })
	local tok, tokLen = snCore.pack(pWire)
	assert(not pcall(core.pack, tok, tokLen + 1), "sproto.pack must reject oversized length")
	assert(not pcall(sp3.decode, sp3, "S", tok, tokLen + 1), "sproto.decode must reject oversized length")
	snCore.trash(tok, tokLen)

	-- 11. Multi-array, nil-array, raise, map, keyed-array, and nested struct GC slot lifetimes
	--     matching lsproto.c:213-275.
	local spMulti = sproto.parse [[
		.KV { k 0 : integer v 1 : integer }
		.A { a 0 : *integer b 1 : *integer k 2 : integer }
		.M { a 0 : *KV() k 1 : integer }
		.I { a 0 : *KV(k) k 1 : integer }
		.O { inner 0 : A after 1 : integer }
	]]
	local function runMulti(name, mode)
		local weak = setmetatable({}, { __mode = "v" })
		local function mask()
			collectgarbage("collect")
			collectgarbage("collect")
			local r = 0
			for i = 1, 5 do
				if weak[i] then r = r | (1 << (i - 1)) end
			end
			return r
		end
		local timed, mid
		local function newarr()
			local arr = setmetatable({}, {
				__pairs = function()
					local function iter(state, ctrl)
						if ctrl == state.stop then return end
						if type(ctrl) == "number" then mid = mask(); return end
						return 11, name == "M" and 27 or { k = 11, v = 27 }
					end
					local f, s, k, x = iter, {}, {}, {}
					weak[1], weak[2], weak[3], weak[4] = f, s, k, x
					return f, s, k, x
				end,
				__index = function(_, i)
					if i == 1 then timed = mask(); return 42 end
				end,
			})
			weak[5] = arr
			return arr
		end
		local errObj = {}
		local arg = setmetatable({}, {
			__index = function(_, k)
				if k == "a" then return newarr() end
				if k == "b" then
					if mode == "nil" then return nil end
					return setmetatable({}, {
						__index = function(_, i)
							if i == 1 then
								mid = mask()
								if mode == "raise" then error(errObj, 0) end
								return mid
							end
						end,
					})
				end
				if k == "k" then return mask() end
			end,
		})
		if name == "O" then
			arg = setmetatable({ inner = arg }, { __index = function() return mask() end })
		end
		local ok, w = pcall(spMulti.encode, spMulti, name, arg)
		if not ok then
			return false, rawequal(w, errObj), mask()
		end
		local dec = spMulti:decode(name, w)
		local v = dec.inner or dec
		return true, timed, mid, v.k, dec.after, mask()
	end
	do
		local ok, timed, mid, k, after, m = runMulti("A", "two")
		assert(ok and timed == 23 and mid == 7 and k == 7 and after == nil and m == 0)
		ok, timed, mid, k, after, m = runMulti("A", "nil")
		assert(ok and timed == 23 and mid == nil and k == 7 and after == nil and m == 0)
		local rok, same, rm = runMulti("A", "raise")
		assert(not rok and same and rm == 0)
		ok, timed, mid, k, after, m = runMulti("M", "map")
		assert(ok and timed == nil and mid == 19 and k == 19 and after == nil and m == 0)
		ok, timed, mid, k, after, m = runMulti("I", "keyed")
		assert(ok and timed == nil and mid == 19 and k == 19 and after == nil and m == 0)
		ok, timed, mid, k, after, m = runMulti("O", "nested")
		assert(ok and timed == 23 and mid == 7 and k == 7 and after == 0 and m == 0)
	end

	-- 12. decode array slot retention (lsproto.c:483-499) and encode 2050-byte 1.5x growth/retry.
	local spCodec = sproto.parse [[
		.A { a 0 : *integer k 1 : integer b 2 : *integer z 3 : integer }
		.S { x 0 : string pass 1 : integer }
	]]
	do
		local wireA = spCodec:encode("A", { a = { 4 }, k = 1, b = { 27 }, z = 2 })
		local weak = setmetatable({}, { __mode = "v" })
		local function mask()
			collectgarbage("collect")
			collectgarbage("collect")
			return (weak.a and 1 or 0) + (weak.b and 2 or 0)
		end
		local log = {}
		local target = setmetatable({}, {
			__newindex = function(_, k, v)
				if type(v) == "table" then weak[k] = v end
				log[#log + 1] = k .. ":" .. mask()
			end,
		})
		local res = spCodec:decode("A", wireA, target)
		assert(res == target and table.concat(log, ",") == "a:1,k:1,b:3,z:2" and mask() == 0,
			"unexpected decode array retention: " .. table.concat(log, ",") .. " mask=" .. tostring(mask()))
	end
	do
		-- Use a fresh sproto.core instance via package.preload so buffer capacity starts at 2050.
		local freshCore = package.preload["sproto.core"]()
		local spFresh = sproto.parse [[ .S { x 0 : string pass 1 : integer } ]]
		local tp = freshCore.querytype(spFresh.__cobj, "S")
		local function checkGrowth(n, wantPass, wantLen)
			local pass = 0
			local bytes = string.rep("x", n)
			local arg = setmetatable({}, {
				__index = function(_, k)
					if k == "x" then pass = pass + 1; return bytes end
					return pass
				end,
			})
			local w = freshCore.encode(tp, arg)
			local obj = spFresh:decode("S", w)
			assert(pass == wantPass and obj.pass == wantPass and obj.x == bytes and #w == wantLen,
				string.format("growth(%d): got pass=%d obj.pass=%d len=%d want pass=%d len=%d", n, pass, obj.pass, #w, wantPass, wantLen))
		end
		checkGrowth(1024, 1, 1034)
		checkGrowth(4096, 3, 4106)
		checkGrowth(4096, 1, 4106)
		checkGrowth(8192, 3, 8202)
		checkGrowth(8192, 1, 8202)
	end

	-- 13. Short-return __pairs (1, 2, or 3 returns) pad omitted state/ctrl with nil
	--     for both *KV() maps and *KV(k) keyed struct arrays.
	do
		local spFew = sproto.parse [[
			.KV { k 0 : integer v 1 : integer }
			.M { a 0 : *KV() }
			.I { a 0 : *KV(k) }
		]]
		for _, typ in ipairs { "M", "I" } do
			for count = 1, 3 do
				local a, b, first
				local obj = setmetatable({}, {
					__pairs = function()
						local function iter(st, ctrl)
							if not first then
								first = true
								a = type(st) .. "=" .. tostring(st)
								b = type(ctrl) .. "=" .. tostring(ctrl)
							end
							if ctrl == nil then
								return 1, typ == "I" and { k = 1, v = 73 } or 73
							end
						end
						if count == 1 then return iter end
						if count == 2 then return iter, nil end
						return iter, nil, nil
					end,
				})
				local raw = spFew:encode(typ, { a = obj })
				local dec = spFew:decode(typ, raw)
				local got = typ == "M" and dec.a[1] or (dec.a[1] and dec.a[1].v)
				assert(a == "nil=nil" and b == "nil=nil" and #raw == 18 and got == 73,
					string.format("few %s/%d: got (%s,%s,#=%d,v=%s)", typ, count, tostring(a), tostring(b), #raw, tostring(got)))
			end
		end
	end

	-- 14. Struct-scoped map_entry GC retention on encode (*KV() vs *KV(k), absent/empty/nested)
	--     and decode (weak-value target arrays across present/empty/none/strong).
	do
		local spEntry = sproto.parse [[
			.V { x 0 : integer }
			.KV { k 0 : integer v 1 : V }
			.M { a 0 : *KV() p 1 : integer b 2 : *KV() q 3 : integer }
			.I { a 0 : *KV(k) p 1 : integer b 2 : *KV(k) q 3 : integer }
			.O { inner 0 : M tail 1 : integer }
		]]
		local function checkEncodeEntry(name, mode, wantP, wantQ, wantTail)
			local weak = setmetatable({}, { __mode = "v" })
			local function seen()
				collectgarbage("collect")
				collectgarbage("collect")
				return (weak[1] and 1 or 0) + (weak[2] and 2 or 0)
			end
			local function field(i)
				if i == 2 and mode == "absent" then return nil end
				if i == 2 and mode == "empty" then return {} end
				local function item()
					local v = { x = 73 + i }
					weak[i] = v
					if name == "I" then return { k = i, v = v } end
					return v
				end
				if mode == "plain" then return { [i] = item() } end
				return setmetatable({}, {
					__pairs = function()
						return function(_, k)
							if not k then return i, item() end
						end, nil, nil
					end,
				})
			end
			local arg = setmetatable({}, {
				__index = function(_, k)
					if k == "a" then return field(1) end
					if k == "b" then return field(2) end
					return seen()
				end,
			})
			if name == "O" then
				arg = setmetatable({ inner = arg }, { __index = seen })
			end
			local dec = spEntry:decode(name, spEntry:encode(name, arg))
			local v = dec.inner or dec
			assert(v.p == wantP and v.q == wantQ and dec.tail == wantTail and seen() == 0,
				string.format("encode entry %s/%s: got p=%s q=%s tail=%s end=%s", name, mode, tostring(v.p), tostring(v.q), tostring(dec.tail), tostring(seen())))
		end
		checkEncodeEntry("M", "iterator", 1, 2, nil)
		checkEncodeEntry("M", "absent",   1, 1, nil)
		checkEncodeEntry("M", "empty",    1, 1, nil)
		checkEncodeEntry("M", "plain",    1, 2, nil)
		checkEncodeEntry("I", "iterator", 0, 0, nil)
		checkEncodeEntry("I", "absent",   0, 0, nil)
		checkEncodeEntry("I", "empty",    0, 0, nil)
		checkEncodeEntry("I", "plain",    1, 2, nil)
		checkEncodeEntry("O", "iterator", 1, 2, 0)
		checkEncodeEntry("O", "absent",   1, 1, 0)
		checkEncodeEntry("O", "empty",    1, 1, 0)
		checkEncodeEntry("O", "plain",    1, 2, 0)

		local function checkDecodeEntry(kind, mode, wantLog, wantEnd)
			local function src(i)
				local v = { x = 73 + i }
				if kind == "I" then v = { k = i, v = v } end
				return { [i] = v }
			end
			local obj = { a = src(1), p = 1, q = 2 }
			if mode == "empty" then obj.b = {} elseif mode ~= "none" then obj.b = src(2) end
			local wire = spEntry:encode(kind, obj)
			local val = {}
			local function seen()
				collectgarbage("collect")
				collectgarbage("collect")
				return (val.a and val.a[1] and 1 or 0) + (val.b and val.b[2] and 2 or 0)
			end
			local log = {}
			local target = setmetatable({}, {
				__newindex = function(_, k, v)
					if type(v) == "table" then
						val[k] = mode == "strong" and v or setmetatable(v, { __mode = "v" })
					end
					log[#log + 1] = k .. ":" .. seen()
				end,
			})
			local res = spEntry:decode(kind, wire, target)
			assert(res == target and table.concat(log, ",") == wantLog and seen() == wantEnd,
				string.format("decode entry %s/%s: got %s end=%s", kind, mode, table.concat(log, ","), tostring(seen())))
		end
		checkDecodeEntry("M", "present", "a:0,p:1,b:1,q:2", 0)
		checkDecodeEntry("M", "empty",   "a:0,p:1,b:1,q:1", 0)
		checkDecodeEntry("M", "none",    "a:0,p:1,q:1",     0)
		checkDecodeEntry("M", "strong",  "a:0,p:1,b:1,q:3", 3)
		checkDecodeEntry("I", "present", "a:0,p:0,b:0,q:0", 0)
		checkDecodeEntry("I", "empty",   "a:0,p:0,b:0,q:0", 0)
		checkDecodeEntry("I", "none",    "a:0,p:0,q:0",     0)
		checkDecodeEntry("I", "strong",  "a:0,p:1,b:1,q:3", 3)
	end

	-- 15. sproto map/keyed encode 0-3 byte remaining retry boundary (sproto.c:862).
	do
		local spEdge = sproto.parse [[
			.KV { k 0 : integer v 1 : string }
			.M { a 0 : *KV() pass 1 : integer }
			.I { a 0 : *KV(k) pass 1 : integer }
			.A { a 0 : *KV pass 1 : integer }
		]]
		local function checkEdge(name, n, how, wantLook, wantStep, wantLen)
			local fresh = package.preload["sproto.core"]()
			local tp = fresh.querytype(spEdge.__cobj, name)
			local data = string.rep("z", n)
			local function runOnce(expLook, expStep)
				local look, step = 0, 0
				local arg = setmetatable({}, {
					__index = function(_, k)
						if k == "pass" then return look end
						look = look + 1
						local v = name == "M" and data or { k = 1, v = data }
						if how == "plain" then return { v } end
						return setmetatable({}, {
							__pairs = function()
								return function(_, i)
									step = step + 1
									if not i then return 1, v end
								end, nil, nil
							end,
						})
					end,
				})
				local wire = fresh.encode(tp, arg)
				local dec = spEdge:decode(name, wire)
				local gotStr = name == "M" and dec.a[1] or dec.a[1].v
				assert(look == expLook and step == expStep and dec.pass == expLook and #wire == wantLen and gotStr == data,
					string.format("edge %s/%d/%s: got look=%d step=%d pass=%d len=%d", name, n, how, look, step, dec.pass, #wire))
			end
			runOnce(wantLook, wantStep)
			-- Second encode on same expanded closure fits in 1 pass.
			runOnce(1, how == "iterator" and 2 or 0)
		end
		checkEdge("M", 2022, "plain",    1, 0, 2046)
		checkEdge("M", 2023, "iterator", 2, 3, 2047)
		checkEdge("M", 2024, "iterator", 2, 3, 2048)
		checkEdge("M", 2025, "iterator", 2, 3, 2049)
		checkEdge("M", 2026, "plain",    2, 0, 2050)
		checkEdge("I", 2026, "iterator", 2, 3, 2050)
		checkEdge("A", 2026, "plain",    2, 0, 2050)
		checkEdge("M", 2027, "plain",    2, 0, 2051)
	end

	-- 16. Keyed struct arrays (*KV(k)) stop immediately on key-only or (key, nil)
	--     iterator returns and retain that last key until the enclosing struct finishes.
	do
		local spKeyStop = sproto.parse [[
			.KV { k 0 : integer v 1 : integer }
			.I { a 0 : *KV(k) pass 1 : integer }
		]]
		for _, how in ipairs { "one", "nil", "full", "empty" } do
			local n = 0
			local obj = setmetatable({}, {
				__pairs = function()
					return function(_, k)
						n = n + 1
						if not k and how ~= "empty" then return 1, { k = 1, v = 22 } end
						if k == 1 then
							if how == "one" then return 2 end
							if how == "nil" then return 2, nil end
							return 2, { k = 2, v = 23 }
						end
					end, nil, nil
				end,
			})
			local w = spKeyStop:encode("I", setmetatable({ a = obj }, { __index = function() return n end }))
			local r = spKeyStop:decode("I", w)
			if how == "one" or how == "nil" then
				assert(n == 2 and r.pass == 2 and r.a[1].v == 22 and r.a[2] == nil and #w == 20,
					string.format("short5 %s: n=%d pass=%s #=%d", how, n, tostring(r.pass), #w))
			elseif how == "full" then
				assert(n == 3 and r.pass == 3 and r.a[1].v == 22 and r.a[2].v == 23 and #w == 30)
			else
				assert(n == 1 and r.pass == 1 and r.a[1] == nil and #w == 10)
			end
		end

		for _, how in ipairs { "nilkey", "onlykey", "nilvalue", "full" } do
			local n = 0
			local weak = setmetatable({}, { __mode = "v" })
			local function watch()
				collectgarbage("collect")
				collectgarbage("collect")
				return weak[1] and 1 or 0
			end
			local a = setmetatable({}, {
				__pairs = function()
					return function(_, _)
						n = n + 1
						if n == 1 then return 1, { k = 1, v = 22 } end
						if n == 2 then
							local t = {}
							weak[1] = t
							if how == "nilkey" then return nil, t end
							if how == "onlykey" then return t end
							if how == "nilvalue" then return t, nil end
							return t, { k = 2, v = 33 }
						end
					end, nil, nil
				end,
			})
			local w = spKeyStop:encode("I", setmetatable({ a = a }, { __index = watch }))
			local r = spKeyStop:decode("I", w)
			local wantPass = (how == "onlykey" or how == "nilvalue") and 1 or 0
			local wantN = how == "full" and 3 or 2
			assert(n == wantN and r.pass == wantPass and watch() == 0,
				string.format("key5 %s: n=%d pass=%s end=%d", how, n, tostring(r.pass), watch()))
		end
	end

	-- 17. R7: C-string NUL truncation in querytype/protocol and non-table __index struct proxies (schema6)
	do
		local spSchema = sproto.parse [[
			.Record { data 0 : string }
			.Bag { a 0 : Record b 1 : *Record }
			.Item { k 0 : integer v 1 : integer }
			.K { a 0 : *Item(k) }
			notify 17 { request Record }
		]]
		for _, tc in ipairs { { "", true }, { "\0tail", true }, { "tail", false } } do
			local rec = "Record" .. tc[1]
			local op = "notify" .. tc[1]
			assert(spSchema:exist_type(rec) == tc[2], "exist_type failed for " .. rec)
			assert(spSchema:exist_proto(op) == tc[2], "exist_proto failed for " .. op)
			local ok, w = pcall(spSchema.encode, spSchema, rec, { data = "a\0b" })
			assert(ok == tc[2], "encode schema suffix failed for " .. rec)
			if ok then
				assert(spSchema:decode("Record", w).data == "a\0b", "binary string payload corrupted")
			end
		end

		for _, value in ipairs { "hi", function() end, 123 } do
			local saved = debug.getmetatable(value)
			debug.setmetatable(value, { __index = { data = "hello", k = 1, v = 35 } })
			local ok1, a = pcall(spSchema.encode, spSchema, "Record", value)
			local ok2, b = pcall(spSchema.encode, spSchema, "Bag", { a = value, b = { value } })
			local ok3, c = pcall(spSchema.encode, spSchema, "K", { a = { value } })
			debug.setmetatable(value, saved)
			assert(ok1 and spSchema:decode("Record", a).data == "hello", "top-level proxy encode failed")
			assert(ok2 and spSchema:decode("Bag", b).a.data == "hello", "nested struct proxy encode failed")
			assert(ok3 and spSchema:decode("K", c).a[1].v == 35, "keyed array proxy encode failed")
		end

		local rawtype = core.querytype(spSchema.__cobj, "Record")
		local marker = {}
		local function throwMarker() error(marker, 0) end
		local function trial(label, value, withIndex)
			local saved = debug.getmetatable(value)
			if withIndex then
				debug.setmetatable(value, { __index = throwMarker })
			end
			local ok1, err1 = pcall(core.encode, rawtype, value)
			local ok2, err2 = pcall(spSchema.encode, spSchema, "Bag", { a = value })
			local ok3, err3 = pcall(spSchema.encode, spSchema, "K", { a = { value } })
			if withIndex then
				debug.setmetatable(value, saved)
			end
			assert(not ok1 and not ok2 and not ok3, label .. " expected all 3 encodes to error")
			if withIndex then
				assert(rawequal(marker, err1) and rawequal(marker, err2) and rawequal(marker, err3),
					label .. " must propagate original __index error object")
			else
				assert(not rawequal(marker, err1) and not rawequal(marker, err2) and not rawequal(marker, err3),
					label .. " without metatable must raise standard index error")
			end
		end
		trial("table", {}, true)
		trial("func", function() end, true)
		trial("thread", coroutine.create(function() end), true)
		trial("int", 17, true)
		trial("bare", 17, false)
	end

	spacenet.error("SPROTO_V02_OK")
	spacenet.exit()
end)
`)},
	}

	logs := &syncBuf{}
	node, err := spacenet.New(
		spacenet.WithThreads(2),
		spacenet.WithLogOutput(logs),
		spacenet.WithContrib(sproto.New()),
		spacenet.WithFS(customFS),
		spacenet.WithStart("sp_v02"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "SPROTO_V02_OK")
}
