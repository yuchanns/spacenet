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
