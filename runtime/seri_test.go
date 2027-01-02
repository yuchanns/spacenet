package runtime

import (
	"bytes"
	"io/fs"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/yuchanns/moelua"
)

func TestSeriRoundTripAndPairs(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	res, err := s.DoString(`
		local proxy = setmetatable({}, {
			__pairs = function()
				local data = { a = 1, b = "two", c = true }
				return next, data, nil
			end
		})
		return nil, true, false, 0, 42, -99999, 1000000000000, 3.14159, "short", string.rep("x", 100), { 10, 20, 30, k = "v" }, proxy
	`)
	if err != nil {
		t.Fatal(err)
	}
	packed, err := PackLuaValues(s, res)
	if err != nil {
		t.Fatal(err)
	}
	unpacked, err := UnpackLuaValues(s, packed)
	if err != nil {
		t.Fatal(err)
	}
	if len(unpacked) != len(res) {
		t.Fatalf("unpacked len = %d, want %d", len(unpacked), len(res))
	}
	if !unpacked[0].IsNil() || !unpacked[1].IsTrue() || !unpacked[2].IsFalse() {
		t.Fatalf("nil/bool mismatch")
	}
	if unpacked[3].Int() != 0 || unpacked[4].Int() != 42 || unpacked[5].Int() != -99999 || unpacked[6].Int() != 1000000000000 {
		t.Fatalf("int mismatch")
	}
	if unpacked[7].Float() != 3.14159 {
		t.Fatalf("float mismatch: %v", unpacked[7].Float())
	}
	if str, _ := s.ToString(unpacked[8]); str != "short" {
		t.Fatalf("short string mismatch: %q", str)
	}
	if str, _ := s.ToString(unpacked[9]); len(str) != 100 {
		t.Fatalf("long string mismatch: len=%d", len(str))
	}
	tbl := s.TableOf(unpacked[10])
	if tbl.GetInt(1).Int() != 10 || tbl.GetInt(3).Int() != 30 {
		t.Fatalf("table array mismatch")
	}
	if v, _ := s.ToString(tbl.GetString("k")); v != "v" {
		t.Fatalf("table hash mismatch")
	}
	proxyTbl := s.TableOf(unpacked[11])
	if proxyTbl.GetString("a").Int() != 1 || !proxyTbl.GetString("c").IsTrue() {
		t.Fatalf("__pairs table mismatch")
	}
}

func TestSeriBatchGCRootAndUnpackN(t *testing.T) {
	// Pack 24 distinct tables + long strings, then unpack under a tight memory
	// limit so emergency GC triggers mid-unpack without sweeping earlier results.
	sPack, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer sPack.Close()
	vals, err := sPack.DoString(`
		local out = {}
		for i = 1, 24 do
			out[i] = { idx = i, payload = string.rep(string.char(64 + i), 512) }
		end
		return table.unpack(out)
	`)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := PackLuaValues(sPack, vals)
	if err != nil {
		t.Fatal(err)
	}

	sUnpack, err := moelua.New(moelua.WithMemoryLimit(256 * 1024))
	if err != nil {
		t.Fatal(err)
	}
	defer sUnpack.Close()
	unpacked, err := UnpackLuaValues(sUnpack, wire)
	if err != nil {
		t.Fatalf("UnpackLuaValues under memlimit failed: %v", err)
	}
	if len(unpacked) != 24 {
		t.Fatalf("unpacked len = %d, want 24", len(unpacked))
	}
	for i, v := range unpacked {
		if !v.IsTable() {
			t.Fatalf("unpacked[%d] corrupted: type=%s", i, v.TypeName())
		}
		tbl := sUnpack.TableOf(v)
		if idx := tbl.GetString("idx"); !idx.IsInt() || idx.Int() != int64(i+1) {
			t.Fatalf("unpacked[%d].idx = %v, want %d", i, idx, i+1)
		}
		wantPayload := strings.Repeat(string(rune(65+i)), 512)
		if pv, ok := sUnpack.ToString(tbl.GetString("payload")); !ok || pv != wantPayload {
			t.Fatalf("unpacked[%d].payload mismatch (len=%d)", i, len(pv))
		}
	}

	// UnpackLuaValuesN with negative limit decodes until end of buffer.
	nextOff, allN, err := UnpackLuaValuesN(sUnpack, wire, 0, -1)
	if err != nil {
		t.Fatalf("UnpackLuaValuesN(-1) failed: %v", err)
	}
	if nextOff != len(wire) || len(allN) != 24 {
		t.Fatalf("UnpackLuaValuesN(-1): nextOff=%d (want %d), len=%d (want 24)", nextOff, len(wire), len(allN))
	}
}

func TestSeriGoValuesValidationAndRoundTrip(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	nonCompRes, err := s.DoString(`return { [{1, 2}] = "val" }`)
	if err != nil {
		t.Fatal(err)
	}
	nonCompWire, err := PackLuaValues(s, nonCompRes)
	if err != nil {
		t.Fatal(err)
	}

	invalidCases := []struct {
		name string
		wire []byte
	}{
		{
			name: "non_comparable_table_key",
			wire: nonCompWire,
		},
		{
			name: "non_integer_extended_array_size_tag",
			wire: []byte{combineType(seriTypeTable, seriMaxCookie-1), combineType(seriTypeBoolean, 1)},
		},
		{
			name: "negative_extended_array_size",
			wire: append([]byte{combineType(seriTypeTable, seriMaxCookie-1)}, appendSeriInt(nil, -5)...),
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := UnpackGoValues(tc.wire); err == nil {
				t.Fatal("expected error for invalid Go seri wire")
			}
		})
	}

	// PackGoValues / UnpackGoValues symmetry for narrow integers, map[any]any, and []byte with embedded NUL.
	orig := []any{
		int8(-7), int16(300), uint(9), uint8(250), uint16(60000),
		map[any]any{int64(1): "one", "k": true},
		[]byte("A\x00B"),
	}
	want := []any{
		int64(-7), int64(300), int64(9), int64(250), int64(60000),
		map[any]any{int64(1): "one", "k": true},
		"A\x00B",
	}
	goWire, err := PackGoValues(orig...)
	if err != nil {
		t.Fatalf("PackGoValues failed: %v", err)
	}
	rtVals, err := UnpackGoValues(goWire)
	if err != nil {
		t.Fatalf("UnpackGoValues failed: %v", err)
	}
	if !reflect.DeepEqual(rtVals, want) {
		t.Fatalf("UnpackGoValues = %#v, want %#v", rtVals, want)
	}
	if _, err := PackGoValues(rtVals...); err != nil {
		t.Fatalf("re-packing UnpackGoValues output failed: %v", err)
	}
}

// TestSeriExternalStringsTableAndRelease verifies that 3, 256, and 16384-byte
// external strings containing embedded NUL bytes survive serialization, ordinary
// string table lookup, and release once after collection.
func TestSeriExternalStringsTableAndRelease(t *testing.T) {
	sizes := []int{3, 256, 16384}

	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var releases [3]atomic.Int32
	tbl, err := s.NewTable(0, 3)
	if err != nil {
		t.Fatal(err)
	}
	tblPin, err := s.Pin(tbl.Value())
	if err != nil {
		t.Fatal(err)
	}
	pinReleased := false
	defer func() {
		if !pinReleased {
			tblPin.Release()
		}
	}()

	wantBytes := make([][]byte, len(sizes))
	extVals := make([]moelua.Value, len(sizes))
	for i, sz := range sizes {
		buf := make([]byte, sz)
		for j := range buf {
			buf[j] = byte('a' + (j % 26))
		}
		buf[sz/2] = 0
		if sz > 2 {
			buf[0] = 0
			buf[sz-1] = 0
		}
		wantBytes[i] = append([]byte(nil), buf...)
		idx := i
		ev, err := s.NewExternalString(buf, func([]byte) {
			releases[idx].Add(1)
		})
		if err != nil {
			t.Fatalf("NewExternalString(%d) failed: %v", sz, err)
		}
		extVals[i] = ev
		if err := tbl.Set(ev, moelua.Int(int64(i+1))); err != nil {
			t.Fatalf("tbl.Set(%d) failed: %v", sz, err)
		}
	}

	rawData, err := PackLuaValues(s, extVals)
	if err != nil {
		t.Fatalf("PackLuaValues failed: %v", err)
	}
	unpacked, err := UnpackLuaValues(s, rawData)
	if err != nil {
		t.Fatalf("UnpackLuaValues failed: %v", err)
	}
	if len(unpacked) != len(sizes) {
		t.Fatalf("unpacked len = %d, want %d", len(unpacked), len(sizes))
	}
	for i, v := range unpacked {
		gotStr, ok := s.ToString(v)
		if !ok || !bytes.Equal([]byte(gotStr), wantBytes[i]) {
			t.Fatalf("unpacked[%d] mismatch: ok=%v len=%d wantLen=%d", i, ok, len(gotStr), len(wantBytes[i]))
		}
		hit := tbl.Get(v)
		if !hit.IsInt() || hit.Int() != int64(i+1) {
			t.Fatalf("table lookup for size %d returned %v, want %d", sizes[i], hit, i+1)
		}
	}

	// Release table pin explicitly before forcing full GC cycles so each external string releases once.
	tblPin.Release()
	pinReleased = true
	extVals = nil
	if err := s.CollectGarbage(); err != nil {
		t.Fatal(err)
	}
	if err := s.CollectGarbage(); err != nil {
		t.Fatal(err)
	}
	for i, sz := range sizes {
		if got := releases[i].Load(); got != 1 {
			t.Fatalf("size %d release count after GC = %d, want 1", sz, got)
		}
	}
}

// TestSeriRejectsUpvalueIDAndRoundTripsZeroToken verifies that debug.upvalueid
// lightuserdata tokens are rejected as SpaceNet host tokens while valid
// LightUDToken(0) remains truthy and round-trips cleanly.
func TestSeriRejectsUpvalueIDAndRoundTripsZeroToken(t *testing.T) {
	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	res, err := s.DoString(`
		local x = 42
		local function f() return x end
		return debug.upvalueid(f, 1)
	`)
	if err != nil || len(res) == 0 {
		t.Fatalf("failed to obtain debug.upvalueid: %v", err)
	}
	if tok, ok := ExtractToken(res[0]); ok {
		t.Fatalf("ExtractToken accepted debug.upvalueid as host token %#x", tok)
	}
	if _, err := PackLuaValues(s, []moelua.Value{res[0]}); err == nil {
		t.Fatal("PackLuaValues must reject debug.upvalueid token")
	}

	zeroTok := LightUDToken(0)
	if tok, ok := ExtractToken(zeroTok); !ok || tok != 0 {
		t.Fatalf("ExtractToken(LightUDToken(0)) = (%d, %v), want (0, true)", tok, ok)
	}
	packed, err := PackLuaValues(s, []moelua.Value{zeroTok})
	if err != nil {
		t.Fatalf("PackLuaValues(LightUDToken(0)) failed: %v", err)
	}
	unpacked, err := UnpackLuaValues(s, packed)
	if err != nil || len(unpacked) != 1 {
		t.Fatalf("UnpackLuaValues(LightUDToken(0)) failed: %v", err)
	}
	if tok, ok := ExtractToken(unpacked[0]); !ok || tok != 0 {
		t.Fatalf("round-tripped LightUDToken(0) = (%d, %v), want (0, true)", tok, ok)
	}
}

func TestSeriPairsRetentionShortReturnsAndArrayPinning(t *testing.T) {
	customFS := fstest.MapFS{
		"service/seri_gc.lua": &fstest.MapFile{Data: []byte(`
local spacenet = require "spacenet"
local core = require "spacenet.core"

spacenet.start(function()
	-- 1. seri __pairs GC retention: initial ctrl dropped after step 1, packed v dropped before next call.
	do
		local weak = setmetatable({}, { __mode = "v" })
		local function mask()
			collectgarbage("collect")
			collectgarbage("collect")
			return (weak[1] and 1 or 0) + (weak[2] and 2 or 0)
		end
		local step = 0
		local src = setmetatable({}, {
			__pairs = function()
				local init = {}
				weak[1] = init
				local function iter(_, ctrl)
					step = step + 1
					if step == 1 then
						local v = { n = 12 }
						weak[2] = v
						return "a", v
					elseif step == 2 then
						return "b", mask()
					elseif step == 3 then
						return "c", mask()
					end
				end
				return iter, nil, init
			end,
		})
		local s = core.packstring(src)
		local out = core.unpack(s)
		assert(out.a.n == 12 and out.b == 0 and out.c == 0 and mask() == 0,
			string.format("unexpected seri retention: a=%s b=%s c=%s mask=%s", tostring(out.a and out.a.n), tostring(out.b), tostring(out.c), tostring(mask())))
	end

	-- 2. seri raw-table Next loop pins value across recursive key __pairs GC.
	do
		local key = setmetatable({}, {
			__pairs = function()
				collectgarbage("collect")
				collectgarbage("collect")
				return next, { 5 }, nil
			end,
		})
		local tbl = setmetatable({ [key] = { 11 } }, { __mode = "v" })
		local s = core.packstring(tbl)
		local out = core.unpack(s)
		local k, v = next(out)
		assert(type(k) == "table" and k[1] == 5 and type(v) == "table" and v[1] == 11,
			"weak-value raw table value was lost during key __pairs GC")
	end

	-- 3. Short-return __pairs (1, 2, or 3 returns) pad omitted state/ctrl with nil.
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
						return 1, 73
					end
				end
				if count == 1 then return iter end
				if count == 2 then return iter, nil end
				return iter, nil, nil
			end,
		})
		local raw = core.packstring(obj)
		local dec = core.unpack(raw)
		assert(a == "nil=nil" and b == "nil=nil" and #raw == 6 and dec[1] == 73,
			string.format("seri short-return/%d: got (%s,%s,#=%d,v=%s)", count, tostring(a), tostring(b), #raw, tostring(dec[1])))
	end

	-- 4. seri array/hash slot GC pinning for weak-value and __pairs-cleared slots.
	for _, op in ipairs { "pack", "packstring" } do
		for _, kind in ipairs { "array", "hash" } do
			for _, how in ipairs { "keep", "weak", "clear" } do
				local a = {}
				local key = kind == "array" and 1 or "key"
				if how == "weak" then setmetatable(a, { __mode = "v" }) end
				local seen = setmetatable({}, { __mode = "v" })
				local function read()
					collectgarbage("collect")
					collectgarbage("collect")
					return seen[1] and 73 or 0
				end
				local function generate()
					local tbl = setmetatable({}, {
						__pairs = function()
							if how == "clear" then a[key] = nil end
							return function(_, k)
								if k == nil then return "result", read() end
							end, nil, nil
						end,
					})
					a[key] = tbl
					seen[1] = tbl
				end
				collectgarbage("stop")
				generate()
				local b, n = core[op](a)
				collectgarbage("restart")
				local v = core.unpack(b, n)
				if n then core.trash(b, n) end
				local wantEnd = how == "keep" and 73 or 0
				assert(v[key].result == 73 and read() == wantEnd,
					string.format("direct slot pin %s/%s/%s: got %s end=%s", op, kind, how, tostring(v[key].result), tostring(read())))
			end
		end
	end
	for _, kind in ipairs { "array", "hash" } do
		for _, how in ipairs { "weak", "clear", "keep" } do
			for _, child in ipairs { "inner", "key" } do
				local outer = {}
				local lab = kind == "array" and 1 or "a"
				local seen = setmetatable({}, { __mode = "v" })
				local function check()
					collectgarbage("collect")
					collectgarbage("collect")
					return seen[1] and 1 or 0
				end
				local signal = {}
				local function pairsFn()
					if how == "clear" then outer[lab] = nil end
					return function(_, k)
						if k == nil then
							if check() == 0 then error(signal, 0) end
							return "x", 11
						end
					end, nil, nil
				end
				local function setup()
					local v = setmetatable({}, { __pairs = pairsFn })
					if child == "inner" then v = { v, 77 } else v = { [v] = 77 } end
					outer[lab] = v
					seen[1] = v
					if how == "weak" then setmetatable(outer, { __mode = "v" }) end
				end
				collectgarbage("stop")
				setup()
				local ok, wire = pcall(core.packstring, outer)
				collectgarbage("restart")
				assert(ok, string.format("nested slot pin %s/%s/%s prematurely collected", kind, how, child))
				local out = core.unpack(wire)[lab]
				if child == "inner" then
					assert(out[1].x == 11 and out[2] == 77)
				else
					local k, val = next(out)
					assert(k.x == 11 and val == 77)
				end
				local wantEnd = how == "keep" and 1 or 0
				assert(check() == wantEnd)
			end
		end
	end

	spacenet.error("SERI_GC_OK")
	spacenet.exit()
end)
`)},
	}

	logs := newSyncTestWriter()
	node, err := NewNode(Config{
		Threads:     2,
		DisableOSFS: true,
		LogOutput:   logs,
		FS:          []fs.FS{customFS},
		Env:         map[string]string{"start": "seri_gc"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	waitLog(t, logs, "SERI_GC_OK")
	if strings.Contains(logs.String(), "lua call [") {
		t.Fatalf("seri_gc errored:\n%s", logs.String())
	}
}
