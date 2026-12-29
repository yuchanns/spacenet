package sproto

import (
	"bytes"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/yuchanns/moelua"
)

func TestEncodeArrayEnforcesMaxSizeDuringCollection(t *testing.T) {
	itemType := &Type{
		Name: "Item",
		Fields: []Field{
			{Name: "id", Tag: 0, Type: TypeInteger, Key: -1},
			{Name: "val", Tag: 1, Type: TypeString, Key: -1},
		},
	}
	payloadType := &Type{
		Name: "Payload",
		Fields: []Field{
			{Name: "ints", Tag: 0, Type: TypeInteger | TypeArray, Key: -1},
			{Name: "dbls", Tag: 1, Type: TypeDouble | TypeArray, Key: -1},
			{Name: "kvmap", Tag: 2, Type: TypeStruct | TypeArray, St: itemType, Key: 0, Map: true},
			{Name: "smap", Tag: 3, Type: TypeStruct | TypeArray, St: itemType, Key: 0, Map: false},
		},
	}

	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const testLimit = 4096

	cases := []struct {
		name string
		lua  string
	}{
		{
			name: "unbounded_int32_index",
			lua:  `return { ints = setmetatable({}, { __index = function() return 1 end }) }`,
		},
		{
			name: "unbounded_int64_index",
			lua:  `return { ints = setmetatable({}, { __index = function() return 5000000000 end }) }`,
		},
		{
			name: "unbounded_double_index",
			lua:  `return { dbls = setmetatable({}, { __index = function() return 1.5 end }) }`,
		},
		{
			name: "unbounded_kvmap_pairs",
			lua: `return { kvmap = setmetatable({}, { __pairs = function()
				local i = 0
				return function()
					i = i + 1
					return i, "payload-value"
				end
			end }) }`,
		},
		{
			name: "unbounded_structmap_pairs",
			lua: `return { smap = setmetatable({}, { __pairs = function()
				local i = 0
				return function()
					i = i + 1
					return i, { id = i, val = "payload-value" }
				end
			end }) }`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := s.DoString(tc.lua)
			if err != nil || len(res) == 0 {
				t.Fatalf("lua setup failed: %v", err)
			}
			_, err = encodeTableLimit(s, payloadType, res[0], 0, testLimit)
			if err == nil || !strings.Contains(err.Error(), "too large") {
				t.Fatalf("expected 'too large' error, got %v", err)
			}
		})
	}
}

// TestSprotoExternalStringsWithEmbeddedNUL verifies Section 4:
// external strings of 3, 256, and 16384 bytes containing embedded NUL bytes
// encode/decode losslessly via sproto (scalar and *string array) and release once on GC.
func TestSprotoExternalStringsWithEmbeddedNUL(t *testing.T) {
	msgType := &Type{
		Name: "ExtMsg",
		Fields: []Field{
			{Name: "s", Tag: 0, Type: TypeString, Key: -1},
			{Name: "arr", Tag: 1, Type: TypeString | TypeArray, Key: -1},
		},
	}

	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	sizes := []int{3, 256, 16384}
	var releases [3]atomic.Int32
	want := make([][]byte, len(sizes))

	tbl, err := s.NewTable(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	arr, err := s.NewTable(len(sizes), 0)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := s.PinAll(tbl.Value(), arr.Value())
	if err != nil {
		t.Fatal(err)
	}

	for i, sz := range sizes {
		buf := make([]byte, sz)
		for j := range buf {
			buf[j] = byte('A' + (j % 26))
		}
		buf[0] = 0
		buf[sz/2] = 0
		buf[sz-1] = 0
		want[i] = append([]byte(nil), buf...)
		idx := i
		ev, err := s.NewExternalString(buf, func([]byte) { releases[idx].Add(1) })
		if err != nil {
			t.Fatalf("NewExternalString(%d) failed: %v", sz, err)
		}
		if i == 2 {
			if err := tbl.SetString("s", ev); err != nil {
				t.Fatal(err)
			}
		}
		if err := arr.SetInt(int64(i+1), ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetString("arr", arr.Value()); err != nil {
		t.Fatal(err)
	}

	enc, err := encodeTable(s, msgType, tbl.Value(), 0)
	if err != nil {
		t.Fatalf("encodeTable with external strings failed: %v", err)
	}

	outTbl, err := s.NewTable(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	outPin, err := s.Pin(outTbl.Value())
	if err != nil {
		t.Fatal(err)
	}
	defer outPin.Release()

	nread, _, err := decodeTable(s, s.Raw(), msgType, enc, outTbl.Value(), -1, 0)
	if err != nil || nread != len(enc) {
		t.Fatalf("decodeTable failed: nread=%d len=%d err=%v", nread, len(enc), err)
	}

	gotScalar, ok := s.ToString(outTbl.GetString("s"))
	if !ok || !bytes.Equal([]byte(gotScalar), want[2]) {
		t.Fatalf("decoded scalar external string mismatch (ok=%v len=%d want=%d)", ok, len(gotScalar), len(want[2]))
	}
	gotArr := s.TableOf(outTbl.GetString("arr"))
	if gotArr == nil {
		t.Fatal("decoded arr is nil")
	}
	for i, w := range want {
		gs, ok := s.ToString(gotArr.GetInt(int64(i + 1)))
		if !ok || !bytes.Equal([]byte(gs), w) {
			t.Fatalf("decoded arr[%d] mismatch (ok=%v len=%d want=%d)", i+1, ok, len(gs), len(w))
		}
	}

	// Release input tables and force GC -> each external string released exactly once.
	for _, p := range pins {
		p.Release()
	}
	if err := s.CollectGarbage(); err != nil {
		t.Fatal(err)
	}
	if err := s.CollectGarbage(); err != nil {
		t.Fatal(err)
	}
	for i, sz := range sizes {
		if got := releases[i].Load(); got != 1 {
			t.Fatalf("external string size %d release count = %d, want 1", sz, got)
		}
	}
}

// TestSprotoDecodeOOMPreservesErrorMemory scans tight memory budgets during
// decodeTable (matching limits.lua) and verifies every OOM error preserves
// moelua.ErrorMemory without being wrapped into a plain Go error.
func TestSprotoDecodeOOMPreservesErrorMemory(t *testing.T) {
	msgType := &Type{
		Name: "T",
		Fields: []Field{
			{Name: "lines", Tag: 0, Type: TypeString | TypeArray, Key: -1},
		},
	}

	s, err := moelua.New()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	res, err := s.DoString(`
		local lines = {}
		for i = 1, 100 do lines[i] = string.rep("message\0", 100) .. i end
		return { lines = lines }
	`)
	if err != nil || len(res) != 1 {
		t.Fatalf("setup failed: %v", err)
	}
	wire, err := encodeTable(s, msgType, res[0], 0)
	if err != nil {
		t.Fatalf("encodeTable failed: %v", err)
	}

	sawOOM := 0
	sawPass := 0
	for budget := int64(0); budget <= 8192; budget += 128 {
		_ = s.CollectGarbage()
		_ = s.CollectGarbage()
		prev := s.MemoryLimit()
		s.SetMemoryLimit(s.MemoryUsage() + budget)
		target, terr := s.NewTable(0, 1)
		var derr error
		if terr != nil {
			derr = terr
		} else {
			raw := s.Raw()
			m := raw.PinTempMark()
			if perr := raw.PinTemp(target.Value()); perr != nil {
				derr = perr
			} else {
				_, _, derr = decodeTable(s, raw, msgType, wire, target.Value(), -1, 0)
			}
			raw.UnpinTemp(m)
		}
		s.SetMemoryLimit(prev)
		if derr == nil {
			sawPass++
			continue
		}
		sawOOM++
		kind, ok := moelua.ErrorKindOf(derr)
		if !ok || kind != moelua.ErrorMemory {
			t.Fatalf("budget %d lost ErrorMemory classification: ok=%v kind=%v err=%v", budget, ok, kind, derr)
		}
	}
	if sawOOM == 0 {
		t.Fatal("expected at least one OOM failure in budget scan")
	}
}
