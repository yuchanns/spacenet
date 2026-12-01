package sproto

import (
	"strings"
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

	s := moelua.New()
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
