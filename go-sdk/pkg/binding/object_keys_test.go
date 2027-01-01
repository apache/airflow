// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package binding

import (
	"encoding/json"
	"net/netip"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// selfDecoding reads its Path from the key "p", which no field names.
type selfDecoding struct{ Path string }

func (s *selfDecoding) UnmarshalJSON(data []byte) error {
	var raw struct {
		P string `json:"p"`
	}
	err := json.Unmarshal(data, &raw)
	s.Path = raw.P
	return err
}

type valueDecoding struct{ Path string }

func (valueDecoding) UnmarshalJSON([]byte) error { return nil }

type namedBase struct {
	Name string `json:"name"`
}

type viaNilPointer struct {
	*namedBase
	ID int `json:"id"`
}

type viaValue struct {
	namedBase
	ID int `json:"id"`
}

type hiddenInner struct {
	X string `json:"x"`
}

type shadowed struct {
	hiddenInner
	Y string `json:"x,omitempty"`
}

type twoCases struct {
	Upper int `json:"ID"`
	Lower int `json:"id"`
}

type (
	sharedLeaf struct{ Q int }
	leftPath   struct{ sharedLeaf }
	rightPath  struct{ sharedLeaf }
	twoPaths   struct {
		leftPath
		rightPath
		N int
	}
	leftDup  struct{ Dup string }
	rightDup struct{ Dup string }
	tied     struct {
		leftDup
		rightDup
	}
)

func TestCheckElementFollowsEncodingJSON(t *testing.T) {
	tests := []struct {
		name    string
		target  reflect.Type
		object  map[string]any
		wantErr string
	}{
		{
			"a type with UnmarshalJSON on its pointer is not checked",
			reflect.TypeFor[selfDecoding](),
			map[string]any{"p": "a"},
			"",
		},
		{
			"a type with UnmarshalJSON on its value is not checked",
			reflect.TypeFor[valueDecoding](),
			map[string]any{},
			"",
		},
		{
			"a field of an embedded pointer is optional",
			reflect.TypeFor[viaNilPointer](),
			map[string]any{"id": 1},
			"",
		},
		{
			"a field of an embedded value is required",
			reflect.TypeFor[viaValue](),
			map[string]any{"id": 1},
			`the object has no key "name" for field Name of viaValue`,
		},
		{
			"an outer field hides an inner one with its key",
			reflect.TypeFor[shadowed](),
			map[string]any{},
			"",
		},
		{
			"two fields tied for a key hide each other",
			reflect.TypeFor[tied](),
			map[string]any{},
			"",
		},
		{
			"a type embedded through two paths at one depth hides its fields",
			reflect.TypeFor[twoPaths](),
			map[string]any{"N": 1},
			"",
		},
		{
			"one key fills one field, the one it names exactly",
			reflect.TypeFor[twoCases](),
			map[string]any{"ID": 42},
			`the object has no key "id" for field Lower of twoCases`,
		},
		{
			"a plain field is required",
			reflect.TypeFor[namedBase](),
			map[string]any{},
			`the object has no key "name" for field Name of namedBase`,
		},
		{
			"a pointer parameter reads its struct",
			reflect.TypeFor[*namedBase](),
			map[string]any{"NAME": "a"},
			"",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckElement(tt.object, tt.target)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestCheckElementAgreesWithEncodingJSON decodes each object the check accepts, so that a key the
// check calls optional is one encoding/json can leave out.
func TestCheckElementAgreesWithEncodingJSON(t *testing.T) {
	data, err := json.Marshal(viaNilPointer{ID: 1})
	assert.NoError(t, err)
	var object map[string]any
	assert.NoError(t, json.Unmarshal(data, &object))
	assert.NoError(t, CheckElement(object, reflect.TypeFor[viaNilPointer]()))
}

type srcJob struct {
	Src string `json:"src"`
}

func TestCheckElementWalksNestedValues(t *testing.T) {
	tests := []struct {
		name    string
		target  reflect.Type
		value   any
		wantErr string
	}{
		{
			"a list longer than an array",
			reflect.TypeFor[[2]string](),
			[]any{"a", "b", "c"},
			"the list has 3 items, but [2]string holds exactly 2",
		},
		{
			"a list shorter than an array",
			reflect.TypeFor[[2]string](),
			[]any{"a"},
			"the list has 1 items, but [2]string holds exactly 2",
		},
		{"a list as long as an array", reflect.TypeFor[[2]string](), []any{"a", "b"}, ""},
		{
			"an object in a tuple that leaves out a key",
			reflect.TypeFor[[]srcJob](),
			[]any{map[string]any{}},
			`item 0: the object has no key "src" for field Src of srcJob`,
		},
		{
			"a null for a string field",
			reflect.TypeFor[srcJob](),
			map[string]any{"src": nil},
			`key "src" is null, which field Src of srcJob cannot hold, as a string`,
		},
		{
			"a null map value",
			reflect.TypeFor[map[string]string](),
			map[string]any{"a": nil},
			`the value of key "a" is null, which string cannot hold`,
		},
		{"an array inside a field", reflect.TypeFor[struct {
			Pair [2]int `json:"pair"`
		}](), map[string]any{"pair": []any{1}}, "field Pair of : the list has 1 items, but [2]int holds exactly 2"},
		{"a pointer element takes null", reflect.TypeFor[[]*int](), []any{nil}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckElement(tt.value, tt.target)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

type addressed struct {
	Address netip.Addr `json:"address"`
}

func TestCheckElementTreatsATextDecoderAsAString(t *testing.T) {
	target := reflect.TypeFor[addressed]()
	assert.ErrorContains(t, CheckElement(map[string]any{"address": nil}, target),
		`key "address" is null, which field Address of addressed cannot hold`)
	assert.ErrorContains(t, CheckElement(map[string]any{"address": 5.0}, target),
		"field Address of addressed: netip.Addr decodes from a string, not a number")
	assert.NoError(t, CheckElement(map[string]any{"address": "10.0.0.1"}, target))
}

type pairField struct {
	A [2]int `json:"A"`
}

type dstBase struct {
	D string `json:"DST,omitempty"`
}

type twoFolded struct {
	Upper string `json:"DST"`
	Lower string `json:"dst"`
}

type dstOuter struct {
	dstBase
	Dst string `json:"dst"`
}

// TestCheckElementMatchesKeysAsEncodingJSONDoes runs each object through json.Unmarshal too, so
// that what the check says is lost is what encoding/json loses.
func TestCheckElementMatchesKeysAsEncodingJSONDoes(t *testing.T) {
	t.Run("two keys that fill one field are both checked", func(t *testing.T) {
		raw := `{"A":[1,2],"a":[3,4,5]}`
		var got pairField
		require.NoError(t, json.Unmarshal([]byte(raw), &got))
		assert.Equal(t, [2]int{3, 4}, got.A, "encoding/json keeps the last key and drops the 5")
		assert.ErrorContains(t, CheckElement(decodeObject(t, raw), reflect.TypeFor[pairField]()),
			"field A of pairField: the list has 3 items, but [2]int holds exactly 2")
	})
	t.Run("a null key next to one with a value loses nothing", func(t *testing.T) {
		raw := `{"SRC":null,"src":"x"}`
		var got srcJob
		require.NoError(t, json.Unmarshal([]byte(raw), &got))
		assert.Equal(t, "x", got.Src)
		assert.NoError(t, CheckElement(decodeObject(t, raw), reflect.TypeFor[srcJob]()))
	})
	t.Run("a key fills the shallowest field that differs only in case", func(t *testing.T) {
		raw := `{"Dst":"x"}`
		var got dstOuter
		require.NoError(t, json.Unmarshal([]byte(raw), &got))
		assert.Equal(t, "x", got.Dst, "encoding/json fills the outer field, the shallower")
		assert.NoError(t, CheckElement(decodeObject(t, raw), reflect.TypeFor[dstOuter]()))
	})
	t.Run("between fields at one depth, a key fills the first", func(t *testing.T) {
		raw := `{"Dst":"x"}`
		var got twoFolded
		require.NoError(t, json.Unmarshal([]byte(raw), &got))
		assert.Equal(t, "x", got.Upper)
		assert.Empty(t, got.Lower)
		assert.ErrorContains(t, CheckElement(decodeObject(t, raw), reflect.TypeFor[twoFolded]()),
			`the object has no key "dst" for field Lower of twoFolded`)
	})
}

func decodeObject(t *testing.T, raw string) map[string]any {
	t.Helper()
	var object map[string]any
	require.NoError(t, json.Unmarshal([]byte(raw), &object))
	return object
}
