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

package jsonvalue

import (
	"encoding/json"
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTagNameIsTheKeyEncodingJSONWrites compares TagName with the key json.Marshal writes for a
// field with each tag, so that it holds on whichever encoding/json the test is built with.
func TestTagNameIsTheKeyEncodingJSONWrites(t *testing.T) {
	for _, name := range []string{
		"plain", "a b", "a!", "é", "a;b", "°C", "a'b", "'", "a`b", `a\b`, `\x`, "_x'y", "1'x", "°'x",
	} {
		t.Run(name, func(t *testing.T) {
			// strconv.Quote escapes the name as the tag's own quoted string needs it, which
			// StructTag.Get unquotes.
			tag := `json:` + strconv.Quote(name)
			typ := reflect.StructOf([]reflect.StructField{
				{Name: "F", Type: reflect.TypeFor[int](), Tag: reflect.StructTag(tag)},
			})
			written, err := json.Marshal(reflect.New(typ).Elem().Interface())
			require.NoError(t, err)
			require.Equal(
				t,
				name,
				typ.Field(0).Tag.Get("json"),
				"the tag holds the name as written",
			)
			var object map[string]any
			require.NoError(t, json.Unmarshal(written, &object))
			want := TagName(name)
			if want == "" {
				want = "F"
			}
			assert.Contains(t, object, want, "json.Marshal wrote %s", written)
		})
	}
}
