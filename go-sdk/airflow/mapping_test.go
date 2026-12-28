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

package airflow

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/pkg/binding"
)

type region struct {
	Name string `json:"name"`
	Zone int    `json:"zone"`
}

func TestEntryDecodesAKeyAndAValue(t *testing.T) {
	t.Run("a number", func(t *testing.T) {
		var got Entry[int]
		require.NoError(t, json.Unmarshal([]byte(`["eu", 3]`), &got))
		assert.Equal(t, Entry[int]{Key: "eu", Value: 3}, got)
	})
	t.Run("a string", func(t *testing.T) {
		var got Entry[string]
		require.NoError(t, json.Unmarshal([]byte(`["eu", "west"]`), &got))
		assert.Equal(t, Entry[string]{Key: "eu", Value: "west"}, got)
	})
	t.Run("a struct", func(t *testing.T) {
		var got Entry[region]
		require.NoError(t, json.Unmarshal([]byte(`["eu", {"name": "west", "zone": 2}]`), &got))
		assert.Equal(t, Entry[region]{Key: "eu", Value: region{Name: "west", Zone: 2}}, got)
	})
	t.Run("any", func(t *testing.T) {
		var got Entry[any]
		require.NoError(t, json.Unmarshal([]byte(`["eu", [1, "a"]]`), &got))
		assert.Equal(t, Entry[any]{Key: "eu", Value: []any{1.0, "a"}}, got)
	})
	t.Run("null into a pointer", func(t *testing.T) {
		var got Entry[*int]
		require.NoError(t, json.Unmarshal([]byte(`["eu", null]`), &got))
		assert.Equal(t, Entry[*int]{Key: "eu"}, got)
	})
	t.Run("an empty key", func(t *testing.T) {
		var got Entry[int]
		require.NoError(t, json.Unmarshal([]byte(`["", 1]`), &got))
		assert.Equal(t, Entry[int]{Key: "", Value: 1}, got)
	})
	t.Run("inside a slice", func(t *testing.T) {
		var got []Entry[int]
		require.NoError(t, json.Unmarshal([]byte(`[["a", 1], ["b", 2]]`), &got))
		assert.Equal(t, []Entry[int]{{"a", 1}, {"b", 2}}, got)
	})
}

func TestEntryRejectsWhatIsNotAKeyAndAValue(t *testing.T) {
	tests := []struct {
		name string
		json string
		want string
	}{
		{"an object", `{"eu": 3}`, "airflow.Entry: want a [key, value] array"},
		{"null", `null`, "airflow.Entry: want a two-item [key, value] array, got 0 item(s)"},
		{"a string", `"eu"`, "airflow.Entry: want a [key, value] array"},
		{"no items", `[]`, "airflow.Entry: want a two-item [key, value] array, got 0 item(s)"},
		{"one item", `["eu"]`, "airflow.Entry: want a two-item [key, value] array, got 1 item(s)"},
		{
			"three items",
			`["eu", 1, 2]`,
			"airflow.Entry: want a two-item [key, value] array, got 3 item(s)",
		},
		{"a number key", `[1, 3]`, "airflow.Entry: the key must be a string"},
		{"a null key", `[null, 3]`, "airflow.Entry: the key must be a string"},
		{"a value of the wrong type", `["eu", "west"]`, "airflow.Entry: the value of \"eu\""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got Entry[int]
			err := json.Unmarshal([]byte(tt.json), &got)
			assert.ErrorContains(t, err, tt.want)
			assert.Equal(t, Entry[int]{}, got, "a failed decode leaves the entry as it was")
		})
	}
}

func TestEntryRejectsAnUnknownFieldInAStructValue(t *testing.T) {
	var got Entry[region]
	err := json.Unmarshal([]byte(`["eu", {"name": "west", "colour": "red"}]`), &got)
	assert.ErrorContains(t, err, `unknown field "colour"`)
}

func TestEntryIsRecognisedByTheTypeTheRuntimeBinds(t *testing.T) {
	assert.True(t, isEntryType(reflect.TypeFor[Entry[int]]()))
	assert.True(t, isEntryType(reflect.TypeFor[*Entry[string]]()))
	assert.False(t, isEntryType(reflect.TypeFor[region]()))
	assert.False(t, isEntryType(reflect.TypeFor[[2]any]()))
	assert.False(t, isEntryType(reflect.TypeFor[int]()))
	assert.Equal(t, reflect.TypeFor[region](), entryValueType(reflect.TypeFor[Entry[region]]()))
}

func entryHandler(Context, Entry[int]) error     { return nil }
func entryPtrHandler(Context, *Entry[int]) error { return nil }
func entryAsStubHandler(Context, region) error   { return nil }

// A task handler of a Python Dag binds a dict element as one value: the runtime sends the pair
// it received as the literal, and the handler declares an Entry for it.
func TestAnEntryIsBoundAsOneValueByTheStubPath(t *testing.T) {
	handlers := map[string]any{"value": entryHandler, "pointer": entryPtrHandler}
	// An argument named as a field of the struct would bind by field for any other struct.
	for _, argName := range []string{"arg0", "key", "Value"} {
		for name, fn := range handlers {
			t.Run(name+" named "+argName, func(t *testing.T) {
				plan, err := binding.Analyze(reflect.TypeOf(fn), "entryHandler")
				require.NoError(t, err)

				values, err := plan.Resolve(
					context.Background(), slog.Default(), &fakeClient{}, []binding.Arg{
						binding.LiteralArg{
							Kind: "literal", Name: argName, Value: []any{"eu", 3.0},
						},
					},
				)

				require.NoError(t, err)
				got := values[1]
				if got.Kind() == reflect.Pointer {
					got = got.Elem()
				}
				assert.Equal(t, Entry[int]{Key: "eu", Value: 3}, got.Interface())
			})
		}
	}
}

func TestAnEntryFailsTheStubPathWhenTheElementIsNotAPair(t *testing.T) {
	plan, err := binding.Analyze(reflect.TypeOf(entryHandler), "entryHandler")
	require.NoError(t, err)

	_, err = plan.Resolve(context.Background(), slog.Default(), &fakeClient{}, []binding.Arg{
		binding.LiteralArg{Kind: "literal", Name: "arg0", Value: map[string]any{"eu": 3.0}},
	})

	assert.ErrorContains(t, err, "airflow.Entry: want a [key, value] array")
}

func TestAnyOtherLoneStructIsStillBoundByField(t *testing.T) {
	plan, err := binding.Analyze(reflect.TypeOf(entryAsStubHandler), "entryAsStubHandler")
	require.NoError(t, err)

	values, err := plan.Resolve(context.Background(), slog.Default(), &fakeClient{}, []binding.Arg{
		binding.LiteralArg{Kind: "literal", Name: "name", Value: "west"},
		binding.LiteralArg{Kind: "literal", Name: "zone", Value: 2.0},
	})

	require.NoError(t, err)
	assert.Equal(t, region{Name: "west", Zone: 2}, values[1].Interface())
}
