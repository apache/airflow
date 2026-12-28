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
	"fmt"
	"log/slog"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/sdk"
)

// testEntry stands in for airflow.Entry, which this package cannot import.
type testEntry struct{ Key, Value string }

func (e *testEntry) UnmarshalJSON(data []byte) error {
	var pair [2]string
	if err := json.Unmarshal(data, &pair); err != nil {
		return err
	}
	e.Key, e.Value = pair[0], pair[1]
	return nil
}

func init() {
	RegisterEntryTest(func(t reflect.Type) bool {
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		return t == reflect.TypeFor[testEntry]()
	})
}

func takeEntry(contexttest.Context, testEntry) error     { return nil }
func takeEntryPtr(contexttest.Context, *testEntry) error { return nil }

// customUnmarshal is a lone struct that decodes itself, which is still bound by field.
type customUnmarshal struct{ Name string }

func (c *customUnmarshal) UnmarshalJSON([]byte) error { return nil }

func takeCustom(contexttest.Context, customUnmarshal) error { return nil }

// The argument is named as a field of the struct is, which binds by field for any other struct.
func TestAnalyzeBindsALoneEntryAsOneValue(t *testing.T) {
	handlers := map[string]any{"value": takeEntry, "pointer": takeEntryPtr}
	for _, argName := range []string{"arg0", "key", "Value"} {
		for name, fn := range handlers {
			t.Run(name+" named "+argName, func(t *testing.T) {
				testEntryBound(t, fn, argName)
			})
		}
	}
}

func testEntryBound(t *testing.T, fn any, argName string) {
	plan, err := Analyze(reflect.TypeOf(fn), "takeEntry")
	require.NoError(t, err)

	values, err := plan.Resolve(runtimeCtx(), slog.Default(), &fakeXComClient{}, []Arg{
		LiteralArg{Kind: "literal", Name: argName, Value: []any{"eu", "west"}},
	})

	require.NoError(t, err)
	got := values[1]
	if got.Kind() == reflect.Pointer {
		got = got.Elem()
	}
	assert.Equal(t, testEntry{Key: "eu", Value: "west"}, got.Interface())
}

func TestAnalyzeStillBindsAnyOtherLoneStructByField(t *testing.T) {
	plan, err := Analyze(reflect.TypeOf(takeCustom), "takeCustom")
	require.NoError(t, err)

	values, err := plan.Resolve(runtimeCtx(), slog.Default(), &fakeXComClient{}, []Arg{
		LiteralArg{Kind: "literal", Name: "name", Value: "west"},
	})

	require.NoError(t, err)
	assert.Equal(t, customUnmarshal{Name: "west"}, values[1].Interface())
}

func TestRegisterEntryTestRejectsSecondRegistration(t *testing.T) {
	saved := isEntryType
	t.Cleanup(func() { isEntryType = saved })

	assert.PanicsWithValue(t,
		"binding.RegisterEntryTest: a test is already registered",
		func() { RegisterEntryTest(func(reflect.Type) bool { return false }) },
	)
}

type withSequenceField struct {
	Name string
	Rows sdk.XComSequence
}

type withTaggedSequenceField struct {
	Rows sdk.XComSequence `arg:"rows"`
}

type embeddedSequence struct{ Rows sdk.XComSequence }

type withEmbeddedSequence struct {
	embeddedSequence
	Name string
}

func TestAnalyzeRejectsAnXComSequenceFieldOfALoneStruct(t *testing.T) {
	tests := []struct {
		name string
		typ  reflect.Type
		want string
	}{
		{"untagged", reflect.TypeFor[withSequenceField](), "struct field Rows"},
		{"tagged", reflect.TypeFor[withTaggedSequenceField](), "struct field Rows"},
		{"embedded", reflect.TypeFor[withEmbeddedSequence](), "struct field Rows"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fn := reflect.FuncOf(
				[]reflect.Type{reflect.TypeFor[contexttest.Context](), tt.typ}, nil, false,
			)

			_, err := Analyze(fn, "handler")

			require.Error(t, err)
			assert.ErrorContains(t, err, fmt.Sprintf(
				"task function handler: parameter 1: %s: %s cannot be bound from a struct, "+
					"because a mapped task's results reach a handler only as a parameter of "+
					"its own",
				tt.want, reflect.TypeFor[sdk.XComSequence](),
			))
		})
	}
}

func TestAnalyzePositionalDoesNotCheckTheFieldsOfAStruct(t *testing.T) {
	fn := reflect.FuncOf(
		[]reflect.Type{
			reflect.TypeFor[contexttest.Context](), reflect.TypeFor[withSequenceField](),
		}, nil, false,
	)

	_, err := AnalyzePositional(fn, "handler")

	assert.NoError(t, err)
}

func TestAnalyzeKeepsAnXComSequenceParameterNextToOtherParameters(t *testing.T) {
	fn := func(contexttest.Context, string, sdk.XComSequence) error { return nil }

	_, err := Analyze(reflect.TypeOf(fn), "handler")

	assert.NoError(t, err)
}
