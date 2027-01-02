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
	"context"
	"log/slog"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

func takeHistory(contexttest.Context, sdk.XComSequence) error { return nil }

// stubSequence is the sequence that a test's XComSequenceFunc hands out.
type stubSequence struct {
	sdk.XComSequence
	taskID, key string
}

func TestResolveBindsAnXComSequenceWithoutPullingIt(t *testing.T) {
	plan, err := AnalyzePositional(reflect.TypeOf(takeHistory), "takeHistory")
	require.NoError(t, err)
	ctx := context.WithValue(runtimeCtx(), sdkcontext.XComSequenceKey, sdkcontext.XComSequenceFunc(
		func(_ context.Context, taskID, key string) sdk.XComSequence {
			return stubSequence{taskID: taskID, key: key}
		},
	))
	client := &fakeXComClient{}

	values, err := plan.Resolve(ctx, slog.Default(), client, []Arg{
		XComArg{Kind: "xcom", Name: "history", TaskID: "refine.evaluate"},
	})
	require.NoError(t, err)
	assert.Equal(t, stubSequence{taskID: "refine.evaluate", key: "return_value"},
		values[1].Interface())
	assert.Empty(t, client.calls, "a sequence fetches nothing until it is read")
}

func TestResolveRejectsAnXComSequenceItCannotBind(t *testing.T) {
	plan, err := AnalyzePositional(reflect.TypeOf(takeHistory), "takeHistory")
	require.NoError(t, err)
	tests := []struct {
		name string
		ctx  context.Context
		arg  Arg
		want string
	}{
		{
			name: "literal",
			ctx:  runtimeCtx(),
			arg:  LiteralArg{Kind: "literal", Name: "history", Value: []any{1}},
			want: "an sdk.XComSequence parameter reads the results of a task, " +
				"and the Dag passes it binding.LiteralArg",
		},
		{
			name: "runtime without sequences",
			ctx:  runtimeCtx(),
			arg:  XComArg{Kind: "xcom", Name: "history", TaskID: "refine.evaluate"},
			want: "the task runtime cannot read an XCom sequence",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := plan.Resolve(tt.ctx, slog.Default(), &fakeXComClient{}, []Arg{tt.arg})
			assert.ErrorContains(t, err, tt.want)
		})
	}
}

func TestResolveBindsASequenceArgToAnXComSequence(t *testing.T) {
	plan, err := AnalyzePositional(reflect.TypeOf(takeHistory), "takeHistory")
	require.NoError(t, err)
	ctx := context.WithValue(runtimeCtx(), sdkcontext.XComSequenceKey, sdkcontext.XComSequenceFunc(
		func(_ context.Context, taskID, key string) sdk.XComSequence {
			return stubSequence{taskID: taskID, key: key}
		},
	))
	client := &fakeXComClient{}

	values, err := plan.Resolve(ctx, slog.Default(), client, []Arg{
		SequenceArg{Kind: "sequence", Name: "history", TaskID: "measure"},
	})

	require.NoError(t, err)
	assert.Equal(t, stubSequence{taskID: "measure", key: "return_value"}, values[1].Interface())
	assert.Empty(t, client.calls, "a sequence fetches nothing until it is read")
}

func takeInt(contexttest.Context, int) error { return nil }

func TestResolveTellsTheAuthorToDeclareAnXComSequenceForASequenceArg(t *testing.T) {
	plan, err := AnalyzePositional(reflect.TypeOf(takeInt), "takeInt")
	require.NoError(t, err)

	_, err = plan.Resolve(runtimeCtx(), slog.Default(), &fakeXComClient{}, []Arg{
		SequenceArg{Kind: "sequence", Name: "n", TaskID: "measure"},
	})

	assert.ErrorContains(t, err, `the Dag passes every result of task "measure", `+
		"so declare the parameter as sdk.XComSequence")
}

func takeStringAndPtr(contexttest.Context, string, *int) error { return nil }

func TestResolveDecodesAResolvedArgLikeALiteral(t *testing.T) {
	plan, err := AnalyzePositional(reflect.TypeOf(takeStringAndPtr), "takeStringAndPtr")
	require.NoError(t, err)

	values, err := plan.Resolve(runtimeCtx(), slog.Default(), &fakeXComClient{}, []Arg{
		ResolvedArg{Name: "arg0", Value: "eu"},
		ResolvedArg{Name: "arg1", Value: nil},
	})

	require.NoError(t, err)
	assert.Equal(t, "eu", values[1].Interface())
	assert.Nil(t, values[2].Interface())
}

func TestResolveAssignsAValueArgWithoutAJSONRoundTrip(t *testing.T) {
	plan, err := AnalyzePositional(reflect.TypeOf(takeStringAndPtr), "takeStringAndPtr")
	require.NoError(t, err)
	five := 5

	values, err := plan.Resolve(runtimeCtx(), slog.Default(), &fakeXComClient{}, []Arg{
		ValueArg{Name: "arg0", Value: reflect.ValueOf("built")},
		ValueArg{Name: "arg1", Value: reflect.ValueOf(&five)},
	})

	require.NoError(t, err)
	assert.Equal(t, "built", values[1].Interface())
	assert.Same(t, &five, values[2].Interface())
}

func TestResolveRefusesAValueArgThatCannotBeAssigned(t *testing.T) {
	plan, err := AnalyzePositional(reflect.TypeOf(takeStringAndPtr), "takeStringAndPtr")
	require.NoError(t, err)

	tests := []struct {
		name string
		arg  ValueArg
		want string
	}{
		{
			"wrong type",
			ValueArg{Name: "arg0", Value: reflect.ValueOf(3)},
			"a value of type int cannot be assigned to the parameter type string",
		},
		{
			"nil into a string",
			ValueArg{Name: "arg0"},
			"the value is nil but the parameter type string is not nilable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := plan.Resolve(runtimeCtx(), slog.Default(), &fakeXComClient{}, []Arg{
				tt.arg, ValueArg{Name: "arg1"},
			})
			assert.ErrorContains(t, err, tt.want)
		})
	}
	t.Run("nil into a pointer", func(t *testing.T) {
		values, err := plan.Resolve(runtimeCtx(), slog.Default(), &fakeXComClient{}, []Arg{
			ValueArg{Name: "arg0", Value: reflect.ValueOf("x")}, ValueArg{Name: "arg1"},
		})
		require.NoError(t, err)
		assert.Nil(t, values[2].Interface())
	})
}
