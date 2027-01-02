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

package execution

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

func TestConvertArgBindingsDecodesTheSequenceKind(t *testing.T) {
	specs := genmodels.ArgBindings{
		map[string]any{
			"name":         "sizes",
			"kind":         "sequence",
			"task_id":      "measure",
			"value_schema": map[string]any{"type": "array"},
		},
	}

	args, err := convertArgBindings(&specs)

	require.NoError(t, err)
	require.Len(t, args, 1)
	seq, ok := args[0].(binding.SequenceArg)
	require.True(t, ok, "got %T", args[0])
	assert.Equal(t, "sizes", seq.Name)
	assert.Equal(t, "sequence", seq.Kind)
	assert.Equal(t, "measure", seq.TaskID)
	assert.Equal(t, genmodels.ArgValueSchema{"type": "array"}, *seq.ValueSchema)
}

func TestConvertArgBindingsRefusesWhatTheRuntimeCannotHonour(t *testing.T) {
	tests := []struct {
		name string
		spec map[string]any
		want string
	}{
		{
			name: "sequence without a task id",
			spec: map[string]any{"name": "sizes", "kind": "sequence"},
			want: `arg_bindings[0] ("sizes"): missing or empty task_id for sequence kind`,
		},
		{
			name: "kwargs kind",
			spec: map[string]any{"name": "arg1", "kind": "kwargs"},
			want: `Task argument "arg1" has binding kind "kwargs", which this version of go-sdk ` +
				`cannot bind; upgrade it to match this Airflow release`,
		},
		{
			name: "param kind at a task that is not a mapped instance",
			spec: map[string]any{"name": "arg0", "kind": "param"},
			want: `Task argument "arg0" arrived unresolved, but Airflow resolves a mapped ` +
				`instance's arguments before it starts a stub task, so this Airflow and this ` +
				`SDK disagree about who resolves them`,
		},
		{
			name: "unknown kind",
			spec: map[string]any{"name": "arg0", "kind": "template", "value": "x"},
			want: `arg_bindings[0]: unknown kind "template"`,
		},
		{
			name: "kwarg set",
			spec: map[string]any{"name": "a", "kind": "literal", "value": 1, "kwarg": "key"},
			want: `Task argument "a" has the field "kwarg", which this version of go-sdk ` +
				`cannot bind; upgrade it to match this Airflow release`,
		},
		{
			name: "spread true",
			spec: map[string]any{"name": "a", "kind": "literal", "value": 1, "spread": true},
			want: `Task argument "a" has the field "spread", which this version of go-sdk ` +
				`cannot bind; upgrade it to match this Airflow release`,
		},
		{
			name: "fallback present, even as null",
			spec: map[string]any{"name": "a", "kind": "literal", "value": 1, "fallback": nil},
			want: `Task argument "a" has the field "fallback", which this version of go-sdk ` +
				`cannot bind; upgrade it to match this Airflow release`,
		},
		{
			name: "field this SDK has never heard of",
			spec: map[string]any{"name": "a", "kind": "xcom", "task_id": "t", "future": 1},
			want: `Task argument "a" has the field "future", which this version of go-sdk ` +
				`cannot bind; upgrade it to match this Airflow release`,
		},
		{
			name: "apply_map at a task that has no callables",
			spec: map[string]any{"name": "arg1", "kind": "literal", "value": 1, "apply_map": true},
			want: `Task argument "arg1" asks the runtime to apply Map callables, but a task ` +
				`handler has none`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			specs := genmodels.ArgBindings{tt.spec}

			_, err := convertArgBindings(&specs)

			assert.EqualError(t, err, tt.want)
		})
	}
}

func TestConvertArgBindingsAcceptsTheFieldsItImplements(t *testing.T) {
	specs := genmodels.ArgBindings{
		map[string]any{
			"name": "a", "kind": "literal", "value": 1, "from_default": true,
			"kwarg": nil, "spread": false, "apply_map": false, "default": 1, "group_arg": nil,
		},
		map[string]any{"name": "b", "kind": "xcom", "task_id": "t"},
	}

	args, err := convertArgBindings(&specs)

	require.NoError(t, err)
	assert.Len(t, args, 2)
}

func TestRunTaskFailsAnInvalidBindingWithoutRetryEvenWhenTheTaskMayRetry(t *testing.T) {
	invalid := map[string]map[string]any{
		"kwargs kind":   {"name": "country", "kind": "kwargs"},
		"unknown kind":  {"name": "country", "kind": "template", "value": "x"},
		"unknown field": {"name": "country", "kind": "literal", "value": "x", "future": 1},
		"param kind":    {"name": "country", "kind": "param"},
	}
	for name, spec := range invalid {
		t.Run(name, func(t *testing.T) {
			ran := false
			b := buildBundle(t, func(r testBundle) {
				r.AddDag("test_dag").AddTaskWithName("transform",
					func(contexttest.Context, string) error {
						ran = true
						return nil
					})
			})
			details := newStartupDetails("transform", spec)
			details.TIContext.ShouldRetry = true
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, logger)

			result := RunTask(context.Background(), b, details, comm, logger)

			assertTaskState(t, result, genmodels.TaskStateStateFailed)
			assert.False(t, ran, "the task body must not run")
		})
	}
}

func TestRunTaskBindsASequenceToAnXComSequenceParameter(t *testing.T) {
	var got sdk.XComSequence
	b := buildBundle(t, func(r testBundle) {
		r.AddDag("test_dag").AddTaskWithName("summarize",
			func(_ contexttest.Context, sizes sdk.XComSequence) error {
				got = sizes
				return nil
			})
	})
	details := newStartupDetails("summarize",
		map[string]any{"name": "sizes", "kind": "sequence", "task_id": "measure"})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// A reader that holds no frames: the sequence must not call the supervisor until it is read.
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, logger)

	result := RunTask(context.Background(), b, details, comm, logger)

	assertSucceedTask(t, result)
	assert.NotNil(t, got)
}
