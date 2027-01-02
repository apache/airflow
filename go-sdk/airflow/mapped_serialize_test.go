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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The handlers take any, so that a test sets the inputs of a mapped task by hand: the methods
// that add a mapped task check what an instance receives, and these tests are about what the
// serializer writes for the model those methods fill.
func produceFiles(Context) (any, error)                { return nil, nil }
func produceOwners(Context) (any, error)               { return nil, nil }
func measureTwo(Context, any, any) (any, error)        { return nil, nil }
func measureThree(Context, any, any, any) (any, error) { return nil, nil }
func summarise(Context, XComSequence) error            { return nil }

func refSource(ref *TaskRef) *source { return &source{kind: sourceRef, ref: ref} }

func literalSource(t *testing.T, value any) *source {
	t.Helper()
	copied, err := copyLiteral(value)
	require.NoError(t, err)
	return &source{kind: sourceLiteral, value: copied}
}

func expanded(s *source) taskInput { return taskInput{expand: s} }

func partialRef(ref *TaskRef) taskInput { return taskInput{ref: ref} }

func partialLiteral(t *testing.T, value any) taskInput {
	t.Helper()
	copied, err := copyLiteral(value)
	require.NoError(t, err)
	return taskInput{literal: true, value: copied}
}

// addMapped adds a task that runs fn, marks it mapped and gives it inputs, and draws the edge
// from every task that the inputs read, as the method that adds a mapped task does.
func addMapped(
	t *testing.T,
	dag interface {
		Task(fn any, opts ...TaskOption) *TaskRef
	},
	fn any,
	spec TaskSpec,
	inputs ...taskInput,
) *TaskRef {
	t.Helper()
	placeholders := make([]Input, len(inputs))
	for i := range placeholders {
		placeholders[i] = Literal(nil)
	}
	task := dag.Task(fn, spec, Inputs(placeholders...))
	task.inputs = inputs
	task.mapped = true
	d := task.dag
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, input := range inputs {
		var refs []*TaskRef
		switch {
		case input.expand != nil:
			refs = input.expand.refs()
		case !input.literal:
			refs = []*TaskRef{input.ref}
		}
		for _, ref := range refs {
			d.addEdgeLocked(ref, task, "")
		}
	}
	return task
}

// assertGolden compares got with testdata/mapped/<name>.json. UPDATE_GOLDEN=1 writes the file.
func assertGolden(t *testing.T, name string, got any) {
	t.Helper()
	raw, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	path := filepath.Join("testdata", "mapped", name+".json")
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o644))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "run the test with UPDATE_GOLDEN=1 to write the file")
	assert.JSONEq(t, string(want), string(raw))
}

func TestSerializeWritesAMappedTask(t *testing.T) {
	dag := Dag("mapped")
	files := dag.Task(produceFiles)
	owners := dag.Task(produceOwners)
	other := dag.Task(produceFiles, TaskSpec{TaskID: "other"})
	trim := func(operand *source) *source {
		return &source{
			kind: sourceMap, operands: []*source{operand}, callables: []string{"main.trim"},
		}
	}
	zip := func(parts ...*TaskRef) *source {
		s := &source{kind: sourceZip}
		for _, part := range parts {
			s.operands = append(s.operands, refSource(part))
		}
		return s
	}

	tests := []struct {
		name   string
		fn     any
		inputs []taskInput
	}{
		{"expand_ref", measureTwo, []taskInput{
			partialLiteral(t, "raw"), expanded(refSource(files)),
		}},
		{"expand_map_twice", measureTwo, []taskInput{
			partialLiteral(t, "raw"),
			expanded(&source{
				kind: sourceMap, operands: []*source{refSource(files)},
				callables: []string{"main.trim", "main.main.func1"},
			}),
		}},
		{"expand_zip", measureTwo, []taskInput{expanded(zip(files, owners)), partialLiteral(t, 1)}},
		{"expand_zip_fill_null", measureTwo, []taskInput{
			expanded(func() *source { s := zip(files, owners); s.hasFill = true; return s }()),
			partialLiteral(t, 1),
		}},
		{"expand_zip_fill_list", measureTwo, []taskInput{
			expanded(func() *source {
				s := zip(files, owners)
				s.hasFill, s.fill = true, []any{"a", []any{1}}
				return s
			}()),
			partialLiteral(t, 1),
		}},
		// The methods refuse a fill value that holds a map, but the serializer writes one bare as
		// Python does, so that lifting the refusal needs no change here.
		{"expand_zip_fill_map_is_bare", measureTwo, []taskInput{
			expanded(func() *source {
				s := zip(files, owners)
				s.hasFill, s.fill = true, map[string]any{"a": 1}
				return s
			}()),
			partialLiteral(t, 1),
		}},
		{"expand_concat_map", measureTwo, []taskInput{
			partialLiteral(t, 1),
			expanded(trim(&source{
				kind:     sourceConcat,
				operands: []*source{refSource(files), refSource(owners), refSource(other)},
			})),
		}},
		{"expand_map_zip", measureTwo, []taskInput{
			partialLiteral(t, 1), expanded(trim(zip(files, owners))),
		}},
		{"expand_literal_list", measureTwo, []taskInput{
			partialRef(files), expanded(literalSource(t, []string{"a", "b"})),
		}},
		{"expand_literal_map", measureTwo, []taskInput{
			expanded(
				literalSource(t, map[string]any{"b": 2, "a": []any{map[string]any{"x": nil}}}),
			),
			partialRef(owners),
		}},
		{"expand_two_inputs", measureThree, []taskInput{
			expanded(refSource(files)), partialLiteral(t, map[string]any{"k": "v"}),
			expanded(refSource(owners)),
		}},
	}
	for _, tt := range tests {
		addMapped(t, dag, tt.fn, TaskSpec{TaskID: tt.name}, tt.inputs...)
	}
	got := serializedDag(t, dag)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertGolden(t, tt.name, serializedTask(t, got, tt.name))
		})
	}
}

func TestSerializeWritesTheSettingsOfAMappedTaskInPartialKwargs(t *testing.T) {
	slots, delay := 2, 90*time.Second
	dag := Dag("mapped", DagSpec{Queue: "go"})
	files := dag.Task(produceFiles)
	addMapped(t, dag, measureTwo,
		TaskSpec{
			TaskID: "measure", Retries: ptr(3), PoolSlots: &slots, Pool: "p",
			RetryDelay: &delay, StartDate: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
			EndDate: time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC),
		},
		partialLiteral(t, "raw"), expanded(refSource(files)),
	)

	task := serializedTask(t, serializedDag(t, dag), "measure")

	partial := task["partial_kwargs"].(map[string]any)
	assert.Equal(t, "go", partial["queue"], "the queue of the Dag, as for any task")
	assert.EqualValues(t, 3, partial["retries"])
	assert.EqualValues(t, 2, partial["pool_slots"])
	assert.Equal(t, "p", partial["pool"])
	assert.EqualValues(t, 90, partial["retry_delay"])
	assert.Equal(t, []any{}, partial["op_args"])
	assert.NotContains(t, partial, "start_date")
	assert.NotContains(t, partial, "end_date")
	assert.Contains(t, task, "start_date", "Python keeps the dates on the task")
	assert.Contains(t, task, "end_date")
	for _, key := range []string{"queue", "retries", "pool", "pool_slots", "retry_delay"} {
		assert.NotContains(t, task, key, "a setting of a mapped task is in partial_kwargs only")
	}
	assert.NotContains(t, partial, "task_id")
}

func TestSerializeMarksOnlyAMappedTaskAsExpanded(t *testing.T) {
	dag := Dag("mapped")
	files := dag.Task(produceFiles)
	plain := dag.Task(measureTwo, Inputs(files, Literal(1)))
	mappedTask := addMapped(t, dag, measureTwo, TaskSpec{TaskID: "mapped"},
		expanded(refSource(files)), partialLiteral(t, 1))
	got := serializedDag(t, dag)

	assert.Equal(t, false, serializedTask(t, got, plain.taskID)["_needs_expansion"])
	assert.NotContains(t, serializedTask(t, got, plain.taskID), "_is_mapped")
	assert.NotContains(t, serializedTask(t, got, plain.taskID), "partial_kwargs")
	assert.Equal(t, true, serializedTask(t, got, mappedTask.taskID)["_needs_expansion"])
	assert.Equal(t, true, serializedTask(t, got, mappedTask.taskID)["_is_mapped"])
}

func TestSerializeWritesAParamBindingPerParameterInParameterOrder(t *testing.T) {
	dag := Dag("mapped")
	files := dag.Task(produceFiles)
	owners := dag.Task(produceOwners)
	addMapped(t, dag, measureThree, TaskSpec{TaskID: "measure"},
		partialLiteral(t, 1), expanded(refSource(files)), partialRef(owners))

	task := serializedTask(t, serializedDag(t, dag), "measure")

	// The sidecar compares these with the bindings it was sent, by position.
	assertJSON(t, `[
		{"name": "arg0", "kind": "param"},
		{"name": "arg1", "kind": "param"},
		{"name": "arg2", "kind": "param"}
	]`, task["_arg_bindings"])
}

// Register refuses a mapped task that a parameter reads, until the loop checks let one through, so
// this test calls the function that writes the bindings.
func TestSerializeArgBindingsWritesAMappedUpstreamReadThroughASequenceAsASequence(t *testing.T) {
	mappedTask := &TaskRef{taskID: "measure", mapped: true}
	plainTask := &TaskRef{taskID: "files"}

	got := serializeArgBindings([]taskInput{
		{ref: mappedTask, paramType: xcomSequenceType},
		{ref: mappedTask, paramType: reflect.TypeFor[int]()},
		{ref: plainTask, paramType: xcomSequenceType},
		{ref: plainTask, paramType: reflect.TypeFor[int]()},
	}, false)

	assertJSON(t, `[
		{"name": "arg0", "kind": "sequence", "task_id": "measure"},
		{"name": "arg1", "kind": "xcom", "task_id": "measure"},
		{"name": "arg2", "kind": "xcom", "task_id": "files"},
		{"name": "arg3", "kind": "xcom", "task_id": "files"}
	]`, got)
}

func TestSerializeDrawsTheEdgesOfEverySourcePart(t *testing.T) {
	dag := Dag("mapped")
	files := dag.Task(produceFiles)
	owners := dag.Task(produceOwners)
	other := dag.Task(produceFiles, TaskSpec{TaskID: "other"})
	addMapped(t, dag, measureTwo, TaskSpec{TaskID: "measure"},
		expanded(&source{
			kind:     sourceConcat,
			operands: []*source{refSource(files), refSource(owners)},
		}),
		partialRef(other))

	got := serializedDag(t, dag)

	for _, id := range []string{"produceFiles", "produceOwners", "other"} {
		assert.Equal(t, []any{"measure"}, serializedTask(t, got, id)["downstream_task_ids"], id)
	}
}

func TestSerializeWritesATaskReferenceWithItsGroupPrefix(t *testing.T) {
	dag := Dag("mapped")
	group := dag.TaskGroup("prep")
	files := group.Task(produceFiles)
	addMapped(t, dag, measureTwo, TaskSpec{TaskID: "measure"},
		expanded(refSource(files)), partialRef(files))

	task := serializedTask(t, serializedDag(t, dag), "measure")

	assertJSON(t, `{"type": "dict-of-lists", "value": {"__type": "dict", "__var": {
		"arg0": {"__type": "xcomref", "__var": {"task_id": "prep.produceFiles", "key": "return_value"}}}}}`,
		task["op_kwargs_expand_input"])
	assertJSON(t, `{"__type": "dict", "__var": {
		"arg1": {"__type": "xcomref", "__var": {"task_id": "prep.produceFiles", "key": "return_value"}}}}`,
		task["partial_kwargs"].(map[string]any)["op_kwargs"])
}

func TestEncodeForExpandWritesAnObjectAsADictAndKeepsTheRest(t *testing.T) {
	got := encodeForExpand(map[string]any{
		"n": json.Number("1"), "s": "x", "null": nil, "list": []any{map[string]any{"k": true}},
		"big": int64(math.MaxInt64),
	})

	assert.Equal(t, map[string]any{"__type": "dict", "__var": map[string]any{
		"n": json.Number("1"), "s": "x", "null": nil, "big": int64(math.MaxInt64),
		"list": []any{map[string]any{"__type": "dict", "__var": map[string]any{"k": true}}},
	}}, got)
}

func TestAnExpandOfANilSliceOrMapIsEmptyAsATaskPushesIt(t *testing.T) {
	var noFiles []string
	var noOwners map[string]string
	tests := []struct {
		name  string
		input Expandable
		want  string
	}{
		{"a nil slice", Literal(noFiles), `[]`},
		{"a nil map", Literal(noOwners), `{"__type": "dict", "__var": {}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := Dag("mapped")
			dag.MappedTask(takeAnyArg, Inputs(Expand(tt.input)), TaskSpec{TaskID: "x"})

			task := serializedTask(t, serializedDag(t, dag), "x")

			assertJSON(t, `{"type": "dict-of-lists", "value": {"__type": "dict", "__var": {
				"arg0": `+tt.want+`}}}`, task["op_kwargs_expand_input"])
		})
	}
}
