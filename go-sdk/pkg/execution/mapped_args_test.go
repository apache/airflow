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
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// documentedBundle is a bundle that can serialize its Dag, as the runtime's bundle does.
type documentedBundle struct {
	testBundle
	doc map[string]any
}

func (b documentedBundle) SerializeDag(string, string, string) (map[string]any, error) {
	return b.doc, nil
}

var dagDoc = map[string]any{"__version": 3, "dag": map[string]any{"dag_id": "test_dag"}}

func paramBindings(names ...string) []genmodels.TaskArgBinding {
	out := make([]genmodels.TaskArgBinding, len(names))
	for i, name := range names {
		out[i] = map[string]any{"name": name, "kind": "param"}
	}
	return out
}

func literalReply(bindings ...map[string]any) sequenceReply {
	list := make([]any, len(bindings))
	for i, b := range bindings {
		list[i] = b
	}
	return okReply(map[string]any{"type": "ArgBindingsResult", "bindings": list})
}

func lit(name string, value any, extra ...any) map[string]any {
	m := map[string]any{"name": name, "kind": "literal", "value": value}
	for i := 0; i+1 < len(extra); i += 2 {
		m[extra[i].(string)] = extra[i+1]
	}
	return m
}

func failedReply(outcome, msg string) sequenceReply {
	return okReply(map[string]any{"type": "ArgBindingsFailed", "outcome": outcome, "error": msg})
}

// mappedRun is one run of a mapped instance.
type mappedRun struct {
	task        *bundle.MappedTask
	shouldRetry bool
	mapIndex    int
	bindings    []genmodels.TaskArgBinding
	replies     []sequenceReply
}

func (m mappedRun) run(t *testing.T) (result any, sent []map[string]any) {
	t.Helper()
	b := documentedBundle{
		testBundle: testBundle{"test_dag": testDag{"measure": m.task}},
		doc:        dagDoc,
	}
	details := newStartupDetails("measure", m.bindings...)
	details.TI.MapIndex = &m.mapIndex
	details.TIContext.ShouldRetry = m.shouldRetry
	comm, sentFn := newScriptedComm(t, m.replies...)
	result = RunTask(context.Background(), b, details, comm, discardLogger())
	return result, sentFn()
}

func mappedTask(
	t *testing.T, fn any, expanded map[string]reflect.Type, fns map[string][]bundle.MapFn,
) *bundle.MappedTask {
	t.Helper()
	task, err := bundle.NewPositionalTaskFunction(fn)
	require.NoError(t, err)
	return &bundle.MappedTask{Task: task, Expanded: expanded, MapFns: fns}
}

func mapFn(fn any) bundle.MapFn {
	v := reflect.ValueOf(fn)
	return bundle.MapFn{Fn: v, In: v.Type().In(0), Out: v.Type().Out(0), Name: "fn"}
}

func TestMappedInstanceBindsTheResolvedLiteralsAndSendsTheDagDocument(t *testing.T) {
	var gotRegion string
	var gotCount *int
	task := mappedTask(t, func(_ contexttest.Context, region string, count *int) error {
		gotRegion, gotCount = region, count
		return nil
	}, nil, nil)

	result, sent := mappedRun{
		task: task, mapIndex: 2, bindings: paramBindings("arg0", "arg1"),
		replies: []sequenceReply{literalReply(lit("arg0", "eu"), lit("arg1", 7))},
	}.run(t)

	assertSucceedTask(t, result)
	assert.Equal(t, "eu", gotRegion)
	require.NotNil(t, gotCount)
	assert.Equal(t, 7, *gotCount)
	require.Len(t, sent, 1)
	assert.Equal(t, "ResolveArgBindings", sent[0]["type"])
	assert.EqualValues(t, 3, sent[0]["dag"].(map[string]any)["__version"])
	assert.Equal(t, map[string]any{"dag_id": "test_dag"},
		sent[0]["dag"].(map[string]any)["dag"])
}

func TestMappedInstanceBindsASequenceLazily(t *testing.T) {
	var got sdk.XComSequence
	task := mappedTask(t, func(_ contexttest.Context, files sdk.XComSequence, n int) error {
		got = files
		return nil
	}, nil, nil)

	result, sent := mappedRun{
		task: task, mapIndex: 0, bindings: paramBindings("arg0", "arg1"),
		replies: []sequenceReply{literalReply(
			map[string]any{"name": "arg0", "kind": "sequence", "task_id": "files"}, lit("arg1", 1),
		)},
	}.run(t)

	assertSucceedTask(t, result)
	assert.NotNil(t, got)
	assert.Len(t, sent, 1, "a sequence fetches nothing until it is read")
}

func TestMappedInstanceRunsTheMapCallablesOnce(t *testing.T) {
	calls := 0
	double := func(n int) (int, error) { calls++; return n * 2, nil }
	toString := func(n int) (string, error) { return fmt.Sprint("n=", n), nil }
	shout := func(s string) (string, error) { return s + "!", nil }
	tests := []struct {
		name string
		fns  []bundle.MapFn
		want string
	}{
		{"one", []bundle.MapFn{mapFn(toString)}, "n=3"},
		{"two", []bundle.MapFn{mapFn(double), mapFn(toString)}, "n=6"},
		{"three", []bundle.MapFn{mapFn(double), mapFn(toString), mapFn(shout)}, "n=6!"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got string
			task := mappedTask(t, func(_ contexttest.Context, s string) error {
				got = s
				return nil
			}, map[string]reflect.Type{"arg0": reflect.TypeFor[string]()},
				map[string][]bundle.MapFn{"arg0": tt.fns})
			calls = 0

			result, _ := mappedRun{
				task: task, bindings: paramBindings("arg0"),
				replies: []sequenceReply{literalReply(lit("arg0", 3, "apply_map", true))},
			}.run(t)

			assertSucceedTask(t, result)
			assert.Equal(t, tt.want, got)
			assert.LessOrEqual(t, calls, 1)
		})
	}
}

func TestMappedInstanceEndsAsTheMapCallableSays(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name        string
		fn          func(int) (int, error)
		shouldRetry bool
		check       func(t *testing.T, result any)
	}{
		{
			"skip", func(int) (int, error) { return 0, sdk.SkipTask }, true,
			func(t *testing.T, r any) { assertTaskState(t, r, genmodels.TaskStateStateSkipped) },
		},
		{
			"wrapped skip", func(int) (int, error) { return 0, fmt.Errorf("none: %w", sdk.SkipTask) }, false,
			func(t *testing.T, r any) { assertTaskState(t, r, genmodels.TaskStateStateSkipped) },
		},
		{
			"error, with retry", func(int) (int, error) { return 0, boom }, true,
			func(t *testing.T, r any) { assertRetryTask(t, r, `Map callable 1 of argument "arg0" failed: boom`) },
		},
		{
			"error, no retries left", func(int) (int, error) { return 0, boom }, false,
			func(t *testing.T, r any) { assertTaskState(t, r, genmodels.TaskStateStateFailed) },
		},
		{
			"panic, with retry", func(int) (int, error) { panic("oops") }, true,
			func(t *testing.T, r any) { assertRetryTask(t, r, "panic: oops") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ran := false
			task := mappedTask(
				t,
				func(_ contexttest.Context, n int) error { ran = true; return nil },
				nil,
				map[string][]bundle.MapFn{"arg0": {mapFn(tt.fn)}},
			)

			result, sent := mappedRun{
				task: task, bindings: paramBindings("arg0"), shouldRetry: tt.shouldRetry,
				replies: []sequenceReply{literalReply(lit("arg0", 3, "apply_map", true))},
			}.run(t)

			tt.check(t, result)
			assert.False(t, ran)
			assert.Len(t, sent, 1, "nothing is pushed")
		})
	}
}

func TestMappedInstanceEndsAsTheSupervisorSaysWhenItCannotResolve(t *testing.T) {
	for _, shouldRetry := range []bool{false, true} {
		for _, tt := range []struct {
			outcome string
			check   func(t *testing.T, r any, shouldRetry bool)
		}{
			{"skip", func(t *testing.T, r any, _ bool) { assertTaskState(t, r, genmodels.TaskStateStateSkipped) }},
			{"fail_without_retry", func(t *testing.T, r any, _ bool) { assertTaskState(t, r, genmodels.TaskStateStateFailed) }},
			{"fail", func(t *testing.T, r any, retry bool) {
				if retry {
					assertRetryTask(t, r, "Failed to resolve the task's arguments: nope")
				} else {
					assertTaskState(t, r, genmodels.TaskStateStateFailed)
				}
			}},
		} {
			t.Run(fmt.Sprintf("%s, should_retry %t", tt.outcome, shouldRetry), func(t *testing.T) {
				ran := false
				task := mappedTask(
					t,
					func(_ contexttest.Context, n int) error { ran = true; return nil },
					nil,
					nil,
				)

				result, _ := mappedRun{
					task: task, bindings: paramBindings("arg0"), shouldRetry: shouldRetry,
					replies: []sequenceReply{failedReply(tt.outcome, "nope")},
				}.run(t)

				tt.check(t, result, shouldRetry)
				assert.False(t, ran)
			})
		}
	}
}

func TestMappedInstanceRefusesWhatItCannotBindWithoutRetry(t *testing.T) {
	tests := map[string]sequenceReply{
		"kwarg":    literalReply(lit("arg0", 1, "kwarg", "k")),
		"spread":   literalReply(lit("arg0", 1, "spread", true)),
		"fallback": literalReply(lit("arg0", 1, "fallback", nil)),
		"unknown":  literalReply(lit("arg0", 1, "future", 1)),
		"unknown kind": literalReply(
			map[string]any{"name": "arg0", "kind": "template"},
		),
		"param": literalReply(
			map[string]any{"name": "arg0", "kind": "param"},
		),
		"fewer":                       literalReply(),
		"renamed":                     literalReply(lit("other", 1)),
		"apply_map without callables": literalReply(lit("arg0", 1, "apply_map", true)),
	}
	for name, reply := range tests {
		t.Run(name, func(t *testing.T) {
			ran := false
			task := mappedTask(
				t,
				func(_ contexttest.Context, n int) error { ran = true; return nil },
				nil,
				nil,
			)

			result, _ := mappedRun{
				task: task, bindings: paramBindings("arg0"), shouldRetry: true,
				replies: []sequenceReply{reply},
			}.run(t)

			assertTaskState(t, result, genmodels.TaskStateStateFailed)
			assert.False(t, ran)
		})
	}
}

func TestMappedInstanceRefusesAStoredKindOtherThanParam(t *testing.T) {
	task := mappedTask(t, func(contexttest.Context, int) error { return nil }, nil, nil)

	result, sent := mappedRun{
		task: task, shouldRetry: true,
		bindings: []genmodels.TaskArgBinding{map[string]any{"name": "arg0", "kind": "kwargs"}},
	}.run(t)

	assertTaskState(t, result, genmodels.TaskStateStateFailed)
	assert.Empty(t, sent)
}

func TestNothingIsSentForAnInstanceThatIsNotResolved(t *testing.T) {
	handler := func(contexttest.Context, int) error { return nil }
	literal := []genmodels.TaskArgBinding{lit("arg0", 1)}
	tests := map[string]mappedRun{
		"unmapped task":      {mapIndex: -1, bindings: paramBindings("arg0")},
		"no stored bindings": {mapIndex: 0},
		"a task handler":     {mapIndex: 0, bindings: literal},
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			if name == "a task handler" {
				plain, err := bundle.NewTaskFunction(handler)
				require.NoError(t, err)
				run.task = &bundle.MappedTask{Task: plain}
				b := documentedBundle{
					testBundle: testBundle{"test_dag": testDag{"measure": plain}},
					doc:        dagDoc,
				}
				details := newStartupDetails("measure", run.bindings...)
				details.TI.MapIndex = &run.mapIndex
				comm, sent := newScriptedComm(t)
				assertSucceedTask(
					t,
					RunTask(context.Background(), b, details, comm, discardLogger()),
				)
				assert.Empty(t, sent())
				return
			}
			run.task = mappedTask(t, func(contexttest.Context) error { return nil }, nil, nil)
			if len(run.bindings) > 0 {
				run.task = mappedTask(t, handler, nil, nil)
			}
			result, sent := run.run(t)
			// A mapped task with param bindings and no map index is the author's disagreement
			// with Airflow, and fails without a request.
			assert.Empty(t, sent)
			if len(run.bindings) > 0 {
				assertTaskState(t, result, genmodels.TaskStateStateFailed)
			} else {
				assertSucceedTask(t, result)
			}
		})
	}
}

func TestMappedInstanceHandsAnElementOfNullToAPointerAndFailsAnInt(t *testing.T) {
	var gotPtr *int = new(int)
	ptrTask := mappedTask(
		t,
		func(_ contexttest.Context, n *int) error { gotPtr = n; return nil },
		nil,
		nil,
	)
	result, _ := mappedRun{
		task: ptrTask, bindings: paramBindings("arg0"),
		replies: []sequenceReply{literalReply(lit("arg0", nil))},
	}.run(t)
	assertSucceedTask(t, result)
	assert.Nil(t, gotPtr)

	intTask := mappedTask(t, func(contexttest.Context, int) error { return nil }, nil, nil)
	result, _ = mappedRun{
		task: intTask, bindings: paramBindings("arg0"),
		replies: []sequenceReply{literalReply(lit("arg0", nil))},
	}.run(t)
	assertTaskState(t, result, genmodels.TaskStateStateFailed)
}

type copyJob struct {
	Src   string `json:"src"`
	Dst   string
	Note  string `json:"note,omitempty"`
	Tag   string `json:"tag,omitzero"`
	Skip  string `json:"-"`
	inner string
}

type embeddedBase struct{ Region string }

type withEmbedded struct {
	embeddedBase
	Dst *string
}

func TestMappedInstanceFailsAnObjectThatLeavesOutAKeyOfTheStruct(t *testing.T) {
	tests := []struct {
		name    string
		fn      any
		typ     reflect.Type
		element map[string]any
		wantErr string
	}{
		{
			"every key", func(contexttest.Context, copyJob) error { return nil }, reflect.TypeFor[copyJob](),
			map[string]any{"src": "a", "Dst": "b", "note": "n", "tag": "t"},
			"",
		},
		{
			"keys differ only in case, as encoding/json binds them",
			func(contexttest.Context, copyJob) error { return nil }, reflect.TypeFor[copyJob](),
			map[string]any{"SRC": "a", "dst": "b"},
			"",
		},
		{
			"omitempty, omitzero, json dash and unexported are optional",
			func(contexttest.Context, copyJob) error { return nil },
			reflect.TypeFor[copyJob](),
			map[string]any{"src": "a", "Dst": "b"},
			"",
		},
		{
			"missing Dst", func(contexttest.Context, copyJob) error { return nil }, reflect.TypeFor[copyJob](),
			map[string]any{"src": "a"},
			`Task argument "arg0": the object has no key "Dst" for field Dst of copyJob; ` +
				"tag the field omitempty or omitzero if it is optional",
		},
		{
			"missing src, pointer parameter", func(contexttest.Context, *copyJob) error { return nil }, reflect.TypeFor[*copyJob](),
			map[string]any{"Dst": "b"},
			`the object has no key "src" for field Src of copyJob`,
		},
		{
			"embedded struct is flattened", func(contexttest.Context, withEmbedded) error { return nil }, reflect.TypeFor[withEmbedded](),
			map[string]any{"Dst": nil},
			`the object has no key "Region" for field Region of withEmbedded`,
		},
		{
			"a pointer field is not optional", func(contexttest.Context, withEmbedded) error { return nil }, reflect.TypeFor[withEmbedded](),
			map[string]any{"Region": "eu"},
			`the object has no key "Dst" for field Dst of withEmbedded`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := mappedTask(t, tt.fn, map[string]reflect.Type{"arg0": tt.typ}, nil)

			result, _ := mappedRun{
				task: task, bindings: paramBindings("arg0"), shouldRetry: true,
				replies: []sequenceReply{literalReply(lit("arg0", tt.element))},
			}.run(t)

			if tt.wantErr == "" {
				assertSucceedTask(t, result)
				return
			}
			assertRetryTask(t, result, tt.wantErr)
		})
	}
}

func TestMappedInstanceOnlyChecksKeysOfAnExpandedStruct(t *testing.T) {
	// A parameter that no Expand fills, and a stub handler's struct, bind as they always did.
	task := mappedTask(t, func(contexttest.Context, copyJob) error { return nil }, nil, nil)

	result, _ := mappedRun{
		task: task, bindings: paramBindings("arg0"),
		replies: []sequenceReply{literalReply(lit("arg0", map[string]any{"src": "a"}))},
	}.run(t)

	assertSucceedTask(t, result)
}

func TestMappedInstanceResolvesBeforeItSendsTheExecutionTimeout(t *testing.T) {
	task := mappedTask(t, func(contexttest.Context, string) error { return nil }, nil, nil)
	b := documentedBundle{testBundle: testBundle{"test_dag": testDag{"measure": task}}, doc: dagDoc}
	details := newStartupDetails("measure", paramBindings("arg0")...)
	zero := 0
	details.TI.MapIndex = &zero
	details.TIContext.ExecutionTimeout = 30.0
	comm, sent := newScriptedComm(t,
		literalReply(lit("arg0", "eu")), okReply(map[string]any{"type": "OKResponse"}))

	assertSucceedTask(t, RunTask(context.Background(), b, details, comm, discardLogger()))

	requests := sent()
	require.Len(t, requests, 2)
	assert.Equal(t, "ResolveArgBindings", requests[0]["type"])
	assert.Equal(t, "SetExecutionTimeout", requests[1]["type"])
}

func identityJob(job copyJob) (copyJob, error) { return job, nil }

func TestMappedInstanceChecksTheElementBeforeTheFirstMapCallable(t *testing.T) {
	task := mappedTask(t, func(contexttest.Context, copyJob) error { return nil },
		map[string]reflect.Type{"arg0": reflect.TypeFor[copyJob]()},
		map[string][]bundle.MapFn{"arg0": {mapFn(identityJob)}})

	result, _ := mappedRun{
		task: task, bindings: paramBindings("arg0"), shouldRetry: true,
		replies: []sequenceReply{
			literalReply(lit("arg0", map[string]any{"src": "a"}, "apply_map", true)),
		},
	}.run(t)

	assertRetryTask(t, result, `the object has no key "Dst" for field Dst of copyJob`)
}

func TestMappedInstanceRefusesANullItemTheElementCannotHold(t *testing.T) {
	task := mappedTask(t, func(contexttest.Context, []int) error { return nil },
		map[string]reflect.Type{"arg0": reflect.TypeFor[[]int]()}, nil)

	result, _ := mappedRun{
		task: task, bindings: paramBindings("arg0"), shouldRetry: true,
		replies: []sequenceReply{literalReply(lit("arg0", []any{nil, 5}))},
	}.run(t)

	assertRetryTask(t, result, `Task argument "arg0": item 0 is null, which int cannot hold`)
}

func TestMappedInstanceTakesANullItemTheElementCanHold(t *testing.T) {
	task := mappedTask(t, func(contexttest.Context, []*int) error { return nil },
		map[string]reflect.Type{"arg0": reflect.TypeFor[[]*int]()}, nil)

	result, _ := mappedRun{
		task: task, bindings: paramBindings("arg0"),
		replies: []sequenceReply{literalReply(lit("arg0", []any{nil, 5}))},
	}.run(t)

	assertSucceedTask(t, result)
}

func TestMappedInstanceRefusesAListThatAnArrayCannotHold(t *testing.T) {
	task := mappedTask(t, func(contexttest.Context, [2]string) error { return nil },
		map[string]reflect.Type{"arg0": reflect.TypeFor[[2]string]()}, nil)

	result, _ := mappedRun{
		task: task, bindings: paramBindings("arg0"), shouldRetry: true,
		replies: []sequenceReply{literalReply(lit("arg0", []any{"a", "b", "c"}))},
	}.run(t)

	assertRetryTask(
		t,
		result,
		`Task argument "arg0": the list has 3 items, but [2]string holds exactly 2`,
	)
}

func TestMappedInstanceRefusesAnIntegerAFloatWouldRound(t *testing.T) {
	task := mappedTask(t, func(contexttest.Context, float64) error { return nil },
		map[string]reflect.Type{"arg0": reflect.TypeFor[float64]()}, nil)

	result, _ := mappedRun{
		task: task, bindings: paramBindings("arg0"), shouldRetry: true,
		replies: []sequenceReply{literalReply(lit("arg0", int64(9007199254740993)))},
	}.run(t)

	assertRetryTask(t, result, "the integer 9007199254740993 cannot be held exactly by float64")
}
