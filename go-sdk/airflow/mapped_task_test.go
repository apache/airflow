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
	"os"
	"os/exec"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

type regionName string

type rowStruct struct{ A int }

func listStrings(Context) ([]string, error)                     { return nil, nil }
func listThree(Context) ([3]string, error)                      { return [3]string{}, nil }
func listPtr(Context) (*[]string, error)                        { return nil, nil }
func listRows(Context) ([]rowStruct, error)                     { return nil, nil }
func listAny(Context) ([]any, error)                            { return nil, nil }
func resultAny(Context) (any, error)                            { return nil, nil }
func countInt(Context) (int, error)                             { return 0, nil }
func ownersMap(Context) (map[string]int, error)                 { return nil, nil }
func namedKeyMap(Context) (map[regionName]int, error)           { return nil, nil }
func intKeyMap(Context) (map[int]string, error)                 { return nil, nil }
func rawBytes(Context) ([]byte, error)                          { return nil, nil }
func rawJSON(Context) (json.RawMessage, error)                  { return nil, nil }
func onlyError(Context) error                                   { return nil }
func takeStringNoResult(Context, string) error                  { return nil }
func ptrFromString(Context, string) (*int, error)               { return nil, nil }
func ptrResult(Context) (*int, error)                           { return nil, nil }
func sliceFromString(Context, string) ([]int, error)            { return nil, nil }
func sliceResult(Context) ([]int, error)                        { return nil, nil }
func entryResult(Context) (Entry[string], error)                { return Entry[string]{}, nil }
func entrySliceResult(Context, string) ([]Entry[string], error) { return nil, nil }

func takeStringArg(Context, string) (int, error)          { return 0, nil }
func takeIntArg(Context, int) (int, error)                { return 0, nil }
func takeAnyArg(Context, any) (int, error)                { return 0, nil }
func takePtrStringArg(Context, *string) (int, error)      { return 0, nil }
func takeIntPtrArg(Context, *int) (int, error)            { return 0, nil }
func takeRowArg(Context, rowStruct) (int, error)          { return 0, nil }
func takeEntryInt(Context, Entry[int]) (int, error)       { return 0, nil }
func takeEntryString(Context, Entry[string]) (int, error) { return 0, nil }
func takePairAny(Context, [2]any) (int, error)            { return 0, nil }
func takePairSlice(Context, []any) (int, error)           { return 0, nil }
func takeIntSlice(Context, []int) (int, error)            { return 0, nil }
func takeSequence(Context, XComSequence) error            { return nil }
func takeStringAndInt(Context, string, int) (int, error)  { return 0, nil }

func TestMappedTaskTakesTheElementsThatItsParametersCanHold(t *testing.T) {
	tests := []struct {
		name     string
		producer any
		handler  any
	}{
		{"[]string into string", listStrings, takeStringArg},
		{"[]string into any", listStrings, takeAnyArg},
		{"[3]string into string", listThree, takeStringArg},
		{"*[]string into string", listPtr, takeStringArg},
		{"[]struct into struct", listRows, takeRowArg},
		{"[]any into string, checked at run", listAny, takeStringArg},
		{"any into int, checked at run", resultAny, takeIntArg},
		{"map into Entry[int]", ownersMap, takeEntryInt},
		{"map into [2]any", ownersMap, takePairAny},
		{"map into []any", ownersMap, takePairSlice},
		{"map into any", ownersMap, takeAnyArg},
		{"map with a named string key into Entry[int]", namedKeyMap, takeEntryInt},
		{"mapped int into int", takeStringArg, takeIntArg},
		{"mapped int into any", takeStringArg, takeAnyArg},
		{"mapped *int into *int", ptrFromString, takeIntPtrArg},
		{"mapped *int into any", ptrFromString, takeAnyArg},
		{"mapped []int into []int", sliceFromString, takeIntSlice},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := Dag("mapped")
			var producer *TaskRef
			if tt.name[:6] != "mapped" {
				producer = dag.Task(tt.producer, TaskSpec{TaskID: "producer"})
			} else {
				// A mapped producer: it expands over a list, and the task under test expands over it.
				list := dag.Task(listStrings, TaskSpec{TaskID: "list"})
				producer = dag.MappedTask(
					tt.producer,
					Inputs(Expand(list)),
					TaskSpec{TaskID: "producer"},
				)
			}

			assert.NotPanics(t, func() {
				dag.MappedTask(tt.handler, Inputs(Expand(producer)), TaskSpec{TaskID: "under_test"})
			})
		})
	}
}

func TestMappedTaskRejectsWhatItCannotExpand(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{
			"G1 Task with an Expand", func(d *DagRef) { d.Task(takeStringArg, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.Task: task "x" of Dag "d" has an airflow.Expand among its inputs, so it is a mapped task; add it with airflow.DagRef.MappedTask`,
		},
		{
			"G2 MappedTask without Expand", func(d *DagRef) { d.MappedTask(takeStringArg, Inputs(Literal("a")), TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.MappedTask: task "x" of Dag "d" has no airflow.Expand among its inputs, so nothing varies per instance; mark an input with airflow.Expand, or add the task with airflow.DagRef.Task`,
		},
		{"G4 TriggerDagRun", func(d *DagRef) {
			d.MappedTask(TriggerDagRun(TriggerDagRunSpec{DagID: "o"}), TaskSpec{TaskID: "x"})
		}, `airflow.DagRef.MappedTask: task "x" of Dag "d" comes from airflow.TriggerDagRun and takes no airflow.Inputs, so it cannot be mapped`},
		{
			"G5 string literal", func(d *DagRef) { d.MappedTask(takeStringArg, Inputs(Expand(Literal("abc"))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is a string, but airflow.Expand takes a slice, an array or a map with string keys; Python's expand() takes a list, a dict or a task's output`,
		},
		{
			"G5 number literal", func(d *DagRef) { d.MappedTask(takeIntArg, Inputs(Expand(Literal(42))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is a number, but`,
		},
		{
			"G5 bool literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal(true))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is a bool, but`,
		},
		{
			"G5 nil literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal(nil))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 is null, but`,
		},
		{
			"G6 []byte literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal([]byte{1}))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 has the type []uint8, which encoding/json does not write as a list or a dict; expand a slice or a map[string]T`,
		},
		{
			"G6 struct literal", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(Literal(rowStruct{}))), TaskSpec{TaskID: "x"}) },
			where + `the airflow.Literal for parameter 1 has the type airflow.rowStruct, which`,
		},
		{
			"G6 map with int keys", func(d *DagRef) {
				d.MappedTask(
					takeAnyArg,
					Inputs(Expand(Literal(map[int]string{}))),
					TaskSpec{TaskID: "x"},
				)
			},
			where + `the airflow.Literal for parameter 1 has the type map[int]string, which`,
		},
		{
			"G7 count mismatch", func(d *DagRef) {
				d.MappedTask(
					takeStringAndInt,
					Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "x"},
				)
			},
			`airflow.DagRef.MappedTask: task "x" of Dag "d" has 2 parameter(s) after airflow.Context, but airflow.Inputs passes 1 input(s): an airflow.Expand`,
		},
		{
			"G8 element does not fit", func(d *DagRef) { d.MappedTask(takeIntArg, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 takes int from each element of task "listStrings", which returns []string, so each element is a string and cannot be assigned to int`,
		},
		{
			"G8 pointer to the element", func(d *DagRef) {
				d.MappedTask(
					takePtrStringArg,
					Inputs(Expand(d.Task(listStrings))),
					TaskSpec{TaskID: "x"},
				)
			},
			where + `parameter 1 takes *string from each element of task "listStrings"`,
		},
		{
			"G8 int result", func(d *DagRef) { d.MappedTask(takeIntArg, Inputs(Expand(d.Task(countInt))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "countInt", which returns int; airflow.Expand reads a slice, an array or a map[string]T, so return one of them or declare any`,
		},
		{
			"G8 []byte result", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(rawBytes))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "rawBytes", which returns []uint8;`,
		},
		{
			"G8 Marshaler result", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(rawJSON))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "rawJSON", which returns`,
		},
		{
			"G8 map with int keys", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(intKeyMap))), TaskSpec{TaskID: "x"}) },
			where + `parameter 1 expands over task "intKeyMap", which returns map[int]string;`,
		},
		{
			"G8 wrong Entry", func(d *DagRef) {
				d.MappedTask(
					takeEntryString,
					Inputs(Expand(d.Task(ownersMap))),
					TaskSpec{TaskID: "x"},
				)
			},
			where + `parameter 1 takes airflow.Entry[string] from each entry of task "ownersMap"`,
		},
		{
			"G8 error-only producer", func(d *DagRef) { d.MappedTask(takeAnyArg, Inputs(Expand(d.Task(onlyError))), TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.MappedTask: task "x" of Dag "d" takes parameter 1 from task "onlyError", but that task returns only an error`,
		},
		{"G8 mapped int into string", func(d *DagRef) {
			m := d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "m"},
			)
			d.MappedTask(takeStringArg, Inputs(Expand(m)), TaskSpec{TaskID: "x"})
		}, where + `parameter 1 takes string from each instance of task "m", which returns int, so each element is an int and cannot be assigned to string`},
		{"G9 mapped *int into int", func(d *DagRef) {
			m := d.MappedTask(
				ptrFromString,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "m"},
			)
			d.MappedTask(takeIntArg, Inputs(Expand(m)), TaskSpec{TaskID: "x"})
		}, where + `parameter 1 is int and cannot hold nil, but task "m" is mapped and returns *int, which can push null; declare the parameter as *int or an interface`},
		{
			"G10 Entry result", func(d *DagRef) { d.Task(entryResult, TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.Task: task "x" of Dag "d" returns airflow.Entry[string], which only decodes: an XCom is written as encoding/json writes it, so the pair would be pushed as an object; return a slice of structs or a map[string]V`,
		},
		{
			"G10 slice of Entry result", func(d *DagRef) {
				d.MappedTask(
					entrySliceResult,
					Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "x"},
				)
			},
			`returns airflow.Entry[string], which only decodes`,
		},
		{"G11 mapped task into a non-sequence", func(d *DagRef) {
			m := d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "sizes"},
			)
			d.Task(takeIntArg, Inputs(m), TaskSpec{TaskID: "x"})
		}, `airflow.DagRef.Task: task "x" of Dag "d": parameter 1 is int, but task "sizes" is mapped, so airflow.Inputs passes it as the results of every instance; declare the parameter as airflow.XComSequence, or pass airflow.Expand(sizes) to run once per instance`},
		{"an XComSequence parameter takes no Expand", func(d *DagRef) {
			d.MappedTask(takeSequence, Inputs(Expand(d.Task(listAny))), TaskSpec{TaskID: "x"})
		}, where + "parameter 1 is an airflow.XComSequence, which reads every result of a task, " +
			"and gets an airflow.Expand"},
		{"an XComSequence parameter takes no Expand of a literal", func(d *DagRef) {
			d.MappedTask(takeSequence, Inputs(Expand(Literal([]int{1, 2}))), TaskSpec{TaskID: "x"})
		}, where + "parameter 1 is an airflow.XComSequence"},
		{"Map over an error-only mapped task", func(d *DagRef) {
			m := d.MappedTask(
				takeStringNoResult,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "m"},
			)
			d.MappedTask(
				takeAnyArg,
				Inputs(Expand(m).Map(func(v any) (any, error) { return v, nil })),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 expands over task "m", which returns only an error`},
		{"Concat with an error-only mapped task", func(d *DagRef) {
			m := d.MappedTask(
				takeStringNoResult,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "m"},
			)
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings, TaskSpec{TaskID: "l"})).Concat(Expand(m))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 expands over task "m", which returns only an error`},
		{"G17 trigger rule always", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings))),
				TaskSpec{TaskID: "x", TriggerRule: TriggerRuleAlways},
			)
		}, `airflow.DagRef.MappedTask: task "x" of Dag "d" expands over the output of task "listStrings", which airflow.TriggerRuleAlways does not allow: the task would run even when "listStrings" failed and left nothing to expand over`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := panicMessage(t, func() { tt.add(Dag("d")) })
			assert.Contains(t, msg, tt.want)
		})
	}
}

func TestMappedTaskTriggerRuleOnlyRefusesAnOutputToExpand(t *testing.T) {
	for _, rule := range []TriggerRule{
		TriggerRuleAllSuccess, TriggerRuleAllFailed, TriggerRuleAllDone, TriggerRuleOneSuccess,
		TriggerRuleNoneFailed, TriggerRuleNoneSkipped, TriggerRuleAlways,
	} {
		t.Run(string(rule), func(t *testing.T) {
			dag := Dag("d")
			expandLiteral := func() {
				dag.MappedTask(takeStringArg, Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "lit_" + string(rule), TriggerRule: rule})
			}
			partialOnly := func() {
				up := dag.Task(countInt, TaskSpec{TaskID: "up_" + string(rule)})
				dag.MappedTask(takeStringAndInt, Inputs(Expand(Literal([]string{"a"})), up),
					TaskSpec{TaskID: "partial_" + string(rule), TriggerRule: rule})
			}
			assert.NotPanics(t, expandLiteral)
			assert.NotPanics(t, partialOnly)
			expandTask := func() {
				dag.MappedTask(
					takeStringArg,
					Inputs(Expand(dag.Task(listStrings, TaskSpec{TaskID: "l_" + string(rule)}))),
					TaskSpec{TaskID: "t_" + string(rule), TriggerRule: rule},
				)
			}
			if rule == TriggerRuleAlways {
				assert.Panics(t, expandTask)
			} else {
				assert.NotPanics(t, expandTask)
			}
		})
	}
}

func TestSetupTeardownAndDecidersRefuseAnExpand(t *testing.T) {
	const prefix = `: task "x" of Dag "d" has an airflow.Expand among its inputs, but `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{
			"setup", func(d *DagRef) { d.Setup(takeStringArg, Inputs(Expand(Literal([]string{"a"}))), TaskSpec{TaskID: "x"}) },
			"airflow.DagRef.Setup" + prefix + "a setup task cannot be mapped",
		},
		{
			"teardown", func(d *DagRef) {
				d.Teardown(
					takeStringArg,
					Inputs(Expand(Literal([]string{"a"}))),
					TaskSpec{TaskID: "x"},
				)
			},
			"airflow.DagRef.Teardown" + prefix + "a teardown task cannot be mapped",
		},
		{
			"group setup", func(d *DagRef) {
				d.TaskGroup("g").
					Setup(takeStringArg, Inputs(Expand(Literal([]string{"a"}))), TaskSpec{TaskID: "x"})
			},
			"airflow.TaskGroupRef.Setup",
		},
		{
			"group task", func(d *DagRef) {
				d.TaskGroup("g").
					Task(takeStringArg, Inputs(Expand(Literal([]string{"a"}))), TaskSpec{TaskID: "x"})
			},
			"airflow.TaskGroupRef.Task" + ": task \"g.x\" of Dag \"d\" has an airflow.Expand among its inputs, so it is a mapped task; add it with airflow.TaskGroupRef.MappedTask",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func TestMappedTaskInAGroupAndTheReduce(t *testing.T) {
	dag := Dag("d")
	group := dag.TaskGroup("prep")
	files := group.Task(listStrings)
	sizes := group.MappedTask(takeStringArg, Inputs(Expand(files)))
	summary := dag.Task(takeSequence, Inputs(sizes))

	got := serializedDag(t, dag)

	assert.Equal(t, true, serializedTask(t, got, "prep.takeStringArg")["_needs_expansion"])
	assert.Equal(
		t,
		[]any{"prep.takeStringArg"},
		serializedTask(t, got, "prep.listStrings")["downstream_task_ids"],
	)
	assertJSON(t, `[{"name": "arg0", "kind": "sequence", "task_id": "prep.takeStringArg"}]`,
		serializedTask(t, got, summary.taskID)["_arg_bindings"])
}

func TestAMappedTaskIsABranchTargetAndHasEdges(t *testing.T) {
	dag := Dag("d")
	files := dag.Task(listStrings)
	chosen := dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "chosen"})
	other := dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "other"})
	cond := dag.If(func(Context) (bool, error) { return true, nil }, TaskSpec{TaskID: "cond"})
	cond.Then(chosen)
	cond.Else(other)
	after := dag.Task(listStrings, TaskSpec{TaskID: "after"})
	chosen.Before(after)
	sw := dag.Switch(func(Context) (*TaskRef, error) { return nil, nil }, TaskSpec{TaskID: "sw"})
	sw.Case(dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "case_a"}))

	got := serializedDag(t, dag)

	assert.Equal(t, []any{"chosen", "other"}, serializedTask(t, got, "cond")["downstream_task_ids"])
	assert.Equal(t, []any{"after"}, serializedTask(t, got, "chosen")["downstream_task_ids"])
	assert.Equal(t, []any{"case_a"}, serializedTask(t, got, "sw")["downstream_task_ids"])
	assert.Equal(t, true, serializedTask(t, got, "case_a")["_is_mapped"])
}

func TestMappedTaskSharesNothingWithTheLiteralTheAuthorKeeps(t *testing.T) {
	items := []string{"a", "b"}
	dag := Dag("d")
	dag.MappedTask(takeStringArg, Inputs(Expand(Literal(items))), TaskSpec{TaskID: "x"})
	items[0] = "changed"

	task := serializedTask(t, serializedDag(t, dag), "x")

	assertJSON(
		t,
		`{"type": "dict-of-lists", "value": {"__type": "dict", "__var": {"arg0": ["a", "b"]}}}`,
		task["op_kwargs_expand_input"],
	)
}

func TestMappedTaskDropsMapIndexTemplate(t *testing.T) {
	dag := Dag("d")
	dag.MappedTask(takeStringArg, Inputs(Expand(Literal([]string{"a"}))),
		TaskSpec{TaskID: "x", MapIndexTemplate: "{{ task.x }}"})

	task := serializedTask(t, serializedDag(t, dag), "x")

	require.NotContains(t, task["partial_kwargs"], "map_index_template")
	assert.NotContains(t, task, "map_index_template")
}

func TestAMappedTaskIsReadThroughASequenceInAndOutsideALoop(t *testing.T) {
	dag := Dag("d")
	body := dag.TaskGroup("body")
	files := body.Task(listStrings)
	sizes := body.MappedTask(takeStringArg, Inputs(Expand(files)))
	reduceIn := body.Task(takeSequenceResult, Inputs(sizes))
	body.Loop(2)
	dag.Task(takeSequenceResult, Inputs(reduceIn), TaskSpec{TaskID: "outside_reader"})

	assert.NotPanics(t, func() { Bundle().Register(dag) })
}

func takeSequenceResult(Context, XComSequence) (int, error) { return 0, nil }

func TestConditionsSwitchesAndLoopGatesRefuseAnExpand(t *testing.T) {
	expand := Inputs(Expand(Literal([]bool{true})))
	cond := func(Context, bool) (bool, error) { return true, nil }
	pick := func(Context, bool) (*TaskRef, error) { return nil, nil }
	until := func(Context, bool) (bool, error) { return true, nil }
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{
			"If", func(d *DagRef) { d.If(cond, expand, TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.If: task "x" of Dag "d" has an airflow.Expand among its inputs, but a condition cannot be mapped`,
		},
		{
			"Switch", func(d *DagRef) { d.Switch(pick, expand, TaskSpec{TaskID: "x"}) },
			`airflow.DagRef.Switch: task "x" of Dag "d" has an airflow.Expand among its inputs, but a switch cannot be mapped`,
		},
		{"Until", func(d *DagRef) {
			g := d.TaskGroup("g")
			g.Task(listStrings)
			g.Loop(3, Until(until, expand, TaskSpec{TaskID: "gate"}))
		}, `airflow.TaskGroupRef.Loop: task group "g" of Dag "d": the function of airflow.Until has an airflow.Expand among its inputs, but the gate of a loop cannot be mapped`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func TestTheBundleHandsTheRuntimeAMappedTaskForAMappedTask(t *testing.T) {
	dag := Dag("d")
	files := dag.Task(listStrings)
	dag.MappedTask(
		takeStringAndInt,
		Inputs(Literal("a"), Expand(Literal([]int{1}))),
		TaskSpec{TaskID: "m"},
	)
	dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "n"})
	b := Bundle()
	b.Register(dag)
	source := coordinatorSource{&b.taskHandlers, &b.dags}

	m, ok := source.LookupTask("d", "m")
	require.True(t, ok)
	mapped, isMapped := m.(*bundle.MappedTask)
	require.True(t, isMapped, "got %T", m)
	assert.Equal(t, map[string]reflect.Type{"arg1": reflect.TypeFor[int]()}, mapped.Expanded)
	plain, _ := source.LookupTask("d", "listStrings")
	_, isMapped = plain.(*bundle.MappedTask)
	assert.False(t, isMapped)
}

func TestRefusedMappedShapesDoNotCompile(t *testing.T) {
	if testing.Short() {
		t.Skip("shells out to `go build`")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	tests := map[string]string{
		"refusedexpandofmap":    "airflow.Expandable",
		"refusedzipofzip":       "Zip",
		"refusedmapinzip":       "airflow.ListSource",
		"refusedconcatofzip":    "Concat",
		"refusedzipofconcatzip": "airflow.ListSource",
	}
	for dir, want := range tests {
		t.Run(dir, func(t *testing.T) {
			out, err := exec.Command("go", "build", "-o", os.DevNull, "./testdata/"+dir).
				CombinedOutput()

			require.Error(t, err, "the shape must not compile")
			assert.Contains(t, string(out), want)
		})
	}
}

func trimString(s string) (string, error)                { return s, nil }
func lengthOf(s string) (int, error)                     { return len(s), nil }
func twoStrings(s []string) (string, error)              { return s[0], nil }
func entryLabel(e Entry[int]) (string, error)            { return e.Key, nil }
func toAny(s string) (any, error)                        { return s, nil }
func takeStringSlice(Context, []string) (int, error)     { return 0, nil }
func takeStringPair(Context, [2]string) (int, error)     { return 0, nil }
func takeStringPtrSlice(Context, []*string) (int, error) { return 0, nil }
func takeStringArray3(Context, [3]string) (int, error)   { return 0, nil }

func expandInput(t *testing.T, dag *DagRef, id string) any {
	t.Helper()
	return serializedTask(t, serializedDag(t, dag), id)["op_kwargs_expand_input"].(map[string]any)["value"].(map[string]any)["__var"]
}

func TestMapZipConcatSerializeAsPythonWritesThem(t *testing.T) {
	dag := Dag("d")
	a := dag.Task(listStrings, TaskSpec{TaskID: "a"})
	b := dag.Task(listStrings, TaskSpec{TaskID: "b"})
	c := dag.Task(listStrings, TaskSpec{TaskID: "c"})
	ref := func(id string) string {
		return `{"key": "return_value", "task_id": "` + id + `"}`
	}
	dag.MappedTask(
		takeStringArg,
		Inputs(Expand(a).Map(trimString).Map(trimString)),
		TaskSpec{TaskID: "chained"},
	)
	dag.MappedTask(takeStringSlice, Inputs(Expand(a).Zip(Expand(b))), TaskSpec{TaskID: "zip"})
	dag.MappedTask(
		takeAnyZip,
		Inputs(Expand(a).Zip(Expand(b)).FillValue(nil)),
		TaskSpec{TaskID: "fill_nil"},
	)
	dag.MappedTask(
		takeStringSlice,
		Inputs(Expand(a).Zip(Expand(b)).FillValue("x")),
		TaskSpec{TaskID: "fill_x"},
	)
	dag.MappedTask(
		takeStringArg,
		Inputs(Expand(a).Concat(Expand(b)).Concat(Expand(c))),
		TaskSpec{TaskID: "concat"},
	)
	dag.MappedTask(
		takeStringArg,
		Inputs(Expand(a).Concat(Expand(b), Expand(c)).Map(trimString)),
		TaskSpec{TaskID: "concat_map"},
	)
	dag.MappedTask(takeStringSlice, Inputs(Expand(a).Zip()), TaskSpec{TaskID: "zip_one"})

	assertJSON(
		t,
		`{"arg0": {"__type": "xcomref", "__var": {"type": "map", "arg": `+ref(
			"a",
		)+`, "callables": ["github.com/apache/airflow/go-sdk/airflow.trimString", "github.com/apache/airflow/go-sdk/airflow.trimString"]}}}`,
		expandInput(t, dag, "chained"),
	)
	assertJSON(
		t,
		`{"arg0": {"__type": "xcomref", "__var": {"type": "zip", "args": [`+ref(
			"a",
		)+`, `+ref(
			"b",
		)+`]}}}`,
		expandInput(t, dag, "zip"),
	)
	assertJSON(
		t,
		`{"arg0": {"__type": "xcomref", "__var": {"type": "zip", "fillvalue": null, "args": [`+ref(
			"a",
		)+`, `+ref(
			"b",
		)+`]}}}`,
		expandInput(t, dag, "fill_nil"),
	)
	assertJSON(
		t,
		`{"arg0": {"__type": "xcomref", "__var": {"type": "zip", "fillvalue": "x", "args": [`+ref(
			"a",
		)+`, `+ref(
			"b",
		)+`]}}}`,
		expandInput(t, dag, "fill_x"),
	)
	assertJSON(
		t,
		`{"arg0": {"__type": "xcomref", "__var": {"type": "concat", "args": [`+ref(
			"a",
		)+`, `+ref(
			"b",
		)+`, `+ref(
			"c",
		)+`]}}}`,
		expandInput(t, dag, "concat"),
	)
	got := serializedDag(t, dag)
	assert.Equal(
		t,
		[]any{"chained", "concat", "concat_map", "fill_nil", "fill_x", "zip", "zip_one"},
		serializedTask(t, got, "a")["downstream_task_ids"],
	)
}

func TestMapZipConcatRejectWhatTheParameterCannotTake(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	list := func(d *DagRef, id string) *TaskRef { return d.Task(listStrings, TaskSpec{TaskID: id}) }
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{"G12 not a func(T) (U, error)", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(list(d, "a")).Map(func(s string) string { return s })),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the Map callable 1 must be a func(T) (U, error), not func(string) string"},
		{"G12 variadic", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(
					Expand(list(d, "a")).Map(func(s ...string) (string, error) { return "", nil }),
				),
				TaskSpec{TaskID: "x"},
			)
		}, "must be a func(T) (U, error)"},
		{"G12 nil", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(list(d, "a")).Map(nil)),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the Map callable 1 is nil"},
		{"G12 second takes the wrong type", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(list(d, "a")).Map(trimString).Map(lengthOf).Map(lengthOf)),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the Map callable 3 takes string, but the callable before it returns int"},
		{"G12 last result does not fit", func(d *DagRef) {
			d.MappedTask(
				takeIntArg,
				Inputs(Expand(list(d, "a")).Map(trimString)),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the last Map callable returns string, which cannot be assigned to int"},
		{"G12 first takes the wrong element", func(d *DagRef) {
			d.MappedTask(
				takeIntArg,
				Inputs(Expand(list(d, "a")).Map(func(n int) (int, error) { return n, nil })),
				TaskSpec{TaskID: "x"},
			)
		}, "the Map callable 1 takes int, which cannot take the elements"},
		{"G13 literal", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(Literal([]string{"a"})).Map(trimString)),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: Map, Zip and Concat read another task's output, and airflow.Expand(airflow.Literal(...)) has no task to read; call them on airflow.Expand of a task"},
		{"G13 zip over a literal", func(d *DagRef) {
			d.MappedTask(
				takeStringSlice,
				Inputs(Expand(Literal([]string{"a"})).Zip(Expand(list(d, "a")))),
				TaskSpec{TaskID: "x"},
			)
		}, "Map, Zip and Concat read another task's output"},
		{"G14 zip over a map", func(d *DagRef) {
			d.MappedTask(
				takeStringSlice,
				Inputs(Expand(list(d, "a")).Zip(Expand(d.Task(ownersMap)))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1: Zip and Concat cannot read the map that task "ownersMap" returns, because Python hands them a dict's keys and not the airflow.Entry pairs Go gives elsewhere; use Map over the map, or return a slice`},
		{"G14 concat over a map", func(d *DagRef) {
			d.MappedTask(
				takeAnyArg,
				Inputs(Expand(d.Task(ownersMap)).Concat(Expand(list(d, "a")))),
				TaskSpec{TaskID: "x"},
			)
		}, "Zip and Concat cannot read the map"},
		{"G15 twice", func(d *DagRef) {
			d.MappedTask(
				takeStringSlice,
				Inputs(
					Expand(list(d, "a")).Zip(Expand(list(d, "b"))).FillValue("x").FillValue("y"),
				),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: FillValue called twice on one Zip; call it once"},
		{"G15 does not decode", func(d *DagRef) {
			d.MappedTask(
				takeStringSlice,
				Inputs(Expand(list(d, "a")).Zip(Expand(list(d, "b"))).FillValue(123)),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the FillValue 123 cannot be decoded into string, the element type of the parameter"},
		{"G15 nil into string", func(d *DagRef) {
			d.MappedTask(
				takeStringSlice,
				Inputs(Expand(list(d, "a")).Zip(Expand(list(d, "b"))).FillValue(nil)),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: FillValue(nil) pads with null, which string cannot hold; declare the element as any or a pointer"},
		{"G15 not JSON", func(d *DagRef) {
			d.MappedTask(
				takeStringSlice,
				Inputs(Expand(list(d, "a")).Zip(Expand(list(d, "b"))).FillValue(func() {})),
				TaskSpec{TaskID: "x"},
			)
		}, "parameter 1: the FillValue is not valid: json: unsupported type: func()"},
		{"G15 a map", func(d *DagRef) {
			d.MappedTask(
				takeAnyZip,
				Inputs(
					Expand(
						list(d, "a"),
					).Zip(Expand(list(d, "b"))).
						FillValue(map[string]any{"a": 1}),
				),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the FillValue holds a map, which the Dag processor cannot read from a zip(); pad with a scalar, nil or a slice of scalars"},
		{"G15 an empty map", func(d *DagRef) {
			d.MappedTask(
				takeAnyZip,
				Inputs(Expand(list(d, "a")).Zip(Expand(list(d, "b"))).FillValue(map[string]any{})),
				TaskSpec{TaskID: "x"},
			)
		}, "the FillValue holds a map"},
		{"G15 a list holding a map", func(d *DagRef) {
			d.MappedTask(
				takeAnyZip,
				Inputs(
					Expand(
						list(d, "a"),
					).Zip(Expand(list(d, "b"))).
						FillValue([]any{map[string]any{}}),
				),
				TaskSpec{TaskID: "x"},
			)
		}, "the FillValue holds a map"},
		{"G16 string for a zip of two", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(list(d, "a")).Zip(Expand(list(d, "b")))),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1 takes string, but a Zip of 2 parts gives a slice of its parts; declare it as []any, or a slice or [2]T array whose element every part's element can be assigned to"},
		{"G16 array of the wrong length", func(d *DagRef) {
			d.MappedTask(
				takeStringArray3,
				Inputs(Expand(list(d, "a")).Zip(Expand(list(d, "b")))),
				TaskSpec{TaskID: "x"},
			)
		}, "a Zip of 2 parts gives a slice of its parts"},
		{"G16 elements that do not fit", func(d *DagRef) {
			d.MappedTask(
				takeStringPtrSlice,
				Inputs(Expand(list(d, "a")).Zip(Expand(list(d, "b")))),
				TaskSpec{TaskID: "x"},
			)
		}, "a Zip of 2 parts gives a slice of its parts"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func takeAnyZip(Context, []any) (int, error) { return 0, nil }

func TestMapZipConcatTakeWhatTheParameterCanHold(t *testing.T) {
	dag := Dag("d")
	a := dag.Task(listStrings, TaskSpec{TaskID: "a"})
	b := dag.Task(listStrings, TaskSpec{TaskID: "b"})
	owners := dag.Task(ownersMap)
	counts := dag.Task(sliceResultOf, TaskSpec{TaskID: "counts"})
	for name, add := range map[string]func(){
		"zip into []any":     func() { dag.MappedTask(takeAnyZip, Inputs(Expand(a).Zip(Expand(b))), TaskSpec{TaskID: "z1"}) },
		"zip into [2]string": func() { dag.MappedTask(takeStringPair, Inputs(Expand(a).Zip(Expand(b))), TaskSpec{TaskID: "z2"}) },
		"zip fill nil into []any": func() {
			dag.MappedTask(takeAnyZip, Inputs(Expand(a).Zip(Expand(b)).FillValue(nil)), TaskSpec{TaskID: "z3"})
		},
		"zip fill string": func() {
			dag.MappedTask(takeStringSlice, Inputs(Expand(a).Zip(Expand(b)).FillValue("-")), TaskSpec{TaskID: "z4"})
		},
		"zip fill list": func() {
			dag.MappedTask(takeAnyZip, Inputs(Expand(a).Zip(Expand(b)).FillValue([]any{[]any{1}})), TaskSpec{TaskID: "z5"})
		},
		"zip then map": func() {
			dag.MappedTask(takeStringArg, Inputs(Expand(a).Zip(Expand(b)).Map(twoStrings)), TaskSpec{TaskID: "z6"})
		},
		"concat of three": func() {
			dag.MappedTask(takeStringArg, Inputs(Expand(a).Concat(Expand(b)).Concat(Expand(a))), TaskSpec{TaskID: "c1"})
		},
		"concat then map": func() {
			dag.MappedTask(takeStringArg, Inputs(Expand(a).Concat(Expand(b)).Map(trimString)), TaskSpec{TaskID: "c2"})
		},
		"zip of a concat": func() {
			dag.MappedTask(takeAnyZip, Inputs(Expand(a).Zip(Expand(b).Concat(Expand(a)))), TaskSpec{TaskID: "c3"})
		},
		"map over a map": func() { dag.MappedTask(takeStringArg, Inputs(Expand(owners).Map(entryLabel)), TaskSpec{TaskID: "m1"}) },
		"map into any":   func() { dag.MappedTask(takeAnyArg, Inputs(Expand(a).Map(toAny)), TaskSpec{TaskID: "m2"}) },
		"concat of mapped and plain": func() {
			dag.MappedTask(takeIntArg, Inputs(Expand(counts).Concat(Expand(counts))), TaskSpec{TaskID: "m3"})
		},
	} {
		t.Run(name, func(t *testing.T) { assert.NotPanics(t, add) })
	}
}

func sliceResultOf(Context) ([]int, error) { return nil, nil }

func TestTheBundleHandsTheRuntimeTheMapCallablesOfAnExpandedInput(t *testing.T) {
	dag := Dag("d")
	files := dag.Task(listStrings)
	dag.MappedTask(
		takeStringArg,
		Inputs(Expand(files).Map(trimString).Map(trimString)),
		TaskSpec{TaskID: "m"},
	)
	dag.MappedTask(takeStringArg, Inputs(Expand(files)), TaskSpec{TaskID: "plain"})
	b := Bundle()
	b.Register(dag)
	source := coordinatorSource{&b.taskHandlers, &b.dags}

	m, _ := source.LookupTask("d", "m")
	fns := m.(*bundle.MappedTask).MapFns["arg0"]
	require.Len(t, fns, 2)
	assert.Equal(t, "github.com/apache/airflow/go-sdk/airflow.trimString", fns[0].Name)
	assert.Equal(t, reflect.TypeFor[string](), fns[1].In)
	plain, _ := source.LookupTask("d", "plain")
	assert.Empty(t, plain.(*bundle.MappedTask).MapFns)
}

func TestExpandOverALoopBodyTaskFromOutsideTheLoop(t *testing.T) {
	const want = `: task "outside" of Dag "d" cannot expand over task "refine.listStrings" of loop "refine" from outside the loop; only a task of the same loop can expand over its output`
	t.Run("the loop exists when the task is added", func(t *testing.T) {
		dag := Dag("d")
		refine := dag.TaskGroup("refine")
		improved := refine.Task(listStrings)
		refine.Loop(2)

		msg := panicMessage(t, func() {
			dag.MappedTask(takeStringArg, Inputs(Expand(improved)), TaskSpec{TaskID: "outside"})
		})

		assert.Contains(t, msg, "airflow.DagRef.MappedTask"+want)
	})
	t.Run("the loop is made after the task", func(t *testing.T) {
		// The edge from the body to the task outside is data, so Loop says what is wrong with the read.
		dag := Dag("d")
		refine := dag.TaskGroup("refine")
		improved := refine.Task(listStrings)
		dag.MappedTask(takeStringArg, Inputs(Expand(improved)), TaskSpec{TaskID: "outside"})

		msg := panicMessage(t, func() { refine.Loop(2) })

		assert.Contains(t, msg, `airflow.TaskGroupRef.Loop`+want)
		assert.NotContains(t, msg, "an edge that only orders")
	})
	t.Run("a task of the same loop may expand over it", func(t *testing.T) {
		dag := Dag("d")
		refine := dag.TaskGroup("refine")
		files := refine.Task(listStrings)
		refine.MappedTask(takeStringArg, Inputs(Expand(files)))
		refine.Loop(2)

		assert.NotPanics(t, func() { Bundle().Register(dag) })
	})
}

func TestAMappedTerminalTaskOfALoopIsMarkedAsExpanded(t *testing.T) {
	dag := Dag("d")
	refine := dag.TaskGroup("refine")
	files := refine.Task(listStrings)
	sizes := refine.MappedTask(takeStringArg, Inputs(Expand(files)))
	refine.Loop(3)
	dag.Task(takeSequenceResult, Inputs(sizes), TaskSpec{TaskID: "report"})

	got := serializedDag(t, dag)

	assert.Equal(t, true, serializedTask(t, got, "refine.takeStringArg")["_needs_expansion"])
	loop := serializedGroup(t, got, "refine")["loop"].(map[string]any)
	assert.Equal(t, "refine.takeStringArg", loop["terminal_task_id"])
}

func listOwners(Context) (map[string]int, error)         { return nil, nil }
func sumSequence(Context, XComSequence) (int, error)     { return 0, nil }
func labelEntry(Context, Entry[int]) (string, error)     { return "", nil }
func pairUp(Context, []any) (string, error)              { return "", nil }
func sizeOfFile(Context, string, string) (int, error)    { return 0, nil }
func doubleAll(Context, int) (int, error)                { return 0, nil }
func seedNumbers(Context) ([]int, error)                 { return nil, nil }
func gateOnSequence(Context, XComSequence) (bool, error) { return true, nil }

// mappedFixtureDag is the Dag that core's checks read through testdata/mapped-dag.json: every
// shape of mapped input next to a task that reduces it.
func mappedFixtureDag() *DagRef {
	dag := Dag("go_mapped_fixture", DagSpec{Queue: "golang"})
	files := dag.Task(listStrings, TaskSpec{TaskID: "files"})
	more := dag.Task(listStrings, TaskSpec{TaskID: "more"})
	owners := dag.Task(listOwners)
	sizes := dag.MappedTask(sizeOfFile, Inputs(Literal("csv"), Expand(files).Map(trimString)),
		TaskSpec{TaskID: "measure", Retries: ptr(2), TaskDisplayName: "Measure files"})
	dag.MappedTask(pairUp, Inputs(Expand(files).Zip(Expand(more)).FillValue([]any{"-"})),
		TaskSpec{TaskID: "pair"})
	dag.MappedTask(
		takeStringArg,
		Inputs(Expand(files).Concat(Expand(more))),
		TaskSpec{TaskID: "chain"},
	)
	dag.MappedTask(labelEntry, Inputs(Expand(owners)), TaskSpec{TaskID: "label"})
	dag.MappedTask(
		takeStringArg,
		Inputs(Expand(Literal([]string{"a", "b"}))),
		TaskSpec{TaskID: "literal"},
	)
	dag.MappedTask(sizeOfFile, Inputs(Expand(files), Expand(more)), TaskSpec{TaskID: "grid"})
	dag.Task(sumSequence, Inputs(sizes), TaskSpec{TaskID: "summarize"})
	return dag
}

// mappedLoopFixtureDag has a mapped terminal task that feeds the gate, and a mapped body task that
// a task outside the loop reads through a sequence.
func mappedLoopFixtureDag() *DagRef {
	dag := Dag("go_mapped_loop_fixture", DagSpec{Queue: "golang"})
	rounds := dag.TaskGroup("rounds")
	seed := rounds.Task(seedNumbers, TaskSpec{TaskID: "seed"})
	doubled := rounds.MappedTask(doubleAll, Inputs(Expand(seed)), TaskSpec{TaskID: "double"})
	rounds.Loop(3, Until(gateOnSequence, Inputs(doubled), TaskSpec{TaskID: "gate"}))
	dag.Task(sumSequence, Inputs(doubled), TaskSpec{TaskID: "collect"})
	return dag
}

func TestTheFixturesCoreChecksReadAreWhatTheSerializerWrites(t *testing.T) {
	for name, dag := range map[string]*DagRef{
		"mapped-dag":      mappedFixtureDag(),
		"mapped-loop-dag": mappedLoopFixtureDag(),
	} {
		t.Run(name, func(t *testing.T) {
			Bundle().Register(dag)
			raw, err := json.MarshalIndent(dag.serialize("mapped.go", "mapped.go"), "", "  ")
			require.NoError(t, err)
			path := "testdata/" + name + ".json"
			if os.Getenv("UPDATE_GOLDEN") != "" {
				require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o644))
			}
			want, err := os.ReadFile(path)
			require.NoError(t, err, "run the test with UPDATE_GOLDEN=1 to write the file")
			assert.JSONEq(t, string(want), string(raw))
		})
	}
}

func TestMapZipAndConcatOfNothingNameTheMethodCalled(t *testing.T) {
	tests := []struct {
		name string
		call func()
		want string
	}{
		{
			"Map",
			func() { Expand(nil).Map(func(v any) (any, error) { return v, nil }) },
			"airflow.ExpandRef.Map: the receiver is an airflow.Expand of nothing",
		},
		{
			"Zip",
			func() { Expand(nil).Zip() },
			"airflow.ExpandRef.Zip: the receiver is an airflow.Expand of nothing",
		},
		{
			"Concat",
			func() { Expand(nil).Concat() },
			"airflow.ExpandRef.Concat: the receiver is an airflow.Expand of nothing",
		},
		{"a nil part of a Concat", func() {
			Expand(Literal([]int{1})).Concat(Expand(nil))
		}, "airflow.ExpandRef.Concat: source 1 is nil"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, panicMessage(t, tt.call))
		})
	}
}
