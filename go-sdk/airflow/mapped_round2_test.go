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
	"fmt"
	"log"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nullableLabel can push null, since its MarshalJSON decides what is stored, but a parameter of
// its type cannot hold nil.
type nullableLabel string

func (l nullableLabel) MarshalJSON() ([]byte, error) { return json.Marshal(string(l)) }

// marshaledList is a slice whose MarshalJSON decides what is stored, so it is not expanded.
type marshaledList []string

func (l marshaledList) MarshalJSON() ([]byte, error) { return json.Marshal([]string(l)) }

func listLabels(Context) ([]nullableLabel, error)      { return nil, nil }
func labelOf(Context, string) (nullableLabel, error)   { return "", nil }
func takeLabel(Context, nullableLabel) (int, error)    { return 0, nil }
func takeLabels(Context, []nullableLabel) (int, error) { return 0, nil }
func takeInts(Context, []int) (int, error)             { return 0, nil }
func takeOneString(Context, [1]string) (int, error)    { return 0, nil }
func listInts(Context) ([]int, error)                  { return nil, nil }
func listMarshaled(Context) (marshaledList, error)     { return nil, nil }
func listByteArray(Context) ([3]byte, error)           { return [3]byte{}, nil }
func takeByteArg(Context, byte) (int, error)           { return 0, nil }

func TestMappedNullIsRefusedWhereTheElementCannotHoldIt(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{"a literal map's null value into an Entry", func(d *DagRef) {
			d.MappedTask(
				takeEntryInt,
				Inputs(Expand(Literal(map[string]any{"eu": nil}))),
				TaskSpec{TaskID: "x"},
			)
		}, `the value of "eu" is null, which int cannot hold`},
		{"a literal item holding null into a slice of int", func(d *DagRef) {
			d.MappedTask(
				takeInts,
				Inputs(Expand(Literal([]any{[]any{nil, 5}}))),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: item 0 of the airflow.Literal cannot be decoded into []int: " +
			"item 0 is null, which int cannot hold"},
		{"a mapped producer in a Concat", func(d *DagRef) {
			m := d.MappedTask(labelOf, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "m"})
			d.MappedTask(
				takeLabel,
				Inputs(Expand(d.Task(listLabels)).Concat(Expand(m))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 takes airflow.nullableLabel from each instance of task "m", ` +
			"which is mapped and returns airflow.nullableLabel, which can push null"},
		{"a mapped producer in a Zip", func(d *DagRef) {
			m := d.MappedTask(labelOf, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "m"})
			d.MappedTask(
				takeLabels,
				Inputs(Expand(d.Task(listLabels)).Zip(Expand(m))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 takes airflow.nullableLabel from each instance of task "m"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func TestMappedShapesRefusedWhenTheTaskIsAdded(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{"a literal map into an array that cannot hold a pair", func(d *DagRef) {
			d.MappedTask(
				takeOneString,
				Inputs(Expand(Literal(map[string]string{"eu": "west"}))),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1 takes [1]string from each entry of the airflow.Literal"},
		{"a nested Concat names the task it cannot take", func(d *DagRef) {
			ints := d.Task(listInts, TaskSpec{TaskID: "ints"})
			more := d.Task(listInts, TaskSpec{TaskID: "more"})
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listStrings)).Concat(Expand(ints).Concat(Expand(more)))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 takes string from each element of task "ints"`},
		{"a result with its own MarshalJSON", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listMarshaled))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 expands over task "listMarshaled", which returns airflow.marshaledList; ` +
			"airflow.Expand reads a slice"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func TestAByteArrayExpandsAsAList(t *testing.T) {
	d := Dag("d")
	d.MappedTask(takeByteArg, Inputs(Expand(d.Task(listByteArray))), TaskSpec{TaskID: "from_task"})
	d.MappedTask(
		takeByteArg,
		Inputs(Expand(Literal([3]byte{1, 2, 3}))),
		TaskSpec{TaskID: "from_literal"},
	)
	assert.Contains(t, d.tasksByID, "from_literal")
}

// taskAddingHandler adds a task to lockedDag for each record it handles, as a log handler that calls
// the Dag would.
type taskAddingHandler struct{ added *int }

func (taskAddingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h taskAddingHandler) Handle(context.Context, slog.Record) error {
	*h.added++
	lockedDag.Task(listStrings, TaskSpec{TaskID: "added_by_log"})
	return nil
}
func (h taskAddingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h taskAddingHandler) WithGroup(string) slog.Handler      { return h }

func TestTheDeprecationWarningIsLoggedWithoutTheDagLock(t *testing.T) {
	added := 0
	// SetDefault also points the log package at the handler, which restoring the default logger
	// does not undo, so the log package's output and flags are restored too.
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(taskAddingHandler{added: &added}))
	t.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
	lockedDag = Dag("d")

	finishes(t, func() {
		lockedDag.Task(listStrings, TaskSpec{TaskID: "x", MapIndexTemplate: "{{ x }}"})
	})

	assert.Equal(t, 1, added)
	assert.Contains(t, lockedDag.tasksByID, "added_by_log")
}

func TestPoolSlotsBelowOneAreRefused(t *testing.T) {
	zero := 0
	msg := panicMessage(t, func() {
		Dag("d").Task(listStrings, TaskSpec{TaskID: "x", PoolSlots: &zero})
	})
	assert.Contains(
		t,
		msg,
		"airflow.TaskSpec.PoolSlots is 0, but a task takes at least 1 pool slot",
	)
}

func TestWaitForDownstreamSetsDependsOnPast(t *testing.T) {
	dag := Dag("d")
	dag.Task(listStrings, TaskSpec{TaskID: "plain", WaitForDownstream: true})
	dag.MappedTask(
		takeStringArg,
		Inputs(Expand(dag.Task(listStrings, TaskSpec{TaskID: "files"}))),
		TaskSpec{TaskID: "mapped", WaitForDownstream: true},
	)

	got := serializedDag(t, dag)

	assert.Equal(t, true, serializedTask(t, got, "plain")["depends_on_past"])
	partial := serializedTask(t, got, "mapped")["partial_kwargs"].(map[string]any)
	require.Contains(t, partial, "depends_on_past")
	assert.Equal(t, true, partial["depends_on_past"])
}

func TestALoopGateRefusesWaitForDownstream(t *testing.T) {
	msg := panicMessage(t, func() {
		d := Dag("d")
		body := d.TaskGroup("body")
		last := body.Task(listStrings)
		body.Loop(2, Until(
			func(Context, []string) (bool, error) { return true, nil },
			Inputs(last), TaskSpec{TaskID: "gate", WaitForDownstream: true},
		))
	})
	assert.Contains(t, msg, "the TaskSpec of airflow.Until sets WaitForDownstream, which would")
}

type srcOnlyJob struct {
	Src string `json:"src"`
}

func takeEntryJob(Context, Entry[srcOnlyJob]) (int, error) { return 0, nil }
func takeStrings(Context, []string) (int, error)           { return 0, nil }

func TestMappedLiteralValuesAreCheckedWhenTheTaskIsAdded(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{"an Entry value that leaves out a key", func(d *DagRef) {
			d.MappedTask(
				takeEntryJob,
				Inputs(Expand(Literal(map[string]any{"a": map[string]any{}}))),
				TaskSpec{TaskID: "x"},
			)
		}, `airflow.Entry: the value of "a": the object has no key "src" for field Src of srcOnlyJob`},
		{"a null literal map value into a slice of string", func(d *DagRef) {
			d.MappedTask(
				takeStrings,
				Inputs(Expand(Literal(map[string]any{"a": nil}))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1: entry "a" of the airflow.Literal cannot be decoded into []string: ` +
			"item 1 is null, which string cannot hold"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func listTimes(Context) ([]time.Time, error) { return nil, nil }

func TestMapCallablesAndZipsAreCheckedAsAPlainExpandIs(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{"a first Map callable that takes an interface with methods", func(d *DagRef) {
			d.MappedTask(
				takeStringArg,
				Inputs(Expand(d.Task(listTimes)).Map(
					func(s fmt.Stringer) (string, error) { return s.String(), nil },
				)),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the Map callable 1 takes fmt.Stringer, which an element cannot be " +
			"decoded into"},
		{"a Map over a nullable mapped producer", func(d *DagRef) {
			m := d.MappedTask(labelOf, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "m"})
			d.MappedTask(
				takeLabel,
				Inputs(
					Expand(m).Map(func(l nullableLabel) (nullableLabel, error) { return l, nil }),
				),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 takes airflow.nullableLabel from each instance of task "m"`},
		{"a Zip of a Concat that reads a nullable mapped producer", func(d *DagRef) {
			m := d.MappedTask(labelOf, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "m"})
			labels := d.Task(listLabels, TaskSpec{TaskID: "labels"})
			more := d.Task(listLabels, TaskSpec{TaskID: "more"})
			d.MappedTask(
				takeLabels,
				Inputs(Expand(labels).Zip(Expand(more).Concat(Expand(m)))),
				TaskSpec{TaskID: "x"},
			)
		}, where + `parameter 1 takes airflow.nullableLabel from each instance of task "m"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func TestALiteralRefusesASourceInside(t *testing.T) {
	tests := []struct {
		name string
		add  func(d *DagRef, p *TaskRef)
		want string
	}{
		{"an Expand in an expanded literal", func(d *DagRef, p *TaskRef) {
			d.MappedTask(
				takeAnyArg,
				Inputs(Expand(Literal([]any{Expand(p)}))),
				TaskSpec{TaskID: "x"},
			)
		}, "value[0] is a *airflow.ExpandRef, which reads another task's output and is not data"},
		{"a Map as a plain literal", func(d *DagRef, p *TaskRef) {
			d.Task(
				takeAnyArg,
				Inputs(Literal(Expand(p).Map(func(v any) (any, error) { return v, nil }))),
				TaskSpec{TaskID: "x"},
			)
		}, "value is a *airflow.MapRef, which reads another task's output and is not data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := Dag("d")
			p := d.Task(listStrings, TaskSpec{TaskID: "p"})
			assert.Contains(t, panicMessage(t, func() { tt.add(d, p) }), tt.want)
			assert.Empty(t, p.downstreams, "a refused task draws no edge")
		})
	}
}

func listStringLists(Context) ([][]string, error)      { return nil, nil }
func listPairs(Context) ([][2]int, error)              { return nil, nil }
func takeStringLists(Context, [][]string) (int, error) { return 0, nil }
func takePairs(Context, [][2]int) (int, error)         { return 0, nil }

func TestAFillValueIsCheckedAsAnElement(t *testing.T) {
	const where = `airflow.DagRef.MappedTask: task "x" of Dag "d": `
	tests := []struct {
		name string
		add  func(d *DagRef)
		want string
	}{
		{"a null item the element cannot hold", func(d *DagRef) {
			d.MappedTask(
				takeStringLists,
				Inputs(Expand(d.Task(listStringLists, TaskSpec{TaskID: "a"})).
					Zip(Expand(d.Task(listStringLists, TaskSpec{TaskID: "b"}))).
					FillValue([]any{nil})),
				TaskSpec{TaskID: "x"},
			)
		}, where + "parameter 1: the FillValue [<nil>] cannot be decoded into []string, the element " +
			"type of the parameter: item 0 is null, which string cannot hold"},
		{"a list shorter than the element's array", func(d *DagRef) {
			d.MappedTask(
				takePairs,
				Inputs(Expand(d.Task(listPairs, TaskSpec{TaskID: "a"})).
					Zip(Expand(d.Task(listPairs, TaskSpec{TaskID: "b"}))).
					FillValue([]int{1})),
				TaskSpec{TaskID: "x"},
			)
		}, "the list has 1 items, but [2]int holds exactly 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tt.add(Dag("d")) }), tt.want)
		})
	}
}

func anyOf(Context, string) (any, error) { return nil, nil }

func TestANullableMappedProducerIsGivenATypeThatTakesIt(t *testing.T) {
	msg := panicMessage(t, func() {
		d := Dag("d")
		m := d.MappedTask(anyOf, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "m"})
		d.MappedTask(takeIntArg, Inputs(Expand(m)), TaskSpec{TaskID: "x"})
	})
	assert.Contains(t, msg, "which can push null; declare the parameter as any")

	msg = panicMessage(t, func() {
		d := Dag("d")
		m := d.MappedTask(labelOf, Inputs(Expand(d.Task(listStrings))), TaskSpec{TaskID: "m"})
		d.MappedTask(
			takeLabel,
			Inputs(Expand(m).Concat(Expand(d.Task(listLabels)))),
			TaskSpec{TaskID: "x"},
		)
	})
	assert.Contains(t, msg, "which can push null; declare it as any")
}

type celsius struct {
	C int `json:"°C"`
}

func takeCelsius(Context, celsius) (int, error)           { return 0, nil }
func takeEntryFloat(Context, Entry[float64]) (int, error) { return 0, nil }

func TestALiteralOfAStructIsReadUnderTheKeysEncodingJSONWrites(t *testing.T) {
	d := Dag("d")
	d.MappedTask(takeCelsius, Inputs(Expand(Literal([]celsius{{C: 5}}))), TaskSpec{TaskID: "x"})
	assert.Contains(t, d.tasksByID, "x")
}

func takeEntryInt64(Context, Entry[int64]) (int, error) { return 0, nil }
func takeEntryIntPtr(Context, Entry[*int]) (int, error) { return 0, nil }
func takeFloatArg(Context, float64) (int, error)        { return 0, nil }

// TestALiteralIsCheckedByItsValuesAsATasksIsWhenItRuns checks a literal by the values it holds:
// what decodes without loss is taken, whatever Go type held it, and an integer that a float
// parameter would round is refused, as the same value from a task is when the instance runs.
func TestALiteralIsCheckedByItsValuesAsATasksIsWhenItRuns(t *testing.T) {
	const big = 9007199254740993 // 2^53 + 1, which a float64 rounds to 2^53.
	tests := []struct {
		name string
		fn   any
		in   Expandable
		want string
	}{
		{"an int map into Entry[int64]", takeEntryInt64, Literal(map[string]int{"a": 1}), ""},
		{"an int map into Entry[float64]", takeEntryFloat, Literal(map[string]int{"a": 1}), ""},
		{"an int map into Entry[*int]", takeEntryIntPtr, Literal(map[string]int{"a": 1}), ""},
		{"a float map into Entry[int]", takeEntryInt, Literal(map[string]float64{"a": 1}), ""},
		{
			"an any map with 2^53+1 into Entry[float64]", takeEntryFloat,
			Literal(
				map[string]any{"big": big},
			), "the integer 9007199254740993 cannot be held exactly by float64",
		},
		{
			"an int64 map with 2^53+1 into Entry[float64]", takeEntryFloat,
			Literal(
				map[string]int64{"big": big},
			), "the integer 9007199254740993 cannot be held exactly by float64",
		},
		{
			"an int64 list with 2^53+1 into float64", takeFloatArg,
			Literal(
				[]int64{big},
			), "item 0 of the airflow.Literal cannot be decoded into float64: the integer " +
				"9007199254740993 cannot be held exactly by float64",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			add := func() { Dag("d").MappedTask(tt.fn, Inputs(Expand(tt.in)), TaskSpec{TaskID: "x"}) }
			if tt.want == "" {
				assert.NotPanics(t, add)
				return
			}
			assert.Contains(t, panicMessage(t, add), tt.want)
		})
	}
}

func TestALiteralRefusesAnyHandleOfTheDagInside(t *testing.T) {
	tests := []struct {
		name string
		in   func(d *DagRef) Expandable
		want string
	}{
		{
			"a Literal in a Literal", func(*DagRef) Expandable { return Literal([]any{Literal(1)}) },
			"value[0] is an airflow.Literal, which is an input and not data",
		},
		{"an IfRef", func(d *DagRef) Expandable {
			first := d.Task(listStrings, TaskSpec{TaskID: "first"})
			cond := d.If(func(Context, []string) (bool, error) { return true, nil }, Inputs(first),
				TaskSpec{TaskID: "cond"})
			return Literal(map[string]any{"c": cond})
		}, "value[c] is a *airflow.IfRef, which is part of the Dag and not data"},
		{
			"a TaskGroupRef", func(d *DagRef) Expandable { return Literal([]any{d.TaskGroup("g")}) },
			"value[0] is a *airflow.TaskGroupRef, which is part of the Dag and not data",
		},
		{"a TriggerDagRun task", func(*DagRef) Expandable {
			return Literal([]any{TriggerDagRun(TriggerDagRunSpec{DagID: "other"})})
		}, "value[0] is an airflow.TriggerDagRunTask, which is part of the Dag and not data"},
		{"an Until option", func(d *DagRef) Expandable {
			return Literal([]any{Until(func(Context) (bool, error) { return true, nil })})
		}, "value[0] is an airflow.untilOption, which is part of the Dag and not data"},
		{"the nodes Before returns", func(d *DagRef) Expandable {
			a := d.Task(listStrings, TaskSpec{TaskID: "a"})
			return Literal([]any{a.Before(d.Task(listStrings, TaskSpec{TaskID: "b"}))})
		}, "value[0] is an airflow.nodeSet, which is part of the Dag and not data"},
		{"the nodes a label is on", func(d *DagRef) Expandable {
			return Literal([]any{Label("l").On(d.Task(listStrings, TaskSpec{TaskID: "a"}))})
		}, "value[0] is an airflow.labelledSet, which is part of the Dag and not data"},
		{
			"Inputs with nothing in it", func(*DagRef) Expandable { return Literal([]any{Inputs()}) },
			"value[0] is an airflow.inputs, which is part of the Dag and not data",
		},
		{"a task handler", func(*DagRef) Expandable {
			return Literal([]any{TaskHandler("d", "t", listStrings)})
		}, "value[0] is a *airflow.taskHandler, which is part of the Dag and not data"},
		{"a TaskRef past the end of a slice that shares its array", func(d *DagRef) Expandable {
			shared := []any{1, d.Task(listStrings, TaskSpec{TaskID: "first"})}
			return Literal([]any{shared[:1], shared})
		}, "value[1][1] is a *airflow.TaskRef"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := Dag("d")
			in := tt.in(d)
			assert.Contains(t, panicMessage(t, func() {
				d.Task(takeAnyArg, Inputs(in), TaskSpec{TaskID: "x"})
			}), tt.want)
		})
	}
}
