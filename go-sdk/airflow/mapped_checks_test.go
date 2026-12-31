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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lockedDag is the Dag that decodeProbe adds a task to while it decodes.
var lockedDag *DagRef

// decodeProbe runs author code while a literal decodes into it: UnmarshalJSON adds a task to the Dag,
// which deadlocks if the Dag's lock is held.
type decodeProbe struct{}

func (*decodeProbe) UnmarshalJSON([]byte) error {
	lockedDag.Task(listStrings, TaskSpec{TaskID: "added_by_unmarshal"})
	return nil
}

func takeProbe(Context, decodeProbe) (int, error) { return 0, nil }

// finishes fails the test when f has not returned after a few seconds, which is a deadlock.
func finishes(t *testing.T, f func()) {
	t.Helper()
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		f()
	}()
	select {
	case r := <-done:
		assert.Nil(t, r)
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock: author code ran while the Dag's lock was held")
	}
}

func TestAuthorUnmarshalJSONRunsWithoutTheDagLock(t *testing.T) {
	tests := map[string]func(d *DagRef){
		"a plain literal": func(d *DagRef) {
			d.Task(takeProbe, Inputs(Literal(1)), TaskSpec{TaskID: "x"})
		},
		"an expanded literal item": func(d *DagRef) {
			d.MappedTask(takeProbe, Inputs(Expand(Literal([]int{1}))), TaskSpec{TaskID: "x"})
		},
		"an expanded literal entry": func(d *DagRef) {
			d.MappedTask(
				takeProbe,
				Inputs(Expand(Literal(map[string]int{"a": 1}))),
				TaskSpec{TaskID: "x"},
			)
		},
	}
	for name, add := range tests {
		t.Run(name, func(t *testing.T) {
			lockedDag = Dag("d")
			finishes(t, func() { add(lockedDag) })
			assert.Contains(t, lockedDag.tasksByID, "added_by_unmarshal")
		})
	}
}

// errorProbe is an error whose text comes from author code that adds a task to the Dag, which
// deadlocks if the Dag's lock is held while the text is read.
type errorProbe struct{}

var errorProbeCalls int

func (errorProbe) Error() string {
	errorProbeCalls++
	lockedDag.Task(listStrings, TaskSpec{TaskID: fmt.Sprintf("added_by_error_%d", errorProbeCalls)})
	return "probe failed"
}

// marshalProbe fails to marshal with an errorProbe, and failingDecodeProbe fails to decode with
// one.
type (
	marshalProbe       struct{}
	failingDecodeProbe struct{}
)

func (marshalProbe) MarshalJSON() ([]byte, error)      { return nil, errorProbe{} }
func (*failingDecodeProbe) UnmarshalJSON([]byte) error { return errorProbe{} }

func takeFailingProbe(Context, failingDecodeProbe) (int, error) { return 0, nil }

// panicsWithoutDeadlock returns the panic of f, and fails the test when f has not returned after a
// few seconds, which is a deadlock.
func panicsWithoutDeadlock(t *testing.T, f func()) string {
	t.Helper()
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		f()
	}()
	select {
	case r := <-done:
		require.NotNil(t, r)
		return fmt.Sprint(r)
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock: author code ran while the Dag's lock was held")
		return ""
	}
}

func TestAuthorErrorTextIsReadWithoutTheDagLock(t *testing.T) {
	tests := map[string]struct {
		add  func(d *DagRef)
		want string
	}{
		"a literal that does not marshal": {func(d *DagRef) {
			d.Task(takeAnyArg, Inputs(Literal(marshalProbe{})), TaskSpec{TaskID: "x"})
		}, "probe failed"},
		"an expanded literal that does not marshal": {func(d *DagRef) {
			d.MappedTask(takeAnyArg, Inputs(Expand(Literal(marshalProbe{}))), TaskSpec{TaskID: "x"})
		}, "probe failed"},
		"a FillValue that does not marshal": {func(d *DagRef) {
			d.MappedTask(
				takeAnyZip,
				Inputs(Expand(d.Task(listStrings, TaskSpec{TaskID: "a"})).
					Zip(Expand(d.Task(listStrings, TaskSpec{TaskID: "b"}))).
					FillValue(marshalProbe{})),
				TaskSpec{TaskID: "x"},
			)
		}, "probe failed"},
		"a literal that does not decode": {func(d *DagRef) {
			d.Task(takeFailingProbe, Inputs(Literal(1)), TaskSpec{TaskID: "x"})
		}, "probe failed"},
		"an expanded item that does not decode": {func(d *DagRef) {
			d.MappedTask(takeFailingProbe, Inputs(Expand(Literal([]int{1}))), TaskSpec{TaskID: "x"})
		}, "probe failed"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			lockedDag = Dag("d")
			msg := panicsWithoutDeadlock(t, func() { tt.add(lockedDag) })
			assert.Contains(t, msg, tt.want)
		})
	}
}

func TestExpandOfNothingIsRefused(t *testing.T) {
	msg := panicMessage(t, func() {
		Dag("d").MappedTask(takeStringArg, Inputs(Expand(nil)), TaskSpec{TaskID: "x"})
	})
	assert.Contains(
		t,
		msg,
		`task "x" of Dag "d": airflow.Inputs got an airflow.Expand of nothing at index 0`,
	)
}

type copyJob struct {
	Src  string `json:"src"`
	Note string `json:"note,omitempty"`
}

func takeCopyJob(Context, copyJob) (int, error) { return 0, nil }

func TestAnItemThatLeavesOutAKeyIsRefusedWhenTheTaskIsAdded(t *testing.T) {
	msg := panicMessage(t, func() {
		Dag("d").MappedTask(
			takeCopyJob,
			Inputs(Expand(Literal([]map[string]any{{"src": "a"}, {"note": "n"}}))),
			TaskSpec{TaskID: "x"},
		)
	})
	assert.Contains(
		t,
		msg,
		`parameter 1: item 1 of the airflow.Literal cannot be decoded into airflow.copyJob: `+
			`the object has no key "src" for field Src of copyJob`,
	)
}

func TestAnItemThatDoesNotDecodeIsNamedByIndex(t *testing.T) {
	msg := panicMessage(t, func() {
		Dag(
			"d",
		).MappedTask(takeIntArg, Inputs(Expand(Literal([]any{1, "a"}))), TaskSpec{TaskID: "x"})
	})
	assert.Contains(t, msg, "parameter 1: item 1 of the airflow.Literal cannot be decoded into int")
}

func TestAnEntryThatDoesNotDecodeIsNamedByKey(t *testing.T) {
	msg := panicMessage(t, func() {
		Dag(
			"d",
		).MappedTask(takeEntryInt, Inputs(Expand(Literal(map[string]any{"a": 1, "b": "x"}))), TaskSpec{TaskID: "x"})
	})
	assert.Contains(
		t,
		msg,
		`entry "b" of the airflow.Literal cannot be decoded into airflow.Entry[int]`,
	)
}

func TestMapIndexTemplateIsDroppedWithAWarningForEveryKindOfTask(t *testing.T) {
	spec := TaskSpec{MapIndexTemplate: "{{ x }}"}
	dag := Dag("d")
	add := map[string]*TaskRef{}
	spec.TaskID = "plain"
	add["plain"] = dag.Task(listStrings, spec)
	spec.TaskID = "setup"
	add["setup"] = dag.Setup(listStrings, spec)
	spec.TaskID = "teardown"
	add["teardown"] = dag.Teardown(listStrings, spec)
	spec.TaskID = "mapped"
	add["mapped"] = dag.MappedTask(takeStringArg, Inputs(Expand(Literal([]string{"a"}))), spec)
	spec.TaskID = "trigger"
	add["trigger"] = dag.Task(TriggerDagRun(TriggerDagRunSpec{DagID: "o"}), spec)

	got := serializedDag(t, dag)

	for id, task := range add {
		assert.Empty(t, task.spec.MapIndexTemplate, id)
		serialized := serializedTask(t, got, id)
		assert.NotContains(t, serialized, "map_index_template", id)
		if partial, ok := serialized["partial_kwargs"].(map[string]any); ok {
			assert.NotContains(t, partial, "map_index_template", id)
		}
	}
	require.Len(t, add, 5)
}
