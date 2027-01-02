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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReturnsDagResultPanicsOnAConditionASwitchOrAGate(t *testing.T) {
	spec := TaskSpec{ReturnsDagResult: true}
	const reason = "airflow.TaskSpec.ReturnsDagResult is true, and only a task from Task, Setup or " +
		"Teardown of a DagRef or a TaskGroupRef may set it"
	for _, tc := range []struct {
		name string
		add  func(*DagRef)
		want string
	}{
		{
			"If",
			func(d *DagRef) { d.If(isReady, spec) },
			`airflow.DagRef.If: task "isReady" of Dag "etl": ` + reason,
		},
		{
			"Switch",
			func(d *DagRef) { d.Switch(pickPath, spec) },
			`airflow.DagRef.Switch: task "pickPath" of Dag "etl": ` + reason,
		},
		{
			"group If",
			func(d *DagRef) { d.TaskGroup("g").If(isReady, spec) },
			`task "g.isReady" of Dag "etl": ` + reason,
		},
		{
			"group Switch",
			func(d *DagRef) { d.TaskGroup("g").Switch(pickPath, spec) },
			`task "g.pickPath" of Dag "etl": ` + reason,
		},
		{
			"loop gate",
			func(d *DagRef) {
				refine := d.TaskGroup("refine")
				evaluated := refine.Task(loopEvaluate, Inputs(refine.Task(loopImprove)))
				refine.Loop(2, Until(loopConverged, spec, Inputs(evaluated)))
			},
			`task "refine.loopConverged" of Dag "etl": ` + reason,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tc.add(Dag("etl")) }), tc.want)
		})
	}
	for _, add := range []func(*DagRef){
		func(d *DagRef) { d.Task(ping, spec) },
		func(d *DagRef) { d.Setup(ping, spec) },
		func(d *DagRef) { d.Teardown(ping, spec) },
		func(d *DagRef) { d.TaskGroup("g").Task(ping, spec) },
	} {
		assert.NotPanics(t, func() { add(Dag("etl")) })
	}
}

func TestReturnsDagResultPanicsOnATaskFromTriggerDagRun(t *testing.T) {
	spec := TaskSpec{TaskID: "trigger_downstream", ReturnsDagResult: true}
	const reason = "airflow.TaskSpec.ReturnsDagResult is true, but a task from airflow.TriggerDagRun " +
		"returns no value, so it has no result"
	trigger := TriggerDagRun(TriggerDagRunSpec{DagID: "downstream_etl"})
	for _, tc := range []struct {
		name string
		add  func(*DagRef)
		want string
	}{
		{"Task", func(d *DagRef) { d.Task(trigger, spec) }, `airflow.DagRef.Task: task "trigger_downstream" of Dag "etl": `},
		{"Setup", func(d *DagRef) { d.Setup(trigger, spec) }, `airflow.DagRef.Setup: task "trigger_downstream" of Dag "etl": `},
		{"Teardown", func(d *DagRef) { d.Teardown(trigger, spec) }, `airflow.DagRef.Teardown: task "trigger_downstream" of Dag "etl": `},
		{"group Task", func(d *DagRef) { d.TaskGroup("g").Task(trigger, spec) }, `task "g.trigger_downstream" of Dag "etl": `},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tc.add(Dag("etl")) }), tc.want+reason)
		})
	}
}

func TestReturnsDagResultPanicsOnATaskThatPushesNoValue(t *testing.T) {
	noPush := false
	spec := TaskSpec{ReturnsDagResult: true, DoXComPush: &noPush}
	const reason = "airflow.TaskSpec.ReturnsDagResult is true, but airflow.TaskSpec.DoXComPush is " +
		"false, so the task pushes no value for the result; leave DoXComPush unset"
	for _, tc := range []struct {
		name string
		add  func(*DagRef)
		want string
	}{
		{"Task", func(d *DagRef) { d.Task(ping, spec) }, `airflow.DagRef.Task: task "ping" of Dag "etl": `},
		{"Setup", func(d *DagRef) { d.Setup(ping, spec) }, `airflow.DagRef.Setup: task "ping" of Dag "etl": `},
		{"group Teardown", func(d *DagRef) { d.TaskGroup("g").Teardown(ping, spec) }, `task "g.ping" of Dag "etl": `},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Contains(t, panicMessage(t, func() { tc.add(Dag("etl")) }), tc.want+reason)
		})
	}
	push := true
	assert.NotPanics(t, func() {
		Dag("etl").Task(ping, TaskSpec{ReturnsDagResult: true, DoXComPush: &push})
	})
}

// anyDecider stands for a kind of deciding task that checkDagResultSpec does not name.
type anyDecider struct{ decider }

func TestCheckDagResultSpecRefusesEveryDecider(t *testing.T) {
	err := checkDagResultSpec(anyDecider{}, false, TaskSpec{ReturnsDagResult: true})
	assert.ErrorContains(t, err, "only a task from Task, Setup or Teardown")
	assert.NoError(t, checkDagResultSpec(nil, false, TaskSpec{ReturnsDagResult: true}))
}

func TestLoopPanicsOnABodyTaskThatReturnsTheDagResult(t *testing.T) {
	spec := TaskSpec{ReturnsDagResult: true}
	for _, tc := range []struct {
		name   string
		body   func(*TaskGroupRef)
		taskID string
	}{
		{"in the loop", func(g *TaskGroupRef) { g.Task(loopImprove, spec) }, "refine.loopImprove"},
		{"in a group in the loop", func(g *TaskGroupRef) { g.TaskGroup("step").Task(loopImprove, spec) }, "refine.step.loopImprove"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := Dag("etl")
			refine := d.TaskGroup("refine")
			tc.body(refine)
			assert.Contains(
				t,
				panicMessage(t, func() { refine.Loop(2) }),
				`airflow.TaskGroupRef.Loop: task group "refine" of Dag "etl" holds task "`+tc.taskID+
					`", which sets airflow.TaskSpec.ReturnsDagResult; a task inside a loop cannot be a `+
					`Dag result, so publish the result through a task outside the loop`,
			)
		})
	}
	assert.NotPanics(t, func() {
		d := Dag("etl")
		refine := d.TaskGroup("refine")
		refine.Task(loopImprove)
		refine.Loop(2)
		d.TaskGroup("report").Task(ping, spec)
		d.Task(ping, TaskSpec{TaskID: "summary", ReturnsDagResult: true})
	}, "a result task outside the loop")
}
