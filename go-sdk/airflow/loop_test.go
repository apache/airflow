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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/apache/airflow/go-sdk/internal/bundle"
)

type loopMetrics struct {
	Estimate float64 `json:"estimate"`
	Error    float64 `json:"error"`
}

func loopImprove(Context) (float64, error)                          { return 0, nil }
func loopEvaluate(Context, float64) (loopMetrics, error)            { return loopMetrics{}, nil }
func loopAccurateEnough(Context, loopMetrics) (LoopDecision, error) { return LoopDecision{}, nil }
func loopConverged(Context, loopMetrics) (bool, error)              { return true, nil }
func loopUntilAsInt(Context, loopMetrics) (int, error)              { return 0, nil }
func loopUntilOnlyError(Context) error                              { return nil }
func loopReport(Context, XComSequence) error                        { return nil }
func loopReportOne(Context, loopMetrics) error                      { return nil }
func loopCleanup(Context) error                                     { return nil }
func loopStep(Context) error                                        { return nil }

// refineDag builds the Dag of ADR 0009: a loop whose gate decides on what the terminal task
// returns, a task after the loop that reads every iteration, and a task ordered after the loop.
func refineDag() (*DagRef, *LoopRef) {
	dag := Dag("go_refine")
	refine := dag.TaskGroup("refine")
	improved := refine.Task(loopImprove)
	evaluated := refine.Task(loopEvaluate, Inputs(improved))
	refinement := refine.Loop(10, Until(loopAccurateEnough, Inputs(evaluated)))
	dag.Task(loopReport, Inputs(evaluated))
	refinement.Before(dag.Task(loopCleanup))
	return dag, refinement
}

func TestLoopSerializesTheGroupAndItsGate(t *testing.T) {
	dag, refinement := refineDag()
	assert.Equal(t, "refine.loopAccurateEnough", refinement.gate.taskID)
	assert.Equal(t, "refine.loopEvaluate", refinement.terminal.taskID)

	serialized := serializedDag(t, dag)
	assertJSON(t, `{
		"max_iterations": 10,
		"has_until": true,
		"terminal_task_id": "refine.loopEvaluate",
		"gate_task_id": "refine.loopAccurateEnough"
	}`, serializedGroup(t, serialized, "refine")["loop"])

	gate := serializedTask(t, serialized, "refine.loopAccurateEnough")
	assert.Equal(t, "LoopGateOperator", gate["task_type"])
	assert.Equal(t, "go", gate["language"])
	assert.NotContains(t, gate, "_can_skip_downstream")
	assertJSON(t, `[{"name": "arg0", "kind": "xcom", "task_id": "refine.loopEvaluate"}]`,
		gate["_arg_bindings"])
	// The gate is the loop's only way out: the edge to the task that reads every iteration leaves
	// from it, and so does the edge that orders the whole loop.
	assertJSON(t, `["loopCleanup", "loopReport"]`, gate["downstream_task_ids"])
	assertJSON(t, `["refine.loopAccurateEnough"]`,
		serializedTask(t, serialized, "refine.loopEvaluate")["downstream_task_ids"])
	// The task after the loop still takes its argument from the body task.
	assertJSON(t, `[{"name": "arg0", "kind": "xcom", "task_id": "refine.loopEvaluate"}]`,
		serializedTask(t, serialized, "loopReport")["_arg_bindings"])
}

func TestLoopWithoutUntilCounts(t *testing.T) {
	dag := Dag("poll")
	poll := dag.TaskGroup("poll")
	poll.Task(loopStep)
	loop := poll.Loop(3)

	assert.Equal(t, "poll.__loop_gate", loop.gate.taskID)
	assert.IsType(t, &bundle.LoopGate{}, loop.gate.task)
	serialized := serializedDag(t, dag)
	assertJSON(t, `{
		"max_iterations": 3,
		"has_until": false,
		"terminal_task_id": "poll.loopStep",
		"gate_task_id": "poll.__loop_gate"
	}`, serializedGroup(t, serialized, "poll")["loop"])
	gate := serializedTask(t, serialized, "poll.__loop_gate")
	assert.Equal(t, "LoopGateOperator", gate["task_type"])
	assert.NotContains(t, gate, "_arg_bindings")
}

func TestLoopNumbersAGateWhoseNameIsTaken(t *testing.T) {
	dag := Dag("collide")
	refine := dag.TaskGroup("refine")
	first := refine.Task(loopImprove, TaskSpec{TaskID: "loopConverged"})
	second := refine.Task(loopEvaluate, TaskSpec{TaskID: "loopConverged__1"}, Inputs(first))
	spec := &TaskSpec{Retries: ptr(2)}
	loop := refine.Loop(4, Until(loopConverged, spec, Inputs(second)))
	assert.Equal(t, "refine.loopConverged__2", loop.gate.taskID)
	assert.Empty(t, spec.TaskID, "Loop does not change the caller's TaskSpec")

	poll := dag.TaskGroup("poll")
	poll.Task(loopStep, TaskSpec{TaskID: "__loop_gate"})
	assert.Equal(t, "poll.__loop_gate__1", poll.Loop(2).gate.taskID)
}

func TestLoopTakesABoolUntil(t *testing.T) {
	dag := Dag("bool_until")
	group := dag.TaskGroup("g")
	evaluated := group.Task(loopEvaluate, Inputs(group.Task(loopImprove)))
	loop := group.Loop(5, Until(loopConverged, Inputs(evaluated)))
	assert.Equal(t, "g.loopConverged", loop.gate.taskID)
}

func TestLoopPanics(t *testing.T) {
	// body adds a group with one task to dag.
	body := func(dag *DagRef) *TaskGroupRef {
		group := dag.TaskGroup("body")
		group.Task(loopStep)
		return group
	}
	tests := []struct {
		name string
		loop func(dag *DagRef)
		// want is a part of the panic message after "airflow.TaskGroupRef.Loop: ".
		want string
	}{
		{
			name: "registered Dag",
			loop: func(dag *DagRef) {
				group := body(dag)
				Bundle().Register(dag)
				group.Loop(1)
			},
			want: "has already been registered",
		},
		{
			name: "no iteration",
			loop: func(dag *DagRef) { body(dag).Loop(0) },
			want: "got maxIterations 0; a loop runs at least once",
		},
		{
			name: "nil option",
			loop: func(dag *DagRef) { body(dag).Loop(1, nil) },
			want: "opts[0] is nil",
		},
		{
			name: "Until TaskID that a task has",
			loop: func(dag *DagRef) {
				group := dag.TaskGroup("body")
				group.Task(loopStep, TaskSpec{TaskID: "check"})
				group.Loop(1, Until(loopConverged, TaskSpec{TaskID: "check"}))
			},
			want: `Dag "etl" already has a task "body.check"`,
		},
		{
			name: "Until TriggerRule",
			loop: func(dag *DagRef) {
				body(dag).Loop(1, Until(loopConverged, TaskSpec{TriggerRule: TriggerRuleAllDone}))
			},
			want: "the TaskSpec of airflow.Until sets TriggerRule, which would change when the gate runs",
		},
		{
			name: "Until DependsOnPast",
			loop: func(dag *DagRef) {
				body(dag).Loop(1, Until(loopConverged, &TaskSpec{DependsOnPast: true}))
			},
			want: "the TaskSpec of airflow.Until sets DependsOnPast",
		},
		{
			name: "Until StartDate",
			loop: func(dag *DagRef) {
				body(dag).Loop(1, Until(loopConverged, TaskSpec{StartDate: time.Unix(0, 0)}))
			},
			want: "the TaskSpec of airflow.Until sets StartDate",
		},
		{
			name: "Until EndDate",
			loop: func(dag *DagRef) {
				body(dag).Loop(1, Until(loopConverged, TaskSpec{EndDate: time.Unix(0, 0)}))
			},
			want: "the TaskSpec of airflow.Until sets EndDate",
		},
		{
			name: "two Until options",
			loop: func(dag *DagRef) {
				body(dag).Loop(1, Until(loopConverged), Until(loopConverged))
			},
			want: "got more than one airflow.Until",
		},
		{
			name: "loop twice",
			loop: func(dag *DagRef) {
				group := body(dag)
				group.Loop(1)
				group.Loop(1)
			},
			want: `task group "body" of Dag "etl" is already a loop`,
		},
		{
			name: "inside a loop",
			loop: func(dag *DagRef) {
				outer := dag.TaskGroup("outer")
				inner := outer.TaskGroup("inner")
				inner.Task(loopStep)
				outer.Loop(1)
				inner.Loop(1)
			},
			want: `task group "outer.inner" of Dag "etl" is inside loop "outer"`,
		},
		{
			name: "holds a loop",
			loop: func(dag *DagRef) {
				outer := dag.TaskGroup("outer")
				inner := outer.TaskGroup("inner")
				inner.Task(loopStep)
				inner.Loop(1)
				outer.Loop(1)
			},
			want: `task group "outer" of Dag "etl" holds loop "outer.inner"`,
		},
		{
			name: "empty body",
			loop: func(dag *DagRef) { dag.TaskGroup("empty").Loop(1) },
			want: `task group "empty" of Dag "etl" holds no task`,
		},
		{
			name: "two last tasks",
			loop: func(dag *DagRef) {
				group := body(dag)
				group.Task(loopCleanup)
				group.Loop(1)
			},
			want: `ends in "body.loopStep", "body.loopCleanup"`,
		},
		{
			name: "order-only edge out of the body",
			loop: func(dag *DagRef) {
				group := dag.TaskGroup("body")
				group.Task(loopStep).Before(dag.Task(loopCleanup))
				group.Loop(1)
			},
			want: `task "body.loopStep" is in the body of loop "body", so an edge that only ` +
				`orders cannot lead from it to task "loopCleanup"`,
		},
		{
			name: "order-only edge from a group in the body",
			loop: func(dag *DagRef) {
				group := dag.TaskGroup("body")
				inner := group.TaskGroup("inner")
				inner.Task(loopStep)
				inner.Before(dag.Task(loopCleanup))
				group.Loop(1)
			},
			want: `task group "body.inner" is in the body of loop "body"`,
		},
		{
			name: "until that returns another type",
			loop: func(dag *DagRef) { body(dag).Loop(1, Until(loopUntilAsInt)) },
			want: "returns (int, error), but an until function must return " +
				"(airflow.LoopDecision, error) or (bool, error)",
		},
		{
			name: "until that returns only an error",
			loop: func(dag *DagRef) { body(dag).Loop(1, Until(loopUntilOnlyError)) },
			want: "returns error, but an until function must return",
		},
		{
			name: "until from TriggerDagRun",
			loop: func(dag *DagRef) {
				body(dag).Loop(1, Until(TriggerDagRun(TriggerDagRunSpec{DagID: "other"})))
			},
			want: "comes from airflow.TriggerDagRun",
		},
		{
			name: "copy of a group",
			loop: func(dag *DagRef) {
				copied := *body(dag)
				copied.Loop(1)
			},
			want: "did not return",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := panicMessage(t, func() { tt.loop(Dag("etl")) })
			assert.True(t, strings.HasPrefix(msg, "airflow.TaskGroupRef.Loop: "), msg)
			assert.Contains(t, msg, tt.want)
		})
	}
}

func TestLoopThatPanicsOnItsGateLeavesTheGroupPlain(t *testing.T) {
	dag := Dag("etl")
	group := dag.TaskGroup("body")
	group.Task(loopStep)
	panicMessage(t, func() { group.Loop(1, Until(loopUntilAsInt)) })

	assert.Nil(t, group.loop)
	group.Task(loopCleanup).After(dag.tasksByID["body.loopStep"])
	assert.Equal(t, "body.__loop_gate", group.Loop(1).gate.taskID)
}

func TestLoopThatFailsTakesBackTheBodyEdgesItExpanded(t *testing.T) {
	tests := []struct {
		name string
		loop func(group *TaskGroupRef)
	}{
		{
			name: "gate that is not valid",
			loop: func(group *TaskGroupRef) { group.Loop(1, Until(loopUntilAsInt)) },
		},
		{
			name: "body that ends in two tasks",
			loop: func(group *TaskGroupRef) {
				group.Task(loopImprove)
				group.Loop(1)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := Dag("etl")
			group := dag.TaskGroup("body")
			first := group.TaskGroup("first")
			step := first.Task(loopStep)
			second := group.TaskGroup("second")
			second.Task(loopCleanup)
			first.Before(second)
			panicMessage(t, func() { tt.loop(group) })

			assert.Nil(t, group.loop)
			assert.Empty(t, step.downstreams)
		})
	}
}

func TestLoopLetsOnlyItsGateIntoTheGroupWhileAddingIt(t *testing.T) {
	dag := Dag("etl")
	group := dag.TaskGroup("body")
	group.Task(loopStep)
	// As prepareGate leaves the group, before Loop adds the gate.
	group.loop = &LoopRef{group: group}

	assert.Contains(t, panicMessage(t, func() { group.Task(loopCleanup) }),
		`task group "body" is a loop, which TaskGroupRef.Loop has closed`)
	assert.Contains(t, panicMessage(t, func() { group.TaskGroup("late") }),
		`task group "body" is a loop, which TaskGroupRef.Loop has closed`)
}

func TestLoopClosesItsGroup(t *testing.T) {
	setup := func() (*DagRef, *TaskGroupRef, *TaskRef, *TaskRef) {
		dag := Dag("etl")
		group := dag.TaskGroup("body")
		inner := group.TaskGroup("inner")
		first := inner.Task(loopImprove)
		last := group.Task(loopEvaluate, Inputs(first))
		group.Loop(3)
		return dag, group, first, last
	}
	tests := []struct {
		name string
		add  func(dag *DagRef, group *TaskGroupRef, first, last *TaskRef)
		want string
	}{
		{
			name: "task",
			add:  func(_ *DagRef, group *TaskGroupRef, _, _ *TaskRef) { group.Task(loopStep) },
			want: `airflow.TaskGroupRef.Task: Dag "etl": task group "body" is a loop, which ` +
				`TaskGroupRef.Loop has closed`,
		},
		{
			name: "task in a group of the body",
			add: func(dag *DagRef, _ *TaskGroupRef, _, _ *TaskRef) {
				dag.groupsByID["body.inner"].Task(loopStep)
			},
			want: `airflow.TaskGroupRef.Task: Dag "etl": task group "body" is a loop`,
		},
		{
			name: "group",
			add: func(_ *DagRef, group *TaskGroupRef, _, _ *TaskRef) {
				group.TaskGroup("late")
			},
			want: `airflow.TaskGroupRef.TaskGroup: Dag "etl": task group "body" is a loop`,
		},
		{
			name: "edge inside the body",
			add: func(_ *DagRef, _ *TaskGroupRef, first, last *TaskRef) {
				last.Before(first)
			},
			want: `airflow.Node.Before: Dag "etl": task "body.loopEvaluate" and task ` +
				`"body.inner.loopImprove" are in the body of loop "body", which ` +
				`TaskGroupRef.Loop has closed`,
		},
		{
			name: "order-only edge out of the body",
			add: func(dag *DagRef, _ *TaskGroupRef, _, last *TaskRef) {
				dag.Task(loopCleanup).After(last)
			},
			want: `airflow.Node.After: Dag "etl": task "body.loopEvaluate" is in the body of ` +
				`loop "body", so an edge that only orders cannot lead from it`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag, group, first, last := setup()
			msg := panicMessage(t, func() { tt.add(dag, group, first, last) })
			assert.True(t, strings.HasPrefix(msg, tt.want), msg)
		})
	}
}

func TestLoopLetsAnEdgeIntoTheBodyAndALabelOnAReadOfIt(t *testing.T) {
	dag := Dag("etl")
	start := dag.Task(loopStep)
	group := dag.TaskGroup("body")
	improved := group.Task(loopImprove)
	evaluated := group.Task(loopEvaluate, Inputs(improved))
	group.Loop(2)
	start.Before(improved)
	reported := dag.Task(loopReport, Inputs(evaluated))
	evaluated.Before(Label("history").On(reported))

	serialized := serializedDag(t, dag)
	assertJSON(t, `["body.loopImprove"]`,
		serializedTask(t, serialized, "loopStep")["downstream_task_ids"])
	assertJSON(t, `{"body.__loop_gate": {"loopReport": {"label": "history"}}}`,
		serialized["edge_info"])
}

func TestLoopRefOrdersTheWholeLoop(t *testing.T) {
	dag := Dag("etl")
	start := dag.Task(loopStep)
	group := dag.TaskGroup("body")
	group.Task(loopEvaluate, Inputs(group.Task(loopImprove)))
	loop := group.Loop(2)
	loop.After(start)
	loop.Before(dag.Task(loopCleanup))

	serialized := serializedDag(t, dag)
	// The first iteration starts after start: the edge reaches the body's first task, not the gate.
	assertJSON(t, `["body.loopImprove"]`,
		serializedTask(t, serialized, "loopStep")["downstream_task_ids"])
	assertJSON(t, `["loopCleanup"]`,
		serializedTask(t, serialized, "body.__loop_gate")["downstream_task_ids"])
	assert.Contains(t, panicMessage(t, func() { (&LoopRef{}).Before(start) }),
		"is a *airflow.LoopRef that TaskGroupRef.Loop did not return")
}

func TestRegisterChecksHowATaskReadsALoop(t *testing.T) {
	tests := []struct {
		name  string
		build func(dag *DagRef)
		want  string
	}{
		{
			name: "one value from outside the loop",
			build: func(dag *DagRef) {
				group := dag.TaskGroup("body")
				evaluated := group.Task(loopEvaluate, Inputs(group.Task(loopImprove)))
				group.Loop(2)
				dag.Task(loopReportOne, Inputs(evaluated))
			},
			want: `task "loopReportOne" of Dag "etl" takes parameter 1 from task ` +
				`"body.loopEvaluate" of loop "body", from outside the loop, so it reads every ` +
				`iteration of it; declare the parameter as airflow.XComSequence, ` +
				`not airflow.loopMetrics`,
		},
		{
			name: "every iteration from inside the loop",
			build: func(dag *DagRef) {
				group := dag.TaskGroup("body")
				evaluated := group.Task(loopEvaluate, Inputs(group.Task(loopImprove)))
				group.Task(loopReport, Inputs(evaluated))
				group.Loop(2)
			},
			want: `task "body.loopReport" of Dag "etl" takes parameter 1 from task ` +
				`"body.loopEvaluate", which is in the same loop "body"`,
		},
		{
			name: "a sequence of a task in no loop",
			build: func(dag *DagRef) {
				evaluated := dag.Task(loopEvaluate, Inputs(dag.Task(loopImprove)))
				dag.Task(loopReport, Inputs(evaluated))
			},
			want: `task "loopReport" of Dag "etl" takes parameter 1 from task ` +
				`"loopEvaluate", which is in no loop, as an airflow.XComSequence`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag := Dag("etl")
			tt.build(dag)
			msg := panicMessage(t, func() { Bundle().Register(dag) })
			assert.Contains(t, msg, "airflow.BundleRef.Register: "+tt.want)
		})
	}
}

func TestInputsRejectsALiteralForAnXComSequence(t *testing.T) {
	msg := panicMessage(t, func() { Dag("etl").Task(loopReport, Inputs(Literal(1))) })
	assert.Contains(t, msg, "parameter 1 is an airflow.XComSequence, which reads the results "+
		"of a task, and gets an airflow.Literal")
}

func TestRegisterThatFailsPutsTheEdgesOutOfALoopBack(t *testing.T) {
	// outside runs before the body and reads the body's other branch, so once its edge leaves from
	// the gate, the gate runs before itself.
	dag := Dag("etl")
	group := dag.TaskGroup("body")
	improved := group.Task(loopImprove)
	side := group.Task(loopImprove, TaskSpec{TaskID: "side"})
	group.Task(func(Context, float64, float64) (loopMetrics, error) { return loopMetrics{}, nil },
		TaskSpec{TaskID: "join"}, Inputs(improved, side))
	group.Loop(2)
	outside := dag.Task(func(Context, XComSequence) error { return nil },
		TaskSpec{TaskID: "outside"}, Inputs(side))
	outside.Before(improved)

	msg := panicMessage(t, func() { Bundle().Register(dag) })
	assert.Contains(t, msg, "contain a cycle")
	assert.Contains(
		t,
		msg,
		`; body.__loop_gate is the gate of loop "body", which takes over every edge `+
			`that leaves the loop's body`,
	)
	assert.False(t, dag.registered)
	assert.Equal(t, []*TaskRef{dag.tasksByID["body.join"], outside}, side.downstreams)
	assert.Empty(t, dag.tasksByID["body.__loop_gate"].downstreams)
}
